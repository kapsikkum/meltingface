//! Isolated regression fixture for the offline backup/restore procedure.
//!
//! Creates a real data directory (secret, SQLite schema and rows, a bare git
//! repository with an LFS pointer, one content-addressed blob), snapshots it,
//! restores the snapshot into a **fresh** directory, and then checks the three
//! things a restore must preserve:
//!
//! 1. the server secret (LFS URL and Xet token derivations stay valid),
//! 2. the database contents (users/repos/LFS rows),
//! 3. every blob's sha256.
//!
//! It never touches the host's real data directory: every path comes from
//! `tempfile`.

use std::path::Path;

use meltingface_core::{Config, RepoId, RepoType};
use meltingface_git::{RefExpect, Signature};
use meltingface_service::backup::{backup_data_dir, restore_data_dir};
use meltingface_service::maintenance::{self, FsckOptions, HashVerify};
use meltingface_service::Hub;
use meltingface_store::{ByteStream, LfsPointer, Oid};
use sha2::{Digest, Sha256};

fn config(dir: &Path) -> Config {
    Config {
        data_dir: dir.to_path_buf(),
        ..Config::default()
    }
}

async fn store_bytes(hub: &Hub, bytes: &[u8]) -> Oid {
    let oid = Oid::from_bytes(&Sha256::digest(bytes)).expect("valid oid");
    let chunk = bytes.to_vec();
    let stream: ByteStream = Box::pin(futures::stream::once(async move {
        Ok(bytes::Bytes::from(chunk))
    }));
    let (stored, _) = hub
        .store
        .put_stream(Some((oid.clone(), bytes.len() as u64)), stream)
        .await
        .expect("store bytes");
    assert_eq!(stored, oid);
    oid
}

#[tokio::test]
async fn restore_preserves_secret_database_and_blob_hashes() {
    let source_parent = tempfile::tempdir().expect("source tempdir");
    let snapshot_parent = tempfile::tempdir().expect("snapshot tempdir");
    let restore_parent = tempfile::tempdir().expect("restore tempdir");
    let source = source_parent.path().join("data");
    let snapshot = snapshot_parent.path().join("snapshot");
    let restored = restore_parent.path().join("data");

    let cfg = config(&source);
    let hub = Hub::open(&cfg).await.expect("source hub");

    let id = RepoId::parse("acme/restored").expect("repo id");
    let repo = hub
        .create_repo(None, RepoType::Model, &id, false, "main")
        .await
        .expect("create repo");

    let contents = b"restore fixture blob contents";
    let oid = store_bytes(&hub, contents).await;
    hub.db
        .upsert_lfs_object(oid.as_str(), contents.len() as i64)
        .await
        .expect("lfs row");
    hub.db
        .mark_lfs_ref(&repo.id, oid.as_str())
        .await
        .expect("lfs ref");

    let git = hub.open_git(&repo).expect("git handle");
    let signature = Signature::now("Fixture", "fixture@example.com");
    let mut builder = git.commit_builder(None);
    builder
        .put_lfs(
            "weights.bin",
            &LfsPointer::new(oid.clone(), contents.len() as u64),
        )
        .expect("put pointer");
    builder
        .commit(
            signature.clone(),
            signature,
            "fixture commit",
            "main",
            RefExpect::CurrentTip,
        )
        .await
        .expect("commit");
    let secret_before = tokio::fs::read(source.join("secret.key"))
        .await
        .expect("read source secret");
    assert!(!secret_before.is_empty());
    let repo_id = repo.id.clone();
    hub.db.close().await;
    drop(hub);

    let manifest = backup_data_dir(&source, &snapshot).await.expect("backup");
    assert_eq!(manifest.format, meltingface_service::FORMAT_VERSION);
    assert!(manifest.secret_sha256.is_some(), "{manifest:?}");
    assert_eq!(manifest.areas["blobs"].files, 1);

    let report = restore_data_dir(&snapshot, &restored, true)
        .await
        .expect("restore");
    assert!(report.db_verified);
    assert!(report.secret_verified);
    assert!(report.blob_contents_checked);
    assert_eq!(report.blobs_verified, 1);
    assert_eq!(report.db_integrity, "ok");
    assert_eq!(report.areas["blobs"], 1);

    let secret_after = tokio::fs::read(restored.join("secret.key"))
        .await
        .expect("read restored secret");
    assert_eq!(secret_after, secret_before, "secret.key must survive");

    let restored_cfg = config(&restored);
    let fsck = maintenance::fsck(
        &restored_cfg,
        &FsckOptions {
            verify: HashVerify::All,
        },
    )
    .await
    .expect("fsck restored directory");
    assert!(fsck.is_ok(), "{fsck:?}");
    assert_eq!(fsck.pointers.present, 1);
    assert_eq!(fsck.blobs.hash_checked, 1);
    assert_eq!(fsck.blobs.hash_mismatches, 0);

    let restored_hub = Hub::open(&restored_cfg).await.expect("restored hub");
    let row = restored_hub
        .db
        .lfs_object(oid.as_str())
        .await
        .expect("lfs lookup")
        .expect("lfs row restored");
    assert_eq!(row.size, contents.len() as i64);
    let repo_row = restored_hub
        .db
        .repo_by_id(&repo_id)
        .await
        .expect("repo lookup")
        .expect("repo row restored");
    assert_eq!(repo_row.full_id(), "acme/restored");

    let restored_git = restored_hub.open_git(&repo_row).expect("restored git");
    let pointers = restored_git
        .lfs_pointers_at("main")
        .await
        .expect("restored refs");
    assert_eq!(pointers.len(), 1);
    assert_eq!(pointers[0].1.oid(), &oid);

    let stored = restored_hub.store.open_read(&oid).await.expect("open blob");
    drop(stored);
    let bytes = tokio::fs::read(restored_hub.store.path(&oid))
        .await
        .expect("read blob");
    assert_eq!(bytes, contents);
}

#[tokio::test]
async fn restore_refuses_a_non_empty_destination() {
    let source_parent = tempfile::tempdir().expect("source tempdir");
    let snapshot_parent = tempfile::tempdir().expect("snapshot tempdir");
    let restore_parent = tempfile::tempdir().expect("restore tempdir");
    let source = source_parent.path().join("data");
    let snapshot = snapshot_parent.path().join("snapshot");
    let occupied = restore_parent.path().join("data");
    std::fs::create_dir_all(&occupied).expect("occupied dir");
    std::fs::write(occupied.join("keep.me"), b"do not overwrite").expect("marker");

    let cfg = config(&source);
    let hub = Hub::open(&cfg).await.expect("source hub");
    hub.db.close().await;
    drop(hub);
    backup_data_dir(&source, &snapshot).await.expect("backup");

    let error = restore_data_dir(&snapshot, &occupied, false)
        .await
        .expect_err("must refuse");
    assert!(error.to_string().contains("not empty"), "{error}");
    assert_eq!(
        std::fs::read(occupied.join("keep.me")).expect("marker intact"),
        b"do not overwrite"
    );
}
