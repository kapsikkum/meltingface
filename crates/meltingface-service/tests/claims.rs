//! A write to one repository must never claim a blob that belongs to another.
//!
//! The blob store is content addressed and shared by every repository, so the
//! existence of the bytes proves nothing about who may reference them. These
//! tests pin the rule: a commit may only reference an LFS object that its own
//! repository uploaded (a repo-scoped grant) or already references.

use meltingface_auth::{Actor, Scope};
use meltingface_core::{Config, HfError, RepoId, RepoType};
use meltingface_service::{CommitHeader, CommitOp, CommitPlan, Hub};
use meltingface_store::Oid;
use sha2::{Digest, Sha256};

/// A hub over a fresh temporary data directory.
async fn test_hub() -> (tempfile::TempDir, Hub) {
    let dir = tempfile::tempdir().expect("tempdir");
    let config = Config {
        data_dir: dir.path().to_path_buf(),
        ..Config::default()
    };
    let hub = Hub::open(&config).await.expect("open hub");
    (dir, hub)
}

fn admin() -> Actor {
    Actor::user(1, "alice", true, Scope::Full)
}

/// Store `bytes` in the shared blob store and return its oid.
async fn store_blob(hub: &Hub, bytes: &[u8]) -> Oid {
    let digest = Sha256::digest(bytes);
    let oid = Oid::from_bytes(&digest).expect("oid");
    let size = bytes.len() as u64;

    let (mut writer, reader) = tokio::io::duplex(64 * 1024);
    let payload = bytes.to_vec();
    tokio::spawn(async move {
        use tokio::io::AsyncWriteExt as _;
        writer.write_all(&payload).await.expect("write blob");
    });
    let (stored, stored_size) = hub
        .store
        .put_stream(
            Some((oid.clone(), size)),
            meltingface_store::read_stream(reader, 4096),
        )
        .await
        .expect("store blob");
    assert_eq!(stored, oid);
    assert_eq!(stored_size, size);
    hub.db
        .upsert_lfs_object(oid.as_str(), size as i64)
        .await
        .expect("index verified blob");
    oid
}

fn claim_plan(oid: &Oid, size: u64) -> CommitPlan {
    CommitPlan {
        header: CommitHeader {
            summary: "claim a blob".into(),
            description: String::new(),
            parent_commit: None,
        },
        ops: vec![CommitOp::LfsFile {
            path: "weights.bin".into(),
            oid: oid.as_str().to_owned(),
            size: Some(size),
        }],
    }
}

#[tokio::test]
async fn a_repository_cannot_claim_another_repository_blob() {
    let (_dir, hub) = test_hub().await;
    let private = hub
        .create_repo(
            None,
            RepoType::Model,
            &RepoId::parse("private-model").expect("id"),
            true,
            "main",
        )
        .await
        .expect("private repo");
    let attacker = hub
        .create_repo(
            None,
            RepoType::Model,
            &RepoId::parse("public-model").expect("id"),
            false,
            "main",
        )
        .await
        .expect("attacker repo");

    let payload = b"private weights nobody else may claim";
    let oid = store_blob(&hub, payload).await;
    // The blob exists in the shared store, but only because repo A uploaded it.
    hub.record_upload_grant(&private.id, &oid, payload.len() as u64)
        .await
        .expect("grant");

    // Repo B knows the oid and even the size: it must still be refused.
    let err = hub
        .apply_commit(
            &attacker,
            "main",
            &claim_plan(&oid, payload.len() as u64),
            &admin(),
            false,
        )
        .await
        .expect_err("cross-repo claim must fail");
    assert!(
        matches!(err, HfError::BadRequest(ref message) if message.contains("did not upload")),
        "unexpected error: {err:?}"
    );

    // The owner may commit it; afterwards it references the blob durably.
    hub.apply_commit(
        &private,
        "main",
        &claim_plan(&oid, payload.len() as u64),
        &admin(),
        false,
    )
    .await
    .expect("owner commit");
    assert!(hub
        .db
        .repo_references_lfs_oid(&private.id, oid.as_str())
        .await
        .expect("references"));

    // A durable reference in repo A still does not make it claimable by B.
    assert!(hub.blob_claimable(&private.id, &oid).await.expect("A"));
    assert!(!hub.blob_claimable(&attacker.id, &oid).await.expect("B"));
    let err = hub
        .apply_commit(
            &attacker,
            "main",
            &claim_plan(&oid, payload.len() as u64),
            &admin(),
            false,
        )
        .await
        .expect_err("still refused");
    let HfError::BadRequest(message) = err else {
        panic!("unexpected error: {err:?}");
    };
    assert!(message.contains("did not upload"));
}

#[tokio::test]
async fn unknown_oids_are_still_rejected() {
    let (_dir, hub) = test_hub().await;
    let repo = hub
        .create_repo(
            None,
            RepoType::Model,
            &RepoId::parse("repo").expect("id"),
            false,
            "main",
        )
        .await
        .expect("repo");
    let phantom = Oid::from_hex("a".repeat(64)).expect("oid");
    let err = hub
        .apply_commit(&repo, "main", &claim_plan(&phantom, 1), &admin(), false)
        .await
        .expect_err("phantom blob");
    assert!(matches!(err, HfError::BadRequest(message) if message.contains("did not upload")));
}
