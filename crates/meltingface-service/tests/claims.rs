//! A write to one repository must never claim a blob that belongs to another.
//!
//! The blob store is content addressed and shared by every repository, so the
//! existence of the bytes proves nothing about who may reference them. These
//! tests pin the rule: a commit may only reference an LFS object that its own
//! repository uploaded (a repo-scoped grant) or already references.

use std::{collections::BTreeMap, time::Duration};

use meltingface_auth::{authenticate_with_credential, AuthConfig, LiveCredential};
use meltingface_core::{Config, HfError, RepoId, RepoType};
use meltingface_git::{RefExpect, Signature};
use meltingface_service::write_fence::WriteFence;
use meltingface_service::{users, CommitHeader, CommitOp, CommitPlan, Hub};
use meltingface_store::{LfsPointer, Oid};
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

async fn admin(hub: &Hub) -> LiveCredential {
    hub.db.create_user("alice", None, None, true).await.unwrap();
    let token = users::create_token(hub, "alice", "tests", "write")
        .await
        .unwrap();
    authenticate_with_credential(
        &hub.db,
        Some(&format!("Bearer {token}")),
        &AuthConfig::default(),
    )
    .await
    .unwrap()
    .unwrap()
    .1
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
    let admin = admin(&hub).await;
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
    let private_fence = WriteFence::new(&hub.db, &private, Some(&admin)).unwrap();
    let attacker_fence = WriteFence::new(&hub.db, &attacker, Some(&admin)).unwrap();

    let payload = b"private weights nobody else may claim";
    let oid = store_blob(&hub, payload).await;
    // The blob exists in the shared store, but only because repo A uploaded it.
    hub.record_upload_grant(&private.id, &oid, payload.len() as u64)
        .await
        .expect("grant");

    // Repo B knows the oid and even the size: it must still be refused.
    let err = hub
        .apply_commit(
            &attacker_fence,
            "main",
            &claim_plan(&oid, payload.len() as u64),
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
        &private_fence,
        "main",
        &claim_plan(&oid, payload.len() as u64),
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
            &attacker_fence,
            "main",
            &claim_plan(&oid, payload.len() as u64),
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
async fn quota_recovery_finishes_refs_after_git_publication() {
    let (_dir, hub) = test_hub().await;
    let repo = hub
        .create_repo(
            None,
            RepoType::Model,
            &RepoId::parse("recovery").unwrap(),
            true,
            "main",
        )
        .await
        .unwrap();
    let payload = b"recovery quota bytes";
    let size = payload.len() as i64;
    let oid = store_blob(&hub, payload).await;
    hub.db.set_quota_limit(None, Some(size)).await.unwrap();
    hub.record_upload_grant(&repo.id, &oid, size as u64)
        .await
        .unwrap();
    let git = hub.open_git(&repo).unwrap();
    let before = git.snapshot_refs().await.unwrap();
    hub.db
        .reserve_git_publication("unfinished", &repo.id, &[(oid.to_string(), size)], &before)
        .await
        .unwrap();

    let mut builder = git.commit_builder(None);
    builder
        .put_lfs("weights.bin", &LfsPointer::new(oid.clone(), size as u64))
        .unwrap();
    let sig = Signature::now("Tester", "test@example.test");
    builder
        .commit(sig.clone(), sig, "publish", "main", RefExpect::MustNotExist)
        .await
        .unwrap();
    assert_eq!(hub.db.quota_usage(None).await.unwrap().used_bytes, 0);
    assert_eq!(hub.db.quota_usage(None).await.unwrap().reserved_bytes, size);

    hub.recover_quota_publications(None).await.unwrap();
    let usage = hub.db.quota_usage(None).await.unwrap();
    assert_eq!(usage.used_bytes, size);
    assert_eq!(usage.reserved_bytes, 0);
    assert!(hub
        .db
        .repo_references_lfs_oid(&repo.id, oid.as_str())
        .await
        .unwrap());
    assert!(hub.db.git_publications(None).await.unwrap().is_empty());
}

#[tokio::test]
async fn recovery_does_not_remove_an_import_that_publishes_under_the_db_writer() {
    let (_dir, importer) = test_hub().await;
    let recovery_hub = Hub::open(&importer.cfg).await.unwrap();
    let repo = importer
        .create_repo(
            None,
            RepoType::Model,
            &RepoId::parse("imported").unwrap(),
            false,
            "main",
        )
        .await
        .unwrap();
    let live = importer.repo_path(&repo);
    let staged = live.with_extension("stage");
    let payload = b"import racing startup recovery";
    let oid = store_blob(&importer, payload).await;
    let objects = [(oid.to_string(), payload.len() as i64)];
    let git = importer.open_git(&repo).unwrap();
    let mut commit = git.commit_builder(None);
    commit
        .put_lfs("data.bin", &LfsPointer::new(oid, payload.len() as u64))
        .unwrap();
    let sig = Signature::now("Tester", "test@example.test");
    commit
        .commit(sig.clone(), sig, "import", "main", RefExpect::MustNotExist)
        .await
        .unwrap();
    tokio::fs::rename(&live, &staged).await.unwrap();
    importer
        .db
        .reserve_lfs(
            "import",
            &repo.id,
            &objects,
            meltingface_db::now() + 60,
            false,
        )
        .await
        .unwrap();
    importer
        .db
        .begin_quota_publication("import", &repo.id, "import", &BTreeMap::new())
        .await
        .unwrap();
    let tx = importer
        .db
        .stage_lfs_publication("import", &repo.id, &objects)
        .await
        .unwrap();

    let recover = recovery_hub.recover_quota_publications(None);
    tokio::pin!(recover);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut recover)
            .await
            .is_err()
    );
    tokio::fs::rename(&staged, &live).await.unwrap();
    tx.commit().await.unwrap();
    recover.await.unwrap();

    assert!(importer.db.repo_by_id(&repo.id).await.unwrap().is_some());
    assert!(live.is_dir());
    let usage = importer.db.quota_usage(None).await.unwrap();
    assert_eq!(
        (usage.used_bytes, usage.reserved_bytes),
        (payload.len() as i64, 0)
    );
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
    let admin = admin(&hub).await;
    let fence = WriteFence::new(&hub.db, &repo, Some(&admin)).unwrap();
    let err = hub
        .apply_commit(&fence, "main", &claim_plan(&phantom, 1), false)
        .await
        .expect_err("phantom blob");
    assert!(matches!(err, HfError::BadRequest(message) if message.contains("did not upload")));
}
