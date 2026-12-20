use std::collections::BTreeMap;

use meltingface_core::{RepoId, RepoType};
use meltingface_db::{now, sqlite_url, Db, DbError, NewRepo, QuotaObject, Repo, ReservationFinish};

async fn repo(db: &Db, name: &str) -> Repo {
    let id = RepoId::parse(name).unwrap();
    db.create_repo(&NewRepo::new(RepoType::Model, &id, false))
        .await
        .unwrap()
}

fn object(hex: char) -> [QuotaObject; 1] {
    [(hex.to_string().repeat(64), 8)]
}

#[tokio::test]
async fn admin_storage_matches_quota_ledger_and_keeps_index_separate() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::connect(&sqlite_url(dir.path().join("quota.db")))
        .await
        .unwrap();
    let alpha = repo(&db, "alpha/a").await;
    let same = repo(&db, "ALPHA/b").await;
    let beta = repo(&db, "beta/a").await;
    let root = repo(&db, "legacy").await;
    let at = now();
    let [shared] = object('a');
    let zero = ("b".repeat(64), 0);
    let grant = ("c".repeat(64), 13);
    let orphan = ("d".repeat(64), 7);
    for (oid, size) in [&shared, &zero, &grant, &orphan] {
        db.upsert_lfs_object(oid, *size).await.unwrap();
    }
    for repo in [&alpha, &same, &beta] {
        db.mark_lfs_ref(&repo.id, &shared.0).await.unwrap();
    }
    for repo in [&same, &root] {
        db.mark_lfs_ref(&repo.id, &zero.0).await.unwrap();
    }
    db.record_upload_grant(&alpha.id, &grant.0, grant.1, at + 3600)
        .await
        .unwrap();
    db.record_upload_grant(&beta.id, &orphan.0, orphan.1, at - 3600)
        .await
        .unwrap();
    let hold = ("e".repeat(64), 11);
    let held = [shared, grant, hold, ("f".repeat(64), 0)];
    db.reserve_lfs("live", &same.id, &held, at + 3600, false)
        .await
        .unwrap();
    db.reserve_lfs("expired", &beta.id, &object('1'), at + 3600, false)
        .await
        .unwrap();
    db.reserve_lfs(
        "publishing",
        &root.id,
        &[("2".repeat(64), 17)],
        at + 3600,
        false,
    )
    .await
    .unwrap();
    db.begin_quota_publication("publishing", &root.id, "push", &BTreeMap::new())
        .await
        .unwrap();
    sqlx::query(
        "UPDATE lfs_quota_reservations SET expires_at = 0 WHERE id IN ('expired', 'publishing')",
    )
    .execute(db.write_pool())
    .await
    .unwrap();

    let mut used = 0;
    let mut reserved = 0;
    for ns in [Some("ALPHA"), Some("beta"), None] {
        let usage = db.quota_usage(ns).await.unwrap();
        used += usage.used_bytes;
        reserved += usage.reserved_bytes;
    }
    assert_eq!((used, reserved), (16, 41));
    let totals = db.admin_storage().await.unwrap();
    assert_eq!(totals.logical_lfs_bytes, used);
    assert_eq!(totals.reserved_lfs_bytes, reserved);
    assert_eq!(totals.logical_lfs_objects, 4);
    assert_eq!(totals.indexed_lfs_bytes, 28);
    assert_eq!(totals.indexed_lfs_objects, 4);
}

#[tokio::test]
async fn concurrent_writers_cannot_oversubscribe_and_failed_attempt_can_retry() {
    let dir = tempfile::tempdir().unwrap();
    let url = sqlite_url(dir.path().join("quota.db"));
    let db = Db::connect(&url).await.unwrap();
    let second = Db::connect(&url).await.unwrap();
    let a = repo(&db, "one/a").await;
    let b = repo(&db, "one/b").await;
    db.set_quota_limit(Some("One"), Some(8)).await.unwrap();
    let first_object = object('a');
    let second_object = object('b');
    let (first, other) = tokio::join!(
        db.reserve_lfs("a", &a.id, &first_object, now() + 60, false),
        second.reserve_lfs("b", &b.id, &second_object, now() + 60, false),
    );
    let (winner, loser, losing_repo, losing_object) = match (first, other) {
        (Ok(()), Err(DbError::QuotaExceeded)) => ("a", "b", &b.id, &second_object),
        (Err(DbError::QuotaExceeded), Ok(())) => ("b", "a", &a.id, &first_object),
        pair => panic!("expected exactly one reservation: {pair:?}"),
    };
    assert_eq!(db.quota_usage(Some("one")).await.unwrap().reserved_bytes, 8);
    db.release_lfs_reservation(winner).await.unwrap();
    second
        .reserve_lfs(loser, losing_repo, losing_object, now() + 60, false)
        .await
        .unwrap();
    assert!(db.lfs_object(&losing_object[0].0).await.unwrap().is_none());
}

#[tokio::test]
async fn namespace_dedup_does_not_grant_access_and_moves_charge_destination() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::connect(&sqlite_url(dir.path().join("quota.db")))
        .await
        .unwrap();
    let a = repo(&db, "one/a").await;
    let b = repo(&db, "ONE/b").await;
    let c = repo(&db, "two/c").await;
    db.set_quota_limit(Some("one"), Some(8)).await.unwrap();
    db.set_quota_limit(Some("two"), Some(0)).await.unwrap();
    let data = object('a');
    let oid = &data[0].0;
    db.reserve_lfs("a", &a.id, &data, now() + 60, false)
        .await
        .unwrap();
    db.reserve_lfs("b", &b.id, &data, now() + 60, false)
        .await
        .unwrap();
    db.finish_lfs_reservation("a", &a.id, &data, ReservationFinish::Reference)
        .await
        .unwrap();
    assert_eq!(db.quota_usage(Some("one")).await.unwrap().used_bytes, 8);
    assert_eq!(db.quota_usage(Some("one")).await.unwrap().reserved_bytes, 0);
    assert!(!db.push_lfs_claim(&b.id, oid, 8, now()).await.unwrap());
    assert!(matches!(
        db.reserve_lfs("c", &c.id, &data, now() + 60, false).await,
        Err(DbError::QuotaExceeded)
    ));
    assert!(matches!(
        db.rename_repo(&a.id, Some("two"), "moved").await,
        Err(DbError::QuotaExceeded)
    ));
    assert_eq!(
        db.repo_by_id(&a.id)
            .await
            .unwrap()
            .unwrap()
            .namespace
            .as_deref(),
        Some("one")
    );
    db.set_quota_limit(Some("two"), Some(8)).await.unwrap();
    db.reserve_lfs("c", &c.id, &data, now() + 60, false)
        .await
        .unwrap();
    db.rename_repo(&a.id, Some("two"), "moved").await.unwrap();
    assert_eq!(db.quota_usage(Some("one")).await.unwrap().reserved_bytes, 8);
    assert_eq!(db.quota_usage(Some("two")).await.unwrap().used_bytes, 8);
    db.delete_repo(&a.id).await.unwrap();
    assert_eq!(db.quota_usage(Some("two")).await.unwrap().reserved_bytes, 8);
    db.delete_repo(&c.id).await.unwrap();
    assert_eq!(db.quota_usage(Some("two")).await.unwrap().reserved_bytes, 0);
}

#[tokio::test]
async fn expired_holds_release_quota_but_indeterminate_publications_do_not() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::connect(&sqlite_url(dir.path().join("quota.db")))
        .await
        .unwrap();
    let repo = repo(&db, "legacy").await;
    db.set_quota_limit(None, Some(8)).await.unwrap();
    let a = object('a');
    let b = object('b');
    db.reserve_lfs("orphan", &repo.id, &a, now() + 60, false)
        .await
        .unwrap();
    sqlx::query("UPDATE lfs_quota_reservations SET expires_at = 0 WHERE id = 'orphan'")
        .execute(db.write_pool())
        .await
        .unwrap();
    assert_eq!(db.quota_usage(None).await.unwrap().reserved_bytes, 0);
    assert!(db
        .finish_lfs_reservation("orphan", &repo.id, &a, ReservationFinish::Reference)
        .await
        .is_err());
    db.reserve_lfs("live", &repo.id, &b, now() + 60, false)
        .await
        .unwrap();
    db.begin_quota_publication("live", &repo.id, "import", &BTreeMap::new())
        .await
        .unwrap();
    db.release_lfs_reservation("live").await.unwrap();
    assert_eq!(db.quota_usage(None).await.unwrap().reserved_bytes, 8);
    assert!(matches!(
        db.reserve_lfs("retry", &repo.id, &a, now() + 60, false)
            .await,
        Err(DbError::QuotaExceeded)
    ));
    db.finish_lfs_reservation("live", &repo.id, &[], ReservationFinish::Reference)
        .await
        .unwrap();
    db.reserve_lfs("retry", &repo.id, &a, now() + 60, false)
        .await
        .unwrap();
}

#[tokio::test]
async fn releasing_one_identical_upload_keeps_the_other_hold_and_a_move_follows_the_grant() {
    let dir = tempfile::tempdir().unwrap();
    let url = sqlite_url(dir.path().join("quota.db"));
    let db = Db::connect(&url).await.unwrap();
    let other = Db::connect(&url).await.unwrap();
    let repo = repo(&db, "one/a").await;
    db.set_quota_limit(Some("one"), Some(8)).await.unwrap();
    db.set_quota_limit(Some("two"), Some(0)).await.unwrap();
    let objects = object('a');
    let (first, second) = tokio::join!(
        db.reserve_lfs("first", &repo.id, &objects, now() + 60, false),
        other.reserve_lfs("second", &repo.id, &objects, now() + 60, false),
    );
    first.unwrap();
    second.unwrap();
    db.release_lfs_reservation("first").await.unwrap();
    assert_eq!(db.quota_usage(Some("one")).await.unwrap().reserved_bytes, 8);
    other
        .finish_lfs_reservation(
            "second",
            &repo.id,
            &objects,
            ReservationFinish::UploadGrant {
                expires_at: now() + 60,
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        db.rename_repo(&repo.id, Some("two"), "a").await,
        Err(DbError::QuotaExceeded)
    ));
    db.set_quota_limit(Some("two"), Some(8)).await.unwrap();
    db.rename_repo(&repo.id, Some("two"), "a").await.unwrap();
    assert_eq!(db.quota_usage(Some("one")).await.unwrap().reserved_bytes, 0);
    assert_eq!(db.quota_usage(Some("two")).await.unwrap().reserved_bytes, 8);
    assert!(db
        .push_lfs_claim(&repo.id, &objects[0].0, 8, now())
        .await
        .unwrap());
    db.delete_repo(&repo.id).await.unwrap();
    assert_eq!(db.quota_usage(Some("two")).await.unwrap().reserved_bytes, 0);
    assert!(!db
        .push_lfs_claim(&repo.id, &objects[0].0, 8, now())
        .await
        .unwrap());
}
