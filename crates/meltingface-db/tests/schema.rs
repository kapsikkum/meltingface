//! Schema and query tests against a temporary SQLite file.

use meltingface_core::{RepoId, RepoType};
use meltingface_db::{
    escape_fts_query, CardMeta, Db, DbError, NewRepo, OrgRole, RepoFilter, RepoSort, RepoViewer,
};

/// Fresh database in a temporary directory. The `TempDir` must stay alive.
async fn test_db() -> (tempfile::TempDir, Db) {
    let dir = tempfile::tempdir().expect("tempdir");
    let url = meltingface_db::sqlite_url(dir.path().join("test.db"));
    let db = Db::connect(&url).await.expect("connect");
    (dir, db)
}

fn repo_id(value: &str) -> RepoId {
    RepoId::parse(value).expect("valid repo id")
}

/// FTS search helper (a free function so the returned future can borrow the
/// database without closure-capture gymnastics).
async fn search(db: &Db, term: &str) -> Vec<meltingface_db::Repo> {
    let filter = RepoFilter {
        search: Some(term.to_owned()),
        sort: RepoSort::Relevance,
        ..RepoFilter::default()
    };
    db.list_repos(RepoViewer::anonymous(), &filter)
        .await
        .expect("search")
}

/// Ids visible to a viewer.
async fn visible_ids(db: &Db, viewer: RepoViewer) -> Vec<String> {
    db.list_repos(viewer, &RepoFilter::default())
        .await
        .expect("list")
        .into_iter()
        .map(|repo| repo.id)
        .collect()
}

#[tokio::test]
async fn migrations_apply_and_tables_exist() {
    let (_dir, db) = test_db().await;
    db.ping().await.expect("ping");

    for table in [
        "users",
        "orgs",
        "org_members",
        "namespaces",
        "tokens",
        "follows",
        "repos",
        "repo_collaborators",
        "lfs_objects",
        "repo_lfs_refs",
        "lfs_upload_grants",
        "mirrors",
        "jobs",
        "audit_log",
        "repos_fts",
    ] {
        let row: (i64,) = sqlx::query_as("SELECT 1 FROM sqlite_master WHERE name = ?")
            .bind(table)
            .fetch_optional(db.read_pool())
            .await
            .expect("query sqlite_master")
            .unwrap_or_else(|| panic!("missing table {table}"));
        assert_eq!(row.0, 1);
    }

    // Foreign keys are enforced.
    let err =
        sqlx::query("INSERT INTO org_members (org_id, user_id, role) VALUES (999, 999, 'read')")
            .execute(db.write_pool())
            .await;
    assert!(err.is_err(), "foreign key violation must be rejected");
}

#[tokio::test]
async fn profiles_upgrade_existing_accounts_and_enforce_follow_constraints() {
    let dir = tempfile::tempdir().unwrap();
    let url = meltingface_db::sqlite_url(dir.path().join("upgrade.db"));
    let pool = sqlx::SqlitePool::connect(&format!("{url}?mode=rwc"))
        .await
        .unwrap();
    let old_schema = sqlx::migrate::Migrator {
        migrations: meltingface_db::MIGRATOR
            .iter()
            .filter(|migration| migration.version < 6)
            .cloned()
            .collect::<Vec<_>>()
            .into(),
        ..sqlx::migrate::Migrator::DEFAULT
    };
    old_schema.run(&pool).await.unwrap();
    sqlx::query("INSERT INTO users (id, username, email, is_admin, created_at) VALUES (1, 'OldUser', 'old@example.com', 1, 42)")
        .execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO namespaces (name, kind, owner_id, created_at) VALUES ('OldUser', 'user', 1, 42)")
        .execute(&pool).await.unwrap();
    pool.close().await;

    let db = Db::connect(&url).await.unwrap();
    let old = db.user_by_name("olduser").await.unwrap().unwrap();
    assert_eq!((old.id, old.created_at, old.is_admin), (1, 42, true));
    assert_eq!(old.email.as_deref(), Some("old@example.com"));
    assert!(
        old.display_name.is_none()
            && old.bio.is_none()
            && old.website.is_none()
            && old.location.is_none()
    );
    assert!(old.readme.is_empty());
    assert_eq!(
        db.resolve_namespace("OLDUSER")
            .await
            .unwrap()
            .unwrap()
            .owner_id,
        old.id
    );
    assert_eq!(db.follow_counts(old.id).await.unwrap(), (0, 0));

    let new = db.create_user("newuser", None, None, false).await.unwrap();
    let (a, b) = tokio::join!(
        db.follow_user(old.id, new.id),
        db.follow_user(old.id, new.id)
    );
    assert_ne!(
        a.unwrap(),
        b.unwrap(),
        "exactly one insert should change the edge"
    );
    assert_eq!(db.follow_counts(old.id).await.unwrap(), (0, 1));
    for ids in [(old.id, old.id), (old.id, i64::MAX), (i64::MAX, old.id)] {
        assert!(sqlx::query(
            "INSERT INTO follows (follower_id, followee_id, created_at) VALUES (?, ?, 0)"
        )
        .bind(ids.0)
        .bind(ids.1)
        .execute(db.write_pool())
        .await
        .is_err());
    }
    sqlx::query("DELETE FROM users WHERE id = ?")
        .bind(new.id)
        .execute(db.write_pool())
        .await
        .unwrap();
    let (edges,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM follows")
        .fetch_one(db.read_pool())
        .await
        .unwrap();
    assert_eq!(edges, 0, "deleting an account removes its stored edges");

    db.update_user_profile(old.id, Some("Public Name"), None, None, None, "# About")
        .await
        .unwrap();
    db.close().await;
    let reopened = Db::connect(&url).await.unwrap();
    let old = reopened.user_by_name("OldUser").await.unwrap().unwrap();
    assert_eq!(old.display_name.as_deref(), Some("Public Name"));
    assert_eq!(old.readme, "# About");
}

#[tokio::test]
async fn users_are_case_insensitive_and_own_a_namespace() {
    let (_dir, db) = test_db().await;
    let user = db
        .create_user("Alice", Some("alice@example.com"), Some("hash"), false)
        .await
        .expect("create user");
    assert_eq!(user.username, "Alice");

    let found = db
        .user_by_name("alice")
        .await
        .expect("lookup")
        .expect("row");
    assert_eq!(found.id, user.id);
    assert_eq!(
        db.user_by_id(user.id)
            .await
            .expect("by id")
            .expect("row")
            .username,
        "Alice"
    );

    let err = db
        .create_user("alice", None, None, false)
        .await
        .expect_err("duplicate username");
    assert!(matches!(err, DbError::Conflict(_)), "{err:?}");

    let ns = db
        .resolve_namespace("alice")
        .await
        .expect("resolve")
        .expect("namespace");
    assert!(ns.is_user());
    assert_eq!(ns.owner_id, user.id);
    assert!(db.namespace_taken("ALICE").await.expect("taken"));

    db.set_user_password_hash(user.id, Some("other"))
        .await
        .expect("set hash");
    db.set_user_disabled(user.id, true).await.expect("disable");
    assert!(
        db.user_by_id(user.id)
            .await
            .expect("get")
            .expect("row")
            .disabled
    );
    assert_eq!(db.list_users().await.expect("list").len(), 1);
}

#[tokio::test]
async fn namespaces_are_shared_between_users_and_orgs() {
    let (_dir, db) = test_db().await;
    db.create_user("acme", None, None, false)
        .await
        .expect("user");

    let err = db.create_org("ACME").await.expect_err("collision");
    assert!(matches!(err, DbError::Conflict(_)), "{err:?}");

    let org = db.create_org("research").await.expect("org");
    let ns = db
        .resolve_namespace("research")
        .await
        .expect("resolve")
        .expect("row");
    assert!(ns.is_org());
    assert_eq!(ns.owner_id, org.id);

    let owner = db
        .namespace_by_owner(meltingface_db::NamespaceKind::Org, org.id)
        .await
        .expect("by owner")
        .expect("row");
    assert_eq!(owner.name, "research");
}

#[tokio::test]
async fn org_membership_roles() {
    let (_dir, db) = test_db().await;
    let user = db
        .create_user("bob", None, None, false)
        .await
        .expect("user");
    let org = db.create_org("acme").await.expect("org");

    assert!(db
        .org_member_role(org.id, user.id)
        .await
        .expect("role")
        .is_none());
    db.add_org_member(org.id, user.id, OrgRole::Write)
        .await
        .expect("add");
    assert_eq!(
        db.org_member_role(org.id, user.id)
            .await
            .expect("role")
            .as_deref(),
        Some("write")
    );
    db.add_org_member(org.id, user.id, OrgRole::Admin)
        .await
        .expect("update");
    assert_eq!(
        db.org_member_role(org.id, user.id)
            .await
            .expect("role")
            .as_deref(),
        Some("admin")
    );
    assert_eq!(db.list_user_orgs(user.id).await.expect("orgs").len(), 1);
    assert_eq!(db.list_org_members(org.id).await.expect("members").len(), 1);
    assert!(db.remove_org_member(org.id, user.id).await.expect("remove"));
    assert!(!db
        .remove_org_member(org.id, user.id)
        .await
        .expect("remove again"));
}

#[tokio::test]
async fn repo_uniqueness_is_case_insensitive_and_type_scoped() {
    let (_dir, db) = test_db().await;
    db.create_user("acme", None, None, false)
        .await
        .expect("user");

    let model = db
        .create_repo(&NewRepo::new(RepoType::Model, &repo_id("acme/Bert"), false))
        .await
        .expect("model repo");
    assert_eq!(model.full_id(), "acme/Bert");
    assert_eq!(model.kind(), RepoType::Model);

    // Same name, different type: allowed.
    db.create_repo(&NewRepo::new(
        RepoType::Dataset,
        &repo_id("acme/bert"),
        false,
    ))
    .await
    .expect("dataset repo");

    // Same name, same type, different case: rejected.
    let err = db
        .create_repo(&NewRepo::new(RepoType::Model, &repo_id("ACME/BERT"), false))
        .await
        .expect_err("duplicate repo");
    assert!(matches!(err, DbError::Conflict(_)), "{err:?}");

    // Lookup is case-insensitive too.
    let found = db
        .repo_by_full_id(RepoType::Model, &repo_id("acme/bert"))
        .await
        .expect("lookup")
        .expect("row");
    assert_eq!(found.id, model.id);
}

#[tokio::test]
async fn legacy_repo_ids_have_a_null_namespace() {
    let (_dir, db) = test_db().await;

    let legacy = db
        .create_repo(&NewRepo::new(RepoType::Model, &repo_id("gpt2"), false))
        .await
        .expect("legacy repo");
    assert_eq!(legacy.namespace, None);
    assert_eq!(legacy.full_id(), "gpt2");

    // A namespaced repo with the same name is a different repo.
    db.create_repo(&NewRepo::new(RepoType::Model, &repo_id("acme/gpt2"), false))
        .await
        .expect("namespaced repo");

    // A second legacy repo with the same name collides, including by case.
    let err = db
        .create_repo(&NewRepo::new(RepoType::Model, &repo_id("GPT2"), false))
        .await
        .expect_err("duplicate legacy repo");
    assert!(matches!(err, DbError::Conflict(_)), "{err:?}");

    let found = db
        .repo_by_full_id(RepoType::Model, &repo_id("gpt2"))
        .await
        .expect("lookup")
        .expect("row");
    assert_eq!(found.id, legacy.id);

    // `acme/gpt2` must not be returned for the bare id.
    let namespaced = db
        .repo_by_full_id(RepoType::Model, &repo_id("acme/gpt2"))
        .await
        .expect("lookup")
        .expect("row");
    assert_ne!(namespaced.id, legacy.id);
}

#[tokio::test]
async fn token_lookup_rejects_expired_and_disabled() {
    let (_dir, db) = test_db().await;
    let user = db
        .create_user("carol", None, None, false)
        .await
        .expect("user");
    let hash = "a".repeat(64);

    let token = db
        .insert_token(user.id, "cli", &hash, "read", None)
        .await
        .expect("insert token");
    assert!(token.is_live(meltingface_db::now()));

    let resolved = db
        .token_with_user_by_hash(&hash)
        .await
        .expect("lookup")
        .expect("token");
    assert_eq!(resolved.user.id, user.id);
    assert_eq!(resolved.token.scope, "read");

    // Throttled touch: the first write lands, the immediate second is skipped.
    assert!(db.touch_token_last_used(token.id).await.expect("touch"));
    assert!(!db
        .touch_token_last_used(token.id)
        .await
        .expect("touch again"));
    assert_eq!(db.list_user_tokens(user.id).await.expect("list").len(), 1);

    // Expired tokens are invisible.
    let expired_hash = "b".repeat(64);
    db.insert_token(
        user.id,
        "old",
        &expired_hash,
        "write",
        Some(meltingface_db::now() - 1),
    )
    .await
    .expect("insert expired");
    assert!(db
        .token_with_user_by_hash(&expired_hash)
        .await
        .expect("lookup")
        .is_none());

    // Disabled owners are invisible even with a live token.
    db.set_user_disabled(user.id, true).await.expect("disable");
    assert!(db
        .token_with_user_by_hash(&hash)
        .await
        .expect("lookup")
        .is_none());

    // Revocation is scoped to the owner.
    let other = db
        .create_user("dave", None, None, false)
        .await
        .expect("user");
    assert!(!db.revoke_token(other.id, token.id).await.expect("revoke"));
    assert!(db.revoke_token(user.id, token.id).await.expect("revoke"));
}

#[tokio::test]
async fn job_claims_are_exclusive() {
    let (_dir, db) = test_db().await;
    db.enqueue_job("mirror_sync", "{}", None, None)
        .await
        .expect("job 1");
    db.enqueue_job("mirror_sync", "{}", None, None)
        .await
        .expect("job 2");

    let first = tokio::spawn({
        let db = db.clone();
        async move { db.claim_next_job(None, 60).await.expect("claim") }
    });
    let second = tokio::spawn({
        let db = db.clone();
        async move { db.claim_next_job(None, 60).await.expect("claim") }
    });

    let a = first.await.expect("join").expect("first claim");
    let b = second.await.expect("join").expect("second claim");
    assert_ne!(a.id, b.id, "both claimers must get different jobs");
    assert_eq!(a.state, "running");
    assert_eq!(a.attempts, 1);

    // Nothing left to claim.
    assert!(db
        .claim_next_job(None, 60)
        .await
        .expect("third claim")
        .is_none());
    assert_eq!(db.queued_job_count(None).await.expect("count"), 0);
}

#[tokio::test]
async fn job_kinds_leases_and_backoff() {
    let (_dir, db) = test_db().await;
    db.enqueue_job("mirror_sync", "{}", None, None)
        .await
        .expect("job");

    // A different kind is not claimable.
    assert!(db
        .claim_next_job(Some("gc"), 60)
        .await
        .expect("claim")
        .is_none());

    let job = db
        .claim_next_job(Some("mirror_sync"), 60)
        .await
        .expect("claim")
        .expect("job");
    assert!(db.renew_job_lease(job.id, 60).await.expect("renew"));
    db.update_job_progress(job.id, r#"{"bytes_done":1}"#)
        .await
        .expect("progress");

    // Fail once: back to queued with a future `run_after`.
    let failed = db
        .fail_job(job.id, "boom")
        .await
        .expect("fail")
        .expect("row");
    assert_eq!(failed.state, "queued");
    assert!(failed.run_after > meltingface_db::now());
    assert_eq!(failed.error.as_deref(), Some("boom"));

    // Not claimable until its backoff elapses.
    assert!(db
        .claim_next_job(Some("mirror_sync"), 60)
        .await
        .expect("claim")
        .is_none());

    // An expired lease makes a running job claimable again.
    sqlx::query("UPDATE jobs SET run_after = 0, state = 'running', lease_until = 1 WHERE id = ?")
        .bind(job.id)
        .execute(db.write_pool())
        .await
        .expect("rewind");
    let reclaimed = db
        .claim_next_job(None, 60)
        .await
        .expect("claim")
        .expect("job");
    assert_eq!(reclaimed.id, job.id);
    assert_eq!(reclaimed.attempts, 2);

    // Exhausting attempts marks the job failed.
    sqlx::query("UPDATE jobs SET attempts = max_attempts WHERE id = ?")
        .bind(job.id)
        .execute(db.write_pool())
        .await
        .expect("exhaust");
    let dead = db
        .fail_job(job.id, "gave up")
        .await
        .expect("fail")
        .expect("row");
    assert_eq!(dead.state, "failed");
    assert!(dead.finished_at.is_some());

    // Lease requeue only touches expired running rows.
    sqlx::query("UPDATE jobs SET state = 'running', lease_until = 1 WHERE id = ?")
        .bind(job.id)
        .execute(db.write_pool())
        .await
        .expect("expire");
    assert_eq!(db.requeue_expired_jobs().await.expect("requeue"), 1);
}

#[tokio::test]
async fn fts_search_finds_repos_and_ignores_injection() {
    let (_dir, db) = test_db().await;
    db.create_user("acme", None, None, false)
        .await
        .expect("user");

    let llama = db
        .create_repo(&NewRepo::new(
            RepoType::Model,
            &repo_id("acme/llama-3"),
            false,
        ))
        .await
        .expect("repo");
    db.update_repo_card(
        &llama.id,
        &CardMeta {
            card_data: Some(r#"{"model-index":[{"name":"Llama 3 instruct"}]}"#.to_owned()),
            tags: vec!["text-generation".to_owned(), "llama".to_owned()],
            pipeline_tag: Some("text-generation".to_owned()),
            library_name: Some("transformers".to_owned()),
        },
    )
    .await
    .expect("card");

    let whisper = db
        .create_repo(&NewRepo::new(
            RepoType::Model,
            &repo_id("acme/whisper"),
            false,
        ))
        .await
        .expect("repo");
    db.update_repo_card(
        &whisper.id,
        &CardMeta {
            card_data: Some("{}".to_owned()),
            tags: vec!["audio".to_owned()],
            pipeline_tag: Some("automatic-speech-recognition".to_owned()),
            library_name: Some("transformers".to_owned()),
        },
    )
    .await
    .expect("card");

    let hits = search(&db, "llama").await;
    assert_eq!(hits.len(), 1, "{hits:?}");
    assert_eq!(hits[0].id, llama.id);

    // Tags and card text are indexed as well.
    assert_eq!(search(&db, "audio").await.len(), 1);
    assert_eq!(search(&db, "instruct").await.len(), 1);

    // FTS syntax in user input is neutered, not executed: the injected tokens
    // become ordinary required terms, so nothing matches and no error is raised.
    let hostile = search(&db, r#"llama" OR name:"whisper" NEAR(*"#).await;
    assert!(hostile.is_empty(), "{hostile:?}");

    // A single term with a stray quote still works.
    assert_eq!(search(&db, "llama\"").await.len(), 1);

    // A query with no usable terms degrades to an unfiltered listing.
    assert_eq!(search(&db, "  ***  ").await.len(), 2);

    // The update trigger keeps the index in sync after a rename.
    db.rename_repo(&whisper.id, Some("acme"), "whisper-large")
        .await
        .expect("rename");
    assert_eq!(search(&db, "whisper-large").await.len(), 1);
    assert_eq!(search(&db, "whisper").await.len(), 1);

    assert!(escape_fts_query("llama").is_some());
}

#[tokio::test]
async fn list_repos_respects_visibility() {
    let (_dir, db) = test_db().await;
    let owner = db
        .create_user("owner", None, None, false)
        .await
        .expect("user");
    let other = db
        .create_user("other", None, None, false)
        .await
        .expect("user");
    let admin = db
        .create_user("root", None, None, true)
        .await
        .expect("user");
    let org = db.create_org("lab").await.expect("org");
    db.add_org_member(org.id, other.id, OrgRole::Read)
        .await
        .expect("member");

    let public = db
        .create_repo(&NewRepo::new(
            RepoType::Model,
            &repo_id("owner/public"),
            false,
        ))
        .await
        .expect("public");
    let private = db
        .create_repo(&NewRepo::new(
            RepoType::Model,
            &repo_id("owner/private"),
            true,
        ))
        .await
        .expect("private");
    let org_repo = db
        .create_repo(&NewRepo::new(
            RepoType::Model,
            &repo_id("lab/internal"),
            true,
        ))
        .await
        .expect("org repo");
    let disabled = db
        .create_repo(&NewRepo::new(
            RepoType::Model,
            &repo_id("owner/disabled"),
            false,
        ))
        .await
        .expect("disabled repo");
    db.update_repo_settings(&disabled.id, None, None, Some(true))
        .await
        .expect("disable");

    let anonymous = visible_ids(&db, RepoViewer::anonymous()).await;
    assert_eq!(anonymous, vec![public.id.clone()]);

    let owner_view = visible_ids(&db, RepoViewer::user(owner.id, false)).await;
    assert!(owner_view.contains(&public.id));
    assert!(owner_view.contains(&private.id));
    assert!(!owner_view.contains(&disabled.id));

    let other_view = visible_ids(&db, RepoViewer::user(other.id, false)).await;
    assert!(other_view.contains(&public.id));
    assert!(!other_view.contains(&private.id));
    assert!(
        other_view.contains(&org_repo.id),
        "org member can see org repos"
    );

    let admin_view = visible_ids(&db, RepoViewer::user(admin.id, true)).await;
    assert_eq!(admin_view.len(), 4);

    // Author filter and type filter.
    let filter = RepoFilter {
        author: Some("LAB".to_owned()),
        ..RepoFilter::default()
    };
    let lab = db
        .list_repos(RepoViewer::user(admin.id, true), &filter)
        .await
        .expect("filter");
    assert_eq!(lab.len(), 1);
    assert_eq!(lab[0].id, org_repo.id);
}

#[tokio::test]
async fn collaborators_and_settings_updates() {
    let (_dir, db) = test_db().await;
    let owner = db
        .create_user("owner", None, None, false)
        .await
        .expect("user");
    let friend = db
        .create_user("friend", None, None, false)
        .await
        .expect("user");
    let repo = db
        .create_repo(&NewRepo::new(
            RepoType::Dataset,
            &repo_id("owner/data"),
            true,
        ))
        .await
        .expect("repo");

    assert!(db
        .collaborator_role(&repo.id, friend.id)
        .await
        .expect("role")
        .is_none());
    db.upsert_collaborator(&repo.id, friend.id, OrgRole::Read)
        .await
        .expect("grant");
    assert_eq!(
        db.collaborator_role(&repo.id, friend.id)
            .await
            .expect("role")
            .as_deref(),
        Some("read")
    );
    db.upsert_collaborator(&repo.id, friend.id, OrgRole::Write)
        .await
        .expect("regrant");
    assert_eq!(
        db.list_collaborators(&repo.id).await.expect("list").len(),
        1
    );

    let updated = db
        .update_repo_settings(&repo.id, Some(false), Some(true), None)
        .await
        .expect("settings");
    assert!(!updated.private);
    assert!(updated.gated);

    let renamed = db
        .rename_repo(&repo.id, Some("owner"), "data-v2")
        .await
        .expect("rename");
    assert_eq!(renamed.full_id(), "owner/data-v2");
    assert_eq!(renamed.id, repo.id, "rename keeps the UUID");

    assert!(db.delete_repo(&repo.id).await.expect("delete"));
    assert!(db.repo_by_id(&repo.id).await.expect("lookup").is_none());
    assert!(db
        .list_collaborators(&repo.id)
        .await
        .expect("list")
        .is_empty());

    // The owner user still exists; only the repo went away.
    assert_eq!(
        db.user_by_id(owner.id)
            .await
            .expect("user")
            .expect("row")
            .id,
        owner.id
    );
}

#[tokio::test]
async fn lfs_refs_and_gc() {
    let (_dir, db) = test_db().await;
    let repo = db
        .create_repo(&NewRepo::new(
            RepoType::Model,
            &repo_id("acme/model"),
            false,
        ))
        .await
        .expect("repo");
    let oid = "c".repeat(64);

    assert!(db.insert_lfs_object(&oid, 42).await.expect("insert"));
    assert!(!db.insert_lfs_object(&oid, 43).await.expect("insert again"));
    assert!(db.lfs_object_exists(&oid, Some(42)).await.expect("exists"));
    assert!(!db
        .lfs_object_exists(&oid, Some(7))
        .await
        .expect("size mismatch"));
    assert!(db.verify_lfs_object(&oid, 42).await.expect("verify"));

    db.mark_lfs_ref(&repo.id, &oid).await.expect("ref");
    db.mark_lfs_ref(&repo.id, &oid)
        .await
        .expect("ref idempotent");
    assert_eq!(
        db.list_repo_lfs_oids(&repo.id).await.expect("oids"),
        vec![oid.clone()]
    );
    assert!(db
        .repo_references_lfs_oid(&repo.id, &oid)
        .await
        .expect("references"));
    assert!(!db
        .repo_references_lfs_oid(&repo.id, &"d".repeat(64))
        .await
        .expect("does not reference"));
    assert_eq!(
        db.list_repo_lfs_objects(&repo.id)
            .await
            .expect("objects")
            .len(),
        1
    );
    assert_eq!(
        db.repo_ids_referencing_oid(&oid).await.expect("repos"),
        vec![repo.id.clone()]
    );
    assert_eq!(
        db.all_referenced_oids().await.expect("all"),
        vec![oid.clone()]
    );

    // Referenced rows survive pruning; unreferenced ones older than the grace
    // period are removed.
    let orphan = "d".repeat(64);
    db.insert_lfs_object(&orphan, 1).await.expect("orphan");
    sqlx::query("UPDATE lfs_objects SET created_at = 0 WHERE oid = ?")
        .bind(&orphan)
        .execute(db.write_pool())
        .await
        .expect("backdate");
    let pruned = db.prune_lfs_objects(0).await.expect("prune");
    assert_eq!(pruned, vec![orphan]);
    assert!(db
        .lfs_object(&oid)
        .await
        .expect("get")
        .expect("row")
        .verified_at
        .is_some());
}

#[tokio::test]
async fn mirrors_crud_and_audit_log() {
    let (_dir, db) = test_db().await;
    let repo = db
        .create_repo(&NewRepo::new(
            RepoType::Model,
            &repo_id("acme/mirror"),
            true,
        ))
        .await
        .expect("repo");

    let mirror = db
        .create_mirror(&meltingface_db::NewMirror {
            include_globs: vec!["*.safetensors".to_owned()],
            ..meltingface_db::NewMirror::new(
                repo.id.clone(),
                "https://huggingface.co",
                "acme/upstream",
                RepoType::Model,
            )
        })
        .await
        .expect("mirror");
    assert_eq!(mirror.kind(), RepoType::Model);
    assert_eq!(mirror.include(), vec!["*.safetensors".to_owned()]);
    assert_eq!(mirror.state, "pending");

    // One mirror per repo.
    let err = db
        .create_mirror(&meltingface_db::NewMirror::new(
            repo.id.clone(),
            "https://huggingface.co",
            "acme/other",
            RepoType::Model,
        ))
        .await
        .expect_err("duplicate mirror");
    assert!(matches!(err, DbError::Conflict(_)), "{err:?}");

    db.set_mirror_state(mirror.id, "syncing")
        .await
        .expect("state");
    db.record_mirror_sync(mirror.id, Some("deadbeef"), None)
        .await
        .expect("sync");
    let synced = db
        .mirror_by_repo(&repo.id)
        .await
        .expect("lookup")
        .expect("row");
    assert_eq!(synced.state, "ready");
    assert_eq!(synced.last_upstream_sha.as_deref(), Some("deadbeef"));
    assert!(synced.last_sync_at.is_some());
    assert_eq!(db.list_mirrors().await.expect("list").len(), 1);

    let audit_id = db
        .record_audit(
            Some("user:acme"),
            "repo.create",
            Some("model:acme/mirror"),
            None,
        )
        .await
        .expect("audit");
    assert!(audit_id > 0);
    assert_eq!(db.recent_audit(10).await.expect("recent").len(), 1);

    // Deleting the repo removes the mirror (FK cascade).
    assert!(db.delete_repo(&repo.id).await.expect("delete"));
    assert!(db.mirror_by_id(mirror.id).await.expect("lookup").is_none());
    assert!(db.mirror_by_repo(&repo.id).await.expect("lookup").is_none());
}

#[tokio::test]
async fn namespace_rename_moves_repos() {
    let (_dir, db) = test_db().await;
    db.create_user("oldname", None, None, false)
        .await
        .expect("user");
    let repo = db
        .create_repo(&NewRepo::new(
            RepoType::Model,
            &repo_id("oldname/model"),
            false,
        ))
        .await
        .expect("repo");

    db.rename_namespace("oldname", "newname")
        .await
        .expect("rename");
    let moved = db.repo_by_id(&repo.id).await.expect("get").expect("row");
    assert_eq!(moved.full_id(), "newname/model");
    assert_eq!(
        db.count_repos_in_namespace("newname").await.expect("count"),
        1
    );
}

#[tokio::test]
async fn fts_stays_in_sync_through_card_updates_and_deletes() {
    let (_dir, db) = test_db().await;
    let repo = db
        .create_repo(&NewRepo::new(
            RepoType::Model,
            &repo_id("acme/sync-me"),
            false,
        ))
        .await
        .expect("repo");
    let card = |tag: &str| CardMeta {
        card_data: Some(format!(r#"{{"license":"{tag}"}}"#)),
        tags: vec![tag.to_owned()],
        pipeline_tag: None,
        library_name: None,
    };

    db.update_repo_card(&repo.id, &card("oldtag"))
        .await
        .expect("card");
    assert_eq!(search(&db, "oldtag").await.len(), 1);

    // The old text must disappear, not linger next to the new text.
    db.update_repo_card(&repo.id, &card("newtag"))
        .await
        .expect("card");
    assert!(search(&db, "oldtag").await.is_empty());
    assert_eq!(search(&db, "newtag").await.len(), 1);

    // Counter updates do not touch the index and do not duplicate rows.
    db.incr_repo_downloads(&repo.id).await.expect("downloads");
    db.update_repo_settings(&repo.id, Some(false), Some(false), None)
        .await
        .expect("settings");
    assert_eq!(search(&db, "newtag").await.len(), 1);
    let rows: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM repos_fts")
        .fetch_one(db.read_pool())
        .await
        .expect("count");
    assert_eq!(rows.0, 1);

    db.delete_repo(&repo.id).await.expect("delete");
    assert!(search(&db, "newtag").await.is_empty());
    assert!(search(&db, "sync").await.is_empty());
}

#[tokio::test]
async fn admin_viewer_sees_private_and_disabled_repos() {
    let (_dir, db) = test_db().await;
    db.create_user("alice", None, None, false)
        .await
        .expect("user");
    let secret = db
        .create_repo(&NewRepo::new(
            RepoType::Model,
            &repo_id("alice/secret"),
            true,
        ))
        .await
        .expect("repo");
    let off = db
        .create_repo(&NewRepo::new(RepoType::Model, &repo_id("alice/off"), false))
        .await
        .expect("repo");
    db.update_repo_settings(&off.id, None, None, Some(true))
        .await
        .expect("disable");

    let admin = visible_ids(&db, RepoViewer::user(999, true)).await;
    assert!(
        admin.contains(&secret.id) && admin.contains(&off.id),
        "{admin:?}"
    );
    let stranger = visible_ids(&db, RepoViewer::user(999, false)).await;
    assert!(stranger.is_empty(), "{stranger:?}");
}

#[tokio::test]
async fn exhausted_jobs_with_expired_leases_fail_instead_of_looping() {
    let (_dir, db) = test_db().await;
    let job = db
        .enqueue_job("mirror_sync", "{}", None, None)
        .await
        .expect("job");
    let claimed = db
        .claim_next_job(None, 60)
        .await
        .expect("claim")
        .expect("job");
    assert_eq!(claimed.id, job.id);

    // A stale worker cannot complete or fail a job it no longer owns.
    sqlx::query("UPDATE jobs SET attempts = max_attempts, lease_until = 1 WHERE id = ?")
        .bind(job.id)
        .execute(db.write_pool())
        .await
        .expect("crash");
    assert!(db.claim_next_job(None, 60).await.expect("claim").is_none());
    assert_eq!(db.requeue_expired_jobs().await.expect("requeue"), 1);
    let after = db.job_by_id(job.id).await.expect("get").expect("row");
    assert_eq!(after.state, "failed");
    assert!(after.finished_at.is_some());
    assert!(db.complete_job(job.id).await.expect("complete").is_none());
    assert!(db.fail_job(job.id, "late").await.expect("fail").is_none());

    // Under budget the requeue returns the job to the queue.
    let job = db
        .enqueue_job("mirror_sync", "{}", None, None)
        .await
        .expect("job");
    db.claim_next_job(None, 60).await.expect("claim");
    sqlx::query("UPDATE jobs SET lease_until = 1 WHERE id = ?")
        .bind(job.id)
        .execute(db.write_pool())
        .await
        .expect("expire");
    assert_eq!(db.requeue_expired_jobs().await.expect("requeue"), 1);
    let after = db.job_by_id(job.id).await.expect("get").expect("row");
    assert_eq!(after.state, "queued");
    assert!(after.lease_until.is_none());
}

#[tokio::test]
async fn fail_backoff_grows_exponentially() {
    let (_dir, db) = test_db().await;
    let job = db
        .enqueue_job("mirror_sync", "{}", None, None)
        .await
        .expect("job");
    let mut last_delay = 0;
    for attempt in 1..=3 {
        sqlx::query("UPDATE jobs SET run_after = 0 WHERE id = ?")
            .bind(job.id)
            .execute(db.write_pool())
            .await
            .expect("reset");
        let claimed = db
            .claim_next_job(None, 60)
            .await
            .expect("claim")
            .expect("job");
        assert_eq!(claimed.attempts, attempt);
        let before = meltingface_db::now();
        let failed = db
            .fail_job(job.id, "boom")
            .await
            .expect("fail")
            .expect("row");
        let delay = failed.run_after - before;
        assert!(
            delay > last_delay,
            "attempt {attempt}: {delay} <= {last_delay}"
        );
        last_delay = delay;
    }
}

#[tokio::test]
async fn namespace_rename_updates_the_owning_account() {
    let (_dir, db) = test_db().await;
    db.create_user("oldname", None, None, false)
        .await
        .expect("user");
    db.create_org("oldorg").await.expect("org");
    db.create_user("taken", None, None, false)
        .await
        .expect("user");

    db.rename_namespace("oldname", "newname")
        .await
        .expect("rename");
    assert!(db.user_by_name("newname").await.expect("get").is_some());
    assert!(db.user_by_name("oldname").await.expect("get").is_none());

    db.rename_namespace("oldorg", "neworg")
        .await
        .expect("rename");
    assert!(db.org_by_name("neworg").await.expect("get").is_some());

    let err = db
        .rename_namespace("newname", "TAKEN")
        .await
        .expect_err("collision");
    assert!(matches!(err, DbError::Conflict(_)), "{err:?}");
}

#[tokio::test]
async fn tag_filter_and_direction_paginate_in_sql() {
    let (_dir, db) = test_db().await;
    // Ten repos; every third one is tagged "gguf", all of them "text".
    let mut ids = Vec::new();
    for index in 0..10 {
        let repo = db
            .create_repo(&NewRepo::new(
                RepoType::Model,
                &repo_id(&format!("acme/m{index}")),
                false,
            ))
            .await
            .expect("repo");
        let mut tags = vec!["Text".to_owned()];
        if index % 3 == 0 {
            tags.push("gguf".to_owned());
        }
        db.update_repo_card(
            &repo.id,
            &CardMeta {
                tags,
                ..CardMeta::default()
            },
        )
        .await
        .expect("card");
        set_created(&db, &repo.id, index).await;
        ids.push(repo.id);
    }

    // Tag filter: case-insensitive, all tags required, paginates over matches.
    let page = |offset: i64, tags: &[&str], ascending: bool| {
        let filter = RepoFilter {
            tags: tags.iter().map(|tag| (*tag).to_owned()).collect(),
            sort: RepoSort::CreatedAt,
            ascending,
            limit: 2,
            offset,
            ..RepoFilter::default()
        };
        let db = db.clone();
        async move {
            db.list_repos(RepoViewer::anonymous(), &filter)
                .await
                .expect("list")
                .into_iter()
                .map(|repo| repo.name)
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(page(0, &["GGUF"], false).await, ["m9", "m6"]);
    assert_eq!(page(2, &["gguf"], false).await, ["m3", "m0"]);
    assert!(page(4, &["gguf"], false).await.is_empty());
    assert_eq!(page(0, &["gguf", "text"], true).await, ["m0", "m3"]);
    assert!(page(0, &["gguf", "nope"], false).await.is_empty());

    // Direction applies before paging, not after.
    assert_eq!(page(0, &[], true).await, ["m0", "m1"]);
    assert_eq!(page(8, &[], true).await, ["m8", "m9"]);
    assert_eq!(page(0, &[], false).await, ["m9", "m8"]);
}

async fn set_created(db: &Db, id: &str, created_at: i64) {
    sqlx::query("UPDATE repos SET created_at = ? WHERE id = ?")
        .bind(created_at)
        .bind(id)
        .execute(db.write_pool())
        .await
        .expect("set created_at");
}
#[tokio::test]
async fn upload_grants_are_repo_scoped() {
    let (_dir, db) = test_db().await;
    let private = db
        .create_repo(&NewRepo::new(
            RepoType::Model,
            &repo_id("acme/private"),
            true,
        ))
        .await
        .expect("private repo");
    let other = db
        .create_repo(&NewRepo::new(
            RepoType::Model,
            &repo_id("acme/other"),
            false,
        ))
        .await
        .expect("other repo");

    let oid = "a".repeat(64);
    db.insert_lfs_object(&oid, 42).await.expect("object");
    let at = meltingface_db::now();

    assert!(!db
        .upload_granted(&private.id, &oid, at)
        .await
        .expect("no grant yet"));
    db.record_upload_grant(&private.id, &oid, 42, at + 60)
        .await
        .expect("grant");

    // The grant belongs to the repository that uploaded the bytes: knowing the
    // oid must not let another repository claim it.
    assert!(db
        .upload_granted(&private.id, &oid, at)
        .await
        .expect("own grant"));
    assert!(!db
        .upload_granted(&other.id, &oid, at)
        .await
        .expect("other repo"));

    // Expiry is enforced, and re-recording refreshes it.
    assert!(!db
        .upload_granted(&private.id, &oid, at + 61)
        .await
        .expect("expired"));
    db.record_upload_grant(&private.id, &oid, 42, at + 120)
        .await
        .expect("refresh");
    assert!(db
        .upload_granted(&private.id, &oid, at + 61)
        .await
        .expect("refreshed"));

    // Pruning drops only expired rows.
    assert_eq!(db.prune_upload_grants(at + 100).await.expect("prune"), 0);
    assert_eq!(db.prune_upload_grants(at + 121).await.expect("prune"), 1);
    assert!(!db
        .upload_granted(&private.id, &oid, at)
        .await
        .expect("pruned"));

    // Deleting the repo cascades the grant away.
    db.record_upload_grant(&private.id, &oid, 42, at + 600)
        .await
        .expect("grant again");
    assert!(db.delete_repo(&private.id).await.expect("delete"));
    assert!(!db
        .upload_granted(&private.id, &oid, at)
        .await
        .expect("cascaded"));
}
