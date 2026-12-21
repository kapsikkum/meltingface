//! Permission matrix, credential handling, and password roundtrip tests.

use meltingface_auth::{
    authenticate, authenticate_with_credential, authorize, can_create_in, hash_password,
    hash_token, is_reserved, verify_password, Action, Actor, AuthConfig, AuthDenied, Credentials,
    Scope,
};
use meltingface_core::{RepoId, RepoType};
use meltingface_db::{Db, NewRepo, OrgRole, Repo};

fn bearer(token: &str) -> String {
    format!("Bearer {token}")
}

#[tokio::test]
async fn write_credential_is_bound_to_the_verified_password_version() {
    let (_dir, db) = test_db().await;
    let original = hash_password("original").unwrap();
    let user = db
        .create_user("alice", None, Some(&original), true)
        .await
        .unwrap();
    let header = format!("Basic {}", base64_encode("alice:original"));
    let (actor, proof) =
        authenticate_with_credential(&db, Some(&header), &AuthConfig::with_password_git_auth())
            .await
            .unwrap()
            .unwrap();
    assert!(actor.is_admin());
    db.set_user_admin(user.id, false).await.unwrap();
    assert!(!proof.revalidate(&db).await.unwrap().is_admin());
    db.set_user_password_hash(user.id, Some(&hash_password("replacement").unwrap()))
        .await
        .unwrap();
    assert_eq!(proof.revalidate(&db).await, Err(AuthDenied::Unauthorized));
}

fn id(value: &str) -> RepoId {
    RepoId::parse(value).expect("valid repo id")
}

async fn test_db() -> (tempfile::TempDir, Db) {
    let dir = tempfile::tempdir().expect("tempdir");
    let url = meltingface_db::sqlite_url(dir.path().join("auth.db"));
    let db = Db::connect(&url).await.expect("connect");
    (dir, db)
}

/// Fixture covering every repo shape and actor shape in the matrix.
struct World {
    _dir: tempfile::TempDir,
    db: Db,
    actors: Vec<(&'static str, Actor)>,
    repos: Vec<(&'static str, Repo)>,
}

async fn world() -> World {
    let (dir, db) = test_db().await;

    let alice = db
        .create_user("alice", None, None, false)
        .await
        .expect("alice");
    let bob = db.create_user("bob", None, None, false).await.expect("bob");
    let carol = db
        .create_user("carol", None, None, false)
        .await
        .expect("carol");
    let root = db
        .create_user("root", None, None, true)
        .await
        .expect("root");
    let org = db.create_org("lab").await.expect("org");
    let org_reader = db
        .create_user("orgreader", None, None, false)
        .await
        .expect("orgreader");
    let org_writer = db
        .create_user("orgwriter", None, None, false)
        .await
        .expect("orgwriter");
    db.add_org_member(org.id, org_reader.id, OrgRole::Read)
        .await
        .expect("add reader");
    db.add_org_member(org.id, org_writer.id, OrgRole::Write)
        .await
        .expect("add writer");

    let public = db
        .create_repo(&NewRepo::new(RepoType::Model, &id("alice/public"), false))
        .await
        .expect("public");
    let gated = db
        .create_repo(&NewRepo::new(RepoType::Model, &id("alice/gated"), false))
        .await
        .expect("gated");
    let gated = db
        .update_repo_settings(&gated.id, None, Some(true), None)
        .await
        .expect("gate");
    let secret = db
        .create_repo(&NewRepo::new(RepoType::Model, &id("alice/secret"), true))
        .await
        .expect("secret");
    let disabled = db
        .create_repo(&NewRepo::new(RepoType::Model, &id("alice/disabled"), false))
        .await
        .expect("disabled");
    let disabled = db
        .update_repo_settings(&disabled.id, None, None, Some(true))
        .await
        .expect("disable");
    let internal = db
        .create_repo(&NewRepo::new(RepoType::Model, &id("lab/internal"), true))
        .await
        .expect("internal");
    let offlimits = db
        .create_repo(&NewRepo::new(RepoType::Model, &id("alice/offlimits"), true))
        .await
        .expect("offlimits");
    let offlimits = db
        .update_repo_settings(&offlimits.id, None, None, Some(true))
        .await
        .expect("disable offlimits");

    // A read grant on a private repo, and one on a gated repo would look the same.
    db.upsert_collaborator(&secret.id, carol.id, OrgRole::Read)
        .await
        .expect("grant");

    let actors = vec![
        ("anonymous", Actor::anonymous()),
        ("alice", Actor::user(alice.id, "alice", false, Scope::Full)),
        (
            "alice_read_token",
            Actor::user(alice.id, "alice", false, Scope::Read),
        ),
        ("bob", Actor::user(bob.id, "bob", false, Scope::Full)),
        ("carol", Actor::user(carol.id, "carol", false, Scope::Full)),
        (
            "org_reader",
            Actor::user(org_reader.id, "orgreader", false, Scope::Full),
        ),
        (
            "org_writer",
            Actor::user(org_writer.id, "orgwriter", false, Scope::Full),
        ),
        ("admin", Actor::user(root.id, "root", true, Scope::Full)),
    ];

    let repos = vec![
        ("public", public),
        ("gated", gated),
        ("secret", secret),
        ("disabled", disabled),
        ("org_internal", internal),
        ("private_disabled", offlimits),
    ];

    World {
        _dir: dir,
        db,
        actors,
        repos,
    }
}

impl World {
    /// Actor by fixture name.
    fn actor(&self, name: &str) -> &Actor {
        &self
            .actors
            .iter()
            .find(|entry| entry.0 == name)
            .unwrap_or_else(|| panic!("unknown actor {name}"))
            .1
    }

    /// Repo by fixture name.
    fn repo(&self, name: &str) -> &Repo {
        &self
            .repos
            .iter()
            .find(|entry| entry.0 == name)
            .unwrap_or_else(|| panic!("unknown repo {name}"))
            .1
    }
}

/// Outcome shape of an authorization check, for table comparisons.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Expect {
    Ok,
    NotFoundAnon,
    NotFound,
    Forbidden,
    Gated,
    Disabled,
    Unauthorized,
}

fn classify(result: Result<(), AuthDenied>) -> Expect {
    match result {
        Ok(()) => Expect::Ok,
        Err(AuthDenied::NotFound { anonymous: true }) => Expect::NotFoundAnon,
        Err(AuthDenied::NotFound { anonymous: false }) => Expect::NotFound,
        Err(AuthDenied::Unauthorized) => Expect::Unauthorized,
        Err(AuthDenied::Forbidden) => Expect::Forbidden,
        Err(AuthDenied::Gated) => Expect::Gated,
        Err(AuthDenied::Disabled) => Expect::Disabled,
        Err(AuthDenied::Internal) => panic!("authorization backend must not fail"),
    }
}

#[tokio::test]
async fn permission_matrix() {
    let world = world().await;
    let db = &world.db;

    use Action::{Admin, Read, Write};
    use Expect::*;

    // (actor, repo, action, expected)
    let cases: &[(&str, &str, Action, Expect)] = &[
        // --- public, ungated -------------------------------------------------
        ("anonymous", "public", Read, Ok),
        ("alice", "public", Read, Ok),
        ("alice_read_token", "public", Read, Ok),
        ("bob", "public", Read, Ok),
        ("carol", "public", Read, Ok),
        ("org_reader", "public", Read, Ok),
        ("admin", "public", Read, Ok),
        ("anonymous", "public", Write, Unauthorized),
        ("alice", "public", Write, Ok),
        ("alice_read_token", "public", Write, Forbidden),
        ("bob", "public", Write, Forbidden),
        ("carol", "public", Write, Forbidden),
        ("org_writer", "public", Write, Forbidden),
        ("admin", "public", Write, Ok),
        ("anonymous", "public", Admin, Unauthorized),
        ("alice", "public", Admin, Ok),
        ("alice_read_token", "public", Admin, Forbidden),
        ("bob", "public", Admin, Forbidden),
        ("admin", "public", Admin, Ok),
        // --- public, gated: needs an explicit grant --------------------------
        ("anonymous", "gated", Read, Expect::Gated),
        ("alice", "gated", Read, Ok),
        ("alice_read_token", "gated", Read, Ok),
        ("bob", "gated", Read, Expect::Gated),
        ("carol", "gated", Read, Expect::Gated),
        ("admin", "gated", Read, Ok),
        ("anonymous", "gated", Write, Expect::Gated),
        ("bob", "gated", Write, Expect::Gated),
        ("alice", "gated", Write, Ok),
        ("alice_read_token", "gated", Write, Forbidden),
        ("admin", "gated", Write, Ok),
        // --- private: invisible unless related -------------------------------
        ("anonymous", "secret", Read, NotFoundAnon),
        ("alice", "secret", Read, Ok),
        ("alice_read_token", "secret", Read, Ok),
        ("bob", "secret", Read, Expect::NotFound),
        ("carol", "secret", Read, Ok),
        ("org_reader", "secret", Read, Expect::NotFound),
        ("admin", "secret", Read, Ok),
        ("anonymous", "secret", Write, NotFoundAnon),
        ("alice", "secret", Write, Ok),
        ("alice_read_token", "secret", Write, Forbidden),
        ("bob", "secret", Write, Expect::NotFound),
        ("carol", "secret", Write, Forbidden),
        ("admin", "secret", Write, Ok),
        ("alice", "secret", Admin, Ok),
        ("carol", "secret", Admin, Forbidden),
        ("admin", "secret", Admin, Ok),
        // --- disabled: 403 for everyone but admins ---------------------------
        ("anonymous", "disabled", Read, Disabled),
        ("alice", "disabled", Read, Disabled),
        ("alice_read_token", "disabled", Read, Disabled),
        ("bob", "disabled", Read, Disabled),
        ("admin", "disabled", Read, Ok),
        ("alice", "disabled", Write, Disabled),
        ("admin", "disabled", Write, Ok),
        // --- private org repo: membership role decides -----------------------
        ("anonymous", "org_internal", Read, NotFoundAnon),
        ("alice", "org_internal", Read, Expect::NotFound),
        ("bob", "org_internal", Read, Expect::NotFound),
        ("carol", "org_internal", Read, Expect::NotFound),
        ("org_reader", "org_internal", Read, Ok),
        ("org_writer", "org_internal", Read, Ok),
        ("admin", "org_internal", Read, Ok),
        ("org_reader", "org_internal", Write, Forbidden),
        ("org_writer", "org_internal", Write, Ok),
        ("org_writer", "org_internal", Admin, Forbidden),
        ("admin", "org_internal", Admin, Ok),
        // --- private+disabled: strangers still see 'not found', owner gets Disabled
        ("anonymous", "private_disabled", Read, NotFoundAnon),
        ("bob", "private_disabled", Read, Expect::NotFound),
        ("alice", "private_disabled", Read, Disabled),
        ("admin", "private_disabled", Read, Ok),
    ];

    for (actor_name, repo_name, action, expected) in cases {
        let actor = world.actor(actor_name);
        let repo = world.repo(repo_name);

        let actual = classify(authorize(db, actor, repo, *action).await);
        assert_eq!(
            actual, *expected,
            "{actor_name} doing {action:?} on {repo_name}: expected {expected:?}, got {actual:?}"
        );
    }
}

#[tokio::test]
async fn not_found_never_leaks_private_repos() {
    let world = world().await;
    let secret = world.repo("secret");
    let bob = world.actor("bob");

    let denied = authorize(&world.db, &Actor::anonymous(), secret, Action::Read)
        .await
        .expect_err("anonymous cannot read");
    assert_eq!(denied, AuthDenied::NotFound { anonymous: true });
    assert_eq!(
        denied.into_hf_error().status(),
        http::StatusCode::UNAUTHORIZED
    );

    let denied = authorize(&world.db, bob, secret, Action::Read)
        .await
        .expect_err("bob cannot read");
    assert_eq!(denied, AuthDenied::NotFound { anonymous: false });
    let hf = denied.into_hf_error();
    assert_eq!(hf.status(), http::StatusCode::NOT_FOUND);
    assert_eq!(hf.code(), Some("RepoNotFound"));
}

#[tokio::test]
async fn can_create_in_mirrors_the_write_rule() {
    let world = world().await;
    let db = &world.db;
    let actor = |name: &str| world.actor(name).clone();

    let alice_ns = db
        .resolve_namespace("alice")
        .await
        .expect("resolve")
        .expect("namespace");
    let lab_ns = db
        .resolve_namespace("lab")
        .await
        .expect("resolve")
        .expect("namespace");

    assert_eq!(
        classify(can_create_in(db, &actor("alice"), &alice_ns).await),
        Expect::Ok
    );
    assert_eq!(
        classify(can_create_in(db, &actor("alice_read_token"), &alice_ns).await),
        Expect::Forbidden
    );
    assert_eq!(
        classify(can_create_in(db, &actor("bob"), &alice_ns).await),
        Expect::Forbidden
    );
    assert_eq!(
        classify(can_create_in(db, &actor("anonymous"), &alice_ns).await),
        Expect::Unauthorized
    );
    assert_eq!(
        classify(can_create_in(db, &actor("admin"), &alice_ns).await),
        Expect::Ok
    );

    assert_eq!(
        classify(can_create_in(db, &actor("org_reader"), &lab_ns).await),
        Expect::Forbidden
    );
    assert_eq!(
        classify(can_create_in(db, &actor("org_writer"), &lab_ns).await),
        Expect::Ok
    );
    assert_eq!(
        classify(can_create_in(db, &actor("alice"), &lab_ns).await),
        Expect::Forbidden
    );
    assert_eq!(
        classify(can_create_in(db, &actor("admin"), &lab_ns).await),
        Expect::Ok
    );
}

#[tokio::test]
async fn passwords_roundtrip() {
    let hash = hash_password("hunter2").expect("hash");
    assert!(hash.starts_with("$argon2id$"));
    assert!(verify_password("hunter2", &hash));
    assert!(!verify_password("hunter3", &hash));
}

#[tokio::test]
async fn authenticate_accepts_bearer_and_basic_tokens() {
    let (_dir, db) = test_db().await;
    let config = AuthConfig::default();
    let password_hash = hash_password("pw").expect("hash");
    let user = db
        .create_user("alice", None, Some(password_hash.as_str()), false)
        .await
        .expect("user");

    let read_token = meltingface_auth::generate_token();
    db.insert_token(user.id, "read", &hash_token(&read_token), "read", None)
        .await
        .expect("token");
    let write_token = meltingface_auth::generate_token();
    db.insert_token(user.id, "write", &hash_token(&write_token), "write", None)
        .await
        .expect("token");

    // No header: anonymous.
    assert_eq!(authenticate(&db, None, &config).await.expect("anon"), None);

    // Bearer with a read token.
    let actor = authenticate(&db, Some(bearer(&read_token).as_str()), &config)
        .await
        .expect("bearer")
        .expect("actor");
    assert_eq!(actor.id(), Some(user.id));
    assert_eq!(actor.scope(), Scope::Read);
    assert!(!actor.is_admin());
    assert_eq!(actor.label(), "user:alice");

    // Bearer with a write token.
    let actor = authenticate(&db, Some(bearer(&write_token).as_str()), &config)
        .await
        .expect("bearer")
        .expect("actor");
    assert_eq!(actor.scope(), Scope::Write);

    // Basic with the token in the password field (git's convention), with any
    // username.
    let basic = format!(
        "Basic {}",
        base64_encode(&format!("x-access-token:{read_token}"))
    );
    let actor = authenticate(&db, Some(basic.as_str()), &config)
        .await
        .expect("basic token")
        .expect("actor");
    assert_eq!(actor.id(), Some(user.id));

    // Basic with the real password is refused unless the flag is on.
    let basic = format!("Basic {}", base64_encode("alice:pw"));
    assert_eq!(
        authenticate(&db, Some(basic.as_str()), &config).await,
        Err(AuthDenied::Unauthorized)
    );
    let allowed = AuthConfig::with_password_git_auth();
    let actor = authenticate(&db, Some(basic.as_str()), &allowed)
        .await
        .expect("basic password")
        .expect("actor");
    assert_eq!(actor.scope(), Scope::Full);
    assert_eq!(actor.id(), Some(user.id));

    // Wrong password is still refused with the flag on.
    let basic = format!("Basic {}", base64_encode("alice:wrong"));
    assert_eq!(
        authenticate(&db, Some(basic.as_str()), &allowed).await,
        Err(AuthDenied::Unauthorized)
    );

    // Unknown token, malformed header, and disabled accounts.
    assert_eq!(
        authenticate(&db, Some("Bearer melt_nope"), &config).await,
        Err(AuthDenied::Unauthorized)
    );
    assert_eq!(
        authenticate(&db, Some("Digest abc"), &config).await,
        Err(AuthDenied::Unauthorized)
    );
    db.set_user_disabled(user.id, true).await.expect("disable");
    assert_eq!(
        authenticate(&db, Some(bearer(&read_token).as_str()), &config).await,
        Err(AuthDenied::Unauthorized)
    );
}

#[tokio::test]
async fn expired_tokens_are_rejected_over_http() {
    let (_dir, db) = test_db().await;
    let config = AuthConfig::default();
    let user = db
        .create_user("bob", None, None, false)
        .await
        .expect("user");
    let token = meltingface_auth::generate_token();
    db.insert_token(
        user.id,
        "expired",
        &hash_token(&token),
        "read",
        Some(meltingface_db::now() - 60),
    )
    .await
    .expect("token");

    assert_eq!(
        authenticate(&db, Some(bearer(&token).as_str()), &config).await,
        Err(AuthDenied::Unauthorized)
    );
}

#[tokio::test]
async fn token_parsing_shapes() {
    assert_eq!(
        meltingface_auth::parse_authorization(&bearer("melt_abc")).expect("bearer"),
        Credentials::Bearer("melt_abc".to_owned())
    );
    assert!(meltingface_auth::parse_authorization("Bearer").is_err());

    let header = format!("Basic {}", base64_encode("alice:melt_abc"));
    assert_eq!(
        meltingface_auth::parse_authorization(&header).expect("basic"),
        Credentials::Basic {
            username: "alice".to_owned(),
            password: "melt_abc".to_owned(),
        }
    );
}

#[tokio::test]
async fn reserved_names_are_route_safe() {
    for name in ["api", "API", "settings", "lfs", "docs", "-", ".git", ""] {
        assert!(is_reserved(name), "{name} must be reserved");
    }
    for name in ["alice", "acme-corp", "gpt2"] {
        assert!(!is_reserved(name), "{name} must be usable");
    }
}

/// Standard base64, used to build Basic headers.
fn base64_encode(value: &str) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD.encode(value.as_bytes())
}

#[tokio::test]
async fn token_scope_caps_site_admins_too() {
    let world = world().await;
    let db = &world.db;
    let public = world.repo("public");
    let root = world.actor("admin").id().expect("id");
    let read = Actor::user(root, "root", true, Scope::Read);
    let write = Actor::user(root, "root", true, Scope::Write);

    assert_eq!(
        classify(authorize(db, &read, public, Action::Write).await),
        Expect::Forbidden
    );
    assert_eq!(
        classify(authorize(db, &read, world.repo("secret"), Action::Read).await),
        Expect::Ok
    );
    assert_eq!(
        classify(authorize(db, &write, public, Action::Write).await),
        Expect::Ok
    );
    assert_eq!(
        classify(authorize(db, &write, public, Action::Admin).await),
        Expect::Forbidden
    );

    let alice_ns = db
        .resolve_namespace("alice")
        .await
        .expect("resolve")
        .expect("namespace");
    assert_eq!(
        classify(can_create_in(db, &read, &alice_ns).await),
        Expect::Forbidden
    );
}

#[tokio::test]
async fn collaborator_and_org_roles_grant_matching_actions() {
    let world = world().await;
    let db = &world.db;
    let secret = world.repo("secret");
    let gated = world.repo("gated");

    let dave = db
        .create_user("dave", None, None, false)
        .await
        .expect("dave");
    let erin = db
        .create_user("erin", None, None, false)
        .await
        .expect("erin");
    let dave_actor = Actor::user(dave.id, "dave", false, Scope::Full);
    let erin_actor = Actor::user(erin.id, "erin", false, Scope::Full);

    db.upsert_collaborator(&secret.id, dave.id, OrgRole::Write)
        .await
        .expect("write grant");
    db.upsert_collaborator(&secret.id, erin.id, OrgRole::Admin)
        .await
        .expect("admin grant");
    db.upsert_collaborator(&gated.id, dave.id, OrgRole::Read)
        .await
        .expect("gated grant");

    let check = |actor: &Actor, repo: &Repo, action| {
        let actor = actor.clone();
        let repo = repo.clone();
        let db = db.clone();
        async move { classify(authorize(&db, &actor, &repo, action).await) }
    };
    assert_eq!(check(&dave_actor, secret, Action::Write).await, Expect::Ok);
    assert_eq!(
        check(&dave_actor, secret, Action::Admin).await,
        Expect::Forbidden
    );
    assert_eq!(check(&erin_actor, secret, Action::Admin).await, Expect::Ok);

    // A read grant opens a gated repo but never lets the grantee write.
    assert_eq!(check(&dave_actor, gated, Action::Read).await, Expect::Ok);
    assert_eq!(
        check(&dave_actor, gated, Action::Write).await,
        Expect::Forbidden
    );
    assert_eq!(check(&erin_actor, gated, Action::Read).await, Expect::Gated);

    // Org admin role administers org repos; revoking membership removes access.
    let org = db.org_by_name("lab").await.expect("org").expect("lab");
    db.add_org_member(org.id, dave.id, OrgRole::Admin)
        .await
        .expect("member");
    let internal = world.repo("org_internal");
    assert_eq!(
        check(&dave_actor, internal, Action::Admin).await,
        Expect::Ok
    );
    db.remove_org_member(org.id, dave.id).await.expect("remove");
    assert_eq!(
        check(&dave_actor, internal, Action::Read).await,
        Expect::NotFound
    );
}

#[tokio::test]
async fn legacy_namespaceless_repos_are_admin_write_only() {
    let world = world().await;
    let db = &world.db;
    let legacy = db
        .create_repo(&NewRepo::new(RepoType::Model, &id("gpt2"), false))
        .await
        .expect("legacy");
    let ok = |r| classify(r);
    assert_eq!(
        ok(authorize(db, world.actor("alice"), &legacy, Action::Read).await),
        Expect::Ok
    );
    assert_eq!(
        ok(authorize(db, world.actor("alice"), &legacy, Action::Write).await),
        Expect::Forbidden
    );
    assert_eq!(
        ok(authorize(db, world.actor("admin"), &legacy, Action::Write).await),
        Expect::Ok
    );
}

#[tokio::test]
async fn token_in_basic_username_and_unpadded_basic_are_accepted() {
    let (_dir, db) = test_db().await;
    let config = AuthConfig::default();
    let user = db
        .create_user("alice", None, None, false)
        .await
        .expect("user");
    let token = meltingface_auth::generate_token();
    db.insert_token(user.id, "t", &hash_token(&token), "write", None)
        .await
        .expect("token");

    let header = format!("Basic {}", base64_encode(&format!("{token}:")));
    let actor = authenticate(&db, Some(header.as_str()), &config)
        .await
        .expect("auth")
        .expect("actor");
    assert_eq!(actor.scope(), Scope::Write);

    let header = format!(
        "Basic {}",
        base64_encode(&format!("alice:{token}")).trim_end_matches('=')
    );
    assert!(authenticate(&db, Some(header.as_str()), &config)
        .await
        .expect("auth")
        .is_some());

    // Empty/whitespace header means anonymous; a lone scheme is rejected.
    assert_eq!(authenticate(&db, Some("  "), &config).await, Ok(None));
    assert_eq!(
        authenticate(&db, Some("Bearer"), &config).await,
        Err(AuthDenied::Unauthorized)
    );

    // Anonymous private miss carries the RepoNotFound code on a 401.
    let hf = AuthDenied::NotFound { anonymous: true }.into_hf_error();
    assert_eq!(hf.status(), http::StatusCode::UNAUTHORIZED);
    assert_eq!(hf.code(), Some("RepoNotFound"));
}
