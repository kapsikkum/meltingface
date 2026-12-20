use std::sync::Arc;

use axum::body::{to_bytes, Body};
use axum::extract::Request;
use axum::http::{header, Method, StatusCode};
use axum::response::Response;
use meltingface_api::AppState;
use meltingface_auth::{Actor, AuthConfig, Scope};
use meltingface_core::{Config, RepoId, RepoType};
use meltingface_db::{NewMirror, Repo};
use meltingface_service::{users, Hub, XetService};
use tower::ServiceExt;

const PASSWORD: &str = "test-password";

struct Fixture {
    _temp: tempfile::TempDir,
    hub: Arc<Hub>,
    router: axum::Router,
}

impl Fixture {
    async fn start() -> Self {
        Self::with_xet(false, false).await
    }

    async fn with_xet(xet_enabled: bool, reads_enabled: bool) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let cfg = Config {
            data_dir: temp.path().join("hub"),
            xet_reads_enabled: reads_enabled,
            ..Config::default()
        };
        let mut hub = Hub::open(&cfg).await.unwrap();
        let secret = hub.secret;
        if xet_enabled {
            if hub.xet.is_none() {
                hub.xet = Some(XetService::open(&cfg, &secret).await.unwrap());
            }
        } else {
            hub.xet = None;
        }
        let hub = Arc::new(hub);
        for name in ["alice", "bob"] {
            users::create_user(&hub, name, None, PASSWORD, false)
                .await
                .unwrap();
        }
        let app = AppState::new(
            hub.clone(),
            "http://meltingface.test",
            AuthConfig::default(),
        );
        let router = meltingface_web::router(Arc::new(app)).await.unwrap();
        Self {
            _temp: temp,
            hub,
            router,
        }
    }

    async fn request(&self, method: Method, uri: &str, cookie: &str, body: &str) -> Response {
        self.router
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                    .header(header::COOKIE, cookie)
                    .body(Body::from(body.to_owned()))
                    .unwrap(),
            )
            .await
            .unwrap()
    }

    async fn get(&self, uri: &str, cookie: &str) -> Response {
        self.request(Method::GET, uri, cookie, "").await
    }

    async fn login(&self, name: &str) -> (String, String) {
        let form = self.get("/login", "").await;
        let old_cookie = cookie(&form);
        let csrf = hidden(&text(form).await, "csrf");
        let login = self
            .request(
                Method::POST,
                "/login",
                &old_cookie,
                &format!("csrf={csrf}&username={name}&password={PASSWORD}"),
            )
            .await;
        assert_eq!(login.status(), StatusCode::SEE_OTHER);
        let session = cookie(&login);
        let page = text(self.get("/new", &session).await).await;
        let csrf = hidden(&page, "csrf");
        (session, csrf)
    }

    async fn create_repo(&self, id: &str, kind: RepoType, private: bool) -> Repo {
        self.hub
            .create_repo(None, kind, &RepoId::parse(id).unwrap(), private, "main")
            .await
            .unwrap()
    }

    async fn mark_mirror(&self, repo_id: &str) {
        let mirror = self
            .hub
            .db
            .create_mirror(&NewMirror::new(
                repo_id,
                "https://huggingface.co",
                "acme/demo",
                RepoType::Model,
            ))
            .await
            .unwrap();
        sqlx::query("UPDATE repos SET mirror_id = ? WHERE id = ?")
            .bind(mirror.id)
            .bind(repo_id)
            .execute(self.hub.db.write_pool())
            .await
            .unwrap();
    }
}

fn cookie(response: &Response) -> String {
    response.headers()[header::SET_COOKIE]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_owned()
}

fn hidden(html: &str, name: &str) -> String {
    html.split_once(&format!("name=\"{name}\" value=\""))
        .unwrap()
        .1
        .split('"')
        .next()
        .unwrap()
        .to_owned()
}

fn encode(value: &str) -> String {
    percent_encoding::utf8_percent_encode(value, percent_encoding::NON_ALPHANUMERIC).to_string()
}

fn form(pairs: &[(&str, &str)]) -> String {
    pairs
        .iter()
        .map(|(key, value)| format!("{key}={}", encode(value)))
        .collect::<Vec<_>>()
        .join("&")
}

async fn text(response: Response) -> String {
    String::from_utf8(
        to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap()
}

async fn audit_actions(fx: &Fixture, target: &str) -> Vec<String> {
    fx.hub
        .db
        .audit_for_target(target, 20)
        .await
        .unwrap()
        .into_iter()
        .map(|entry| entry.action)
        .collect()
}

fn oid(index: usize) -> String {
    format!("{index:064x}")
}

#[tokio::test]
async fn settings_reports_policy_accounting_and_honest_xet_status_for_models_and_datasets() {
    let fx = Fixture::start().await;
    let demo = fx.create_repo("alice/demo", RepoType::Model, false).await;
    let other = fx.create_repo("alice/other", RepoType::Model, false).await;
    fx.create_repo("alice/data", RepoType::Dataset, true).await;
    for (index, size) in [(1, 41), (2, 59), (3, 73)] {
        fx.hub
            .db
            .upsert_lfs_object(&oid(index), size)
            .await
            .unwrap();
    }
    fx.hub
        .db
        .mark_lfs_ref(&demo.id, &oid(1))
        .await
        .unwrap();
    fx.hub
        .db
        .mark_lfs_ref(&demo.id, &oid(2))
        .await
        .unwrap();
    fx.hub
        .db
        .mark_lfs_ref(&other.id, &oid(1))
        .await
        .unwrap();
    fx.hub
        .db
        .mark_lfs_ref(&other.id, &oid(3))
        .await
        .unwrap();
    for _ in 0..3 {
        fx.hub.db.incr_repo_downloads(&demo.id).await.unwrap();
    }

    let (session, _) = fx.login("alice").await;
    let response = fx.get("/alice/demo/settings", &session).await;
    assert_eq!(response.status(), StatusCode::OK);
    let page = text(response).await;
    for expected in [
        "Visibility and access",
        "Storage",
        "Xet transfers",
        "Rename or transfer",
        "Danger zone",
        "Large-file inventory",
        "100 bytes",
        "2 unique indexed objects",
        "not a physical per-repository disk footprint",
        "Measured Git storage",
        "Disabled on this instance",
        "Plain HTTP/LFS only",
        "Pushing and changing settings require write or admin permission",
        "/alice/demo/settings/files",
    ] {
        assert!(page.contains(expected), "missing {expected:?}");
    }
    assert!(!page.contains("only their owner"));
    assert!(!page.contains("only owner"));
    assert!(!page.contains(">3<"));
    assert!(!page.contains("xetEnabled"));
    assert!(!page.contains("name=\"xet\""));
    assert!(page.contains(&format!("value=\"{}\"", demo.id)));
    assert!(page.contains("checked"));

    let dataset = fx.get("/datasets/alice/data/settings", &session).await;
    assert_eq!(dataset.status(), StatusCode::OK);
    let dataset_page = text(dataset).await;
    assert!(dataset_page.contains("Visibility and access"));
    assert!(dataset_page.contains("Rename or transfer"));
    assert!(dataset_page.contains("Danger zone"));
    assert!(dataset_page.contains("Private"));
    assert!(dataset_page.contains("POST /api/repos/move"));
}

#[tokio::test]
async fn settings_show_enabled_xet_and_mirror_read_only_without_forms() {
    let fx = Fixture::with_xet(true, true).await;
    let normal = fx.create_repo("alice/normal", RepoType::Model, false).await;
    let mirrored = fx.create_repo("alice/mirrored", RepoType::Model, false).await;
    fx.mark_mirror(&mirrored.id).await;
    let (session, csrf) = fx.login("alice").await;

    let page = text(fx.get("/alice/normal/settings", &session).await).await;
    assert!(page.contains("Enabled on this instance"));
    assert!(page.contains("Enabled for verified files"));

    let response = fx.get("/alice/mirrored/settings", &session).await;
    assert_eq!(response.status(), StatusCode::OK);
    let page = text(response).await;
    assert!(page.contains("Mirrors are read-only."));
    assert!(page.contains("Not available for mirrors"));
    assert!(page.contains("Plain HTTP/LFS only"));
    assert!(!page.contains("Save visibility"));
    assert!(!page.contains("name=\"action\" value=\"move\""));
    assert!(!page.contains("name=\"action\" value=\"delete\""));
    assert!(!page.contains("Danger zone"));

    for (action, extra) in [
        ("visibility", vec![("visibility", "private")]),
        (
            "move",
            vec![("owner", "alice"), ("name", "moved-mirror")],
        ),
        ("delete", vec![("confirm", "alice/mirrored")]),
    ] {
        let mut pairs = vec![
            ("csrf", csrf.as_str()),
            ("action", action),
            ("expected_id", mirrored.id.as_str()),
        ];
        pairs.extend(extra);
        let response = fx
            .request(
                Method::POST,
                "/alice/mirrored/settings",
                &session,
                &form(&pairs),
            )
            .await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{action}");
    }
    let unchanged = fx.hub.db.repo_by_id(&mirrored.id).await.unwrap().unwrap();
    assert!(!unchanged.private);
    assert_eq!(unchanged.name, "mirrored");
    assert_eq!(fx.hub.db.repo_by_id(&normal.id).await.unwrap().unwrap().name, "normal");
}

#[tokio::test]
async fn settings_actions_require_admin_and_csrf_without_mutation() {
    let fx = Fixture::start().await;
    users::create_user(&fx.hub, "root", None, PASSWORD, true)
        .await
        .unwrap();
    let repo = fx.create_repo("alice/demo", RepoType::Model, false).await;
    let (alice_session, alice_csrf) = fx.login("alice").await;
    let (bob_session, bob_csrf) = fx.login("bob").await;
    let (root_session, _) = fx.login("root").await;

    let root_page = fx.get("/alice/demo/settings", &root_session).await;
    assert_eq!(root_page.status(), StatusCode::OK);
    assert!(text(root_page).await.contains("Danger zone"));

    assert_eq!(
        fx.get("/alice/demo/settings", &bob_session).await.status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        fx.get("/alice/demo/settings/files", &bob_session)
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    for (action, extra) in [
        ("visibility", vec![("visibility", "private")]),
        ("move", vec![("owner", "bob"), ("name", "stolen")]),
        ("delete", vec![("confirm", "alice/demo")]),
    ] {
        let mut pairs = vec![
            ("csrf", bob_csrf.as_str()),
            ("action", action),
            ("expected_id", repo.id.as_str()),
        ];
        pairs.extend(extra);
        let response = fx
            .request(
                Method::POST,
                "/alice/demo/settings",
                &bob_session,
                &form(&pairs),
            )
            .await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{action}");
    }
    let bad_csrf = form(&[
        ("csrf", "bogus"),
        ("action", "delete"),
        ("expected_id", repo.id.as_str()),
        ("confirm", "alice/demo"),
    ]);
    assert_eq!(
        fx.request(
            Method::POST,
            "/alice/demo/settings",
            &alice_session,
            &bad_csrf
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );
    let unchanged = fx.hub.db.repo_by_id(&repo.id).await.unwrap().unwrap();
    assert!(!unchanged.private);
    assert_eq!(unchanged.namespace.as_deref(), Some("alice"));
    assert_eq!(unchanged.name, "demo");
    assert!(audit_actions(&fx, "model:alice/demo").await.is_empty());
    assert!(alice_csrf.len() > 10);
}

#[tokio::test]
async fn settings_validate_exact_delete_confirmation_and_rename_destination() {
    let fx = Fixture::start().await;
    users::create_org(&fx.hub, "team").await.unwrap();
    users::add_org_member(&fx.hub, "team", "alice", "write")
        .await
        .unwrap();
    let repo = fx.create_repo("alice/demo", RepoType::Model, false).await;
    let (session, csrf) = fx.login("alice").await;
    let path = "/alice/demo/settings";

    for confirmation in ["alice/DEMO", "alice/demo ", "demo", ""] {
        let body = form(&[
            ("csrf", &csrf),
            ("action", "delete"),
            ("expected_id", repo.id.as_str()),
            ("confirm", confirmation),
        ]);
        let response = fx.request(Method::POST, path, &session, &body).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{confirmation:?}");
        let page = text(response).await;
        assert!(page.contains("exactly to confirm deletion"));
        assert!(fx.hub.db.repo_by_id(&repo.id).await.unwrap().is_some());
    }

    for (owner, name) in [
        ("alice", "bad name"),
        ("bad/owner", "valid"),
        ("alice", "ends.git"),
        ("", "valid"),
        ("alice", ""),
        ("alice", "demo"),
    ] {
        let body = form(&[
            ("csrf", &csrf),
            ("action", "move"),
            ("expected_id", repo.id.as_str()),
            ("owner", owner),
            ("name", name),
        ]);
        let response = fx.request(Method::POST, path, &session, &body).await;
        assert_eq!(
            response.status(),
            StatusCode::BAD_REQUEST,
            "{owner:?}/{name:?}"
        );
        let page = text(response).await;
        assert!(page.contains("role=\"alert\""));
        let unchanged = fx.hub.db.repo_by_id(&repo.id).await.unwrap().unwrap();
        assert_eq!(unchanged.namespace.as_deref(), Some("alice"));
        assert_eq!(unchanged.name, "demo");
    }

    let forbidden = form(&[
        ("csrf", &csrf),
        ("action", "move"),
        ("expected_id", repo.id.as_str()),
        ("owner", "bob"),
        ("name", "stolen"),
    ]);
    let response = fx.request(Method::POST, path, &session, &forbidden).await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert!(text(response)
        .await
        .contains("do not have permission"));
    let unchanged = fx.hub.db.repo_by_id(&repo.id).await.unwrap().unwrap();
    assert_eq!(unchanged.namespace.as_deref(), Some("alice"));
    assert_eq!(unchanged.name, "demo");
    assert!(audit_actions(&fx, "model:bob/stolen").await.is_empty());
    assert!(audit_actions(&fx, "model:alice/demo").await.is_empty());
}

#[tokio::test]
async fn rename_and_transfer_report_new_url_only_after_success_and_follow_quota() {
    let fx = Fixture::start().await;
    users::create_org(&fx.hub, "team").await.unwrap();
    users::add_org_member(&fx.hub, "team", "alice", "write")
        .await
        .unwrap();
    users::create_org(&fx.hub, "limited").await.unwrap();
    users::add_org_member(&fx.hub, "limited", "alice", "write")
        .await
        .unwrap();
    fx.hub
        .db
        .set_quota_limit(Some("limited"), Some(0))
        .await
        .unwrap();
    let repo = fx.create_repo("alice/demo", RepoType::Model, false).await;
    let (session, csrf) = fx.login("alice").await;
    let path = "/alice/demo/settings";

    let renamed = form(&[
        ("csrf", &csrf),
        ("action", "move"),
        ("expected_id", repo.id.as_str()),
        ("owner", "alice"),
        ("name", "renamed"),
    ]);
    let response = fx.request(Method::POST, path, &session, &renamed).await;
    assert_eq!(response.status(), StatusCode::OK);
    let page = text(response).await;
    assert!(page.contains("Repository moved"));
    assert!(page.contains("http://meltingface.test/alice/renamed"));
    assert!(page.contains("git remote set-url origin"));
    assert!(page.contains("not promised to redirect"));
    assert!(fx
        .hub
        .find_repo(RepoType::Model, &RepoId::parse("alice/demo").unwrap())
        .await
        .unwrap()
        .is_none());
    let moved = fx
        .hub
        .find_repo(RepoType::Model, &RepoId::parse("alice/renamed").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(moved.id, repo.id);
    assert!(audit_actions(&fx, "model:alice/renamed")
        .await
        .contains(&"repo.move".to_owned()));

    let transferred = form(&[
        ("csrf", &csrf),
        ("action", "move"),
        ("expected_id", repo.id.as_str()),
        ("owner", "team"),
        ("name", "transferred"),
    ]);
    let response = fx
        .request(Method::POST, "/alice/renamed/settings", &session, &transferred)
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let page = text(response).await;
    assert!(page.contains("http://meltingface.test/team/transferred"));
    assert!(page.contains("git remote set-url origin"));
    let moved = fx
        .hub
        .find_repo(RepoType::Model, &RepoId::parse("team/transferred").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(moved.namespace.as_deref(), Some("team"));
    assert!(audit_actions(&fx, "model:team/transferred")
        .await
        .contains(&"repo.move".to_owned()));

    let denied = form(&[
        ("csrf", &csrf),
        ("action", "move"),
        ("expected_id", repo.id.as_str()),
        ("owner", "bob"),
        ("name", "elsewhere"),
    ]);
    let response = fx
        .request(
            Method::POST,
            "/team/transferred/settings",
            &session,
            &denied,
        )
        .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert!(fx
        .hub
        .find_repo(RepoType::Model, &RepoId::parse("team/transferred").unwrap())
        .await
        .unwrap()
        .is_some());

    let quota_repo = fx.create_repo("alice/quota-demo", RepoType::Dataset, false).await;
    fx.hub
        .db
        .upsert_lfs_object(&oid(9), 42)
        .await
        .unwrap();
    fx.hub
        .db
        .mark_lfs_ref(&quota_repo.id, &oid(9))
        .await
        .unwrap();
    let over_quota = form(&[
        ("csrf", &csrf),
        ("action", "move"),
        ("expected_id", quota_repo.id.as_str()),
        ("owner", "limited"),
        ("name", "quota-demo"),
    ]);
    let response = fx
        .request(
            Method::POST,
            "/datasets/alice/quota-demo/settings",
            &session,
            &over_quota,
        )
        .await;
    assert_eq!(response.status(), StatusCode::INSUFFICIENT_STORAGE);
    assert!(text(response)
        .await
        .contains("does not have enough storage quota"));
    let unchanged = fx
        .hub
        .find_repo(RepoType::Dataset, &RepoId::parse("alice/quota-demo").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(unchanged.namespace.as_deref(), Some("alice"));
    assert!(fx
        .hub
        .find_repo(RepoType::Dataset, &RepoId::parse("limited/quota-demo").unwrap())
        .await
        .unwrap()
        .is_none());
    assert!(audit_actions(&fx, "dataset:limited/quota-demo")
        .await
        .is_empty());
}

#[tokio::test]
async fn stale_settings_forms_never_target_a_recreated_same_name_repository() {
    let fx = Fixture::start().await;
    let old = fx.create_repo("alice/race", RepoType::Model, false).await;
    let alice = fx.hub.db.user_by_name("alice").await.unwrap().unwrap();
    let actor = Actor::user(alice.id, "alice", false, Scope::Full);
    fx.hub
        .delete_repo_for(
            &actor,
            RepoType::Model,
            &RepoId::parse("alice/race").unwrap(),
        )
        .await
        .unwrap();
    let recreated = fx.create_repo("alice/race", RepoType::Model, false).await;
    assert_ne!(old.id, recreated.id);
    let (session, csrf) = fx.login("alice").await;
    let path = "/alice/race/settings";

    for (action, extra) in [
        ("move", vec![("owner", "alice"), ("name", "moved-race")]),
        ("delete", vec![("confirm", "alice/race")]),
        ("visibility", vec![("visibility", "private")]),
    ] {
        let mut pairs = vec![
            ("csrf", csrf.as_str()),
            ("action", action),
            ("expected_id", old.id.as_str()),
        ];
        pairs.extend(extra);
        let response = fx
            .request(Method::POST, path, &session, &form(&pairs))
            .await;
        assert_eq!(response.status(), StatusCode::CONFLICT, "{action}");
        assert!(text(response).await.contains("stale"));
        let current = fx
            .hub
            .db
            .repo_by_id(&recreated.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current.name, "race");
        assert!(!current.private);
    }
    assert!(fx.hub.db.repo_by_id(&recreated.id).await.unwrap().is_some());
    assert!(fx
        .hub
        .db
        .repo_by_id(&old.id)
        .await
        .unwrap()
        .is_none());
    let actions = audit_actions(&fx, "model:alice/race").await;
    assert_eq!(
        actions.iter().filter(|action| action.as_str() == "repo.delete").count(),
        1
    );
    assert!(!actions.contains(&"repo.move".to_owned()));
    assert!(!actions.contains(&"repo.settings".to_owned()));
}

#[tokio::test]
async fn typed_full_id_deletion_removes_repo_git_directory_and_audits() {
    let fx = Fixture::start().await;
    let repo = fx.create_repo("alice/delete-me", RepoType::Dataset, false).await;
    let git_path = fx.hub.repo_path(&repo);
    assert!(git_path.exists());
    let (session, csrf) = fx.login("alice").await;

    let body = form(&[
        ("csrf", &csrf),
        ("action", "delete"),
        ("expected_id", repo.id.as_str()),
        ("confirm", "alice/delete-me"),
    ]);
    let response = fx
        .request(
            Method::POST,
            "/datasets/alice/delete-me/settings",
            &session,
            &body,
        )
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let page = text(response).await;
    assert!(page.contains("Repository deleted"));
    assert!(page.contains("alice/delete-me"));
    assert!(fx.hub.db.repo_by_id(&repo.id).await.unwrap().is_none());
    assert!(fx
        .hub
        .find_repo(RepoType::Dataset, &RepoId::parse("alice/delete-me").unwrap())
        .await
        .unwrap()
        .is_none());
    assert!(!git_path.exists());
    assert!(audit_actions(&fx, "dataset:alice/delete-me")
        .await
        .contains(&"repo.delete".to_owned()));
    assert_eq!(
        fx.get("/datasets/alice/delete-me/settings", &session)
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn large_file_inventory_is_admin_only_indexed_and_paginated() {
    let fx = Fixture::start().await;
    let repo = fx.create_repo("alice/big", RepoType::Model, false).await;
    let other = fx.create_repo("alice/other-big", RepoType::Model, false).await;
    for index in 1..=55 {
        let object = oid(index);
        fx.hub
            .db
            .upsert_lfs_object(&object, index as i64)
            .await
            .unwrap();
        fx.hub.db.mark_lfs_ref(&repo.id, &object).await.unwrap();
    }
    fx.hub
        .db
        .upsert_lfs_object(&oid(999), 1000)
        .await
        .unwrap();
    fx.hub
        .db
        .mark_lfs_ref(&other.id, &oid(999))
        .await
        .unwrap();
    let (session, _) = fx.login("alice").await;
    let (bob_session, _) = fx.login("bob").await;

    assert_eq!(
        fx.get("/alice/big/settings/files", &bob_session)
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    let first = fx.get("/alice/big/settings/files", &session).await;
    assert_eq!(first.status(), StatusCode::OK);
    let first = text(first).await;
    assert!(first.contains("55 unique objects"));
    assert!(first.contains(&format!("{} bytes", (1..=55).sum::<usize>())));
    assert!(first.contains(&oid(1)));
    assert!(first.contains(&oid(50)));
    assert!(!first.contains(&oid(51)));
    assert!(!first.contains(&oid(999)));
    assert!(first.contains("href=\"/alice/big/settings/files?page=2\" rel=\"next\""));

    let second = fx.get("/alice/big/settings/files?page=2", &session).await;
    assert_eq!(second.status(), StatusCode::OK);
    let second = text(second).await;
    assert!(second.contains(&oid(51)));
    assert!(second.contains(&oid(55)));
    assert!(!second.contains(&oid(1)));
    assert!(second.contains("href=\"/alice/big/settings/files?page=1\" rel=\"prev\""));
    assert_eq!(
        fx.get("/alice/big/settings/files?page=bad", &session)
            .await
            .status(),
        StatusCode::BAD_REQUEST
    );
}
