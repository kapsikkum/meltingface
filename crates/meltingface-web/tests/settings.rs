use std::sync::Arc;
use std::time::Duration;

use axum::body::{to_bytes, Body};
use axum::extract::Request;
use axum::http::{header, Method, StatusCode};
use axum::response::Response;
use meltingface_api::AppState;
use meltingface_auth::{Actor, AuthConfig, Scope};
use meltingface_core::{Config, RepoId, RepoType};
use meltingface_db::{NewMirror, Repo};
use meltingface_git::{CommitBuilder, RefExpect, Signature};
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
                    .header(header::HOST, "request-host.invalid")
                    .header(header::FORWARDED, "host=forwarded.invalid;proto=https")
                    .header("x-forwarded-host", "proxy-host.invalid")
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

fn move_form(csrf: &str, repo: &Repo, owner: &str, name: &str) -> String {
    form(&[
        ("csrf", csrf),
        ("action", "move"),
        ("expected_id", &repo.id),
        ("owner", owner),
        ("name", name),
    ])
}

fn delete_form(csrf: &str, repo: &Repo) -> String {
    form(&[
        ("csrf", csrf),
        ("action", "delete"),
        ("expected_id", &repo.id),
        ("confirm", &repo.full_id()),
    ])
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
    fx.hub.db.mark_lfs_ref(&demo.id, &oid(1)).await.unwrap();
    fx.hub.db.mark_lfs_ref(&demo.id, &oid(2)).await.unwrap();
    fx.hub.db.mark_lfs_ref(&other.id, &oid(1)).await.unwrap();
    fx.hub.db.mark_lfs_ref(&other.id, &oid(3)).await.unwrap();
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
        "changing settings requires repository admin permission",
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
    fx.create_repo("alice/normal", RepoType::Model, false).await;
    let mirrored = fx
        .create_repo("alice/mirrored", RepoType::Model, false)
        .await;
    fx.mark_mirror(&mirrored.id).await;
    let before = fx.hub.db.repo_by_id(&mirrored.id).await.unwrap().unwrap();
    let (session, csrf) = fx.login("alice").await;

    let page = text(fx.get("/alice/normal/settings", &session).await).await;
    assert!(page.contains("Enabled on this instance"));
    assert!(page.contains("Available for eligible files"));
    assert!(page.contains("negotiated HEAD request without Range"));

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
        ("move", vec![("owner", "alice"), ("name", "moved-mirror")]),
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
    assert_eq!(
        fx.hub.db.repo_by_id(&mirrored.id).await.unwrap(),
        Some(before)
    );
    assert!(fx.hub.repo_path(&mirrored).is_dir());
    assert!(audit_actions(&fx, "model:alice/mirrored").await.is_empty());
    assert!(audit_actions(&fx, "model:alice/moved-mirror")
        .await
        .is_empty());
}

#[tokio::test]
async fn settings_distinguish_upload_ingest_from_native_downloads() {
    let fx = Fixture::with_xet(true, false).await;
    fx.create_repo("alice/normal", RepoType::Model, false).await;
    let (session, _) = fx.login("alice").await;
    let page = text(fx.get("/alice/normal/settings", &session).await).await;
    assert!(page.contains("Enabled on this instance"));
    assert!(page.contains("Plain HTTP/LFS only"));
    assert!(page.contains("no per-repository Xet switch"));
}

#[tokio::test]
async fn settings_actions_require_admin_and_csrf_without_mutation() {
    let fx = Fixture::start().await;
    users::create_user(&fx.hub, "root", None, PASSWORD, true)
        .await
        .unwrap();
    let repo = fx.create_repo("alice/demo", RepoType::Model, false).await;
    let (alice_session, _) = fx.login("alice").await;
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
        // Bob's valid token must not authorize a mutation in Alice's session.
        assert_eq!(
            fx.request(
                Method::POST,
                "/alice/demo/settings",
                &alice_session,
                &form(&pairs)
            )
            .await
            .status(),
            StatusCode::FORBIDDEN,
            "{action}"
        );
        let unchanged = fx.hub.db.repo_by_id(&repo.id).await.unwrap().unwrap();
        assert_eq!(unchanged, repo);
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
    assert!(audit_actions(&fx, "model:bob/stolen").await.is_empty());
    assert!(fx.hub.repo_path(&repo).is_dir());
}

#[tokio::test]
async fn org_admin_can_manage_org_repos_but_only_site_admin_can_manage_unrelated_repos() {
    let fx = Fixture::start().await;
    users::create_org(&fx.hub, "team").await.unwrap();
    users::add_org_member(&fx.hub, "team", "alice", "admin")
        .await
        .unwrap();
    users::add_org_member(&fx.hub, "team", "bob", "write")
        .await
        .unwrap();
    users::create_user(&fx.hub, "root", None, PASSWORD, true)
        .await
        .unwrap();
    let team = fx.create_repo("team/project", RepoType::Model, false).await;
    let personal = fx.create_repo("bob/personal", RepoType::Model, false).await;
    let (alice, alice_csrf) = fx.login("alice").await;
    let (bob, bob_csrf) = fx.login("bob").await;
    let (root, root_csrf) = fx.login("root").await;
    let org_path = "/team/project/settings";
    let personal_path = "/bob/personal/settings";

    for (path, session, body, repo) in [
        (org_path, &bob, delete_form(&bob_csrf, &team), &team),
        (
            personal_path,
            &alice,
            delete_form(&alice_csrf, &personal),
            &personal,
        ),
    ] {
        assert_eq!(
            fx.request(Method::POST, path, session, &body)
                .await
                .status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            &fx.hub.db.repo_by_id(&repo.id).await.unwrap().unwrap(),
            repo
        );
        assert!(fx.hub.repo_path(repo).is_dir());
        assert!(audit_actions(&fx, &format!("model:{}", repo.full_id()))
            .await
            .is_empty());
    }

    for (path, session, body, repo) in [
        (org_path, &alice, delete_form(&alice_csrf, &team), &team),
        (
            personal_path,
            &root,
            delete_form(&root_csrf, &personal),
            &personal,
        ),
    ] {
        assert_eq!(
            fx.request(Method::POST, path, session, &body)
                .await
                .status(),
            StatusCode::OK
        );
        assert!(fx.hub.db.repo_by_id(&repo.id).await.unwrap().is_none());
        assert!(!fx.hub.repo_path(repo).exists());
        assert_eq!(
            audit_actions(&fx, &format!("model:{}", repo.full_id())).await,
            ["repo.delete"]
        );
    }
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
        assert_eq!(
            response.status(),
            StatusCode::BAD_REQUEST,
            "{confirmation:?}"
        );
        let page = text(response).await;
        assert!(page.contains("exactly to confirm deletion"));
        assert!(!page.contains("Measured Git storage"));
        assert!(fx.hub.db.repo_by_id(&repo.id).await.unwrap().is_some());
    }

    for (owner, name) in [
        ("alice", "bad name"),
        ("alice", "bad\"<script>"),
        ("bad/owner", "valid"),
        ("alice", "ends.git"),
        ("alice", "API"),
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
        assert!(!page.contains("Measured Git storage"));
        if name.contains('<') {
            assert!(!page.contains(name));
            assert!(page.contains("bad&#34;&#60;script&#62;"));
        }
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
    assert!(!text(response).await.contains("Measured Git storage"));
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
    let git = fx.hub.open_git(&repo).unwrap();
    let sig = Signature::new("Fixture", "fixture@example.test", 1, 0);
    let mut builder = CommitBuilder::new(git.clone(), None);
    builder
        .put_file("README.md", b"fixture\n".to_vec())
        .unwrap();
    let tip = builder
        .commit(
            sig.clone(),
            sig,
            "fixture",
            "refs/heads/main",
            RefExpect::MustNotExist,
        )
        .await
        .unwrap()
        .commit;
    git.create_branch("other-branch", &tip).await.unwrap();
    let refs = git.snapshot_refs().await.unwrap();
    assert_eq!(refs.len(), 2);
    let (session, csrf) = fx.login("alice").await;
    let path = "/alice/demo/settings";

    let renamed = form(&[
        ("csrf", &csrf),
        ("action", "move"),
        ("expected_id", repo.id.as_str()),
        ("owner", "alice"),
        ("name", "tree"),
    ]);
    let response = fx.request(Method::POST, path, &session, &renamed).await;
    assert_eq!(response.status(), StatusCode::OK);
    let page = text(response).await;
    assert!(page.contains("Repository moved"));
    assert!(page.contains("href=\"http://meltingface.test/alice/%74ree\""));
    assert!(page.contains("git clone http://meltingface.test/alice/%74ree"));
    assert!(!page.contains(".invalid"));
    assert!(page.contains("git remote set-url origin"));
    assert!(page.contains("does not create a redirect"));
    assert!(!page.contains("http://meltingface.test/alice/demo"));
    assert!(fx
        .hub
        .find_repo(RepoType::Model, &RepoId::parse("alice/demo").unwrap())
        .await
        .unwrap()
        .is_none());
    let moved = fx
        .hub
        .find_repo(RepoType::Model, &RepoId::parse("alice/tree").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(moved.id, repo.id);
    assert!(audit_actions(&fx, "model:alice/tree")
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
        .request(
            Method::POST,
            "/alice/%74ree/settings",
            &session,
            &transferred,
        )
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
    assert_eq!(moved.id, repo.id);
    assert_eq!(moved.default_branch, "main");
    assert_eq!(
        fx.hub
            .open_git(&moved)
            .unwrap()
            .snapshot_refs()
            .await
            .unwrap(),
        refs
    );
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

    let quota_repo = fx
        .create_repo("alice/quota-demo", RepoType::Dataset, false)
        .await;
    fx.hub.db.upsert_lfs_object(&oid(9), 42).await.unwrap();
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
    let page = text(response).await;
    assert!(page.contains("does not have enough storage quota"));
    assert!(!page.contains("Measured Git storage"));
    let unchanged = fx
        .hub
        .find_repo(
            RepoType::Dataset,
            &RepoId::parse("alice/quota-demo").unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(unchanged.namespace.as_deref(), Some("alice"));
    assert!(fx
        .hub
        .find_repo(
            RepoType::Dataset,
            &RepoId::parse("limited/quota-demo").unwrap()
        )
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
        for expected in [old.id.as_str(), ""] {
            let mut pairs = vec![("csrf", csrf.as_str()), ("action", action)];
            if !expected.is_empty() {
                pairs.push(("expected_id", expected));
            }
            pairs.extend(extra.iter().copied());
            let response = fx
                .request(Method::POST, path, &session, &form(&pairs))
                .await;
            assert_eq!(response.status(), StatusCode::CONFLICT, "{action}");
            let page = text(response).await;
            assert!(page.contains("stale"));
            assert!(!page.contains("name=\"expected_id\""));
            assert!(!page.contains("Measured Git storage"));
            assert_eq!(
                fx.hub.db.repo_by_id(&recreated.id).await.unwrap().as_ref(),
                Some(&recreated)
            );
            assert!(fx.hub.repo_path(&recreated).is_dir());
        }
    }
    assert!(fx.hub.db.repo_by_id(&recreated.id).await.unwrap().is_some());
    assert!(fx.hub.db.repo_by_id(&old.id).await.unwrap().is_none());
    let actions = audit_actions(&fx, "model:alice/race").await;
    assert_eq!(
        actions
            .iter()
            .filter(|action| action.as_str() == "repo.delete")
            .count(),
        1
    );
    assert!(!actions.contains(&"repo.move".to_owned()));
    assert!(!actions.contains(&"repo.settings".to_owned()));
}

#[tokio::test]
async fn mutation_waits_for_source_git_lock_then_rechecks_same_name_without_blocking_other_repos() {
    let fx = Fixture::start().await;
    let old = fx.create_repo("alice/locked", RepoType::Model, false).await;
    let other = fx.create_repo("bob/other", RepoType::Model, false).await;
    let (alice, alice_csrf) = fx.login("alice").await;
    let (bob, bob_csrf) = fx.login("bob").await;
    let guard = fx.hub.lock_push(&old.id).await;
    let body = delete_form(&alice_csrf, &old);
    let waiting = fx.request(Method::POST, "/alice/locked/settings", &alice, &body);
    tokio::pin!(waiting);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut waiting)
            .await
            .is_err()
    );
    assert_eq!(
        fx.hub.db.repo_by_id(&old.id).await.unwrap().as_ref(),
        Some(&old)
    );

    let body = move_form(&bob_csrf, &other, "bob", "moved");
    let completed = tokio::time::timeout(
        Duration::from_secs(5),
        fx.request(Method::POST, "/bob/other/settings", &bob, &body),
    )
    .await
    .unwrap();
    assert_eq!(completed.status(), StatusCode::OK);
    assert_eq!(
        fx.hub.db.repo_by_id(&other.id).await.unwrap().unwrap().name,
        "moved"
    );

    // Simulate a separate process replacing the DB row while this request
    // waits on its process-local Git lock; the old on-disk path is distinct.
    assert!(fx.hub.db.delete_repo(&old.id).await.unwrap());
    let replacement = fx.create_repo("alice/locked", RepoType::Model, false).await;
    drop(guard);
    let response = tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert_eq!(
        fx.hub
            .db
            .repo_by_id(&replacement.id)
            .await
            .unwrap()
            .as_ref(),
        Some(&replacement)
    );
    assert!(fx.hub.repo_path(&old).is_dir());
    assert!(fx.hub.repo_path(&replacement).is_dir());
    assert!(audit_actions(&fx, "model:alice/locked").await.is_empty());
}

#[tokio::test]
async fn move_rechecks_destination_membership_after_waiting_for_the_writer() {
    let fx = Fixture::start().await;
    users::create_org(&fx.hub, "team").await.unwrap();
    users::add_org_member(&fx.hub, "team", "alice", "write")
        .await
        .unwrap();
    let org = fx.hub.db.org_by_name("team").await.unwrap().unwrap();
    let alice = fx.hub.db.user_by_name("alice").await.unwrap().unwrap();
    let repo = fx.create_repo("alice/demo", RepoType::Model, false).await;
    let (session, csrf) = fx.login("alice").await;

    let mut writer = fx
        .hub
        .db
        .write_pool()
        .begin_with("BEGIN IMMEDIATE")
        .await
        .unwrap();
    sqlx::query("DELETE FROM org_members WHERE org_id = ? AND user_id = ?")
        .bind(org.id)
        .bind(alice.id)
        .execute(&mut *writer)
        .await
        .unwrap();
    let body = move_form(&csrf, &repo, "team", "moved");
    let pending = fx.request(Method::POST, "/alice/demo/settings", &session, &body);
    tokio::pin!(pending);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut pending)
            .await
            .is_err()
    );
    // Other connections could still see Alice's old role until this commit.
    writer.commit().await.unwrap();

    let response = tokio::time::timeout(Duration::from_secs(5), pending)
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        fx.hub.db.repo_by_id(&repo.id).await.unwrap().as_ref(),
        Some(&repo)
    );
    assert!(fx
        .hub
        .db
        .list_repos_in_namespace("team")
        .await
        .unwrap()
        .is_empty());
    assert!(audit_actions(&fx, "model:team/moved").await.is_empty());
}

#[tokio::test]
async fn simultaneous_moves_cannot_overwrite_destination_or_overrun_quota() {
    let fx = Fixture::start().await;
    let (session, csrf) = fx.login("alice").await;
    for (owner, target_names, loser_status) in [
        ("unique", ["same", "same"], StatusCode::CONFLICT),
        ("limited", ["one", "two"], StatusCode::INSUFFICIENT_STORAGE),
    ] {
        users::create_org(&fx.hub, owner).await.unwrap();
        users::add_org_member(&fx.hub, owner, "alice", "write")
            .await
            .unwrap();
        if owner == "limited" {
            fx.hub
                .db
                .set_quota_limit(Some(owner), Some(1))
                .await
                .unwrap();
        }
        let sources = [
            format!("alice/{owner}-first"),
            format!("alice/{owner}-second"),
        ];
        let a = fx.create_repo(&sources[0], RepoType::Model, false).await;
        let b = fx.create_repo(&sources[1], RepoType::Model, false).await;
        for (index, repo) in [&a, &b].into_iter().enumerate() {
            let oid = oid(index + 1);
            fx.hub.db.upsert_lfs_object(&oid, 1).await.unwrap();
            fx.hub.db.mark_lfs_ref(&repo.id, &oid).await.unwrap();
        }
        let a_path = format!("/{}/settings", sources[0]);
        let b_path = format!("/{}/settings", sources[1]);
        let a_form = move_form(&csrf, &a, owner, target_names[0]);
        let b_form = move_form(&csrf, &b, owner, target_names[1]);
        let (a_response, b_response) = tokio::join!(
            fx.request(Method::POST, &a_path, &session, &a_form),
            fx.request(Method::POST, &b_path, &session, &b_form),
        );
        let statuses = [a_response.status(), b_response.status()];
        assert!(
            statuses == [StatusCode::OK, loser_status]
                || statuses == [loser_status, StatusCode::OK],
            "{statuses:?}"
        );
        let winner = usize::from(statuses[0] != StatusCode::OK);
        let repos = [&a, &b];
        let kept = repos[1 - winner];
        assert_eq!(
            fx.hub.db.repo_by_id(&kept.id).await.unwrap().as_ref(),
            Some(kept)
        );
        let moved = fx.hub.db.list_repos_in_namespace(owner).await.unwrap();
        assert_eq!(moved.len(), 1);
        assert_eq!(moved[0].id, repos[winner].id);
        assert_eq!(moved[0].name, target_names[winner]);
        assert_eq!(
            audit_actions(&fx, &format!("model:{}", moved[0].full_id())).await,
            ["repo.move"]
        );
        assert!(fx.hub.repo_path(kept).is_dir());
    }
}

#[tokio::test]
async fn typed_full_id_deletion_removes_repo_git_directory_and_audits() {
    let fx = Fixture::start().await;
    let repo = fx
        .create_repo("alice/delete-me", RepoType::Dataset, false)
        .await;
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
        .find_repo(
            RepoType::Dataset,
            &RepoId::parse("alice/delete-me").unwrap()
        )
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
async fn hub_api_uses_the_same_admin_gate_and_destination_quota() {
    let fx = Fixture::start().await;
    users::create_org(&fx.hub, "limited").await.unwrap();
    users::add_org_member(&fx.hub, "limited", "alice", "write")
        .await
        .unwrap();
    fx.hub
        .db
        .set_quota_limit(Some("limited"), Some(0))
        .await
        .unwrap();
    let repo = fx
        .create_repo("alice/api-source", RepoType::Dataset, false)
        .await;
    let object = oid(1);
    fx.hub.db.upsert_lfs_object(&object, 1).await.unwrap();
    fx.hub.db.mark_lfs_ref(&repo.id, &object).await.unwrap();
    let token = users::create_token(&fx.hub, "alice", "test", "write")
        .await
        .unwrap();
    let bearer = format!("Bearer {token}");
    // Base64 for the disposable fixture's alice:test-password. Password auth
    // is enabled only on this test's API router so we can exercise full scope.
    let basic = "Basic YWxpY2U6dGVzdC1wYXNzd29yZA==";
    let api = meltingface_api::router(Arc::new(AppState::new(
        fx.hub.clone(),
        "http://meltingface.test",
        AuthConfig::with_password_git_auth(),
    )));
    let request = |method, path: &str, auth: &str, body: &'static str| {
        api.clone().oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .header(header::AUTHORIZATION, auth)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body))
                .unwrap(),
        )
    };
    let source = "/api/datasets/alice/api-source/settings";
    let rename = r#"{"fromRepo":"alice/api-source","toRepo":"alice/api-moved","type":"dataset"}"#;
    let visibility = r#"{"visibility":"private","gated":false}"#;
    for (method, path, body) in [
        (Method::PUT, source, visibility),
        (Method::POST, "/api/repos/move", rename),
        (
            Method::DELETE,
            "/api/repos/delete",
            r#"{"name":"alice/api-source","type":"dataset"}"#,
        ),
    ] {
        assert_eq!(
            request(method, path, &bearer, body).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
    }
    let transfer =
        r#"{"fromRepo":"alice/api-source","toRepo":"limited/api-source","type":"dataset"}"#;
    assert_eq!(
        request(Method::POST, "/api/repos/move", basic, transfer)
            .await
            .unwrap()
            .status(),
        StatusCode::INSUFFICIENT_STORAGE
    );
    assert_eq!(
        fx.hub.db.repo_by_id(&repo.id).await.unwrap().as_ref(),
        Some(&repo)
    );
    assert!(fx
        .hub
        .db
        .list_repos_in_namespace("limited")
        .await
        .unwrap()
        .is_empty());
    assert!(audit_actions(&fx, "dataset:alice/api-source")
        .await
        .is_empty());
    assert!(audit_actions(&fx, "dataset:limited/api-source")
        .await
        .is_empty());
    assert!(fx.hub.repo_path(&repo).is_dir());

    let moved = request(Method::POST, "/api/repos/move", basic, rename)
        .await
        .unwrap();
    assert_eq!(moved.status(), StatusCode::OK);
    assert!(text(moved)
        .await
        .contains("http://meltingface.test/datasets/alice/api-moved"));
    assert_eq!(
        request(Method::PUT, source, basic, visibility)
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    let new_path = "/api/datasets/alice/api-moved/settings";
    assert_eq!(
        request(Method::PUT, new_path, basic, visibility)
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let changed = fx.hub.db.repo_by_id(&repo.id).await.unwrap().unwrap();
    assert!(changed.private);
    assert_eq!(changed.name, "api-moved");
    assert_eq!(
        request(
            Method::DELETE,
            "/api/repos/delete",
            basic,
            r#"{"name":"alice/api-moved","type":"dataset"}"#
        )
        .await
        .unwrap()
        .status(),
        StatusCode::OK
    );
    assert!(fx.hub.db.repo_by_id(&repo.id).await.unwrap().is_none());
    assert!(!fx.hub.repo_path(&repo).exists());
    let mut actions = audit_actions(&fx, "dataset:alice/api-moved").await;
    actions.sort();
    assert_eq!(actions, ["repo.delete", "repo.move", "repo.settings"]);
}

#[tokio::test]
async fn large_file_inventory_is_admin_only_indexed_and_paginated() {
    let fx = Fixture::start().await;
    let repo = fx.create_repo("alice/big", RepoType::Model, false).await;
    let other = fx
        .create_repo("alice/other-big", RepoType::Model, false)
        .await;
    for index in 1..=55 {
        let object = oid(index);
        fx.hub
            .db
            .upsert_lfs_object(&object, index as i64)
            .await
            .unwrap();
        fx.hub.db.mark_lfs_ref(&repo.id, &object).await.unwrap();
    }
    fx.hub.db.upsert_lfs_object(&oid(999), 1000).await.unwrap();
    fx.hub.db.mark_lfs_ref(&other.id, &oid(999)).await.unwrap();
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
    assert!(first.contains(&format!("{} indexed bytes", (1..=55).sum::<usize>())));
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
