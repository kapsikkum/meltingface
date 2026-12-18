use std::sync::{Arc, Mutex};

use axum::body::{to_bytes, Body};
use axum::extract::{Request, State};
use axum::http::{header, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router};
use meltingface_api::AppState;
use meltingface_auth::AuthConfig;
use meltingface_core::{Config, RepoId, RepoType};
use meltingface_db::NewMirror;
use meltingface_git::{CommitBuilder, RefExpect, Signature};
use meltingface_service::{users, Hub};
use serde_json::{json, Value};
use tokio::task::JoinHandle;
use tower::ServiceExt;

const TIP: &str = "abababababababababababababababababababab";
const BLOB: &str = "1111111111111111111111111111111111111111";

#[derive(Default)]
struct Mock {
    requests: Mutex<Vec<String>>,
    tip: Mutex<String>,
    siblings: Mutex<Vec<Value>>,
}

struct Fixture {
    _temp: tempfile::TempDir,
    task: JoinHandle<()>,
    endpoint: String,
    mock: Arc<Mock>,
    hub: Arc<Hub>,
    router: Router,
}

async fn mock_upstream(State(mock): State<Arc<Mock>>, req: Request) -> Response {
    assert_eq!(req.method(), Method::GET);
    assert!(!req.headers().contains_key(header::AUTHORIZATION));
    assert!(!req.headers().contains_key(header::COOKIE));
    mock.requests.lock().unwrap().push(req.uri().to_string());
    let path = req.uri().path();
    let query = req.uri().query().unwrap_or_default();
    let rate_limited = || {
        (
            StatusCode::TOO_MANY_REQUESTS,
            [(header::RETRY_AFTER, "37")],
            "secret echoed error",
        )
            .into_response()
    };
    if query.contains("search=limited") || *mock.tip.lock().unwrap() == "limited" {
        return rate_limited();
    }
    let json = match path {
        "/hf/api/models" => json!([
            {"id":"remote/model","private":false,"gated":false,"disabled":false},
            {"id":"remote/hidden-private","private":true,"gated":false,"disabled":false},
            {"id":"remote/hidden-gated","private":false,"gated":"manual","disabled":false},
            {"id":"remote/hidden-disabled","private":false,"gated":false,"disabled":true},
            {"id":"remote/hidden-unknown","gated":false,"disabled":false}
        ]),
        "/hf/api/datasets" => {
            json!([{"id":"remote/data","private":false,"gated":false,"disabled":false}])
        }
        "/hf/api/models/remote/model" => json!({"sha": *mock.tip.lock().unwrap()}),
        p if p == format!("/hf/api/models/remote/model/revision/{TIP}") => {
            assert_eq!(query, "blobs=true");
            json!({"sha": TIP,"siblings": *mock.siblings.lock().unwrap()})
        }
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    Json(json).into_response()
}

impl Fixture {
    async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/hf", listener.local_addr().unwrap());
        let mock = Arc::new(Mock::default());
        let app = Router::new()
            .fallback(mock_upstream)
            .with_state(mock.clone());
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let temp = tempfile::tempdir().unwrap();
        let cfg = Config {
            data_dir: temp.path().join("hub"),
            upstream_allowlist: vec![endpoint.clone()],
            ..Config::default()
        };
        let hub = Arc::new(Hub::open(&cfg).await.unwrap());
        users::create_user(&hub, "admin-user", None, "test-password", true)
            .await
            .unwrap();
        users::create_user(&hub, "normal-user", None, "test-password", false)
            .await
            .unwrap();
        let app = AppState::new(
            hub.clone(),
            "http://meltingface.test",
            AuthConfig::default(),
        );
        let router = meltingface_web::router(Arc::new(app)).await.unwrap();
        Self {
            _temp: temp,
            task,
            endpoint,
            mock,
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
                    .header(header::AUTHORIZATION, "Bearer test-browser-secret")
                    .body(Body::from(body.to_owned()))
                    .unwrap(),
            )
            .await
            .unwrap()
    }

    async fn login(&self, name: &str) -> String {
        let form = self.request(Method::GET, "/login", "", "").await;
        let old_cookie = cookie(&form);
        let csrf = csrf(&text(form).await);
        let login = self
            .request(
                Method::POST,
                "/login",
                &old_cookie,
                &format!("csrf={csrf}&username={name}&password=test-password"),
            )
            .await;
        assert_eq!(login.status(), StatusCode::SEE_OTHER);
        cookie(&login)
    }

    fn requests(&self) -> Vec<String> {
        self.mock.requests.lock().unwrap().clone()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn csrf(html: &str) -> String {
    html.split_once("name=\"csrf\" value=\"")
        .unwrap()
        .1
        .split('"')
        .next()
        .unwrap()
        .to_owned()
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

async fn text(response: Response) -> String {
    String::from_utf8(
        to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap()
}

#[tokio::test]
async fn local_search_is_offline_and_remote_search_requires_admin_opt_in() {
    let mut fx = Fixture::start().await;
    fx.hub
        .create_repo(
            None,
            RepoType::Model,
            &RepoId::parse("tiny-local").unwrap(),
            false,
            "main",
        )
        .await
        .unwrap();
    let admin = fx.login("admin-user").await;
    let member = fx.login("normal-user").await;
    let upstream = format!("/search?upstream={}", fx.endpoint);

    for session in ["", &member] {
        let local = text(fx.request(Method::GET, "/search?q=tiny", session, "").await).await;
        assert!(local.contains("tiny-local"));
        assert!(!local.contains(&fx.endpoint));
        let denied = fx.request(Method::GET, &upstream, session, "").await;
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    }
    let local = text(fx.request(Method::GET, "/search?q=tiny", &admin, "").await).await;
    assert!(local.contains("tiny-local"));
    assert!(!local.contains("Remote results"));
    let invalid = fx
        .request(
            Method::GET,
            &format!("{upstream}/arbitrary-path"),
            &admin,
            "",
        )
        .await;
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
    assert!(fx.requests().is_empty(), "no search opt-in accepted yet");

    let response = fx.request(Method::GET, &upstream, &admin, "").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = text(response).await;
    for expected in [
        "All local repositories",
        "Remote results",
        "remote/model",
        "remote/data",
        "/admin/mirrors/new?repo=remote%2Fmodel",
        "type=model",
        "type=dataset",
        "tiny-local",
    ] {
        assert!(body.contains(expected), "missing {expected}");
    }
    assert!(!body.contains("hidden-"));
    let requests = fx.requests();
    assert_eq!(requests.len(), 2);
    assert!(requests.iter().any(|r| r.starts_with("/hf/api/models?")));
    assert!(requests.iter().any(|r| r.starts_with("/hf/api/datasets?")));
    assert!(fx.hub.db.list_mirrors().await.unwrap().is_empty());
    let response = fx
        .request(
            Method::GET,
            &format!("{upstream}&kind=dataset&q=limited"),
            &admin,
            "",
        )
        .await;
    let body = text(response).await;
    assert!(body.contains("37 seconds"));
    assert!(!body.contains("secret echoed error"));
    assert_eq!(fx.requests().len(), 3);

    fx.task.abort();
    let _ = (&mut fx.task).await;
    let response = fx
        .request(Method::GET, &format!("{upstream}&q=tiny"), &admin, "")
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = text(response).await;
    assert!(body.contains("tiny-local"));
    assert!(body.contains("Upstream is unavailable"));
    let response = fx.request(Method::GET, "/search?q=tiny", &admin, "").await;
    let body = text(response).await;
    assert!(body.contains("tiny-local"));
    assert!(!body.contains("Upstream is unavailable"));
}

#[tokio::test]
async fn watch_checks_are_authorized_read_only_and_report_sha_and_file_changes() {
    let mut fx = Fixture::start().await;
    let repo = fx
        .hub
        .create_repo(
            None,
            RepoType::Model,
            &RepoId::parse("local-model").unwrap(),
            true,
            "main",
        )
        .await
        .unwrap();
    let mut commit = CommitBuilder::new(fx.hub.open_git(&repo).unwrap(), None);
    commit.put_file("removed.txt", b"old".to_vec()).unwrap();
    commit.put_file("changed.txt", b"old".to_vec()).unwrap();
    let sig = Signature::now("Fixture", "fixture@example.test");
    let published = commit
        .commit(
            sig.clone(),
            sig,
            "published",
            "refs/heads/main",
            RefExpect::MustNotExist,
        )
        .await
        .unwrap()
        .commit;
    let mirror = fx
        .hub
        .db
        .create_mirror(&NewMirror::new(
            &repo.id,
            &fx.endpoint,
            "remote/model",
            RepoType::Model,
        ))
        .await
        .unwrap();
    fx.hub
        .db
        .record_mirror_sync(mirror.id, Some(&published), None)
        .await
        .unwrap();
    let before = fx.hub.db.mirror_by_id(mirror.id).await.unwrap().unwrap();
    let admin = fx.login("admin-user").await;
    let member = fx.login("normal-user").await;

    let watch = "/admin/watches";
    for session in ["", &member] {
        let denied = fx.request(Method::GET, watch, session, "").await;
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
        let denied = fx
            .request(
                Method::POST,
                watch,
                session,
                &format!("mirror_id={}&csrf=bogus", mirror.id),
            )
            .await;
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    }
    let page = fx
        .request(
            Method::GET,
            &format!("{watch}?mirror_id={}", mirror.id),
            &admin,
            "",
        )
        .await;
    assert_eq!(page.status(), StatusCode::OK);
    let bad_csrf = fx
        .request(
            Method::POST,
            watch,
            &admin,
            &format!("mirror_id={}&csrf=bogus", mirror.id),
        )
        .await;
    assert_eq!(bad_csrf.status(), StatusCode::FORBIDDEN);
    assert!(fx.requests().is_empty());

    let body = text(page).await;
    let form = format!("mirror_id={}&csrf={}", mirror.id, csrf(&body));
    *fx.mock.tip.lock().unwrap() = published.clone();
    let body = text(fx.request(Method::POST, watch, &admin, &form).await).await;
    assert!(body.contains("Unchanged"));
    assert_eq!(
        fx.requests().len(),
        1,
        "matching SHA needs only a tip lookup"
    );

    *fx.mock.tip.lock().unwrap() = TIP.into();
    *fx.mock.siblings.lock().unwrap() = vec![
        json!({"rfilename":"new/<added>.txt","blobId":BLOB}),
        json!({"rfilename":"changed.txt","blobId":BLOB}),
    ];
    let body = text(fx.request(Method::POST, watch, &admin, &form).await).await;
    for expected in [
        published.as_str(),
        TIP,
        "Added (1)",
        "Removed (1)",
        "Changed (1)",
        "added",
        "removed.txt",
        "changed.txt",
    ] {
        assert!(body.contains(expected), "missing {expected}");
    }
    assert!(!body.contains("<added>"), "path must be escaped");
    assert_eq!(fx.requests().len(), 3);

    *fx.mock.siblings.lock().unwrap() = vec![json!({"rfilename":"changed.txt"})];
    let body = text(fx.request(Method::POST, watch, &admin, &form).await).await;
    assert!(body.contains(TIP));
    assert!(body.contains("metadata was incomplete"));
    assert!(
        !body.contains("Removed ("),
        "missing blob IDs cannot imply removals"
    );

    *fx.mock.tip.lock().unwrap() = "limited".into();
    let body = text(fx.request(Method::POST, watch, &admin, &form).await).await;
    assert!(body.contains("37 seconds"));
    assert!(!body.contains("secret echoed error"));
    fx.task.abort();
    let _ = (&mut fx.task).await;
    let body = text(fx.request(Method::POST, watch, &admin, &form).await).await;
    assert!(body.contains("Upstream is unavailable"));
    assert!(body.contains(&published));
    assert_eq!(
        fx.hub.db.mirror_by_id(mirror.id).await.unwrap(),
        Some(before)
    );
    assert_eq!(fx.hub.db.queued_job_count(None).await.unwrap(), 0);
}
