use std::sync::Arc;

use axum::body::{to_bytes, Body};
use axum::extract::Request;
use axum::http::{header, Method, StatusCode};
use axum::response::Response;
use meltingface_api::AppState;
use meltingface_auth::AuthConfig;
use meltingface_core::{Config, RepoId, RepoType};
use meltingface_service::{users, Hub};
use tower::ServiceExt;

const ENDPOINT: &str = "http://upstream.test/hub";

struct Fixture {
    _temp: tempfile::TempDir,
    hub: Arc<Hub>,
    router: axum::Router,
}

impl Fixture {
    async fn start() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let cfg = Config {
            data_dir: temp.path().join("hub"),
            upstream_allowlist: vec![ENDPOINT.to_owned()],
            ..Config::default()
        };
        let hub = Arc::new(Hub::open(&cfg).await.unwrap());
        users::create_user(&hub, "alice", None, "test-password", true)
            .await
            .unwrap();
        users::create_user(&hub, "bob", None, "test-password", false)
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

    async fn login(&self, name: &str) -> (String, String) {
        let form = self.request(Method::GET, "/login", "", "").await;
        let old_cookie = cookie(&form);
        let csrf = hidden(&text(form).await, "csrf");
        let login = self
            .request(
                Method::POST,
                "/login",
                &old_cookie,
                &format!("csrf={csrf}&username={name}&password=test-password"),
            )
            .await;
        assert_eq!(login.status(), StatusCode::SEE_OTHER);
        let session = cookie(&login);
        let page = text(self.request(Method::GET, "/new", &session, "").await).await;
        let csrf = hidden(&page, "csrf");
        (session, csrf)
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

#[tokio::test]
async fn create_repo_form_validates_inline_and_preserves_safe_fields() {
    let fx = Fixture::start().await;
    let (session, csrf) = fx.login("alice").await;

    let bad_csrf = form(&[
        ("csrf", "bogus"),
        ("owner", "alice"),
        ("name", "good-name"),
        ("kind", "model"),
        ("visibility", "public"),
    ]);
    assert_eq!(
        fx.request(Method::POST, "/new", &session, &bad_csrf)
            .await
            .status(),
        StatusCode::FORBIDDEN
    );

    let bad_name = form(&[
        ("csrf", &csrf),
        ("owner", "alice"),
        ("name", "-bad"),
        ("kind", "dataset"),
        ("visibility", "private"),
    ]);
    let response = fx.request(Method::POST, "/new", &session, &bad_name).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let page = text(response).await;
    assert!(page.contains("invalid repo id segment"), "{page}");
    assert!(page.contains("value=\"-bad\""));
    assert!(page.contains("value=\"dataset\" selected"));
    assert!(page.contains("value=\"private\" checked"));

    let bad_visibility = form(&[
        ("csrf", &csrf),
        ("owner", "alice"),
        ("name", "good-name"),
        ("kind", "dataset"),
        ("visibility", "secret"),
    ]);
    let response = fx
        .request(Method::POST, "/new", &session, &bad_visibility)
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let page = text(response).await;
    assert!(page.contains("Choose public or private."));
    assert!(page.contains("value=\"good-name\""));
    assert!(page.contains("value=\"dataset\" selected"));
    let id = RepoId::parse("alice/good-name").unwrap();
    assert!(fx
        .hub
        .find_repo(RepoType::Dataset, &id)
        .await
        .unwrap()
        .is_none());

    let valid = form(&[
        ("csrf", &csrf),
        ("owner", "alice"),
        ("name", "good-name"),
        ("kind", "dataset"),
        ("visibility", "private"),
    ]);
    let response = fx.request(Method::POST, "/new", &session, &valid).await;
    assert_eq!(response.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        response.headers()[header::LOCATION].to_str().unwrap(),
        "/datasets/alice/good-name"
    );
    let repo = fx
        .hub
        .find_repo(RepoType::Dataset, &id)
        .await
        .unwrap()
        .unwrap();
    assert!(repo.private);

    let duplicate = fx.request(Method::POST, "/new", &session, &valid).await;
    assert_eq!(duplicate.status(), StatusCode::CONFLICT);
    let page = text(duplicate).await;
    assert!(page.contains("value=\"good-name\""));
    assert!(page.contains("value=\"dataset\" selected"));
}

#[tokio::test]
async fn token_form_validates_inline_and_never_replays_secrets() {
    let fx = Fixture::start().await;
    let (session, csrf) = fx.login("alice").await;

    let bad_scope = form(&[
        ("csrf", &csrf),
        ("name", "laptop"),
        ("scope", "admin"),
    ]);
    let response = fx
        .request(Method::POST, "/settings/tokens", &session, &bad_scope)
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let page = text(response).await;
    assert!(page.contains("Choose read or write for the token scope."));
    assert!(page.contains("value=\"laptop\""));
    assert!(!page.contains("New token created."));

    let blank_name = form(&[("csrf", &csrf), ("name", "   "), ("scope", "write")]);
    let response = fx
        .request(Method::POST, "/settings/tokens", &session, &blank_name)
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let page = text(response).await;
    assert!(page.contains("Enter a token name."));
    assert!(page.contains("value=\"write\" selected"));

    let valid = form(&[("csrf", &csrf), ("name", "ci"), ("scope", "write")]);
    let response = fx
        .request(Method::POST, "/settings/tokens", &session, &valid)
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let page = text(response).await;
    assert!(page.contains("New token created."));
    let secret = page
        .split_once("token-secret\">")
        .expect("secret alert")
        .1
        .split('<')
        .next()
        .unwrap()
        .to_owned();
    assert!(secret.starts_with("melt_"));
    assert_eq!(
        users::list_tokens(&fx.hub, "alice").await.unwrap().len(),
        1
    );

    let invalid_again = form(&[("csrf", &csrf), ("name", ""), ("scope", "admin")]);
    let response = fx
        .request(
            Method::POST,
            "/settings/tokens",
            &session,
            &invalid_again,
        )
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let page = text(response).await;
    assert!(!page.contains("New token created."));
    assert!(!page.contains(&secret));

    let bad_csrf = form(&[("csrf", "bogus"), ("name", "x"), ("scope", "read")]);
    assert_eq!(
        fx.request(Method::POST, "/settings/tokens", &session, &bad_csrf)
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn repo_settings_validates_inline_and_preserves_statuses() {
    let fx = Fixture::start().await;
    let repo = fx
        .hub
        .create_repo(
            None,
            RepoType::Model,
            &RepoId::parse("alice/demo").unwrap(),
            false,
            "main",
        )
        .await
        .unwrap();
    let (session, csrf) = fx.login("alice").await;
    let path = "/alice/demo/settings";

    let bad_visibility = form(&[("csrf", &csrf), ("visibility", "secret")]);
    let response = fx
        .request(Method::POST, path, &session, &bad_visibility)
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let page = text(response).await;
    assert!(page.contains("Choose public or private visibility."));
    assert!(page.contains("value=\"public\" checked"));
    assert!(!fx
        .hub
        .db
        .repo_by_id(&repo.id)
        .await
        .unwrap()
        .unwrap()
        .private);

    let bad_csrf = form(&[("csrf", "bogus"), ("visibility", "private")]);
    assert_eq!(
        fx.request(Method::POST, path, &session, &bad_csrf)
            .await
            .status(),
        StatusCode::FORBIDDEN
    );

    let (bob_session, bob_csrf) = fx.login("bob").await;
    let denied = form(&[("csrf", &bob_csrf), ("visibility", "private")]);
    assert_eq!(
        fx.request(Method::POST, path, &bob_session, &denied)
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    assert!(!fx
        .hub
        .db
        .repo_by_id(&repo.id)
        .await
        .unwrap()
        .unwrap()
        .private);

    let valid = form(&[("csrf", &csrf), ("visibility", "private")]);
    let response = fx.request(Method::POST, path, &session, &valid).await;
    assert_eq!(response.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        response.headers()[header::LOCATION].to_str().unwrap(),
        path
    );
    assert!(fx
        .hub
        .db
        .repo_by_id(&repo.id)
        .await
        .unwrap()
        .unwrap()
        .private);
}

#[tokio::test]
async fn mirror_planner_validates_inline_and_preserves_safe_fields() {
    let fx = Fixture::start().await;
    let (session, csrf) = fx.login("alice").await;

    let bad_repo = form(&[
        ("csrf", &csrf),
        ("repo", "-bad"),
        ("type", "dataset"),
        ("endpoint", ENDPOINT),
        ("local", "alice/local"),
        ("revisions", "refs/tags/v1"),
        ("include", "*.bin"),
        ("exclude", "*.tmp"),
    ]);
    let response = fx
        .request(Method::POST, "/admin/mirrors/preview", &session, &bad_repo)
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let page = text(response).await;
    assert!(page.contains("invalid repo id segment"), "{page}");
    assert!(page.contains("value=\"-bad\""));
    assert!(page.contains("value=\"dataset\" selected"));
    assert!(page.contains(&format!("value=\"{ENDPOINT}\" selected")));
    assert!(page.contains("value=\"alice/local\""));
    assert!(page.contains("refs/tags/v1"));
    assert!(page.contains("*.bin"));
    assert!(page.contains("*.tmp"));
    assert!(page.contains("role=\"alert\""));

    let bad_kind = form(&[
        ("csrf", &csrf),
        ("repo", "acme/demo"),
        ("type", "space"),
        ("endpoint", ENDPOINT),
        ("local", "alice/local"),
    ]);
    let response = fx
        .request(Method::POST, "/admin/mirrors/preview", &session, &bad_kind)
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let page = text(response).await;
    assert!(page.contains("Choose a model or dataset."));
    assert!(page.contains("value=\"acme/demo\""));
    assert!(page.contains("value=\"alice/local\""));

    let bad_endpoint = form(&[
        ("csrf", &csrf),
        ("repo", "acme/demo"),
        ("type", "model"),
        ("endpoint", "http://evil.test/hub"),
    ]);
    let response = fx
        .request(
            Method::POST,
            "/admin/mirrors/preview",
            &session,
            &bad_endpoint,
        )
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let page = text(response).await;
    assert!(page.contains("Choose a configured upstream endpoint."));
    assert!(page.contains("value=\"acme/demo\""));
    assert!(!page.contains("evil.test"));

    let bad_csrf = form(&[
        ("csrf", "bogus"),
        ("repo", "acme/demo"),
        ("type", "model"),
        ("endpoint", ENDPOINT),
    ]);
    assert_eq!(
        fx.request(
            Method::POST,
            "/admin/mirrors/preview",
            &session,
            &bad_csrf
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );
}
