use std::sync::Arc;

use axum::body::{to_bytes, Body};
use axum::extract::Request;
use axum::http::{header, Method, StatusCode};
use axum::response::Response;
use meltingface_api::route::{parse, Route};
use meltingface_api::AppState;
use meltingface_auth::AuthConfig;
use meltingface_core::{Config, RepoId, RepoType};
use meltingface_service::{users, Hub};
use tower::ServiceExt;

const ENDPOINT: &str = "http://upstream.test/hub";
const OTHER_ENDPOINT: &str = "http://other-upstream.test/hub";
const MARKUP: &str = "demo\"><tag>&";
const ESCAPED: &str = "demo&#34;&#62;&#60;tag&#62;&#38;";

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
            upstream_allowlist: vec![ENDPOINT.to_owned(), OTHER_ENDPOINT.to_owned()],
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
    users::create_org(&fx.hub, "team").await.unwrap();
    users::add_org_member(&fx.hub, "team", "bob", "write")
        .await
        .unwrap();
    let (session, csrf) = fx.login("bob").await;

    let bad_csrf = form(&[
        ("csrf", "bogus"),
        ("owner", "team"),
        ("name", "good-name"),
        ("kind", "dataset"),
        ("visibility", "private"),
    ]);
    assert_eq!(
        fx.request(Method::POST, "/new", &session, &bad_csrf)
            .await
            .status(),
        StatusCode::FORBIDDEN
    );

    let bad_name = form(&[
        ("csrf", &csrf),
        ("owner", "team"),
        ("name", MARKUP),
        ("kind", "dataset"),
        ("visibility", "private"),
    ]);
    let response = fx.request(Method::POST, "/new", &session, &bad_name).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let page = text(response).await;
    assert!(page.contains("role=\"alert\">Use 1–96 letters"));
    assert!(page.contains(&format!("name=\"name\" value=\"{ESCAPED}\"")));
    assert!(!page.contains(MARKUP));
    assert!(page.contains("value=\"team\" selected"));
    assert!(page.contains("value=\"dataset\" selected"));
    assert!(page.contains("value=\"private\" checked"));

    let bad_visibility = form(&[
        ("csrf", &csrf),
        ("owner", "team"),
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
    assert!(!page.contains("value=\"public\" checked"));
    assert!(!page.contains("value=\"private\" checked"));
    let id = RepoId::parse("team/good-name").unwrap();
    assert!(fx
        .hub
        .find_repo(RepoType::Dataset, &id)
        .await
        .unwrap()
        .is_none());

    for owner in ["alice", "missing-owner"] {
        let request = form(&[
            ("csrf", &csrf),
            ("owner", owner),
            ("name", "good-name"),
            ("kind", "dataset"),
            ("visibility", "private"),
        ]);
        let response = fx.request(Method::POST, "/new", &session, &request).await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert!(!text(response).await.contains(owner));
        let denied_id = RepoId::new(Some(owner.to_owned()), "good-name").unwrap();
        assert!(fx
            .hub
            .find_repo(RepoType::Dataset, &denied_id)
            .await
            .unwrap()
            .is_none());
    }

    let valid = form(&[
        ("csrf", &csrf),
        ("owner", "team"),
        ("name", "good-name"),
        ("kind", "dataset"),
        ("visibility", "private"),
    ]);
    let response = fx.request(Method::POST, "/new", &session, &valid).await;
    assert_eq!(response.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        response.headers()[header::LOCATION].to_str().unwrap(),
        "/datasets/team/good-name"
    );
    let repo = fx
        .hub
        .find_repo(RepoType::Dataset, &id)
        .await
        .unwrap()
        .unwrap();
    assert!(repo.private);

    let duplicate = fx
        .request(
            Method::POST,
            "/new",
            &session,
            &valid.replace("visibility=private", "visibility=public"),
        )
        .await;
    assert_eq!(duplicate.status(), StatusCode::CONFLICT);
    let page = text(duplicate).await;
    assert!(page.contains("role=\"alert\">A repository of this type already exists"));
    assert!(page.contains("value=\"team\" selected"));
    assert!(page.contains("value=\"good-name\""));
    assert!(page.contains("value=\"dataset\" selected"));
    assert!(page.contains("value=\"public\" checked"));
    let unchanged = fx
        .hub
        .find_repo(RepoType::Dataset, &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(unchanged.id, repo.id);
    assert!(unchanged.private);
}

#[tokio::test]
async fn token_form_validates_inline_and_never_replays_secrets() {
    let fx = Fixture::start().await;
    let (session, csrf) = fx.login("alice").await;

    let bad_scope = form(&[("csrf", &csrf), ("name", MARKUP), ("scope", "admin")]);
    let response = fx
        .request(Method::POST, "/settings/tokens", &session, &bad_scope)
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let page = text(response).await;
    assert!(page.contains("role=\"alert\">Choose read or write for the token scope."));
    assert!(page.contains(&format!("name=\"name\" value=\"{ESCAPED}\"")));
    assert!(!page.contains(MARKUP));
    assert!(!page.contains("New token created."));

    let blank_name = form(&[("csrf", &csrf), ("name", "   "), ("scope", "write")]);
    let response = fx
        .request(Method::POST, "/settings/tokens", &session, &blank_name)
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let page = text(response).await;
    assert!(page.contains("Enter a token name."));
    assert!(page.contains("value=\"write\" selected"));
    assert!(users::list_tokens(&fx.hub, "alice")
        .await
        .unwrap()
        .is_empty());

    let valid = form(&[("csrf", &csrf), ("name", "ci"), ("scope", "write")]);
    let response = fx
        .request(Method::POST, "/settings/tokens", &session, &valid)
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CACHE_CONTROL],
        "private, no-store"
    );
    assert!(!response.headers().contains_key(header::LOCATION));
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
    assert!(page.contains("name=\"name\" value=\"\""));
    let tokens = users::list_tokens(&fx.hub, "alice").await.unwrap();
    assert_eq!(tokens.len(), 1);
    assert_eq!(tokens[0].name, "ci");
    assert_eq!(tokens[0].scope, "write");
    assert!(!page.contains(&tokens[0].token_hash));

    let response = fx
        .request(Method::GET, "/settings/tokens", &session, "")
        .await;
    assert_eq!(
        response.headers()[header::CACHE_CONTROL],
        "private, no-store"
    );
    let page = text(response).await;
    assert!(page.contains("<td>ci</td>"));
    assert!(!page.contains(&secret));
    assert!(!page.contains(&tokens[0].token_hash));

    let invalid_again = form(&[("csrf", &csrf), ("name", ""), ("scope", "admin")]);
    let response = fx
        .request(Method::POST, "/settings/tokens", &session, &invalid_again)
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        response.headers()[header::CACHE_CONTROL],
        "private, no-store"
    );
    let page = text(response).await;
    assert!(!page.contains("New token created."));
    assert!(!page.contains(&secret));
    assert!(!page.contains(&tokens[0].token_hash));

    let bad_csrf = form(&[("csrf", "bogus"), ("name", "x"), ("scope", "read")]);
    assert_eq!(
        fx.request(Method::POST, "/settings/tokens", &session, &bad_csrf)
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(users::list_tokens(&fx.hub, "alice").await.unwrap().len(), 1);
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

    let visibility = |token: &str, value: &str| {
        form(&[
            ("csrf", token),
            ("action", "visibility"),
            ("expected_id", &repo.id),
            ("visibility", value),
        ])
    };
    let bad_visibility = visibility(&csrf, MARKUP);
    let response = fx
        .request(Method::POST, path, &session, &bad_visibility)
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let page = text(response).await;
    assert!(page.contains("role=\"alert\">Choose public or private visibility."));
    assert!(page.contains("value=\"public\" checked"));
    assert!(!page.contains("value=\"private\" checked"));
    assert!(!page.contains(MARKUP));
    assert!(!page.contains(ESCAPED));
    assert!(!page.contains("Measured Git storage"));
    assert!(
        !fx.hub
            .db
            .repo_by_id(&repo.id)
            .await
            .unwrap()
            .unwrap()
            .private
    );

    let bad_csrf = visibility("bogus", "private");
    assert_eq!(
        fx.request(Method::POST, path, &session, &bad_csrf)
            .await
            .status(),
        StatusCode::FORBIDDEN
    );

    let (bob_session, bob_csrf) = fx.login("bob").await;
    let denied = visibility(&bob_csrf, "private");
    assert_eq!(
        fx.request(Method::POST, path, &bob_session, &denied)
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    assert!(
        !fx.hub
            .db
            .repo_by_id(&repo.id)
            .await
            .unwrap()
            .unwrap()
            .private
    );

    let valid = visibility(&csrf, "private");
    let response = fx.request(Method::POST, path, &session, &valid).await;
    assert_eq!(response.status(), StatusCode::SEE_OTHER);
    assert_eq!(response.headers()[header::LOCATION].to_str().unwrap(), path);
    assert!(
        fx.hub
            .db
            .repo_by_id(&repo.id)
            .await
            .unwrap()
            .unwrap()
            .private
    );

    let response = fx.request(Method::GET, path, &bob_session, "").await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert!(!text(response).await.contains("Save visibility"));
    let response = fx.request(Method::GET, path, &session, "").await;
    assert_eq!(response.status(), StatusCode::OK);
    let page = text(response).await;
    assert!(page.contains("value=\"private\" checked"));
    assert!(!page.contains("role=\"alert\""));
    for (copy, route) in [
        ("POST /api/repos/move", Route::ReposMove),
        ("DELETE /api/repos/delete", Route::ReposDelete),
        (
            "PUT /api/models/&lt;id&gt;/settings",
            Route::Settings {
                repo_type: RepoType::Model,
                id: RepoId::parse("alice/demo").unwrap(),
            },
        ),
        (
            "PUT /api/datasets/&lt;id&gt;/settings",
            Route::Settings {
                repo_type: RepoType::Dataset,
                id: RepoId::parse("alice/demo").unwrap(),
            },
        ),
    ] {
        assert!(page.contains(copy));
        let (_, api_path) = copy.split_once(' ').unwrap();
        assert_eq!(parse(&api_path.replace("&lt;id&gt;", "alice/demo")), route);
    }
}

#[tokio::test]
async fn mirror_planner_validates_inline_and_preserves_safe_fields() {
    let fx = Fixture::start().await;
    let (session, csrf) = fx.login("alice").await;

    let bad_repo = form(&[
        ("csrf", &csrf),
        ("repo", MARKUP),
        ("type", "dataset"),
        ("endpoint", OTHER_ENDPOINT),
        ("local", "alice/local"),
        ("revisions", "refs/tags/v1"),
        ("include", "*.bin"),
        ("exclude", MARKUP),
    ]);
    let response = fx
        .request(Method::POST, "/admin/mirrors/preview", &session, &bad_repo)
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let page = text(response).await;
    assert!(page.contains("role=\"alert\">Enter a valid upstream repository ID"));
    assert!(page.contains(&format!("value=\"{ESCAPED}\"")));
    assert!(page.contains(&format!("{ESCAPED}</textarea>")));
    assert!(!page.contains(MARKUP));
    assert!(page.contains("value=\"dataset\" selected"));
    assert!(page.contains(&format!("value=\"{OTHER_ENDPOINT}\" selected")));
    assert!(!page.contains(&format!("value=\"{ENDPOINT}\" selected")));
    assert!(page.contains("value=\"alice/local\""));
    assert!(page.contains("refs/tags/v1"));
    assert!(page.contains("*.bin"));
    assert!(!page.contains("name=\"draft\""));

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
    assert!(page.contains("value=\"\" selected disabled>Choose a type"));
    assert!(page.contains("value=\"acme/demo\""));
    assert!(page.contains("value=\"alice/local\""));

    let bad_local = form(&[
        ("csrf", &csrf),
        ("repo", "acme/demo"),
        ("endpoint", OTHER_ENDPOINT),
        ("local", "too/many/segments"),
    ]);
    let response = fx
        .request(Method::POST, "/admin/mirrors/preview", &session, &bad_local)
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let page = text(response).await;
    assert!(page.contains("role=\"alert\">Enter a valid local repository ID"));
    assert!(page.contains("value=\"too/many/segments\""));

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
    assert!(page.contains("value=\"\" selected disabled>Choose an upstream"));
    assert!(page.contains("value=\"acme/demo\""));
    assert!(!page.contains("evil.test"));
    assert!(!page.contains("name=\"draft\""));

    let bad_csrf = form(&[
        ("csrf", "bogus"),
        ("repo", "acme/demo"),
        ("type", "model"),
        ("endpoint", ENDPOINT),
    ]);
    assert_eq!(
        fx.request(Method::POST, "/admin/mirrors/preview", &session, &bad_csrf)
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    assert!(fx.hub.db.list_mirrors().await.unwrap().is_empty());
    assert_eq!(fx.hub.db.queued_job_count(None).await.unwrap(), 0);
}
