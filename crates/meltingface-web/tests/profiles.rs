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

const PASSWORD: &str = "test-password";

struct Fixture {
    _temp: tempfile::TempDir,
    hub: Arc<Hub>,
    router: axum::Router,
}

impl Fixture {
    async fn start() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let hub = Arc::new(
            Hub::open(&Config {
                data_dir: temp.path().join("hub"),
                ..Config::default()
            })
            .await
            .unwrap(),
        );
        for name in ["alice", "bob", "carol"] {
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

    async fn create_repo(&self, id: &str, kind: RepoType, private: bool, updated: i64) {
        let repo_id = RepoId::parse(id).unwrap();
        let repo = self
            .hub
            .create_repo(None, kind, &repo_id, private, "main")
            .await
            .unwrap();
        self.hub
            .db
            .bump_repo_updated_at(&repo.id, Some(updated))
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

fn count(haystack: &str, needle: &str) -> usize {
    haystack.match_indices(needle).count()
}

#[tokio::test]
async fn profile_edit_persists_escaped_fields_and_safe_markdown() {
    let fx = Fixture::start().await;
    users::create_org(&fx.hub, "team").await.unwrap();
    let (session, csrf) = fx.login("alice").await;

    let edit = fx.get("/users/alice/edit", &session).await;
    assert_eq!(edit.status(), StatusCode::OK);
    let edit_page = text(edit).await;
    assert!(edit_page.contains("name=\"display_name\""));
    assert!(edit_page.contains("name=\"readme\""));
    assert!(edit_page.contains(&format!("name=\"csrf\" value=\"{csrf}\"")));

    let bad_csrf = form(&[
        ("csrf", "bogus"),
        ("display_name", "Alice"),
        ("bio", "hello"),
        ("website", "https://example.com"),
        ("location", "Sydney"),
        ("readme", "# Hi"),
    ]);
    assert_eq!(
        fx.request(Method::POST, "/users/alice/edit", &session, &bad_csrf)
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    assert!(fx
        .hub
        .db
        .user_by_name("alice")
        .await
        .unwrap()
        .unwrap()
        .display_name
        .is_none());

    let bad_website = form(&[
        ("csrf", &csrf),
        ("display_name", "Alice Edited"),
        ("bio", "hello"),
        ("website", "javascript:alert(1)"),
        ("location", "Sydney"),
        ("readme", "# Hi"),
    ]);
    let response = fx
        .request(Method::POST, "/users/alice/edit", &session, &bad_website)
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let page = text(response).await;
    assert!(page.contains("role=\"alert\">Enter a website starting with http:// or https://."));
    assert!(page.contains("value=\"javascript:alert(1)\""));
    let unchanged = fx.hub.db.user_by_name("alice").await.unwrap().unwrap();
    assert!(unchanged.website.is_none());
    assert!(unchanged.display_name.is_none());

    let markup = "demo\"><tag>&";
    let escaped = "demo&#34;&#62;&#60;tag&#62;&#38;";
    let readme = "# About Alice\n\n**Hello**\n\n<script>steal()</script>\n\n\
                  [bad](javascript:alert(1))\n\n<img src=x onerror=steal()>";
    let valid = form(&[
        ("csrf", &csrf),
        ("display_name", markup),
        ("bio", &format!("Bio <b>{markup}</b>")),
        ("website", "https://example.com/docs?q=1&x=2"),
        ("location", &format!("Loc {markup}")),
        ("readme", readme),
    ]);
    let response = fx
        .request(Method::POST, "/users/alice/edit", &session, &valid)
        .await;
    assert_eq!(response.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        response.headers()[header::LOCATION].to_str().unwrap(),
        "/users/alice"
    );

    let saved = fx.hub.db.user_by_name("alice").await.unwrap().unwrap();
    let expected_bio = format!("Bio <b>{markup}</b>");
    let expected_location = format!("Loc {markup}");
    assert_eq!(saved.display_name.as_deref(), Some(markup));
    assert_eq!(saved.bio.as_deref(), Some(expected_bio.as_str()));
    assert_eq!(
        saved.website.as_deref(),
        Some("https://example.com/docs?q=1&x=2")
    );
    assert_eq!(saved.location.as_deref(), Some(expected_location.as_str()));
    assert_eq!(saved.readme, readme);

    let response = fx.get("/users/alice", "").await;
    assert_eq!(response.status(), StatusCode::OK);
    let page = text(response).await;
    assert!(page.contains(escaped), "display name should be escaped: {page}");
    assert!(!page.contains(markup), "raw markup leaked");
    assert!(page.contains("<h1>About Alice</h1>"));
    assert!(page.contains("<strong>Hello</strong>"));
    assert!(page.contains("https://example.com/docs?q=1"));
    assert!(page.contains("Sign in to follow"));
    for banned in [
        "<script>steal()",
        "<img src=x",
        "onerror",
        "javascript:",
        "demo\"><tag>&",
    ] {
        assert!(!page.contains(banned), "{banned} leaked: {page}");
    }

    let (bob_session, bob_csrf) = fx.login("bob").await;
    let forbidden = form(&[
        ("csrf", &bob_csrf),
        ("display_name", "Hijacked"),
        ("readme", "# nope"),
    ]);
    assert_eq!(
        fx.request(Method::POST, "/users/alice/edit", &bob_session, &forbidden)
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        fx.get("/users/alice/edit", &bob_session).await.status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        fx.hub
            .db
            .user_by_name("alice")
            .await
            .unwrap()
            .unwrap()
            .display_name
            .as_deref(),
        Some(markup)
    );

    // The settings alias edits only the logged-in account, never another user.
    let own = fx.get("/settings/profile", &session).await;
    assert_eq!(own.status(), StatusCode::OK);
    let own_page = text(own).await;
    assert!(own_page.contains("Edit profile"));
    assert!(own_page.contains(escaped));

    // Organizations have no user profile editing form.
    assert_eq!(
        fx.get("/users/team/edit", &session).await.status(),
        StatusCode::NOT_FOUND
    );
    let anon_edit = fx.get("/users/alice/edit", "").await;
    assert_eq!(anon_edit.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        anon_edit.headers()[header::LOCATION].to_str().unwrap(),
        "/login"
    );
}

#[tokio::test]
async fn profile_sections_split_visible_counts_and_keep_orgs_distinct() {
    let fx = Fixture::start().await;
    users::create_org(&fx.hub, "team").await.unwrap();
    fx.create_repo("alice/public-model", RepoType::Model, false, 100)
        .await;
    fx.create_repo("alice/private-model", RepoType::Model, true, 200)
        .await;
    fx.create_repo("alice/public-dataset", RepoType::Dataset, false, 300)
        .await;
    fx.create_repo("alice/private-dataset", RepoType::Dataset, true, 400)
        .await;
    fx.create_repo("bob/other-model", RepoType::Model, false, 500)
        .await;
    fx.create_repo("team/org-model", RepoType::Model, false, 100)
        .await;
    fx.create_repo("team/org-dataset", RepoType::Dataset, false, 200)
        .await;
    fx.create_repo("team/org-private", RepoType::Model, true, 300)
        .await;

    let response = fx.get("/users/alice", "").await;
    assert_eq!(response.status(), StatusCode::OK);
    let page = text(response).await;
    assert!(page.contains("User · joined"));
    assert!(page.contains("Models <span class=\"profile-count\">1</span>"));
    assert!(page.contains("Datasets <span class=\"profile-count\">1</span>"));
    assert!(page.contains("/alice/public-model"));
    assert!(page.contains("/datasets/alice/public-dataset"));
    assert!(page.contains("/search?q=alice&amp;kind=model"));
    assert!(page.contains("/search?q=alice&amp;kind=dataset"));
    for hidden in [
        "private-model",
        "private-dataset",
        "other-model",
    ] {
        assert!(!page.contains(hidden), "{hidden} leaked to anonymous viewer");
    }
    assert!(!page.contains("action=\"/users/alice/follow\""));
    assert!(page.contains("Sign in to follow"));

    // The owner can see their own private repositories in the same viewer-safe
    // sections, with counts matching the visible cards.
    let (alice_session, _) = fx.login("alice").await;
    let own = text(fx.get("/users/alice", &alice_session).await).await;
    assert!(own.contains("Models <span class=\"profile-count\">2</span>"));
    assert!(own.contains("Datasets <span class=\"profile-count\">2</span>"));
    assert!(own.contains("private-model"));
    assert!(own.contains("private-dataset"));
    assert!(own.contains("Edit profile"));
    assert!(!own.contains("action=\"/users/alice/follow\""));

    // The paginated repository list uses the same viewer visibility.
    let repos = text(fx.get("/users/alice/repositories", "").await).await;
    assert!(repos.contains("Repositories"));
    assert!(repos.contains("/alice/public-model"));
    assert!(repos.contains("/datasets/alice/public-dataset"));
    assert!(!repos.contains("private-model"));
    assert!(!repos.contains("other-model"));

    let (bob_session, _) = fx.login("bob").await;
    let other = text(fx.get("/users/alice", &bob_session).await).await;
    assert!(other.contains("Models <span class=\"profile-count\">1</span>"));
    assert!(other.contains("Datasets <span class=\"profile-count\">1</span>"));
    assert!(other.contains("action=\"/users/alice/follow\""));
    assert!(!other.contains("private-model"));

    // Organizations reuse the split sections and browse links but are never
    // presented as followable/editable user profiles.
    let org = fx.get("/users/team", "").await;
    assert_eq!(org.status(), StatusCode::OK);
    let org = text(org).await;
    assert!(org.contains("Organization · joined"));
    assert!(org.contains("Models <span class=\"profile-count\">1</span>"));
    assert!(org.contains("Datasets <span class=\"profile-count\">1</span>"));
    assert!(org.contains("/team/org-model"));
    assert!(org.contains("/datasets/team/org-dataset"));
    assert!(org.contains("/search?q=team&amp;kind=model"));
    assert!(!org.contains("org-private"));
    assert!(!org.contains("/users/team/follow"));
    assert!(!org.contains("/users/team/followers"));
    assert!(!org.contains("Edit profile"));
    assert_eq!(
        fx.get("/users/team/followers", "").await.status(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn follow_requires_auth_and_csrf_is_idempotent_and_excludes_disabled() {
    let fx = Fixture::start().await;
    users::create_org(&fx.hub, "team").await.unwrap();
    let alice = fx.hub.db.user_by_name("alice").await.unwrap().unwrap();
    let bob = fx.hub.db.user_by_name("bob").await.unwrap().unwrap();
    let carol = fx.hub.db.user_by_name("carol").await.unwrap().unwrap();

    let anon = fx
        .request(
            Method::POST,
            "/users/alice/follow",
            "",
            &form(&[("csrf", "bogus")]),
        )
        .await;
    assert_eq!(anon.status(), StatusCode::FORBIDDEN);
    assert!(!fx.hub.db.is_following(bob.id, alice.id).await.unwrap());

    let (bob_session, bob_csrf) = fx.login("bob").await;
    let bad_csrf = fx
        .request(
            Method::POST,
            "/users/alice/follow",
            &bob_session,
            &form(&[("csrf", "bogus")]),
        )
        .await;
    assert_eq!(bad_csrf.status(), StatusCode::FORBIDDEN);
    assert!(!fx.hub.db.is_following(bob.id, alice.id).await.unwrap());

    let followed = fx
        .request(
            Method::POST,
            "/users/alice/follow",
            &bob_session,
            &form(&[("csrf", &bob_csrf)]),
        )
        .await;
    assert_eq!(followed.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        followed.headers()[header::LOCATION].to_str().unwrap(),
        "/users/alice"
    );
    assert!(fx.hub.db.is_following(bob.id, alice.id).await.unwrap());
    assert_eq!(
        fx.hub.db.follow_counts(alice.id).await.unwrap(),
        (1, 0)
    );
    assert_eq!(fx.hub.db.follow_counts(bob.id).await.unwrap(), (0, 1));

    // Following again is a no-op, not a duplicate or an error.
    let again = fx
        .request(
            Method::POST,
            "/users/alice/follow",
            &bob_session,
            &form(&[("csrf", &bob_csrf)]),
        )
        .await;
    assert_eq!(again.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        fx.hub.db.follow_counts(alice.id).await.unwrap(),
        (1, 0)
    );

    let profile = text(fx.get("/users/alice", &bob_session).await).await;
    assert!(profile.contains("action=\"/users/alice/unfollow\""));
    assert!(profile.contains(">Unfollow</button>"));
    assert!(profile.contains("<strong>1</strong> followers"));

    let followers = fx.get("/users/alice/followers", &bob_session).await;
    assert_eq!(followers.status(), StatusCode::OK);
    let followers = text(followers).await;
    assert!(followers.contains("href=\"/users/bob\""));
    assert!(followers.contains("1 total"));

    let following = fx.get("/users/bob/following", "").await;
    assert_eq!(following.status(), StatusCode::OK);
    let following = text(following).await;
    assert!(following.contains("href=\"/users/alice\""));

    // Self-follow is rejected server-side and never stored.
    let (alice_session, alice_csrf) = fx.login("alice").await;
    let self_follow = fx
        .request(
            Method::POST,
            "/users/alice/follow",
            &alice_session,
            &form(&[("csrf", &alice_csrf)]),
        )
        .await;
    assert_eq!(self_follow.status(), StatusCode::BAD_REQUEST);
    assert!(!fx.hub.db.is_following(alice.id, alice.id).await.unwrap());
    let own = text(fx.get("/users/alice", &alice_session).await).await;
    assert!(!own.contains("action=\"/users/alice/follow\""));
    assert!(!own.contains("action=\"/users/alice/unfollow\""));

    // Unfollow needs CSRF too and is idempotent.
    let bad_unfollow = fx
        .request(
            Method::POST,
            "/users/alice/unfollow",
            &bob_session,
            &form(&[("csrf", "bogus")]),
        )
        .await;
    assert_eq!(bad_unfollow.status(), StatusCode::FORBIDDEN);
    assert!(fx.hub.db.is_following(bob.id, alice.id).await.unwrap());

    let unfollowed = fx
        .request(
            Method::POST,
            "/users/alice/unfollow",
            &bob_session,
            &form(&[("csrf", &bob_csrf)]),
        )
        .await;
    assert_eq!(unfollowed.status(), StatusCode::SEE_OTHER);
    assert!(!fx.hub.db.is_following(bob.id, alice.id).await.unwrap());
    assert_eq!(
        fx.hub.db.follow_counts(alice.id).await.unwrap(),
        (0, 0)
    );
    let again = fx
        .request(
            Method::POST,
            "/users/alice/unfollow",
            &bob_session,
            &form(&[("csrf", &bob_csrf)]),
        )
        .await;
    assert_eq!(again.status(), StatusCode::SEE_OTHER);
    assert!(!fx.hub.db.is_following(bob.id, alice.id).await.unwrap());

    // Organizations are not followable targets.
    assert_eq!(
        fx.request(
            Method::POST,
            "/users/team/follow",
            &bob_session,
            &form(&[("csrf", &bob_csrf)]),
        )
        .await
        .status(),
        StatusCode::NOT_FOUND
    );

    // Disabled accounts are hidden from profiles, follow targets and counts.
    fx.hub.db.set_user_disabled(carol.id, true).await.unwrap();
    assert_eq!(fx.get("/users/carol", "").await.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        fx.request(
            Method::POST,
            "/users/carol/follow",
            &bob_session,
            &form(&[("csrf", &bob_csrf)]),
        )
        .await
        .status(),
        StatusCode::NOT_FOUND
    );

    assert!(fx.hub.db.follow_user(bob.id, alice.id).await.unwrap());
    assert_eq!(
        fx.hub.db.follow_counts(alice.id).await.unwrap(),
        (1, 0)
    );
    fx.hub.db.set_user_disabled(bob.id, true).await.unwrap();
    assert_eq!(
        fx.hub.db.follow_counts(alice.id).await.unwrap(),
        (0, 0)
    );
    let anon_profile = text(fx.get("/users/alice", "").await).await;
    assert!(anon_profile.contains("<strong>0</strong> followers"));
    let followers = text(fx.get("/users/alice/followers", "").await).await;
    assert!(!followers.contains("href=\"/users/bob\""));
    assert!(followers.contains("No followers yet."));
    assert_eq!(
        fx.request(
            Method::POST,
            "/users/alice/follow",
            &bob_session,
            &form(&[("csrf", &bob_csrf)]),
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn followers_and_following_paginate_with_real_totals() {
    let fx = Fixture::start().await;
    let alice = fx.hub.db.user_by_name("alice").await.unwrap().unwrap();
    for index in 0..31 {
        let fan = fx
            .hub
            .db
            .create_user(&format!("fan{index:02}"), None, None, false)
            .await
            .unwrap();
        assert!(fx.hub.db.follow_user(alice.id, fan.id).await.unwrap());
        assert!(fx.hub.db.follow_user(fan.id, alice.id).await.unwrap());
    }
    assert_eq!(
        fx.hub.db.follow_counts(alice.id).await.unwrap(),
        (31, 31)
    );

    let first = text(fx.get("/users/alice/following?page=1", "").await).await;
    assert!(first.contains("31 total"));
    assert_eq!(count(&first, "class=\"profile-user-row\""), 30);
    assert!(first.contains("href=\"/users/fan"));
    assert!(first.contains("href=\"/users/alice/following?page=2\""));
    assert!(first.contains("rel=\"next\""));

    let second = text(fx.get("/users/alice/following?page=2", "").await).await;
    assert!(second.contains("31 total"));
    assert_eq!(count(&second, "class=\"profile-user-row\""), 1);
    assert!(second.contains("href=\"/users/fan"));
    assert!(second.contains("href=\"/users/alice/following?page=1\""));
    assert!(second.contains("rel=\"prev\""));
    assert!(
        first.contains("/users/fan00") || second.contains("/users/fan00"),
        "both pages should cover all rows"
    );
    assert!(first.contains("/users/fan30") || second.contains("/users/fan30"));

    let followers = text(fx.get("/users/alice/followers", "").await).await;
    assert!(followers.contains("31 total"));
    assert_eq!(count(&followers, "class=\"profile-user-row\""), 30);
    assert!(followers.contains("href=\"/users/alice/followers?page=2\""));
    let followers_page2 = text(fx.get("/users/alice/followers?page=2", "").await).await;
    assert_eq!(count(&followers_page2, "class=\"profile-user-row\""), 1);
    assert!(followers_page2.contains("href=\"/users/fan"));
}
