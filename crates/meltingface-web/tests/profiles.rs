use std::sync::Arc;

use axum::body::{to_bytes, Body};
use axum::extract::Request;
use axum::http::{header, Method, StatusCode};
use axum::response::Response;
use meltingface_api::AppState;
use meltingface_auth::AuthConfig;
use meltingface_core::{Config, RepoId, RepoType};
use meltingface_db::{NamespaceKind, NewRepo, OrgRole};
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

fn assert_sidebar_first(page: &str) {
    let sidebar = page
        .find("<aside class=\"profile-side\"")
        .expect("profile sidebar");
    let main = page
        .find("<div class=\"profile-main\"")
        .expect("profile main column");
    assert!(
        sidebar < main,
        "profile identity should come before the main column"
    );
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
                  [bad](javascript:alert(1)) [jump](#about-alice) [bare](README.md)\n\n\
                  <img src=x onerror=steal()>";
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
    assert_sidebar_first(&page);
    assert!(
        page.contains(escaped),
        "display name should be escaped: {page}"
    );
    assert!(!page.contains(markup), "raw markup leaked");
    assert!(page.contains("<h1 id=\"readme-about-alice\">About Alice</h1>"));
    assert!(page.contains("class=\"markdown readme-body\" hx-disable"));
    assert!(!page.contains("class=\"readme-file\""));
    assert!(page.contains("<strong>Hello</strong>"));
    assert!(page.contains("href=\"#readme-about-alice\""));
    assert!(!page.contains("href=\"README.md\""));
    assert!(page.contains("href=\"https://example.com/docs?q=1&#38;x=2\""));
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

    for tab in ["repositories", "followers", "following"] {
        let url = format!("/users/alice/{tab}");
        let response = fx.get(&url, "").await;
        assert_eq!(response.status(), StatusCode::OK);
        let tab_page = text(response).await;
        assert_sidebar_first(&tab_page);
        assert!(tab_page.contains(&format!("href=\"{url}\" aria-current=\"page\"")));
        assert!(!tab_page.contains("profile-overview"));
        assert!(!tab_page.contains("No overview yet."));
        assert!(!tab_page.contains("readme-about-alice"));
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
    fx.create_repo("ALICE/public-model", RepoType::Model, false, 100)
        .await;
    fx.create_repo("alice/private-model", RepoType::Model, true, 200)
        .await;
    fx.create_repo("alice/public-dataset", RepoType::Dataset, false, 300)
        .await;
    fx.create_repo("alice/private-dataset", RepoType::Dataset, true, 400)
        .await;
    fx.create_repo("bob/alice-other-model", RepoType::Model, false, 500)
        .await;
    fx.create_repo("team/org-model", RepoType::Model, false, 100)
        .await;
    fx.create_repo("team/org-dataset", RepoType::Dataset, false, 200)
        .await;
    fx.create_repo("team/org-private", RepoType::Model, true, 300)
        .await;
    fx.create_repo("alice-else/near-owner", RepoType::Model, false, 500)
        .await;
    fx.create_repo("alice", RepoType::Model, false, 500).await;

    let response = fx.get("/users/aLiCe", "").await;
    assert_eq!(response.status(), StatusCode::OK);
    let page = text(response).await;
    assert!(page.contains("User · joined"));
    assert!(page.contains("<h1>alice</h1>"));
    assert!(page.contains("aria-hidden=\"true\">AL</span>"));
    assert!(page.contains("No overview yet."));
    assert!(page.contains("Models <span class=\"profile-count\">1</span>"));
    assert!(page.contains("Datasets <span class=\"profile-count\">1</span>"));
    assert!(page.contains("/ALICE/public-model"));
    assert!(page.contains("/datasets/alice/public-dataset"));
    assert!(page.contains("/users/alice/repositories?kind=model"));
    assert!(page.contains("/users/alice/repositories?kind=dataset"));
    for hidden in [
        "private-model",
        "private-dataset",
        "other-model",
        "near-owner",
    ] {
        assert!(
            !page.contains(hidden),
            "{hidden} leaked to anonymous viewer"
        );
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
    assert!(repos.contains("/ALICE/public-model"));
    assert!(repos.contains("/datasets/alice/public-dataset"));
    assert!(!repos.contains("private-model"));
    assert!(!repos.contains("other-model"));
    assert_eq!(count(&repos, "class=\"repo-card\""), 2);

    let models = text(fx.get("/users/alice/repositories?kind=model", "").await).await;
    assert!(models.contains("/ALICE/public-model"));
    assert_eq!(count(&models, "class=\"repo-card\""), 1);
    for hidden in [
        "private-model",
        "alice-other-model",
        "public-dataset",
        "near-owner",
    ] {
        assert!(
            !models.contains(hidden),
            "{hidden} leaked into exact owner/list type"
        );
    }
    let datasets = text(fx.get("/users/alice/repositories?kind=dataset", "").await).await;
    assert!(datasets.contains("/datasets/alice/public-dataset"));
    assert_eq!(count(&datasets, "class=\"repo-card\""), 1);

    let (bob_session, _) = fx.login("bob").await;
    let other = text(fx.get("/users/alice", &bob_session).await).await;
    assert!(other.contains("Models <span class=\"profile-count\">1</span>"));
    assert!(other.contains("Datasets <span class=\"profile-count\">1</span>"));
    assert!(other.contains("action=\"/users/alice/follow\""));
    assert!(!other.contains("private-model"));

    // Organizations reuse the split sections and browse links but are never
    // presented as followable/editable user profiles.
    let org = fx.get("/organizations/TEAM", "").await;
    assert_eq!(org.status(), StatusCode::OK);
    let org = text(org).await;
    assert!(org.contains("Organization · joined"));
    assert!(org.contains("Models <span class=\"profile-count\">1</span>"));
    assert!(org.contains("Datasets <span class=\"profile-count\">1</span>"));
    assert!(org.contains("/team/org-model"));
    assert!(org.contains("/datasets/team/org-dataset"));
    assert!(org.contains("/users/team/repositories?kind=model"));
    assert!(!org.contains("org-private"));
    assert!(!org.contains("/users/team/follow"));
    assert!(!org.contains("/users/team/followers"));
    assert!(!org.contains("Edit profile"));
    assert_eq!(
        fx.get("/users/team/followers", "").await.status(),
        StatusCode::NOT_FOUND
    );
    let url = "/users/team/repositories?kind=model";
    let outsider = text(fx.get(url, &bob_session).await).await;
    assert!(outsider.contains("/team/org-model"));
    assert!(!outsider.contains("org-private"));
    let team = fx.hub.db.org_by_name("team").await.unwrap().unwrap();
    let bob = fx.hub.db.user_by_name("bob").await.unwrap().unwrap();
    fx.hub
        .db
        .add_org_member(team.id, bob.id, OrgRole::Read)
        .await
        .unwrap();
    let member = text(fx.get("/users/team", &bob_session).await).await;
    assert!(member.contains("Models <span class=\"profile-count\">2</span>"));
    assert!(member.contains("/team/org-private"));
    assert!(!member.contains("/users/team/follow"));
    assert!(text(fx.get(url, &bob_session).await)
        .await
        .contains("/team/org-private"));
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
    let (_, carol_csrf) = fx.login("carol").await;
    let bad_csrf = fx
        .request(
            Method::POST,
            "/users/alice/follow",
            &bob_session,
            &form(&[("csrf", &carol_csrf)]),
        )
        .await;
    assert_eq!(bad_csrf.status(), StatusCode::FORBIDDEN);
    assert!(!fx.hub.db.is_following(bob.id, alice.id).await.unwrap());

    for method in [Method::GET, Method::HEAD] {
        assert_eq!(
            fx.request(method, "/users/alice/follow", &bob_session, "")
                .await
                .status(),
            StatusCode::NOT_FOUND
        );
    }
    assert!(!fx.hub.db.is_following(bob.id, alice.id).await.unwrap());

    let carol_id = carol.id.to_string();
    let follow_form = form(&[
        ("csrf", &bob_csrf),
        ("follower_id", &carol_id),
        ("followee_id", &carol_id),
    ]);
    let (first, second) = tokio::join!(
        fx.request(
            Method::POST,
            "/users/ALICE/follow",
            &bob_session,
            &follow_form
        ),
        fx.request(
            Method::POST,
            "/users/alice/follow",
            &bob_session,
            &follow_form
        ),
    );
    for followed in [first, second] {
        assert_eq!(followed.status(), StatusCode::SEE_OTHER);
        assert_eq!(followed.headers()[header::LOCATION], "/users/alice");
    }
    assert!(fx.hub.db.is_following(bob.id, alice.id).await.unwrap());
    assert!(!fx.hub.db.is_following(carol.id, alice.id).await.unwrap());
    assert!(!fx.hub.db.is_following(bob.id, carol.id).await.unwrap());
    assert_eq!(fx.hub.db.follow_counts(alice.id).await.unwrap(), (1, 0));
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
    assert_eq!(fx.hub.db.follow_counts(alice.id).await.unwrap(), (1, 0));

    let profile = text(fx.get("/users/alice", &bob_session).await).await;
    assert!(profile.contains("action=\"/users/alice/unfollow\""));
    assert!(profile.contains(">Unfollow</button>"));
    assert!(profile.contains("<strong>1</strong> followers"));

    let followers = fx.get("/users/alice/followers", "").await;
    assert_eq!(followers.status(), StatusCode::OK);
    let followers = text(followers).await;
    assert!(followers.contains("class=\"profile-user-link\" href=\"/users/bob\""));
    assert!(followers.contains("1 total"));

    let following = fx.get("/users/bob/following", "").await;
    assert_eq!(following.status(), StatusCode::OK);
    let following = text(following).await;
    assert!(following.contains("class=\"profile-user-link\" href=\"/users/alice\""));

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
    assert_eq!(
        fx.get("/users/alice/unfollow", &bob_session).await.status(),
        StatusCode::NOT_FOUND
    );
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
    assert_eq!(fx.hub.db.follow_counts(alice.id).await.unwrap(), (0, 0));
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
    assert!(fx.hub.db.follow_user(alice.id, carol.id).await.unwrap());
    fx.hub.db.set_user_disabled(carol.id, true).await.unwrap();
    assert_eq!(
        fx.get("/users/carol", "").await.status(),
        StatusCode::NOT_FOUND
    );
    let following = text(fx.get("/users/alice/following", "").await).await;
    assert!(following.contains("0 total"));
    assert!(!following.contains("/users/carol"));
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
    assert_eq!(fx.hub.db.follow_counts(alice.id).await.unwrap(), (1, 0));
    fx.hub.db.set_user_disabled(bob.id, true).await.unwrap();
    assert_eq!(fx.hub.db.follow_counts(alice.id).await.unwrap(), (0, 0));
    let anon_profile = text(fx.get("/users/alice", "").await).await;
    assert!(anon_profile.contains("<strong>0</strong> followers"));
    let followers = text(fx.get("/users/alice/followers", "").await).await;
    assert!(!followers.contains("href=\"/users/bob\""));
    assert!(followers.contains("No followers yet."));
    assert!(matches!(
        fx.hub.db.unfollow_user(bob.id, alice.id).await,
        Err(meltingface_db::DbError::NotFound)
    ));
    assert!(matches!(
        fx.hub.db.follow_user(bob.id, carol.id).await,
        Err(meltingface_db::DbError::NotFound)
    ));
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
    fx.hub.db.set_user_disabled(bob.id, false).await.unwrap();
    assert!(fx.hub.db.is_following(bob.id, alice.id).await.unwrap());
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
    assert_eq!(fx.hub.db.follow_counts(alice.id).await.unwrap(), (31, 31));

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
    for index in 0..31 {
        let link = format!("href=\"/users/fan{index:02}\"");
        assert_eq!(count(&first, &link) + count(&second, &link), 1, "{link}");
    }

    let followers = text(fx.get("/users/alice/followers", "").await).await;
    assert!(followers.contains("31 total"));
    assert_eq!(count(&followers, "class=\"profile-user-row\""), 30);
    assert!(followers.contains("href=\"/users/alice/followers?page=2\""));
    let followers_page2 = text(fx.get("/users/alice/followers?page=2", "").await).await;
    assert_eq!(count(&followers_page2, "class=\"profile-user-row\""), 1);
    assert!(followers_page2.contains("href=\"/users/fan"));

    for path in [
        "/users/alice/following?page=-1",
        "/users/alice/followers?page=1&page=2",
    ] {
        assert_eq!(
            fx.get(path, "").await.status(),
            StatusCode::BAD_REQUEST,
            "{path}"
        );
    }
    let overflow = text(fx.get("/users/alice/following?page=3", "").await).await;
    assert!(overflow.contains("31 total"));
    assert!(overflow.contains("No accounts on this page."));
}

#[tokio::test]
async fn repository_previews_count_all_visible_rows_and_filtered_pagers_keep_scope() {
    let fx = Fixture::start().await;
    for index in 0..31 {
        let repo = fx
            .hub
            .db
            .create_repo(&NewRepo::new(
                RepoType::Model,
                &RepoId::parse(&format!("alice/model-{index:02}")).unwrap(),
                false,
            ))
            .await
            .unwrap();
        fx.hub
            .db
            .bump_repo_updated_at(&repo.id, Some(index))
            .await
            .unwrap();
    }
    let disabled = fx
        .hub
        .db
        .create_repo(&NewRepo::new(
            RepoType::Model,
            &RepoId::parse("alice/disabled-model").unwrap(),
            false,
        ))
        .await
        .unwrap();
    fx.hub
        .db
        .update_repo_settings(&disabled.id, None, None, Some(true))
        .await
        .unwrap();
    fx.create_repo("alice/extra-dataset", RepoType::Dataset, false, 100)
        .await;

    let overview = text(fx.get("/users/alice", "").await).await;
    assert!(overview.contains("Models <span class=\"profile-count\">31</span>"));
    assert_eq!(count(&overview, "class=\"repo-card\""), 7);
    assert!(overview.contains("/alice/model-30"));
    assert!(!overview.contains("/alice/model-00"));
    assert!(!overview.contains("disabled-model"));

    let first = text(fx.get("/users/alice/repositories?kind=model", "").await).await;
    let second = text(
        fx.get("/users/alice/repositories?kind=model&page=2", "")
            .await,
    )
    .await;
    assert_eq!(count(&first, "class=\"repo-card\""), 30);
    assert_eq!(count(&second, "class=\"repo-card\""), 1);
    assert!(first.contains("href=\"/users/alice/repositories?kind=model&#38;page=2\" rel=\"next\""));
    assert!(
        second.contains("href=\"/users/alice/repositories?kind=model&#38;page=1\" rel=\"prev\"")
    );
    assert!(second.contains("/alice/model-00"));
    assert!(!first.contains("/alice/model-00"));
    assert!(!first.contains("disabled-model"));
    assert!(!first.contains("extra-dataset"));

    let old_link = fx.get("/users/ALICE?page=2", "").await;
    assert_eq!(old_link.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        old_link.headers()[header::LOCATION],
        "/users/alice/repositories?page=2"
    );
    for path in [
        "/users/alice?page=bad",
        "/users/alice/repositories?kind=space",
        "/users/alice/repositories?kind=model&kind=dataset",
        "/users/alice/repositories?page=4294967296",
    ] {
        assert_eq!(
            fx.get(path, "").await.status(),
            StatusCode::BAD_REQUEST,
            "{path}"
        );
    }
    let empty = text(
        fx.get("/users/alice/repositories?kind=model&page=3", "")
            .await,
    )
    .await;
    assert!(empty.contains("No repositories on this page."));
}

#[tokio::test]
async fn ownerless_namespace_still_lists_repositories_but_has_no_account_features() {
    let fx = Fixture::start().await;
    fx.hub
        .db
        .create_namespace("Import.Old", NamespaceKind::User, i64::MAX)
        .await
        .unwrap();
    fx.create_repo("import.old/model", RepoType::Model, false, 100)
        .await;
    let response = fx.get("/users/IMPORT%2EOLD", "").await;
    assert_eq!(response.status(), StatusCode::OK);
    let page = text(response).await;
    assert!(page.contains("<h1>Import.Old</h1>"));
    assert!(page.contains("/import.old/model"));
    assert!(page.contains("href=\"/users/Import.Old/repositories?kind=model\""));
    assert!(!page.contains("Sign in to follow"));
    for suffix in ["edit", "followers", "following"] {
        let path = format!("/users/Import.Old/{suffix}");
        assert_eq!(
            fx.get(&path, "").await.status(),
            StatusCode::NOT_FOUND,
            "{path}"
        );
    }
}

#[tokio::test]
async fn only_profile_edit_accepts_larger_forms_and_rejects_bad_urls() {
    let fx = Fixture::start().await;
    let (session, csrf) = fx.login("alice").await;
    let readme = "🦀".repeat(2000);
    let valid = form(&[("csrf", &csrf), ("readme", &readme), ("bio", "one\r\ntwo")]);
    assert!(valid.len() > 8 * 1024);
    for path in ["/new", "/users/bob/follow"] {
        assert_eq!(
            fx.request(Method::POST, path, &session, &valid)
                .await
                .status(),
            StatusCode::PAYLOAD_TOO_LARGE,
            "{path}"
        );
    }
    assert_eq!(
        fx.request(Method::POST, "/settings/profile", &session, &valid)
            .await
            .status(),
        StatusCode::SEE_OTHER
    );
    let saved = fx.hub.db.user_by_name("alice").await.unwrap().unwrap();
    assert_eq!(saved.readme, readme);
    assert_eq!(saved.bio.as_deref(), Some("one\ntwo"));

    for website in [
        "https://[broken",
        "https://example.com:99999",
        "https://@example.com",
        "https://example.com@other.example",
        "https://example.com\\docs",
        "https://example.com/\nfoo",
        "https:///example.com",
        "//example.com",
        "mailto:alice@example.com",
    ] {
        let data = form(&[("csrf", &csrf), ("website", website)]);
        let response = fx
            .request(Method::POST, "/users/alice/edit", &session, &data)
            .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{website:?}");
    }
    let too_long = form(&[("csrf", &csrf), ("readme", &format!("{readme}x"))]);
    let response = fx
        .request(Method::POST, "/users/alice/edit", &session, &too_long)
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert!(text(response)
        .await
        .contains("README must be at most 8000 bytes."));
    let over_body_limit = form(&[("csrf", &csrf), ("readme", &"x".repeat(48 * 1024))]);
    assert_eq!(
        fx.request(
            Method::POST,
            "/users/alice/edit",
            &session,
            &over_body_limit
        )
        .await
        .status(),
        StatusCode::PAYLOAD_TOO_LARGE
    );
    assert_eq!(
        fx.hub.db.user_by_name("alice").await.unwrap().unwrap(),
        saved
    );

    // Old/imported data also goes through the link validator on read.
    fx.hub
        .db
        .update_user_profile(saved.id, None, None, Some("javascript:alert(1)"), None, "")
        .await
        .unwrap();
    let overview = text(fx.get("/users/alice", "").await).await;
    assert!(!overview.contains("javascript:"));
    assert!(!overview.contains("<dt>Website</dt>"));
}
