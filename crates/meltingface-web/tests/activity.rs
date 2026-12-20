use std::sync::Arc;

use axum::body::{to_bytes, Body};
use axum::extract::Request;
use axum::http::{header, Method, StatusCode};
use axum::response::Response;
use meltingface_api::AppState;
use meltingface_auth::{generate_token, hash_token, AuthConfig};
use meltingface_core::{Config, RepoId, RepoType};
use meltingface_db::Repo;
use meltingface_git::{CommitBuilder, RefExpect, Signature};
use meltingface_service::{users, Hub};
use meltingface_store::{read_stream, LfsPointer};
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
        users::create_user(&hub, "admin-user", None, PASSWORD, true)
            .await
            .unwrap();
        users::create_user(&hub, "normal-user", None, PASSWORD, false)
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

    async fn send(&self, request: Request) -> Response {
        self.router.clone().oneshot(request).await.unwrap()
    }

    async fn get(&self, uri: &str, cookie: &str) -> Response {
        self.send(simple(Method::GET, uri, cookie, None)).await
    }

    async fn login(&self, username: &str) -> String {
        let page = self.get("/login", "").await;
        let session = cookie(&page);
        let csrf = hidden(&text(page).await, "csrf");
        let form = format!("csrf={csrf}&username={username}&password={PASSWORD}");
        let response = self
            .send(web_request(Method::POST, "/login", &session, &form))
            .await;
        assert_eq!(response.status(), StatusCode::SEE_OTHER);
        cookie(&response)
    }
}

fn simple(method: Method, uri: &str, cookie: &str, auth: Option<&str>) -> Request {
    let mut builder = Request::builder().method(method).uri(uri);
    if !cookie.is_empty() {
        builder = builder.header(header::COOKIE, cookie);
    }
    if let Some(auth) = auth {
        builder = builder.header(header::AUTHORIZATION, auth);
    }
    builder.body(Body::empty()).unwrap()
}

fn web_request(method: Method, uri: &str, cookie: &str, body: &str) -> Request {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded");
    if !cookie.is_empty() {
        builder = builder.header(header::COOKIE, cookie);
    }
    builder.body(Body::from(body.to_owned())).unwrap()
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

fn cookie(response: &Response) -> String {
    response.headers()[header::SET_COOKIE]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_owned()
}

fn hidden(page: &str, name: &str) -> String {
    page.split_once(&format!("name=\"{name}\" value=\""))
        .unwrap()
        .1
        .split_once('"')
        .unwrap()
        .0
        .to_owned()
}

async fn store_object(hub: &Hub, bytes: &[u8]) -> LfsPointer {
    let (oid, size) = hub
        .store
        .put_stream(
            None,
            read_stream(std::io::Cursor::new(bytes.to_vec()), 64 * 1024),
        )
        .await
        .unwrap();
    hub.db
        .upsert_lfs_object(oid.as_str(), size as i64)
        .await
        .unwrap();
    LfsPointer::new(oid, size)
}

async fn commit_files(hub: &Hub, repo: &Repo, files: &[(&str, Vec<u8>)], branch: &str) -> String {
    let mut builder = CommitBuilder::new(hub.open_git(repo).unwrap(), None);
    for (path, bytes) in files {
        builder.put_file(path, bytes.clone()).unwrap();
    }
    let sig = Signature::now("Fixture", "fixture@example.test");
    builder
        .commit(
            sig.clone(),
            sig,
            "fixture",
            &format!("refs/heads/{branch}"),
            RefExpect::MustNotExist,
        )
        .await
        .unwrap()
        .commit
}

async fn create_repo(hub: &Hub, id: &str, private: bool) -> Repo {
    hub.create_repo(
        None,
        RepoType::Model,
        &RepoId::parse(id).unwrap(),
        private,
        "main",
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn file_responses_are_counted_only_for_authorized_full_get_responses() {
    let fx = Fixture::start().await;
    let model = create_repo(&fx.hub, "acme/model", false).await;
    let other = create_repo(&fx.hub, "acme/other", false).await;
    let private = create_repo(&fx.hub, "acme/private", true).await;

    let payload = b"lfs payload for activity\n";
    let present = store_object(&fx.hub, payload).await;
    fx.hub
        .db
        .mark_lfs_ref(&model.id, present.oid().as_str())
        .await
        .unwrap();
    let sha = commit_files(
        &fx.hub,
        &model,
        &[
            ("notes.txt", b"plain git file\n".to_vec()),
            ("present.txt", present.to_bytes()),
        ],
        "main",
    )
    .await;
    let dev_sha = commit_files(
        &fx.hub,
        &model,
        &[("dev.txt", b"dev revision\n".to_vec())],
        "dev",
    )
    .await;
    let other_sha = commit_files(
        &fx.hub,
        &other,
        &[("other.txt", b"other repo\n".to_vec())],
        "main",
    )
    .await;
    let private_sha = commit_files(
        &fx.hub,
        &private,
        &[("secret.txt", b"secret file\n".to_vec())],
        "main",
    )
    .await;

    let notes = format!("/acme/model/resolve/{sha}/notes.txt");
    assert_eq!(
        fx.send(simple(Method::GET, &notes, "", None))
            .await
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        fx.send(simple(Method::HEAD, &notes, "", None))
            .await
            .status(),
        StatusCode::OK
    );
    let ranged = Request::builder()
        .method(Method::GET)
        .uri(&notes)
        .header(header::RANGE, "bytes=0-2")
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        fx.send(ranged).await.status(),
        StatusCode::PARTIAL_CONTENT
    );
    // A full-length range is still a ranged (206) request and excluded.
    let ranged_full = Request::builder()
        .method(Method::GET)
        .uri(&notes)
        .header(header::RANGE, "bytes=0-")
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        fx.send(ranged_full).await.status(),
        StatusCode::PARTIAL_CONTENT
    );
    assert_eq!(
        fx.send(simple(
            Method::GET,
            &format!("/acme/model/resolve/{sha}/missing.txt"),
            "",
            None
        ))
        .await
        .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        fx.send(simple(
            Method::GET,
            "/acme/model/resolve/does-not-exist/notes.txt",
            "",
            None
        ))
        .await
        .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        fx.send(simple(Method::POST, &notes, "", None))
            .await
            .status(),
        StatusCode::METHOD_NOT_ALLOWED
    );

    let lfs_resolve = format!("/acme/model/resolve/{sha}/present.txt");
    let response = fx
        .send(simple(Method::GET, &lfs_resolve, "", None))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(text(response).await.as_bytes(), payload);
    assert_eq!(
        fx.send(simple(Method::HEAD, &lfs_resolve, "", None))
            .await
            .status(),
        StatusCode::OK
    );
    let lfs_range = Request::builder()
        .method(Method::GET)
        .uri(&lfs_resolve)
        .header(header::RANGE, "bytes=0-3")
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        fx.send(lfs_range).await.status(),
        StatusCode::PARTIAL_CONTENT
    );

    let lfs_object = format!("/acme/model.git/lfs/objects/{}", present.oid().as_str());
    let response = fx
        .send(simple(Method::GET, &lfs_object, "", None))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(text(response).await.as_bytes(), payload);
    assert_eq!(
        fx.send(simple(Method::HEAD, &lfs_object, "", None))
            .await
            .status(),
        StatusCode::OK
    );
    let object_range = Request::builder()
        .method(Method::GET)
        .uri(&lfs_object)
        .header(header::RANGE, "bytes=0-3")
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        fx.send(object_range).await.status(),
        StatusCode::PARTIAL_CONTENT
    );

    let batch_body = serde_json::json!({
        "operation": "download",
        "objects": [{"oid": present.oid().as_str(), "size": present.size()}]
    })
    .to_string();
    let batch = Request::builder()
        .method(Method::POST)
        .uri("/acme/model.git/info/lfs/objects/batch")
        .header(header::CONTENT_TYPE, "application/vnd.git-lfs+json")
        .body(Body::from(batch_body))
        .unwrap();
    assert_eq!(fx.send(batch).await.status(), StatusCode::OK);

    let info_refs = Request::builder()
        .method(Method::GET)
        .uri("/acme/model.git/info/refs?service=git-upload-pack")
        .body(Body::empty())
        .unwrap();
    let _ = fx.send(info_refs).await;

    let dev_file = format!("/acme/model/resolve/{dev_sha}/dev.txt");
    assert_eq!(
        fx.send(simple(Method::GET, &dev_file, "", None))
            .await
            .status(),
        StatusCode::OK
    );
    let other_file = format!("/acme/other/resolve/{other_sha}/other.txt");
    assert_eq!(
        fx.send(simple(Method::GET, &other_file, "", None))
            .await
            .status(),
        StatusCode::OK
    );

    fx.hub.flush_activity().await;
    let at = meltingface_db::now();
    let model_activity = fx.hub.db.repo_activity(&model.id, at).await.unwrap();
    assert_eq!(model_activity.total, 4);
    assert_eq!(
        model_activity
            .days
            .iter()
            .map(|day| day.file_responses)
            .sum::<i64>(),
        4
    );
    let other_activity = fx.hub.db.repo_activity(&other.id, at).await.unwrap();
    assert_eq!(other_activity.total, 1);

    let private_file = format!("/acme/private/resolve/{private_sha}/secret.txt");
    assert_eq!(
        fx.send(simple(Method::GET, &private_file, "", None))
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
    let normal_session = fx.login("normal-user").await;
    assert_eq!(
        fx.send(simple(
            Method::GET,
            &private_file,
            &normal_session,
            None
        ))
        .await
        .status(),
        StatusCode::NOT_FOUND
    );
    fx.hub.flush_activity().await;
    assert_eq!(
        fx.hub
            .db
            .repo_activity(&private.id, meltingface_db::now())
            .await
            .unwrap()
            .total,
        0
    );

    let admin = fx
        .hub
        .db
        .user_by_name("admin-user")
        .await
        .unwrap()
        .unwrap();
    let token = generate_token();
    fx.hub
        .db
        .insert_token(admin.id, "activity-test", &hash_token(&token), "read", None)
        .await
        .unwrap();
    let bearer = format!("Bearer {token}");
    assert_eq!(
        fx.send(simple(Method::GET, &private_file, "", Some(&bearer)))
            .await
            .status(),
        StatusCode::OK
    );
    fx.hub.flush_activity().await;
    assert_eq!(
        fx.hub
            .db
            .repo_activity(&private.id, meltingface_db::now())
            .await
            .unwrap()
            .total,
        1
    );

    let denied = fx.get("/acme/private", "").await;
    assert_eq!(denied.status(), StatusCode::NOT_FOUND);
    let denied_body = text(denied).await;
    assert!(!denied_body.contains("Repository activity"));
    assert!(!denied_body.contains("secret.txt"));

    let admin_session = fx.login("admin-user").await;
    let private_page = fx.get("/acme/private", &admin_session).await;
    assert_eq!(private_page.status(), StatusCode::OK);
    let private_page = text(private_page).await;
    assert!(private_page.contains("Repository activity"));
    assert!(private_page.contains("Full-file responses"));
    assert!(private_page.contains(">1</dd>"));

    let model_page = fx.get("/acme/model", "").await;
    assert_eq!(model_page.status(), StatusCode::OK);
    let model_page = text(model_page).await;
    assert!(model_page.contains("Repository activity"));
    assert!(model_page.contains("Full-file responses"));
    assert!(model_page.contains(">4</dd>"));
    assert!(model_page.contains("Last 30 days"));
    assert!(model_page.contains("Measured since"));
    assert!(model_page.contains("class=\"activity-chart\""));
    assert!(model_page.contains("not unique users"));
}

#[tokio::test]
async fn activity_daily_buckets_retention_trends_and_empty_state() {
    let fx = Fixture::start().await;
    let repo = create_repo(&fx.hub, "acme/trend", false).await;

    let empty = fx.get("/acme/trend", "").await;
    assert_eq!(empty.status(), StatusCode::OK);
    let empty = text(empty).await;
    assert!(empty.contains("Repository activity"));
    assert!(empty.contains("No measured activity yet"));
    assert!(empty.contains("Measurement starts"));
    assert!(!empty.contains("class=\"activity-chart\""));

    let today = meltingface_db::now().div_euclid(86_400);
    let old = today - 100;
    let outside_window = today - 30;
    let two_days_ago = today - 2;
    fx.hub
        .db
        .record_repo_file_response(&repo.id, old * 86_400)
        .await
        .unwrap();
    fx.hub
        .db
        .record_repo_file_response(&repo.id, outside_window * 86_400)
        .await
        .unwrap();
    for _ in 0..3 {
        fx.hub
            .db
            .record_repo_file_response(&repo.id, two_days_ago * 86_400)
            .await
            .unwrap();
    }
    for _ in 0..2 {
        fx.hub
            .db
            .record_repo_file_response(&repo.id, today * 86_400)
            .await
            .unwrap();
    }

    let activity = fx
        .hub
        .db
        .repo_activity(&repo.id, meltingface_db::now())
        .await
        .unwrap();
    assert_eq!(activity.total, 7);
    assert_eq!(activity.first_recorded_at, Some(old * 86_400));
    assert_eq!(activity.days.len(), 30);
    assert_eq!(
        activity
            .days
            .iter()
            .map(|day| day.file_responses)
            .sum::<i64>(),
        5
    );
    assert_eq!(
        activity
            .days
            .iter()
            .find(|day| day.day == two_days_ago)
            .unwrap()
            .file_responses,
        3
    );
    assert_eq!(
        activity
            .days
            .iter()
            .find(|day| day.day == today)
            .unwrap()
            .file_responses,
        2
    );
    assert!(activity.days.iter().all(|day| day.day != outside_window));

    let (old_rows,): (i64,) = sqlx::query_as(
        "SELECT COUNT(*) FROM repo_activity_daily WHERE repo_id = ? AND day = ?",
    )
    .bind(&repo.id)
    .bind(old)
    .fetch_one(fx.hub.db.read_pool())
    .await
    .unwrap();
    assert_eq!(old_rows, 0, "old daily buckets are pruned after 90 days");

    let page = fx.get("/acme/trend", "").await;
    assert_eq!(page.status(), StatusCode::OK);
    let page = text(page).await;
    assert!(page.contains(">7</dd>"));
    assert!(page.contains(">5</dd>"));
    assert!(page.contains("Measured since"));
    assert!(page.contains("class=\"activity-chart\""));
    assert_eq!(page.matches("class=\"activity-bar\"").count(), 30);
    let two_days_ago_label = time::OffsetDateTime::from_unix_timestamp(two_days_ago * 86_400)
        .unwrap()
        .date()
        .to_string();
    assert!(page.contains(&format!(">{two_days_ago_label}</th><td>3</td>")));

    let fresh = create_repo(&fx.hub, "acme/fresh", false).await;
    fx.hub
        .db
        .record_repo_file_response(&fresh.id, meltingface_db::now())
        .await
        .unwrap();
    let fresh_activity = fx
        .hub
        .db
        .repo_activity(&fresh.id, meltingface_db::now())
        .await
        .unwrap();
    assert_eq!(fresh_activity.total, 1);
    assert_eq!(fresh_activity.days.len(), 1);
    assert_eq!(fresh_activity.days[0].day, today);
    assert_eq!(fresh_activity.days[0].file_responses, 1);
}
