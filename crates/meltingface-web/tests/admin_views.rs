use std::sync::Arc;

use axum::body::{to_bytes, Body};
use axum::extract::Request;
use axum::http::{header, Method, StatusCode};
use axum::response::Response;
use meltingface_api::AppState;
use meltingface_auth::AuthConfig;
use meltingface_core::{Config, RepoId, RepoType};
use meltingface_db::{Job, NewMirror};
use meltingface_service::{mirror, users, Hub};
use tower::ServiceExt;

const PASSWORD: &str = "test-password";
const ABC: &str = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
const HELLO: &str = "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824";
const RAW_ERROR: &str = "HTTP transport error: https://mirror-user:s3cr3t-pass@upstream.test/org/model?token=tok_abc123 at /var/lib/meltingface/blobs/sha256/aa/bb/deadbeef and /mnt/secret Bearer topsecret";
const RAW_GIT_ERROR: &str =
    "git fetch failed: https://git-token-secret@upstream.test/org/model.git at /srv/melt/staging/repo";
const JOB_COUNT: usize = 30;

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
        let disabled = users::create_user(&hub, "disabled-user", None, PASSWORD, false)
            .await
            .unwrap();
        hub.db.set_user_disabled(disabled.id, true).await.unwrap();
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
        let mut builder = Request::builder()
            .method(method)
            .uri(uri)
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded");
        if !cookie.is_empty() {
            builder = builder.header(header::COOKIE, cookie);
        }
        self.router
            .clone()
            .oneshot(builder.body(Body::from(body.to_owned())).unwrap())
            .await
            .unwrap()
    }

    async fn get(&self, uri: &str, cookie: &str) -> Response {
        self.request(Method::GET, uri, cookie, "").await
    }

    async fn login(&self, username: &str) -> String {
        let page = self.get("/login", "").await;
        let session = cookie(&page);
        let csrf = hidden(&text(page).await, "csrf");
        let form = format!("csrf={csrf}&username={username}&password=test-password");
        let response = self
            .request(Method::POST, "/login", &session, &form)
            .await;
        assert_eq!(response.status(), StatusCode::SEE_OTHER);
        cookie(&response)
    }
}

struct Seed {
    mirror_id: i64,
    failed_job: i64,
}

async fn seed(fx: &Fixture) -> Seed {
    users::create_org(&fx.hub, "team").await.unwrap();
    let model_one = fx
        .hub
        .create_repo(
            None,
            RepoType::Model,
            &RepoId::parse("admin-user/model-one").unwrap(),
            false,
            "main",
        )
        .await
        .unwrap();
    fx.hub
        .create_repo(
            None,
            RepoType::Model,
            &RepoId::parse("admin-user/model-two").unwrap(),
            false,
            "main",
        )
        .await
        .unwrap();
    let dataset = fx
        .hub
        .create_repo(
            None,
            RepoType::Dataset,
            &RepoId::parse("team/data-one").unwrap(),
            false,
            "main",
        )
        .await
        .unwrap();

    // One object shared across two namespaces, one object only in admin-user.
    // Logical per-namespace usage is 3 + 5 + 3 = 11 B; indexed unique payload is 8 B.
    fx.hub.db.upsert_lfs_object(ABC, 3).await.unwrap();
    fx.hub.db.upsert_lfs_object(HELLO, 5).await.unwrap();
    fx.hub.db.mark_lfs_ref(&model_one.id, ABC).await.unwrap();
    fx.hub.db.mark_lfs_ref(&model_one.id, HELLO).await.unwrap();
    fx.hub.db.mark_lfs_ref(&dataset.id, ABC).await.unwrap();

    let mirror = fx
        .hub
        .db
        .create_mirror(&NewMirror::new(
            &model_one.id,
            "https://huggingface.co",
            "remote/model",
            RepoType::Model,
        ))
        .await
        .unwrap();
    fx.hub
        .db
        .set_mirror_state(mirror.id, "error")
        .await
        .unwrap();

    let failed_job = fx
        .hub
        .db
        .enqueue_job(mirror::JOB_KIND, "{}", Some(mirror.id), Some(1_700_000_000))
        .await
        .unwrap();
    sqlx::query(
        "UPDATE jobs
         SET state = 'failed', attempts = 5, max_attempts = 5, progress = ?, error = ?,
             created_at = ?, started_at = ?, finished_at = ?
         WHERE id = ?",
    )
    .bind(r#"{"bytes_done":3,"bytes_total":10,"files_done":1,"files_total":2}"#)
    .bind(RAW_ERROR)
    .bind(1_700_000_000_i64)
    .bind(1_700_000_010_i64)
    .bind(1_700_000_020_i64)
    .bind(failed_job.id)
    .execute(fx.hub.db.write_pool())
    .await
    .unwrap();

    let running = fx
        .hub
        .db
        .enqueue_job("maintenance", "{}", None, None)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE jobs
         SET state = 'running', attempts = 1, started_at = ?, progress = ?
         WHERE id = ?",
    )
    .bind(1_700_000_030_i64)
    .bind(r#"{"bytes_done":512,"bytes_total":2048,"files_done":2,"files_total":4}"#)
    .bind(running.id)
    .execute(fx.hub.db.write_pool())
    .await
    .unwrap();

    let failed_other = fx
        .hub
        .db
        .enqueue_job("maintenance", "{}", None, None)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE jobs SET state = 'failed', attempts = 5, max_attempts = 5, error = ? WHERE id = ?",
    )
    .bind(RAW_GIT_ERROR)
    .bind(failed_other.id)
    .execute(fx.hub.db.write_pool())
    .await
    .unwrap();

    for index in 0..(JOB_COUNT - 3) {
        let kind = if index % 5 == 0 {
            "mirror_sync"
        } else {
            "maintenance"
        };
        let job = fx
            .hub
            .db
            .enqueue_job(kind, "{}", None, Some(1_700_000_000))
            .await
            .unwrap();
        let state = match index % 3 {
            0 => "done",
            1 => "queued",
            _ => "failed",
        };
        let (attempts, started_at, finished_at) = match state {
            "done" => (1, Some(1_700_000_100_i64), Some(1_700_000_200_i64)),
            "queued" => (0, None, None),
            _ => (5, Some(1_700_000_100_i64), Some(1_700_000_200_i64)),
        };
        let error = (state == "failed").then_some(RAW_GIT_ERROR);
        sqlx::query(
            "UPDATE jobs
             SET state = ?, attempts = ?, max_attempts = 5, started_at = ?, finished_at = ?, error = ?
             WHERE id = ?",
        )
        .bind(state)
        .bind(attempts)
        .bind(started_at)
        .bind(finished_at)
        .bind(error)
        .bind(job.id)
        .execute(fx.hub.db.write_pool())
        .await
        .unwrap();
    }

    Seed {
        mirror_id: mirror.id,
        failed_job: failed_job.id,
    }
}

async fn job_snapshot(fx: &Fixture) -> Vec<Job> {
    let ids: Vec<(i64,)> = sqlx::query_as("SELECT id FROM jobs ORDER BY id")
        .fetch_all(fx.hub.db.read_pool())
        .await
        .unwrap();
    let mut jobs = Vec::with_capacity(ids.len());
    for (id,) in ids {
        jobs.push(fx.hub.db.job_by_id(id).await.unwrap().unwrap());
    }
    jobs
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
async fn admin_overview_and_jobs_require_admin_and_share_navigation() {
    let fx = Fixture::start().await;
    let admin = fx.login("admin-user").await;
    let member = fx.login("normal-user").await;

    for path in ["/admin", "/admin/jobs"] {
        assert_eq!(fx.get(path, "").await.status(), StatusCode::FORBIDDEN);
        assert_eq!(
            fx.get(path, &member).await.status(),
            StatusCode::FORBIDDEN
        );
        let response = fx.get(path, &admin).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = text(response).await;
        for href in [
            "/admin",
            "/admin/users",
            "/admin/jobs",
            "/admin/mirrors",
            "/admin/watches",
        ] {
            assert!(
                body.contains(&format!("href=\"{href}\"")),
                "missing {href} on {path}"
            );
        }
        assert!(body.contains("aria-current=\"page\""));
        assert!(body.contains("href=\"/static/admin.css\""));
    }

    let css = fx.get("/static/admin.css", "").await;
    assert_eq!(css.status(), StatusCode::OK);
    let css = text(css).await;
    assert!(css.contains(".admin-view"));
    assert!(css.contains(".admin-job-table"));

    let overview = text(fx.get("/admin", &admin).await).await;
    assert!(overview.contains("<a href=\"/admin\" aria-current=\"page\">Overview</a>"));
    let jobs = text(fx.get("/admin/jobs", &admin).await).await;
    assert!(jobs.contains("<a href=\"/admin/jobs\" aria-current=\"page\">Jobs</a>"));
    assert!(jobs.contains("No jobs have been queued yet."));
    assert!(!jobs.contains("No jobs match"));
}

#[tokio::test]
async fn overview_reports_real_counters_and_explicit_storage_accounting() {
    let fx = Fixture::start().await;
    let _seed = seed(&fx).await;
    let admin = fx.login("admin-user").await;
    let response = fx.get("/admin", &admin).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = text(response).await;

    assert!(body.contains(
        "<span class=\"admin-card-label\">Users</span><span class=\"admin-card-value\">3</span><span class=\"admin-card-note\">1 admin · 1 disabled</span>"
    ));
    assert!(body.contains(
        "<span class=\"admin-card-label\">Organizations</span><span class=\"admin-card-value\">1</span>"
    ));
    assert!(body.contains(
        "<span class=\"admin-card-label\">Models</span><span class=\"admin-card-value\">2</span>"
    ));
    assert!(body.contains(
        "<span class=\"admin-card-label\">Datasets</span><span class=\"admin-card-value\">1</span>"
    ));
    assert!(body.contains(
        "<span class=\"admin-card-label\">Mirrors</span><span class=\"admin-card-value\">1</span><span class=\"admin-card-note\">0 ready · 1 error</span>"
    ));
    assert!(body.contains(
        "<span class=\"admin-card-label\">Jobs</span><span class=\"admin-card-value\">30</span><span class=\"admin-card-note\">9 queued · 1 running</span>"
    ));

    assert!(body.contains(
        "<a class=\"admin-state\" href=\"/admin/jobs?state=queued\"><span class=\"muted\">Queued</span><strong>9</strong></a>"
    ));
    assert!(body.contains(
        "<a class=\"admin-state\" href=\"/admin/jobs?state=running\"><span class=\"muted\">Running</span><strong>1</strong></a>"
    ));
    assert!(body.contains(
        "<a class=\"admin-state\" href=\"/admin/jobs?state=done\"><span class=\"muted\">Done</span><strong>9</strong></a>"
    ));
    assert!(body.contains(
        "<a class=\"admin-state\" href=\"/admin/jobs?state=failed\"><span class=\"muted\">Failed</span><strong>11</strong></a>"
    ));
    assert!(body.contains("<span class=\"muted\">Error</span><strong>1</strong>"));
    assert!(body.contains("<span class=\"muted\">Ready</span><strong>0</strong>"));

    assert!(body.contains("Logical LFS usage"));
    assert!(body.contains("<strong>11 B</strong>"));
    assert!(body.contains("(3 namespace-object pairs)"));
    assert!(body.contains("Physical LFS payload (indexed)"));
    assert!(body.contains("<strong>8 B</strong>"));
    assert!(body.contains("(2 unique objects)"));
    assert!(body.contains("Local filesystem LFS store"));
    assert!(body.contains("Not total disk usage"));

    for href in [
        "/admin/users",
        "/admin/jobs?state=failed",
        "/admin/mirrors",
        "/admin/mirrors/new",
        "/admin/watches",
    ] {
        assert!(body.contains(&format!("href=\"{href}\"")), "missing {href}");
    }
}

#[tokio::test]
async fn jobs_queue_filters_paginates_redacts_and_stays_read_only() {
    let fx = Fixture::start().await;
    let seed = seed(&fx).await;
    let admin = fx.login("admin-user").await;
    let jobs_before = job_snapshot(&fx).await;
    let mirror_before = fx.hub.db.mirror_by_id(seed.mirror_id).await.unwrap();
    let queued_before = fx.hub.db.queued_job_count(None).await.unwrap();
    assert_eq!(jobs_before.len(), JOB_COUNT);

    let page1 = text(fx.get("/admin/jobs", &admin).await).await;
    assert_eq!(page1.matches("class=\"admin-job-row\"").count(), 25);
    assert!(page1.contains("<strong class=\"mono\">#30</strong>"));
    assert!(!page1.contains("<strong class=\"mono\">#1</strong>"));
    assert!(page1.contains("1–25 of 30"));
    assert!(page1.contains("href=\"/admin/jobs?page=2\" rel=\"next\""));
    assert!(!page1.contains("rel=\"prev\""));

    let page2 = text(fx.get("/admin/jobs?page=2", &admin).await).await;
    assert_eq!(page2.matches("class=\"admin-job-row\"").count(), 5);
    assert!(page2.contains("<strong class=\"mono\">#1</strong>"));
    assert!(!page2.contains("<strong class=\"mono\">#30</strong>"));
    assert!(page2.contains("26–30 of 30"));
    assert!(page2.contains("href=\"/admin/jobs?page=1\" rel=\"prev\""));
    assert!(!page2.contains("rel=\"next\""));

    let out_of_range = text(fx.get("/admin/jobs?page=99", &admin).await).await;
    assert!(out_of_range.contains("No jobs on this page."));
    assert!(out_of_range.contains("href=\"/admin/jobs\">Go to the first page</a>"));
    assert_eq!(out_of_range.matches("class=\"admin-job-row\"").count(), 0);

    let failed = text(fx.get("/admin/jobs?state=failed", &admin).await).await;
    assert_eq!(failed.matches("class=\"admin-job-row\"").count(), 11);
    assert!(failed.contains("11 matching"));
    assert!(failed.contains("<option value=\"failed\" selected>Failed</option>"));
    assert!(failed.contains("<strong class=\"mono\">#1</strong>"));
    assert!(failed.contains("5/5"));
    assert!(failed.contains("<progress aria-label=\"Job 1 byte progress\" value=\"3\" max=\"10\"></progress>"));
    assert!(failed.contains("1/2 objects · 3 B / 10 B"));
    assert!(failed.contains("2023-11-14 22:13:20 UTC"));
    assert!(failed.contains("Upstream request failed."));
    assert!(failed.contains("Git sync failed. See server logs for details."));
    assert!(failed.contains("href=\"/admin-user/model-one\">admin-user/model-one</a>"));
    assert!(failed.contains("href=\"/admin/mirrors\">Mirror controls</a>"));
    for secret in [
        "mirror-user",
        "s3cr3t-pass",
        "upstream.test",
        "tok_abc123",
        "/var/lib/meltingface",
        "/mnt/secret",
        "Bearer topsecret",
        "git-token-secret",
        "/srv/melt/staging",
    ] {
        assert!(!failed.contains(secret), "leaked {secret}");
        assert!(!page1.contains(secret), "leaked {secret} on page 1");
    }
    assert!(!failed.contains("action=\"/admin/mirrors/retry\""));
    assert!(!failed.contains("method=\"post\" action=\"/admin/jobs\""));
    assert!(!failed.contains(">Retry"));
    assert!(!failed.contains(">Cancel"));

    let kind = text(fx.get("/admin/jobs?kind=mirror_sync", &admin).await).await;
    assert_eq!(kind.matches("class=\"admin-job-row\"").count(), 7);
    assert!(kind.contains("7 matching"));

    let combined = text(
        fx.get("/admin/jobs?state=failed&kind=mirror_sync", &admin)
            .await,
    )
    .await;
    assert_eq!(combined.matches("class=\"admin-job-row\"").count(), 3);
    assert!(combined.contains("3 matching"));

    let queued = text(fx.get("/admin/jobs?state=queued", &admin).await).await;
    assert_eq!(queued.matches("class=\"admin-job-row\"").count(), 9);
    assert!(queued.contains("9 matching"));

    assert_eq!(
        fx.get("/admin/jobs?state=bogus", &admin).await.status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        fx.request(Method::POST, "/admin/jobs", &admin, "")
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        fx.request(Method::POST, "/admin", &admin, "")
            .await
            .status(),
        StatusCode::NOT_FOUND
    );

    let overview = fx.get("/admin", &admin).await;
    assert_eq!(overview.status(), StatusCode::OK);
    let _ = text(overview).await;
    assert_eq!(job_snapshot(&fx).await, jobs_before);
    assert_eq!(
        fx.hub.db.mirror_by_id(seed.mirror_id).await.unwrap(),
        mirror_before
    );
    assert_eq!(
        fx.hub.db.queued_job_count(None).await.unwrap(),
        queued_before
    );
    assert_eq!(
        jobs_before
            .iter()
            .find(|job| job.id == seed.failed_job)
            .unwrap()
            .error
            .as_deref(),
        Some(RAW_ERROR)
    );
}
