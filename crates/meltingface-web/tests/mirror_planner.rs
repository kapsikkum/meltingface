use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, OnceLock};

use axum::http::{header, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::IntoResponse;
use meltingface_api::AppState;
use meltingface_core::{Config, RepoId, RepoType};
use meltingface_service::{jobs, mirror, users, Hub};
use reqwest::{Client, Response, Url};

const PASSWORD: &str = "a test password";
const ABC: &str = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
const HELLO: &str = "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824";
const PREVIEW: &str = "/admin/mirrors/preview";
const SELECT: &str = "/admin/mirrors/select";
const ENQUEUE: &str = "/admin/mirrors/enqueue";
const RAW_UPSTREAM_ERROR: &str = "private diagnostic from fake upstream";

fn git(path: &Path, args: &[&str]) -> String {
    let output = Command::new("git")
        .args(args)
        .current_dir(path)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_AUTHOR_NAME", "test")
        .env("GIT_AUTHOR_EMAIL", "test@example.test")
        .env("GIT_COMMITTER_NAME", "test")
        .env("GIT_COMMITTER_EMAIL", "test@example.test")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

fn pointer(path: &Path, oid: &str, size: u64) {
    std::fs::write(
        path,
        format!("version https://git-lfs.github.com/spec/v1\noid sha256:{oid}\nsize {size}\n"),
    )
    .unwrap();
}

struct Browser {
    client: Client,
    base_url: String,
}

impl Browser {
    async fn request(&self, method: Method, url: &str, cookie: &str, body: &str) -> Response {
        let mut request = self
            .client
            .request(method.clone(), format!("{}{url}", self.base_url))
            .header(header::COOKIE, cookie);
        if method == Method::POST {
            request = request.header(header::CONTENT_TYPE, "application/x-www-form-urlencoded");
        }
        request.body(body.to_owned()).send().await.unwrap()
    }
}

async fn html(response: Response) -> String {
    response.text().await.unwrap()
}

fn encode(value: &str) -> String {
    percent_encoding::utf8_percent_encode(value, percent_encoding::NON_ALPHANUMERIC).to_string()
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

fn cookie(response: &Response) -> String {
    response.headers()[header::SET_COOKIE]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_owned()
}

async fn login(browser: &Browser, name: &str) -> (String, String) {
    let page = browser.request(Method::GET, "/login", "", "").await;
    let session = cookie(&page);
    let csrf = hidden(&html(page).await, "csrf");
    let form = format!("csrf={csrf}&username={name}&password=a+test+password");
    let response = browser
        .request(Method::POST, "/login", &session, &form)
        .await;
    assert_eq!(response.status(), StatusCode::SEE_OTHER);
    let session = cookie(&response);
    let new_repo = browser.request(Method::GET, "/new", &session, "").await;
    (session, hidden(&html(new_repo).await, "csrf"))
}

#[tokio::test]
async fn planner_checks_permissions_selection_disk_drift_and_publication() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Arc::new(
        Hub::open(&Config {
            data_dir: dir.path().join("upstream"),
            ..Config::default()
        })
        .await
        .unwrap(),
    );
    let source = upstream
        .create_repo(
            None,
            RepoType::Dataset,
            &RepoId::parse("acme/demo").unwrap(),
            false,
            "trunk",
        )
        .await
        .unwrap();
    let upstream_path = upstream.repo_path(&source);
    let work = dir.path().join("git");
    std::fs::create_dir(&work).unwrap();
    git(&work, &["init", "--initial-branch=trunk"]);
    pointer(&work.join("one.bin"), ABC, 3);
    pointer(&work.join("two.bin"), ABC, 3);
    pointer(&work.join("cached.bin"), HELLO, 5);
    pointer(&work.join("huge[1].bin"), &"a".repeat(64), 1 << 60);
    std::fs::write(work.join("<script>.txt"), b"git metadata").unwrap();
    git(&work, &["add", "."]);
    git(&work, &["commit", "-m", "initial"]);
    let tip = git(&work, &["rev-parse", "HEAD"]);
    git(&work, &["tag", "-a", "v1", "-m", "pinned tag"]);
    let tag = git(&work, &["rev-parse", "v1"]);
    git(
        &work,
        &[
            "push",
            "--follow-tags",
            upstream_path.to_str().unwrap(),
            "trunk",
        ],
    );
    let upstream_git = upstream.open_git(&source).unwrap();
    let abc = upstream_git
        .get_entry(&tip, "one.bin")
        .await
        .unwrap()
        .lfs
        .unwrap();
    let cached = upstream_git
        .get_entry(&tip, "cached.bin")
        .await
        .unwrap()
        .lfs
        .unwrap();
    upstream
        .store
        .put_stream(
            Some((abc.oid().clone(), 3)),
            meltingface_store::read_stream(&b"abc"[..], 3),
        )
        .await
        .unwrap();
    upstream.db.upsert_lfs_object(ABC, 3).await.unwrap();
    upstream.db.mark_lfs_ref(&source.id, ABC).await.unwrap();
    upstream
        .store
        .put_stream(
            Some((cached.oid().clone(), 5)),
            meltingface_store::read_stream(&b"hello"[..], 5),
        )
        .await
        .unwrap();
    upstream.db.upsert_lfs_object(HELLO, 5).await.unwrap();
    upstream.db.mark_lfs_ref(&source.id, HELLO).await.unwrap();

    // An in-process upstream on loopback serves both Git smart HTTP and the
    // Hub API; the test never contacts the public Hub.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/mock+hub", listener.local_addr().unwrap());
    let visibility = Arc::new(AtomicU8::new(0));
    let published_repo = Arc::new(OnceLock::<(Arc<Hub>, String)>::new());
    let mock = meltingface_api::router(Arc::new(AppState::new(
        upstream,
        &endpoint,
        Default::default(),
    )))
    .layer(middleware::from_fn({
        // A known local value lets the mock check which env reference was used
        // without changing the environment of a multithreaded test process.
        let expected_auth = format!("Bearer {}", std::env::var("HOME").unwrap().trim());
        let visibility = Arc::clone(&visibility);
        let published_repo = Arc::clone(&published_repo);
        move |mut req: axum::extract::Request, next: Next| {
            let expected_auth = expected_auth.clone();
            let visibility = Arc::clone(&visibility);
            let published_repo = Arc::clone(&published_repo);
            async move {
                let path = req.uri().path();
                if path == "/api/datasets" {
                    assert!(!req.headers().contains_key(header::AUTHORIZATION));
                } else {
                    // Anonymous signed blob GETs need no endpoint bearer.
                    if path.contains(".git/") || path.starts_with("/api/datasets/") {
                        assert!(req.headers().get(header::AUTHORIZATION).is_some_and(|value| {
                            value.as_bytes() == expected_auth.as_bytes()
                        }));
                    }
                    if path.contains("/revision/") {
                        match visibility.load(Ordering::Relaxed) {
                            1 => return axum::Json(serde_json::json!({"sha": "0".repeat(40), "private": false, "gated": false})).into_response(),
                            2 => return axum::Json(serde_json::json!({"sha": "0".repeat(40)})).into_response(),
                            // Simulate gating enabled after the worker's first
                            // visibility read, but before it publishes.
                            3 => visibility.store(4, Ordering::Relaxed),
                            4 => {
                                let sha = path.rsplit('/').next().unwrap();
                                let (hub, id) = published_repo.get().expect("live mirror fixture");
                                let repo = hub.db.repo_by_id(id).await.unwrap().unwrap();
                                let git = hub.open_git(&repo).unwrap();
                                assert!(matches!(git.resolve_rev(sha).await, Err(meltingface_core::HfError::RevisionNotFound)));
                                return axum::Json(serde_json::json!({
                                    "sha": sha,
                                    "private": false,
                                    "gated": "manual",
                                })).into_response();
                            }
                            5 => return (StatusCode::BAD_GATEWAY, RAW_UPSTREAM_ERROR).into_response(),
                            _ => {}
                        }
                    }
                }
                req.headers_mut().remove(header::AUTHORIZATION);
                next.run(req).await
            }
        }
    }));
    let mock = axum::Router::new().nest("/mock+hub", mock);
    let server = tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });
    let hub = Arc::new(
        Hub::open(&Config {
            data_dir: dir.path().join("local"),
            upstream_allowlist: vec!["http://unused.test/hub".to_owned(), endpoint.clone()],
            upstream_token_env: [(endpoint.clone(), "HOME".to_owned())].into(),
            storage_reserve_bytes: 1,
            ..Config::default()
        })
        .await
        .unwrap(),
    );
    hub.store
        .put_stream(
            Some((cached.oid().clone(), 5)),
            meltingface_store::read_stream(&b"hello"[..], 5),
        )
        .await
        .unwrap();
    users::create_user(&hub, "root-user", None, PASSWORD, true)
        .await
        .unwrap();
    users::create_user(&hub, "reader", None, PASSWORD, false)
        .await
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let app = meltingface_web::router(Arc::new(AppState::new(
        hub.clone(),
        &base_url,
        Default::default(),
    )))
    .await
    .unwrap();
    let local_server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let browser = Browser {
        client: Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .build()
            .unwrap(),
        base_url,
    };
    let (reader, reader_csrf) = login(&browser, "reader").await;
    let search_url = format!("/search?kind=dataset&q=demo&upstream={}", encode(&endpoint));
    for session in ["", &reader] {
        for page in ["/admin/mirrors/new", "/admin/mirrors/status", &search_url] {
            assert_eq!(
                browser
                    .request(Method::GET, page, session, "")
                    .await
                    .status(),
                StatusCode::FORBIDDEN
            );
        }
        for page in [PREVIEW, SELECT, ENQUEUE, "/admin/mirrors/retry"] {
            assert_eq!(
                browser
                    .request(Method::POST, page, session, &format!("csrf={reader_csrf}"))
                    .await
                    .status(),
                StatusCode::FORBIDDEN
            );
        }
    }

    let (admin, csrf) = login(&browser, "root-user").await;
    let response = browser.request(Method::GET, &search_url, &admin, "").await;
    assert_eq!(response.status(), StatusCode::OK);
    let search_page = html(response).await;
    let new_url = search_page
        .split("href=\"")
        .filter_map(|tail| tail.split_once('"').map(|(href, _)| href))
        .find(|href| href.starts_with("/admin/mirrors/new?"))
        .expect("discovery planner link")
        .replace("&#38;", "&")
        .replace("&amp;", "&");
    assert!(new_url.contains("acme%2Fdemo") && new_url.contains("%2Bhub"));
    let clicked = Url::parse(&format!("{}{new_url}", browser.base_url)).unwrap();
    assert_eq!(
        clicked.query_pairs().collect::<Vec<_>>(),
        vec![
            ("repo".into(), "acme/demo".into()),
            ("type".into(), "dataset".into()),
            ("endpoint".into(), endpoint.as_str().into())
        ]
    );
    for session in ["", &reader] {
        assert_eq!(
            browser
                .request(Method::GET, &new_url, session, "")
                .await
                .status(),
            StatusCode::FORBIDDEN
        );
    }
    let page = html(browser.request(Method::GET, &new_url, &admin, "").await).await;
    assert!(page.contains("value=\"acme/demo\""));
    assert!(page.contains("value=\"dataset\" selected"));
    assert!(page.contains(&format!("value=\"{endpoint}\" selected")));
    let escaped = format!("/admin/mirrors/new?repo={}", encode("\"><tag>"));
    let page = html(browser.request(Method::GET, &escaped, &admin, "").await).await;
    assert!(page.contains("tag") && !page.contains("<tag>"));
    for page in [PREVIEW, SELECT, ENQUEUE, "/admin/mirrors/retry"] {
        let unauthorized = format!(
            "csrf=bad&draft=bad&repo=acme%2Fdemo&endpoint={}&mirror=1&job=1",
            encode(&endpoint)
        );
        assert_eq!(
            browser
                .request(Method::POST, page, &admin, &unauthorized)
                .await
                .status(),
            StatusCode::FORBIDDEN
        );
    }
    let encoded_endpoint = encode(&endpoint);
    let args = format!("csrf={csrf}&repo=acme%2Fdemo&type=dataset&endpoint={encoded_endpoint}&revisions=refs%2Ftags%2Fv1&include=*.bin&exclude=*.tmp&token_env=PATH");
    let rogue = args.replace(
        &encoded_endpoint,
        &encode(&format!("{endpoint}/not-configured")),
    );
    assert_eq!(
        browser
            .request(Method::POST, PREVIEW, &admin, &rogue)
            .await
            .status(),
        StatusCode::BAD_REQUEST
    );

    for (mode, status) in [
        (1, StatusCode::CONFLICT),
        (2, StatusCode::INTERNAL_SERVER_ERROR),
        (5, StatusCode::INTERNAL_SERVER_ERROR),
    ] {
        visibility.store(mode, Ordering::Relaxed);
        let response = browser.request(Method::POST, PREVIEW, &admin, &args).await;
        assert_eq!(response.status(), status);
        assert_eq!(
            response.headers()[header::CACHE_CONTROL],
            "private, no-store"
        );
        let page = html(response).await;
        assert!(!page.contains(RAW_UPSTREAM_ERROR));
        assert!(!page.contains("name=\"draft\""));
        assert!(!page.contains("Queue sync"));
        if status == StatusCode::CONFLICT {
            assert!(page.contains("role=\"alert\">The upstream or local state changed."));
            assert!(page.contains(&format!("value=\"{endpoint}\" selected")));
            assert!(page.contains("refs/tags/v1</textarea>"));
        } else {
            assert!(page.contains("The hub could not complete this mirror preview."));
            assert!(!page.contains("Source and selection"));
        }
    }
    visibility.store(0, Ordering::Relaxed);
    // The new mirror has no claim. The planner must not consult someone
    // else's cached object, even if that copy has the wrong size.
    let cache_path = meltingface_store::FsBlobStore::blob_path(hub.data_dir(), cached.oid());
    assert!(hub.store.delete(cached.oid()).await.unwrap());
    std::fs::write(&cache_path, b"hell").unwrap();
    let bad_cache = browser.request(Method::POST, PREVIEW, &admin, &args).await;
    assert_eq!(bad_cache.status(), StatusCode::OK);
    let bad_cache = html(bad_cache).await;
    assert!(hub.store.delete(cached.oid()).await.unwrap());
    hub.store
        .put_stream(
            Some((cached.oid().clone(), 5)),
            meltingface_store::read_stream(&b"hello"[..], 5),
        )
        .await
        .unwrap();
    let response = browser.request(Method::POST, PREVIEW, &admin, &args).await;
    assert_eq!(response.status(), StatusCode::OK);
    let page = html(response).await;
    assert!(page.contains(&format!("value=\"{endpoint}\" selected")));
    assert!(bad_cache.contains("0 objects") && page.contains("0 objects"));
    assert!(page.contains(&tip) && page.contains(&tag));
    assert!(page.contains("refs/heads/trunk") && page.contains("refs/tags/v1"));
    assert!(!page.contains("<script>.txt"));
    assert!(page.contains("script") && page.contains("Not enough disk space"));
    assert!(!page.contains("Queue sync"));
    let draft = hidden(&page, "draft");
    let bad_revision = args.replace("refs%2Ftags%2Fv1", "refs%2Ftags%2Fmissing");
    let rejected = browser
        .request(Method::POST, PREVIEW, &admin, &bad_revision)
        .await;
    assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
    let rejected = html(rejected).await;
    assert!(rejected.contains("role=\"alert\">Unable to plan this mirror."));
    assert!(rejected.contains("refs/tags/missing</textarea>"));
    assert!(!rejected.contains("Revision(s) not found upstream"));
    assert!(!rejected.contains("name=\"draft\""));
    let low_disk = browser
        .request(
            Method::POST,
            ENQUEUE,
            &admin,
            &format!("csrf={csrf}&draft={draft}"),
        )
        .await;
    assert_eq!(low_disk.status(), StatusCode::CONFLICT);
    assert!(html(low_disk).await.contains("Not enough disk space"));
    assert!(hub.db.list_mirrors().await.unwrap().is_empty());

    let selected_path = page
        .split("name=\"path\" value=\"")
        .skip(1)
        .filter_map(|tail| tail.split_once('"').map(|(value, _)| value))
        .find(|value| value.starts_with("huge"))
        .expect("rendered path toggle");
    let choose = format!("csrf={csrf}&draft={draft}&path={}", encode(selected_path));
    git(&work, &["commit", "--allow-empty", "-m", "moved"]);
    git(&work, &["push", upstream_path.to_str().unwrap(), "trunk"]);
    assert_eq!(
        browser
            .request(Method::POST, SELECT, &admin, &choose)
            .await
            .status(),
        StatusCode::CONFLICT
    );
    git(
        &work,
        &[
            "push",
            "--force",
            upstream_path.to_str().unwrap(),
            &format!("{tip}:refs/heads/trunk"),
        ],
    );
    let page = html(browser.request(Method::POST, SELECT, &admin, &choose).await).await;
    assert!(page.contains("8 B</dd>") && page.contains("8 B · 2 objects"));
    assert!(page.contains("Temporary LFS copies</dt><dd>8 B"));
    assert!(
        !page.contains("On disk") && page.contains("Not fetched") && page.contains("Queue sync")
    );
    let draft = hidden(&page, "draft");
    let approve = format!("csrf={csrf}&draft={draft}");
    git(&work, &["push", upstream_path.to_str().unwrap(), "trunk"]);
    let moved = browser
        .request(Method::POST, ENQUEUE, &admin, &approve)
        .await;
    assert_eq!(moved.status(), StatusCode::CONFLICT);
    assert!(html(moved).await.contains("Preview again"));
    assert!(hub.db.list_mirrors().await.unwrap().is_empty());
    assert_eq!(hub.db.queued_job_count(None).await.unwrap(), 0);

    // Return the fixture to the approved tip and submit the same approval.
    git(
        &work,
        &[
            "push",
            "--force",
            upstream_path.to_str().unwrap(),
            &format!("{tip}:refs/heads/trunk"),
        ],
    );
    let accepted = browser
        .request(Method::POST, ENQUEUE, &admin, &approve)
        .await;
    assert_eq!(accepted.status(), StatusCode::SEE_OTHER);
    let dashboard = accepted.headers()[header::LOCATION].to_str().unwrap();
    let page = html(browser.request(Method::GET, dashboard, &admin, "").await).await;
    assert!(page.contains("1 queued") && page.contains("every 3s"));
    let consumed = browser
        .request(Method::POST, ENQUEUE, &admin, &approve)
        .await;
    assert_eq!(consumed.status(), StatusCode::CONFLICT);
    let mirror = hub.db.list_mirrors().await.unwrap().pop().unwrap();
    assert!(
        mirror::sync_mirror_now(&hub, mirror.id, &mirror::MirrorSyncOptions::from_hub(&hub))
            .await
            .is_err()
    );
    let queued = jobs::enqueue_sync(&hub.db, mirror.id).await.unwrap();
    // Keep exactly two attempts so the test can observe both backoff and terminal failure.
    sqlx::query("UPDATE jobs SET max_attempts = 2 WHERE id = ?")
        .bind(queued.id)
        .execute(hub.db.write_pool())
        .await
        .unwrap();
    let owner = jobs::new_lease_owner();
    let job = hub
        .db
        .claim_job(Some(mirror::JOB_KIND), None, &owner, jobs::LEASE_SECS)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job.id, queued.id);
    assert!(job.payload.contains(&tip) && job.payload.contains(&tag));
    let page = html(
        browser
            .request(Method::GET, "/admin/mirrors/status", &admin, "")
            .await,
    )
    .await;
    assert!(page.contains("running") && page.contains("every 3s"));
    let options = mirror::MirrorSyncOptions::from_hub(&hub);
    git(&work, &["push", upstream_path.to_str().unwrap(), "trunk"]);
    let changed_after_queue = jobs::run_claimed_job(&hub, &job, &options, &owner).await;
    assert!(matches!(
        changed_after_queue,
        Err(meltingface_core::HfError::Conflict(_))
    ));
    let backoff = hub.db.job_by_id(job.id).await.unwrap().unwrap();
    assert_eq!(backoff.state, "queued");
    assert_eq!(backoff.payload, job.payload);
    assert!(backoff.run_after > backoff.started_at.unwrap());
    let tick = jobs::scheduler_pass(&hub).await.unwrap();
    assert!(tick.enqueued.is_empty() && tick.busy == 1);
    sqlx::query("UPDATE jobs SET run_after = 0 WHERE id = ?")
        .bind(backoff.id)
        .execute(hub.db.write_pool())
        .await
        .unwrap();
    let retry_owner = jobs::new_lease_owner();
    let auto_retry = hub
        .db
        .claim_job(Some(mirror::JOB_KIND), None, &retry_owner, jobs::LEASE_SECS)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(auto_retry.payload, job.payload);
    assert!(
        jobs::run_claimed_job(&hub, &auto_retry, &options, &retry_owner)
            .await
            .is_err()
    );
    assert_eq!(
        hub.db.job_by_id(job.id).await.unwrap().unwrap().state,
        "failed"
    );
    assert!(jobs::scheduler_pass(&hub)
        .await
        .unwrap()
        .enqueued
        .is_empty());
    let repo = hub.db.repo_by_id(&mirror.repo_id).await.unwrap().unwrap();
    assert!(hub
        .open_git(&repo)
        .unwrap()
        .snapshot_refs()
        .await
        .unwrap()
        .is_empty());
    let page = html(
        browser
            .request(Method::GET, "/admin/mirrors/status", &admin, "")
            .await,
    )
    .await;
    assert!(page.contains("Retry job") && page.contains("will not publish a different revision"));
    // The CLI queue path also preserves pins after a terminal failure.
    let cli = jobs::enqueue_sync(&hub.db, mirror.id).await.unwrap();
    assert_eq!(cli.payload, job.payload);
    let retry_owner = jobs::new_lease_owner();
    let cli = hub
        .db
        .claim_job(
            Some(mirror::JOB_KIND),
            Some(cli.id),
            &retry_owner,
            jobs::LEASE_SECS,
        )
        .await
        .unwrap()
        .unwrap();
    sqlx::query("UPDATE jobs SET max_attempts = 1, lease_until = 0 WHERE id = ?")
        .bind(cli.id)
        .execute(hub.db.write_pool())
        .await
        .unwrap();
    assert!(jobs::scheduler_pass(&hub)
        .await
        .unwrap()
        .enqueued
        .is_empty());
    let expired = hub.db.job_by_id(cli.id).await.unwrap().unwrap();
    assert_eq!(expired.state, "failed");
    assert_eq!(expired.error.as_deref(), Some("lease expired"));
    let retry_form = format!("csrf={csrf}&mirror={}&job={}", mirror.id, cli.id);
    assert_eq!(
        browser
            .request(Method::POST, "/admin/mirrors/retry", &admin, &retry_form)
            .await
            .status(),
        StatusCode::SEE_OTHER
    );
    assert_eq!(
        browser
            .request(Method::POST, "/admin/mirrors/retry", &admin, &retry_form)
            .await
            .status(),
        StatusCode::CONFLICT
    );
    git(
        &work,
        &[
            "push",
            "--force",
            upstream_path.to_str().unwrap(),
            &format!("{tip}:refs/heads/trunk"),
        ],
    );
    let retry_owner = jobs::new_lease_owner();
    let manual = hub
        .db
        .claim_job(Some(mirror::JOB_KIND), None, &retry_owner, jobs::LEASE_SECS)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(manual.payload, job.payload);
    let outcome = jobs::run_claimed_job(&hub, &manual, &options, &retry_owner)
        .await
        .unwrap();
    assert_eq!((outcome.bytes_downloaded, outcome.objects_present), (8, 0));
    let refs = hub.open_git(&repo).unwrap().snapshot_refs().await.unwrap();
    assert_eq!(refs.get("refs/heads/trunk"), Some(&tip));
    assert_eq!(refs.get("refs/tags/v1"), Some(&tag));
    let page = html(
        browser
            .request(Method::GET, "/admin/mirrors/status", &admin, "")
            .await,
    )
    .await;
    assert!(page.contains(&tip) && page.contains("done") && page.contains("8 B / 8 B"));
    assert!(page.contains("href=\"/datasets/acme/demo\">acme/demo</a>"));
    assert!(!page.contains("every 3s"));
    let watch = browser
        .request(
            Method::POST,
            "/admin/watches",
            &admin,
            &format!("csrf={csrf}&mirror_id={}", mirror.id),
        )
        .await;
    assert_eq!(watch.status(), StatusCode::OK);
    assert!(html(watch)
        .await
        .contains("Upstream matches the published commit"));

    // Only after the approved publication may recurring sync follow newer refs.
    hub.db
        .record_mirror_sync(mirror.id, None, Some(0))
        .await
        .unwrap();
    git(&work, &["push", upstream_path.to_str().unwrap(), "trunk"]);
    assert_eq!(
        jobs::scheduler_pass(&hub).await.unwrap().enqueued,
        vec![mirror.id]
    );
    assert!(jobs::scheduler_pass(&hub)
        .await
        .unwrap()
        .enqueued
        .is_empty());
    let scheduled_owner = jobs::new_lease_owner();
    let scheduled = hub
        .db
        .claim_job(
            Some(mirror::JOB_KIND),
            None,
            &scheduled_owner,
            jobs::LEASE_SECS,
        )
        .await
        .unwrap()
        .unwrap();
    assert!(!scheduled.payload.contains("approved"));
    assert!(published_repo
        .set((Arc::clone(&hub), repo.id.clone()))
        .is_ok());
    visibility.store(3, Ordering::Relaxed);
    let scheduled = jobs::run_claimed_job(&hub, &scheduled, &options, &scheduled_owner)
        .await
        .unwrap();
    assert_eq!(
        scheduled.upstream_sha,
        Some(git(&work, &["rev-parse", "HEAD"]))
    );
    let protected = hub.db.repo_by_id(&repo.id).await.unwrap().unwrap();
    assert!(protected.private && protected.gated);
    let settings_path = "/datasets/acme/demo/settings";
    let settings = browser
        .request(Method::GET, settings_path, &admin, "")
        .await;
    assert_eq!(settings.status(), StatusCode::OK);
    let settings = html(settings).await;
    assert!(settings.contains("Mirrors are read-only."));
    assert!(!settings.contains("Save visibility"));
    let denied = browser
        .request(
            Method::POST,
            settings_path,
            &admin,
            &format!("csrf={csrf}&visibility=public"),
        )
        .await;
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    let protected = hub.db.repo_by_id(&repo.id).await.unwrap().unwrap();
    assert!(protected.private && protected.gated);
    let anon = browser
        .request(Method::GET, "/api/datasets/acme/demo", "", "")
        .await;
    assert_eq!(anon.status(), StatusCode::UNAUTHORIZED);
    server.abort();
    local_server.abort();
}
