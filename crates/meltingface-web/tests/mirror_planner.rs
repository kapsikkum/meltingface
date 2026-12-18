use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::response::Response;
use meltingface_api::AppState;
use meltingface_core::{Config, RepoId, RepoType};
use meltingface_service::{jobs, mirror, users, Hub};
use tower::ServiceExt;

const PASSWORD: &str = "a test password";
const ABC: &str = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
const HELLO: &str = "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824";
const PREVIEW: &str = "/admin/mirrors/preview";
const SELECT: &str = "/admin/mirrors/select";
const ENQUEUE: &str = "/admin/mirrors/enqueue";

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

async fn request(
    app: &axum::Router,
    method: Method,
    url: &str,
    cookie: &str,
    body: &str,
) -> Response {
    let mut request = Request::builder()
        .method(method.clone())
        .uri(url)
        .header(header::COOKIE, cookie);
    if method == Method::POST {
        request = request.header(header::CONTENT_TYPE, "application/x-www-form-urlencoded");
    }
    app.clone()
        .oneshot(request.body(Body::from(body.to_owned())).unwrap())
        .await
        .unwrap()
}

async fn html(response: Response) -> String {
    String::from_utf8(
        to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap()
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

async fn login(app: &axum::Router, name: &str) -> (String, String) {
    let page = request(app, Method::GET, "/login", "", "").await;
    let session = cookie(&page);
    let csrf = hidden(&html(page).await, "csrf");
    let form = format!("csrf={csrf}&username={name}&password=a+test+password");
    let response = request(app, Method::POST, "/login", &session, &form).await;
    assert_eq!(response.status(), StatusCode::SEE_OTHER);
    let session = cookie(&response);
    let new_repo = request(app, Method::GET, "/new", &session, "").await;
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
    let file = upstream.store.path(abc.oid());
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(file, b"abc").unwrap();
    upstream.db.upsert_lfs_object(ABC, 3).await.unwrap();
    upstream.db.mark_lfs_ref(&source.id, ABC).await.unwrap();

    // An in-process upstream on loopback serves both Git smart HTTP and the
    // Hub API; the test never contacts the public Hub.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let mock = meltingface_api::router(Arc::new(AppState::new(
        upstream,
        &endpoint,
        Default::default(),
    )));
    let server = tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });
    let hub = Arc::new(
        Hub::open(&Config {
            data_dir: dir.path().join("local"),
            upstream_allowlist: vec![endpoint.clone()],
            storage_reserve_bytes: 1,
            ..Config::default()
        })
        .await
        .unwrap(),
    );
    let file = hub.store.path(cached.oid());
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(file, b"hello").unwrap();
    users::create_user(&hub, "root-user", None, PASSWORD, true)
        .await
        .unwrap();
    users::create_user(&hub, "reader", None, PASSWORD, false)
        .await
        .unwrap();
    let app = meltingface_web::router(Arc::new(AppState::new(
        hub.clone(),
        "http://localhost",
        Default::default(),
    )))
    .await
    .unwrap();

    let (reader, reader_csrf) = login(&app, "reader").await;
    for session in ["", &reader] {
        for page in ["/admin/mirrors/new", "/admin/mirrors/status"] {
            assert_eq!(
                request(&app, Method::GET, page, session, "").await.status(),
                StatusCode::FORBIDDEN
            );
        }
        for page in [PREVIEW, SELECT, ENQUEUE, "/admin/mirrors/retry"] {
            assert_eq!(
                request(
                    &app,
                    Method::POST,
                    page,
                    session,
                    &format!("csrf={reader_csrf}")
                )
                .await
                .status(),
                StatusCode::FORBIDDEN
            );
        }
    }

    let (admin, csrf) = login(&app, "root-user").await;
    let new_url = format!("/admin/mirrors/new?repo=acme%2Fdemo&type=dataset&endpoint={endpoint}");
    let page = html(request(&app, Method::GET, &new_url, &admin, "").await).await;
    assert!(page.contains("value=\"acme/demo\""));
    assert!(page.contains("value=\"dataset\" selected"));
    for page in [PREVIEW, SELECT, ENQUEUE, "/admin/mirrors/retry"] {
        let unauthorized =
            format!("csrf=bad&draft=bad&repo=acme%2Fdemo&endpoint={endpoint}&mirror=1&job=1");
        assert_eq!(
            request(&app, Method::POST, page, &admin, &unauthorized)
                .await
                .status(),
            StatusCode::FORBIDDEN
        );
    }
    let args = format!("csrf={csrf}&repo=acme%2Fdemo&type=dataset&endpoint={endpoint}&revisions=refs%2Ftags%2Fv1&include=*.bin&exclude=*.tmp&token_env=PATH");
    let rogue = args.replace(&endpoint, &format!("{endpoint}/not-configured"));
    assert_eq!(
        request(&app, Method::POST, PREVIEW, &admin, &rogue)
            .await
            .status(),
        StatusCode::BAD_REQUEST
    );

    let response = request(&app, Method::POST, PREVIEW, &admin, &args).await;
    assert_eq!(response.status(), StatusCode::OK);
    let page = html(response).await;
    assert!(page.contains(&tip) && page.contains(&tag));
    assert!(page.contains("refs/heads/trunk") && page.contains("refs/tags/v1"));
    assert!(!page.contains("<script>.txt"));
    assert!(page.contains("script") && page.contains("Not enough disk space"));
    assert!(!page.contains("Queue sync"));
    let draft = hidden(&page, "draft");
    let low_disk = request(
        &app,
        Method::POST,
        ENQUEUE,
        &admin,
        &format!("csrf={csrf}&draft={draft}"),
    )
    .await;
    assert_eq!(low_disk.status(), StatusCode::CONFLICT);
    assert!(html(low_disk).await.contains("Not enough disk space"));
    assert!(hub.db.list_mirrors().await.unwrap().is_empty());

    let choose = format!("csrf={csrf}&draft={draft}&path=huge%255B1%255D.bin");
    let page = html(request(&app, Method::POST, SELECT, &admin, &choose).await).await;
    assert!(page.contains("8 B</dd>") && page.contains("3 B · 1 objects"));
    assert!(
        page.contains("On disk") && page.contains("Not fetched") && page.contains("Queue sync")
    );
    let draft = hidden(&page, "draft");
    let approve = format!("csrf={csrf}&draft={draft}");
    git(&work, &["commit", "--allow-empty", "-m", "moved"]);
    git(&work, &["push", upstream_path.to_str().unwrap(), "trunk"]);
    let moved = request(&app, Method::POST, ENQUEUE, &admin, &approve).await;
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
    let accepted = request(&app, Method::POST, ENQUEUE, &admin, &approve).await;
    assert_eq!(accepted.status(), StatusCode::SEE_OTHER);
    let mirror = hub.db.list_mirrors().await.unwrap().pop().unwrap();
    let owner = jobs::new_lease_owner();
    let job = hub
        .db
        .claim_job(Some(mirror::JOB_KIND), None, &owner, jobs::LEASE_SECS)
        .await
        .unwrap()
        .unwrap();
    assert!(job.payload.contains(&tip) && job.payload.contains(&tag));
    git(&work, &["push", upstream_path.to_str().unwrap(), "trunk"]);
    let changed_after_queue = mirror::run_mirror_sync(
        &hub,
        &job,
        &mirror::MirrorSyncOptions::from_hub(&hub),
        &owner,
    )
    .await;
    assert!(matches!(
        changed_after_queue,
        Err(meltingface_core::HfError::Conflict(_))
    ));
    let repo = hub.db.repo_by_id(&mirror.repo_id).await.unwrap().unwrap();
    assert!(hub
        .open_git(&repo)
        .unwrap()
        .snapshot_refs()
        .await
        .unwrap()
        .is_empty());
    git(
        &work,
        &[
            "push",
            "--force",
            upstream_path.to_str().unwrap(),
            &format!("{tip}:refs/heads/trunk"),
        ],
    );
    let outcome = jobs::run_claimed_job(
        &hub,
        &job,
        &mirror::MirrorSyncOptions::from_hub(&hub),
        &owner,
    )
    .await
    .unwrap();
    assert_eq!((outcome.bytes_downloaded, outcome.objects_present), (3, 1));
    let refs = hub.open_git(&repo).unwrap().snapshot_refs().await.unwrap();
    assert_eq!(refs.get("refs/heads/trunk"), Some(&tip));
    assert_eq!(refs.get("refs/tags/v1"), Some(&tag));
    let page = html(request(&app, Method::GET, "/admin/mirrors/status", &admin, "").await).await;
    assert!(page.contains(&tip) && page.contains("done") && page.contains("3 B / 3 B"));
    server.abort();
}
