use std::{net::SocketAddr, sync::Arc};

use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::response::Response;
use axum::Router;
use meltingface_api::AppState;
use meltingface_auth::AuthConfig;
use meltingface_core::{Config, RepoId, RepoType, S3Config};
use meltingface_db::Repo;
use meltingface_git::{CommitBuilder, RefExpect, Signature};
use meltingface_service::{users, Hub};
use meltingface_store::{read_stream, FsBlobStore, LfsPointer};
use tower::ServiceExt;

const PASSWORD: &str = "test-password";
const PRESENT: &[u8] = b"present lfs text\n";
const BINARY: &[u8] = b"\0binary lfs\n";
const FILTERED: &[u8] = b"filtered lfs text\n";

struct Fixture {
    _temp: tempfile::TempDir,
    hub: Arc<Hub>,
    router: Router,
}

impl Fixture {
    async fn start() -> Self {
        Self::with_s3(None).await
    }

    async fn with_s3(addr: Option<SocketAddr>) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let lfs_s3 = addr.map(|addr| S3Config {
            bucket: "melt-test".into(),
            region: "us-east-1".into(),
            prefix: format!(
                "test/web/{}",
                temp.path().file_name().unwrap().to_str().unwrap()
            ),
            endpoint: Some(format!("http://{addr}")),
            allow_http: true,
            virtual_hosted_style: false,
        });
        let hub = Arc::new(
            Hub::open(&Config {
                data_dir: temp.path().join("hub"),
                lfs_s3,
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

    async fn request(&self, request: Request<Body>) -> Response {
        self.router.clone().oneshot(request).await.unwrap()
    }

    async fn get(&self, uri: &str, cookie: &str) -> Response {
        self.request(web_request(Method::GET, uri, cookie, ""))
            .await
    }

    async fn login(&self, username: &str) -> String {
        let page = self.get("/login", "").await;
        let session = cookie(&page);
        let csrf = hidden(&text(page).await, "csrf");
        let form = format!("csrf={csrf}&username={username}&password=test-password");
        let response = self
            .request(web_request(Method::POST, "/login", &session, &form))
            .await;
        assert_eq!(response.status(), StatusCode::SEE_OTHER);
        cookie(&response)
    }
}

fn web_request(method: Method, uri: &str, cookie: &str, body: &str) -> Request<Body> {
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

fn row<'a>(body: &'a str, name: &str) -> &'a str {
    body.split("</tr>")
        .find(|row| row.contains(&format!(">{name}</a>")))
        .unwrap_or_else(|| panic!("missing row {name}"))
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

async fn commit(hub: &Hub, repo: &Repo, files: &[(&str, Vec<u8>)]) -> String {
    let mut builder = CommitBuilder::new(hub.open_git(repo).unwrap(), None);
    for (path, bytes) in files {
        builder.put_file(path, bytes.to_vec()).unwrap();
    }
    let sig = Signature::now("Fixture", "fixture@example.test");
    builder
        .commit(
            sig.clone(),
            sig,
            "initial",
            &format!("refs/heads/{}", repo.default_branch),
            RefExpect::MustNotExist,
        )
        .await
        .unwrap()
        .commit
}

#[tokio::test]
async fn filtered_lfs_is_labelled_unavailable_without_dead_download_links() {
    exercise_lfs_availability(Fixture::start().await).await;
}

#[tokio::test]
#[ignore = "requires a disposable loopback S3-compatible service; see docs/storage.md"]
async fn s3_lfs_browser_checks_metadata_and_preview() {
    let addr: SocketAddr = std::env::var("MELTFACE_TEST_S3_ADDR")
        .unwrap()
        .parse()
        .unwrap();
    assert!(addr.ip().is_loopback());
    assert!(std::env::var("AWS_ACCESS_KEY_ID").is_ok_and(|s| s == "melt-test-key"));
    assert!(std::env::var("AWS_SECRET_ACCESS_KEY").is_ok_and(|s| s == "melt-test-secret"));
    assert!(std::env::var_os("AWS_SESSION_TOKEN").is_none());
    exercise_lfs_availability(Fixture::with_s3(Some(addr)).await).await;
}

async fn exercise_lfs_availability(fx: Fixture) {
    let demo = fx
        .hub
        .create_repo(
            None,
            RepoType::Model,
            &RepoId::parse("acme/demo").unwrap(),
            false,
            "main",
        )
        .await
        .unwrap();
    let other = fx
        .hub
        .create_repo(
            None,
            RepoType::Model,
            &RepoId::parse("acme/other").unwrap(),
            false,
            "main",
        )
        .await
        .unwrap();

    let present = store_object(&fx.hub, PRESENT).await;
    fx.hub
        .db
        .mark_lfs_ref(&demo.id, present.oid().as_str())
        .await
        .unwrap();
    let binary = store_object(&fx.hub, BINARY).await;
    fx.hub
        .db
        .mark_lfs_ref(&demo.id, binary.oid().as_str())
        .await
        .unwrap();

    // The filtered object exists in the shared store and in another repository,
    // but this repository has no reference or grant for it.
    let filtered = store_object(&fx.hub, FILTERED).await;
    fx.hub
        .db
        .mark_lfs_ref(&other.id, filtered.oid().as_str())
        .await
        .unwrap();
    assert!(fx.hub.blob_exists(filtered.oid()).await.unwrap());

    let sha = commit(
        &fx.hub,
        &demo,
        &[
            ("present.txt", present.to_bytes()),
            ("present.bin", binary.to_bytes()),
            ("filtered.bin", filtered.to_bytes()),
            ("notes.txt", b"plain git file\n".to_vec()),
        ],
    )
    .await;
    let base = "/acme/demo";

    let tree_response = fx.get(&format!("{base}/tree/main"), "").await;
    assert_eq!(tree_response.status(), StatusCode::OK);
    let tree = text(tree_response).await;
    assert!(tree.contains("present.txt"));
    assert!(tree.contains("present.bin"));
    assert!(tree.contains("filtered.bin"));
    assert!(tree.contains("notes.txt"));
    let present_row = row(&tree, "present.txt");
    assert!(present_row.contains("LFS"));
    assert!(!present_row.contains("Not indexed"));
    let filtered_row = row(&tree, "filtered.bin");
    assert!(filtered_row.contains("LFS"));
    assert!(filtered_row.contains("Not indexed"));
    assert!(!row(&tree, "notes.txt").contains("pill-lfs"));
    assert!(!row(&tree, "notes.txt").contains("pill-warn"));

    let present_response = fx.get(&format!("{base}/blob/main/present.txt"), "").await;
    assert_eq!(present_response.status(), StatusCode::OK);
    let present_page = text(present_response).await;
    assert!(present_page.contains("present lfs text"));
    assert!(present_page.contains(&format!("{base}/resolve/{sha}/present.txt")));
    assert!(!present_page.contains("Not downloaded"));
    assert!(!present_page.contains("Storage unavailable"));

    let binary_response = fx.get(&format!("{base}/blob/main/present.bin"), "").await;
    assert_eq!(binary_response.status(), StatusCode::OK);
    let binary_page = text(binary_response).await;
    assert!(binary_page.contains("Binary or non-UTF-8 file"));
    assert!(binary_page.contains(&format!("{base}/resolve/{sha}/present.bin")));
    assert!(binary_page.contains("Download the file"));

    let filtered_response = fx.get(&format!("{base}/blob/main/filtered.bin"), "").await;
    assert_eq!(filtered_response.status(), StatusCode::OK);
    let filtered_page = text(filtered_response).await;
    assert!(filtered_page.contains("not downloaded"));
    assert!(filtered_page.contains("unavailable"));
    assert!(!filtered_page.contains("Storage unavailable"));
    assert!(!filtered_page.contains("filtered lfs text"));
    assert_unavailable(&filtered_page, "Not downloaded");
    assert_eq!(
        fx.get(&format!("{base}/resolve/{sha}/filtered.bin"), "")
            .await
            .status(),
        StatusCode::NOT_FOUND
    );

    let notes_response = fx.get(&format!("{base}/blob/main/notes.txt"), "").await;
    assert_eq!(notes_response.status(), StatusCode::OK);
    let notes_page = text(notes_response).await;
    assert!(notes_page.contains("plain git file"));
    assert!(notes_page.contains(&format!("{base}/resolve/{sha}/notes.txt")));
    assert!(!notes_page.contains("pill-lfs"));
    assert!(!notes_page.contains("pill-warn"));

    let ranged = fx
        .request(
            Request::builder()
                .uri(format!("{base}/resolve/{sha}/present.txt"))
                .header(header::RANGE, "bytes=0-6")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
    assert_eq!(ranged.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(ranged.headers()[header::CONTENT_RANGE], "bytes 0-6/17");
    assert_eq!(text(ranged).await, "present");

    assert!(fx.hub.store.delete(present.oid()).await.unwrap());
    let missing = fx.get(&format!("{base}/blob/main/present.txt"), "").await;
    assert_eq!(missing.status(), StatusCode::OK);
    assert_unavailable(&text(missing).await, "Not downloaded");
}

#[tokio::test]
async fn live_grants_match_resolve_but_the_index_does_not_guarantee_bytes() {
    let fx = Fixture::start().await;
    let demo = fx
        .hub
        .create_repo(
            None,
            RepoType::Model,
            &RepoId::parse("acme/grants").unwrap(),
            false,
            "main",
        )
        .await
        .unwrap();
    let live = store_object(&fx.hub, PRESENT).await;
    let expired = store_object(&fx.hub, FILTERED).await;
    let corrupt = store_object(&fx.hub, b"good bytes").await;
    let wrong_size = store_object(&fx.hub, b"valid size").await;
    let large = store_object(&fx.hub, &vec![b'a'; 256 * 1024 + 1]).await;
    fx.hub
        .record_upload_grant(&demo.id, live.oid(), live.size())
        .await
        .unwrap();
    fx.hub
        .db
        .record_upload_grant(&demo.id, expired.oid().as_str(), expired.size() as i64, 0)
        .await
        .unwrap();
    for pointer in [&corrupt, &wrong_size, &large] {
        fx.hub
            .db
            .mark_lfs_ref(&demo.id, pointer.oid().as_str())
            .await
            .unwrap();
    }
    for (pointer, bad_bytes) in [(&corrupt, &b"bad! bytes"[..]), (&wrong_size, &b"short"[..])] {
        assert!(fx.hub.store.delete(pointer.oid()).await.unwrap());
        std::fs::write(
            FsBlobStore::blob_path(fx.hub.data_dir(), pointer.oid()),
            bad_bytes,
        )
        .unwrap();
    }

    let sha = commit(
        &fx.hub,
        &demo,
        &[
            ("live.txt", live.to_bytes()),
            ("live-copy.txt", live.to_bytes()),
            ("expired.txt", expired.to_bytes()),
            ("corrupt.txt", corrupt.to_bytes()),
            ("short.txt", wrong_size.to_bytes()),
            ("large.txt", large.to_bytes()),
        ],
    )
    .await;
    let base = "/acme/grants";
    let tree_response = fx.get(&format!("{base}/tree/main"), "").await;
    assert_eq!(tree_response.status(), StatusCode::OK);
    let tree = text(tree_response).await;
    assert!(tree.contains("Open a file to check availability"));
    assert!(row(&tree, "expired.txt").contains("Not indexed"));
    for name in [
        "live.txt",
        "live-copy.txt",
        "corrupt.txt",
        "short.txt",
        "large.txt",
    ] {
        let row = row(&tree, name);
        assert!(row.contains("pill-lfs"));
        assert!(!row.contains("pill-warn"));
    }

    let live_response = fx.get(&format!("{base}/blob/main/live.txt"), "").await;
    assert_eq!(live_response.status(), StatusCode::OK);
    let live_page = text(live_response).await;
    assert!(live_page.contains("present lfs text"));
    assert!(live_page.contains(&format!("{base}/resolve/{sha}/live.txt")));
    let resolved = fx.get(&format!("{base}/resolve/{sha}/live.txt"), "").await;
    assert_eq!(resolved.status(), StatusCode::OK);
    assert_eq!(text(resolved).await.as_bytes(), PRESENT);
    let expired_response = fx.get(&format!("{base}/blob/main/expired.txt"), "").await;
    assert_eq!(expired_response.status(), StatusCode::OK);
    assert_unavailable(&text(expired_response).await, "Not downloaded");

    for name in ["corrupt.txt", "short.txt"] {
        let response = fx.get(&format!("{base}/blob/main/{name}"), "").await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = text(response).await;
        assert_unavailable(&body, "Storage unavailable");
        assert!(!body.contains("bad! bytes"));
    }
    assert_eq!(
        fx.get(&format!("{base}/resolve/{sha}/short.txt"), "")
            .await
            .status(),
        StatusCode::INTERNAL_SERVER_ERROR
    );

    let path = format!("{base}/blob/main/large.txt");
    let available = fx.get(&path, "").await;
    assert_eq!(available.status(), StatusCode::OK);
    let available = text(available).await;
    assert!(available.contains("exceeds the 256 KiB preview limit"));
    assert!(available.contains(&format!("{base}/resolve/{sha}/large.txt")));
    assert!(!available.contains("blob-code"));

    assert!(fx.hub.store.delete(large.oid()).await.unwrap());
    let missing = fx.get(&path, "").await;
    assert_eq!(missing.status(), StatusCode::OK);
    assert_unavailable(&text(missing).await, "Not downloaded");
    assert_eq!(
        fx.get(&format!("{base}/resolve/{sha}/large.txt"), "")
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
}

fn assert_unavailable(page: &str, status: &str) {
    assert!(page.contains(&format!("class=\"pill pill-warn\">{status}</span>")));
    assert!(!page.contains("/resolve/"));
    assert!(!page.contains(">Raw<"));
    assert!(!page.contains("Download the file"));
    assert!(!page.contains("blob-code"));
}

#[tokio::test]
async fn lfs_pages_require_repository_read_access() {
    let fx = Fixture::start().await;
    let private = fx
        .hub
        .create_repo(
            None,
            RepoType::Model,
            &RepoId::parse("acme/private").unwrap(),
            true,
            "main",
        )
        .await
        .unwrap();
    let pointer = store_object(&fx.hub, PRESENT).await;
    fx.hub
        .db
        .mark_lfs_ref(&private.id, pointer.oid().as_str())
        .await
        .unwrap();
    commit(&fx.hub, &private, &[("secret.txt", pointer.to_bytes())]).await;

    let normal = fx.login("normal-user").await;
    let admin = fx.login("admin-user").await;
    let tree = "/acme/private/tree/main";
    let blob = "/acme/private/blob/main/secret.txt";

    for session in [normal.as_str(), ""] {
        for path in [tree, blob] {
            let response = fx.get(path, session).await;
            assert_eq!(response.status(), StatusCode::NOT_FOUND);
            let body = text(response).await;
            assert!(!body.contains("secret.txt"));
            assert!(!body.contains("present lfs text"));
        }
    }

    let tree_response = fx.get(tree, &admin).await;
    assert_eq!(tree_response.status(), StatusCode::OK);
    assert!(text(tree_response).await.contains("secret.txt"));
    let blob_response = fx.get(blob, &admin).await;
    assert_eq!(blob_response.status(), StatusCode::OK);
    let body = text(blob_response).await;
    assert!(body.contains("present lfs text"));
    assert!(!body.contains("Not downloaded"));
}
