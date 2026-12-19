use std::sync::Arc;

use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::response::Response;
use axum::Router;
use meltingface_api::AppState;
use meltingface_auth::AuthConfig;
use meltingface_core::{Config, RepoId, RepoType};
use meltingface_db::Repo;
use meltingface_git::{CommitBuilder, RefExpect, Signature};
use meltingface_service::{users, Hub};
use meltingface_store::{read_stream, LfsPointer};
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

    async fn request(&self, request: Request<Body>) -> Response {
        self.router.clone().oneshot(request).await.unwrap()
    }

    async fn get(&self, uri: &str, cookie: &str) -> Response {
        self.request(web_request(Method::GET, uri, cookie, "")).await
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
    let start = body.find(name).unwrap_or_else(|| panic!("missing row {name}"));
    let rest = &body[start..];
    let end = rest.find("</tr>").unwrap_or(rest.len());
    &rest[..end]
}

async fn store_object(hub: &Hub, bytes: &'static [u8]) -> LfsPointer {
    let (oid, size) = hub
        .store
        .put_stream(None, read_stream(bytes, bytes.len()))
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
        builder.put_file(*path, bytes.to_vec()).unwrap();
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
    let fx = Fixture::start().await;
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
    // but not in this repository's references or configured store metadata.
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
    let base = "/models/acme/demo";

    let tree_response = fx.get(&format!("{base}/tree/main"), "").await;
    assert_eq!(tree_response.status(), StatusCode::OK);
    let tree = text(tree_response).await;
    assert!(tree.contains("present.txt"));
    assert!(tree.contains("present.bin"));
    assert!(tree.contains("filtered.bin"));
    assert!(tree.contains("notes.txt"));
    let present_row = row(&tree, "present.txt");
    assert!(present_row.contains("LFS"));
    assert!(!present_row.contains("Not downloaded"));
    let filtered_row = row(&tree, "filtered.bin");
    assert!(filtered_row.contains("LFS"));
    assert!(filtered_row.contains("Not downloaded"));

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
    assert!(filtered_page.contains("Not downloaded"));
    assert!(filtered_page.contains("not downloaded"));
    assert!(filtered_page.contains("unavailable"));
    assert!(!filtered_page.contains("Storage unavailable"));
    assert!(!filtered_page.contains("filtered lfs text"));
    assert!(!filtered_page.contains(&format!("{base}/resolve/{sha}/filtered.bin")));
    assert!(!filtered_page.contains("resolve/"));
    assert!(!filtered_page.contains(">Raw<"));
    assert!(!filtered_page.contains("Download the file"));
    assert!(!filtered_page.contains("<pre class=\"code blob-code\">"));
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
    let tree = "/models/acme/private/tree/main";
    let blob = "/models/acme/private/blob/main/secret.txt";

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
