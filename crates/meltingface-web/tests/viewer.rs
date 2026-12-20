use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
    StructArray, Time32MillisecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::response::Response;
use meltingface_api::AppState;
use meltingface_auth::AuthConfig;
use meltingface_core::{Config, RepoId, RepoType, S3Config};
use meltingface_db::{NewMirror, Repo};
use meltingface_git::{CommitBuilder, RefExpect, Signature};
use meltingface_service::{users, Hub};
use meltingface_store::{
    read_stream, BlobReader, BlobStore, ByteStream, DynBlobStore, LfsPointer, Oid, StoreError,
};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::metadata::ParquetMetaDataReader;
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use tower::ServiceExt;

const PASSWORD: &str = "test-password";

struct Fixture {
    _temp: tempfile::TempDir,
    hub: Arc<Hub>,
    router: axum::Router,
    reads: Arc<Mutex<Vec<ReadCall>>>,
    upstream: String,
    upstream_hits: Arc<AtomicUsize>,
    upstream_task: tokio::task::JoinHandle<()>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.upstream_task.abort();
    }
}

#[derive(Debug, PartialEq, Eq)]
enum ReadCall {
    Head(Oid),
    Whole(Oid),
    Range(Oid, u64, Option<u64>),
}

struct RecordingStore {
    inner: DynBlobStore,
    calls: Arc<Mutex<Vec<ReadCall>>>,
}

#[async_trait::async_trait]
impl BlobStore for RecordingStore {
    async fn exists(&self, oid: &Oid) -> Result<bool, StoreError> {
        self.calls.lock().unwrap().push(ReadCall::Head(oid.clone()));
        self.inner.exists(oid).await
    }

    async fn size(&self, oid: &Oid) -> Result<u64, StoreError> {
        self.calls.lock().unwrap().push(ReadCall::Head(oid.clone()));
        self.inner.size(oid).await
    }

    async fn open_read(&self, oid: &Oid) -> Result<BlobReader, StoreError> {
        self.calls
            .lock()
            .unwrap()
            .push(ReadCall::Whole(oid.clone()));
        self.inner.open_read(oid).await
    }

    async fn open_range(
        &self,
        oid: &Oid,
        start: u64,
        len: Option<u64>,
    ) -> Result<BlobReader, StoreError> {
        self.calls
            .lock()
            .unwrap()
            .push(ReadCall::Range(oid.clone(), start, len));
        self.inner.open_range(oid, start, len).await
    }

    async fn put_stream(
        &self,
        expected: Option<(Oid, u64)>,
        stream: ByteStream,
    ) -> Result<(Oid, u64), StoreError> {
        self.inner.put_stream(expected, stream).await
    }

    async fn delete(&self, oid: &Oid) -> Result<bool, StoreError> {
        self.inner.delete(oid).await
    }

    async fn list(&self) -> Result<Vec<Oid>, StoreError> {
        self.inner.list().await
    }
}

impl Fixture {
    async fn start() -> Self {
        Self::with_s3(None).await
    }

    async fn with_s3(addr: Option<SocketAddr>) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream = format!("http://{}", listener.local_addr().unwrap());
        let upstream_hits = Arc::new(AtomicUsize::new(0));
        let hits = upstream_hits.clone();
        let trap = axum::Router::new().fallback(move || {
            let hits = hits.clone();
            async move {
                hits.fetch_add(1, Ordering::Relaxed);
                StatusCode::IM_A_TEAPOT
            }
        });
        let upstream_task = tokio::spawn(async move { axum::serve(listener, trap).await.unwrap() });
        let lfs_s3 = addr.map(|addr| S3Config {
            bucket: "melt-test".into(),
            region: "us-east-1".into(),
            prefix: format!(
                "test/viewer/{}",
                temp.path().file_name().unwrap().to_str().unwrap()
            ),
            endpoint: Some(format!("http://{addr}")),
            allow_http: true,
            virtual_hosted_style: false,
        });
        let mut hub = Hub::open(&Config {
            data_dir: temp.path().join("hub"),
            lfs_s3,
            upstream_allowlist: vec![upstream.clone()],
            ..Config::default()
        })
        .await
        .unwrap();
        let reads = Arc::new(Mutex::new(Vec::new()));
        hub.store = Arc::new(RecordingStore {
            inner: hub.store.clone(),
            calls: reads.clone(),
        });
        let hub = Arc::new(hub);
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
            reads,
            upstream,
            upstream_hits,
            upstream_task,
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
        let form = format!("csrf={csrf}&username={username}&password={PASSWORD}");
        let response = self.request(Method::POST, "/login", &session, &form).await;
        assert_eq!(response.status(), StatusCode::SEE_OTHER);
        cookie(&response)
    }

    async fn dataset(&self, name: &str, private: bool) -> Repo {
        self.hub
            .create_repo(
                None,
                RepoType::Dataset,
                &RepoId::parse(&format!("acme/{name}")).unwrap(),
                private,
                "main",
            )
            .await
            .unwrap()
    }

    fn assert_ranges(&self, pointer: &LfsPointer) {
        let reads = self.reads.lock().unwrap();
        assert_eq!(reads.first(), Some(&ReadCall::Head(pointer.oid().clone())));
        assert!(reads.len() > 4);
        for call in &reads[1..] {
            let ReadCall::Range(oid, start, Some(len)) = call else {
                panic!("unexpected store call: {call:?}")
            };
            assert_eq!(oid, pointer.oid());
            assert!(*len > 0 && *len <= 16 * 1024 * 1024);
            assert!(*start + *len <= pointer.size());
            assert!(*len < pointer.size());
        }
        assert!(reads.contains(&ReadCall::Range(
            pointer.oid().clone(),
            pointer.size() - 8,
            Some(8)
        )));
        assert_eq!(self.upstream_hits.load(Ordering::Relaxed), 0);
    }
}

async fn text(response: Response) -> String {
    String::from_utf8(
        to_bytes(response.into_body(), 4 << 20)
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

async fn store_lfs(hub: &Hub, repo: &Repo, bytes: &[u8]) -> LfsPointer {
    let pointer = store_object(hub, bytes).await;
    hub.db
        .mark_lfs_ref(&repo.id, pointer.oid().as_str())
        .await
        .unwrap();
    pointer
}

async fn commit_files(
    hub: &Hub,
    repo: &Repo,
    parent: Option<&str>,
    files: &[(&str, Vec<u8>)],
) -> String {
    let mut builder = CommitBuilder::new(hub.open_git(repo).unwrap(), parent.map(str::to_owned));
    for (path, bytes) in files {
        builder.put_file(path, bytes.clone()).unwrap();
    }
    let sig = Signature::now("Fixture", "fixture@example.test");
    let (expect, ref_name) = match parent {
        Some(parent) => (
            RefExpect::MustMatch(parent.to_owned()),
            format!("refs/heads/{}", repo.default_branch),
        ),
        None => (
            RefExpect::MustNotExist,
            format!("refs/heads/{}", repo.default_branch),
        ),
    };
    builder
        .commit(sig.clone(), sig, "fixture commit", &ref_name, expect)
        .await
        .unwrap()
        .commit
}

fn parquet_bytes(schema: Arc<Schema>, batch: RecordBatch, props: WriterProperties) -> Vec<u8> {
    let mut out = Vec::new();
    {
        let mut writer = ArrowWriter::try_new(&mut out, schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }
    out
}

fn paged_parquet(rows: usize) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, true),
        Field::new("ok", DataType::Boolean, false),
        Field::new("score", DataType::Float64, true),
    ]));
    let ids: Vec<i64> = (0..rows as i64).collect();
    let labels: Vec<Option<String>> = (0..rows)
        .map(|i| (i != 0).then(|| format!("row-{i:02}")))
        .collect();
    let oks: Vec<bool> = (0..rows).map(|i| i % 2 == 0).collect();
    let scores: Vec<Option<f64>> = (0..rows)
        .map(|i| (i % 11 != 0).then_some(i as f64 * 0.5))
        .collect();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(ids)) as ArrayRef,
            Arc::new(StringArray::from(labels)) as ArrayRef,
            Arc::new(BooleanArray::from(oks)) as ArrayRef,
            Arc::new(Float64Array::from(scores)) as ArrayRef,
        ],
    )
    .unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_size(10)
        .set_compression(Compression::SNAPPY)
        .build();
    parquet_bytes(schema, batch, props)
}

fn row_groups_in(bytes: &[u8]) -> usize {
    let len_bytes = &bytes[bytes.len() - 8..bytes.len() - 4];
    let meta_len = u32::from_le_bytes(len_bytes.try_into().unwrap()) as usize;
    let footer = &bytes[bytes.len() - 8 - meta_len..bytes.len() - 8];
    ParquetMetaDataReader::decode_metadata(footer)
        .unwrap()
        .num_row_groups()
}

#[tokio::test]
async fn parquet_paging_is_file_scoped_nonzero_and_above_the_card_without_readme() {
    let fx = Fixture::start().await;
    let repo = fx.dataset("paged", false).await;
    let bytes = paged_parquet(60);
    assert!(row_groups_in(&bytes) > 1);
    let pointer = store_lfs(&fx.hub, &repo, &bytes).await;
    let sha = commit_files(
        &fx.hub,
        &repo,
        None,
        &[("data/paged.parquet", pointer.to_bytes())],
    )
    .await;

    let response = fx.get("/datasets/acme/paged", "").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = text(response).await;
    let preview = body.find("id=\"dataset-preview\"").unwrap();
    let readme = body.find("class=\"panel readme\"").unwrap();
    assert!(preview < readme, "preview must be above the README/card");
    assert!(body.contains("Pinned to"));
    assert!(body.contains(&sha));
    assert!(body.contains("File metadata reports 60 rows; showing rows 1-25"));
    assert!(body.contains("Int64"));
    assert!(body.contains("Utf8"));
    assert!(body.contains("Boolean"));
    assert!(body.contains("Float64"));
    assert!(body.contains("row-01"));
    assert!(body.contains("viewer-null"));
    assert!(!body.contains("row-25"));
    assert!(body.contains(&format!(
        "/datasets/acme/paged?commit={sha}&#38;file=data%2Fpaged%2Eparquet&#38;page=2"
    )));
    fx.assert_ranges(&pointer);

    let page2_path = format!("/datasets/acme/paged?commit={sha}&file=data%2Fpaged.parquet&page=2");
    let page2 = text(fx.get(&page2_path, "").await).await;
    assert!(page2.contains("row-25"));
    assert!(page2.contains("row-49"));
    assert!(!page2.contains("row-01"));
    assert!(page2.contains("showing rows 26-50"));
    assert!(page2.contains("Page 2"));

    let page3_path = format!("/datasets/acme/paged?commit={sha}&file=data%2Fpaged.parquet&page=3");
    let page3 = text(fx.get(&page3_path, "").await).await;
    assert!(page3.contains("row-50"));
    assert!(page3.contains("row-59"));
    assert!(!page3.contains("row-25"));
    assert!(!page3.contains("rel=\"next\""));

    fx.hub.flush_activity().await;
    assert_eq!(
        fx.hub
            .db
            .repo_activity(&repo.id, meltingface_db::now())
            .await
            .unwrap()
            .total,
        0,
        "the viewer's internal Parquet reads must not count as HTTP downloads"
    );
    let download = fx
        .get(
            &format!("/datasets/acme/paged/resolve/{sha}/data/paged.parquet"),
            "",
        )
        .await;
    assert_eq!(download.status(), StatusCode::OK);
    assert_eq!(
        to_bytes(download.into_body(), bytes.len())
            .await
            .unwrap()
            .as_ref(),
        bytes.as_slice()
    );
    fx.hub.flush_activity().await;

    let card = text(fx.get(&page3_path, "").await).await;
    assert!(card.contains("showing rows 51-60"));
    assert!(card.contains("class=\"activity-chart\""));
    assert!(card.contains("<dt>Total full-file responses</dt><dd class=\"repo-value\">1</dd>"));
}

#[tokio::test]
async fn hostile_cells_are_escaped_and_long_cells_are_truncated() {
    let fx = Fixture::start().await;
    let repo = fx.dataset("hostile", false).await;
    let schema = Arc::new(Schema::new(vec![
        Field::new("<b>payload</b>", DataType::Utf8, false),
        Field::new("long", DataType::Utf8, false),
    ]));
    let hostile = "<script>alert(\"x\")</script> & <img src=x onerror=alert(1)>";
    let long = "z".repeat(4096);
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec![hostile])) as ArrayRef,
            Arc::new(StringArray::from(vec![long])) as ArrayRef,
        ],
    )
    .unwrap();
    let bytes = parquet_bytes(schema, batch, WriterProperties::builder().build());
    let pointer = store_lfs(&fx.hub, &repo, &bytes).await;
    let sha = commit_files(
        &fx.hub,
        &repo,
        None,
        &[("evil.parquet", pointer.to_bytes())],
    )
    .await;

    let body = text(
        fx.get(
            &format!("/datasets/acme/hostile?commit={sha}&file=evil.parquet"),
            "",
        )
        .await,
    )
    .await;
    assert!(body.contains("dataset-preview"));
    assert!(!body.contains("<script>alert(\"x\")"));
    assert!(!body.contains("<img src=x"));
    assert!(body.contains("&#60;script&#62;alert"));
    assert!(body.contains("&#60;b&#62;payload&#60;/b&#62;"));
    assert!(body.contains("viewer-ellipsis"));
    assert!(body.contains(&format!("<div class=\"viewer-value\">{}", "z".repeat(256))));
    assert!(!body.contains(&"z".repeat(300)));
}

#[tokio::test]
async fn private_previews_require_read_access_and_are_not_shared_cached() {
    let fx = Fixture::start().await;
    let repo = fx.dataset("private", true).await;
    let bytes = paged_parquet(3);
    let pointer = store_lfs(&fx.hub, &repo, &bytes).await;
    let sha = commit_files(
        &fx.hub,
        &repo,
        None,
        &[("secret.parquet", pointer.to_bytes())],
    )
    .await;
    let pinned = format!("/datasets/acme/private?commit={sha}&file=secret.parquet");

    let anonymous = fx.get(&pinned, "").await;
    assert_eq!(anonymous.status(), StatusCode::NOT_FOUND);
    assert!(!text(anonymous).await.contains("row-01"));

    let normal = fx.login("normal-user").await;
    let denied = fx.get(&pinned, &normal).await;
    assert_eq!(denied.status(), StatusCode::NOT_FOUND);
    assert!(!text(denied).await.contains("row-01"));
    assert!(fx.reads.lock().unwrap().is_empty());

    let admin = fx.login("admin-user").await;
    let allowed = fx.get(&pinned, &admin).await;
    assert_eq!(allowed.status(), StatusCode::OK);
    assert_eq!(
        allowed.headers()[header::CACHE_CONTROL],
        "private, no-store"
    );
    assert!(allowed
        .headers()
        .get_all(header::VARY)
        .iter()
        .any(|value| value.as_bytes().eq_ignore_ascii_case(b"Cookie")));
    let body = text(allowed).await;
    assert!(body.contains("row-01"));
    assert!(body.contains("File metadata reports 3 rows"));
}

#[tokio::test]
async fn revision_pins_keep_preview_navigation_on_the_chosen_commit() {
    let fx = Fixture::start().await;
    let repo = fx.dataset("pinned", false).await;
    let old_bytes = paged_parquet(2);
    let old_pointer = store_lfs(&fx.hub, &repo, &old_bytes).await;
    let old_sha = commit_files(
        &fx.hub,
        &repo,
        None,
        &[("rev.parquet", old_pointer.to_bytes())],
    )
    .await;

    let new_bytes = paged_parquet(30);
    let new_pointer = store_lfs(&fx.hub, &repo, &new_bytes).await;
    let new_sha = commit_files(
        &fx.hub,
        &repo,
        Some(&old_sha),
        &[("rev.parquet", new_pointer.to_bytes())],
    )
    .await;
    assert_ne!(old_sha, new_sha);

    let current = text(fx.get("/datasets/acme/pinned", "").await).await;
    assert!(current.contains("File metadata reports 30 rows"));
    assert!(current.contains("row-24"));
    assert!(!current.contains("row-25"));

    let old_url = format!("/datasets/acme/pinned?commit={old_sha}&file=rev.parquet");
    let old = text(fx.get(&old_url, "").await).await;
    assert!(old.contains(&old_sha));
    assert!(old.contains("File metadata reports 2 rows"));
    assert!(old.contains("row-01"));
    assert!(!old.contains("row-25"));
    assert!(!old.contains(&new_sha));
    assert!(!old.contains("page=2"));

    let other = fx.dataset("other-pin", false).await;
    commit_files(&fx.hub, &other, None, &[("rev.parquet", paged_parquet(2))]).await;
    let wrong_repo = fx
        .get(
            &format!("/datasets/acme/other-pin?commit={old_sha}&file=rev.parquet"),
            "",
        )
        .await;
    assert_eq!(wrong_repo.status(), StatusCode::NOT_FOUND);
    assert!(!text(wrong_repo).await.contains("row-01"));
}

#[tokio::test]
async fn split_grouping_uses_declared_metadata_and_falls_back_to_paths() {
    let fx = Fixture::start().await;
    let repo = fx.dataset("grouped", false).await;
    let train = paged_parquet(2);
    let test = paged_parquet(4);
    let train_pointer = store_lfs(&fx.hub, &repo, &train).await;
    let test_pointer = store_lfs(&fx.hub, &repo, &test).await;
    let readme = b"---\nconfigs:\n- config_name: tiny\n  data_files:\n  - split: train\n    path: data/train-*.parquet\n  - split: test\n    path: data/test.parquet\n---\n# Grouped\n";
    let sha = commit_files(
        &fx.hub,
        &repo,
        None,
        &[
            ("README.md", readme.to_vec()),
            ("data/train-000.parquet", train_pointer.to_bytes()),
            ("data/test.parquet", test_pointer.to_bytes()),
        ],
    )
    .await;
    let body = text(
        fx.get(
            &format!("/datasets/acme/grouped?commit={sha}&file=data%2Ftrain-000.parquet"),
            "",
        )
        .await,
    )
    .await;
    assert!(body.contains("viewer-group"));
    assert!(body.contains("tiny"));
    assert!(body.contains("train"));
    assert!(body.contains("test"));
    assert!(body.contains("data/test.parquet"));
    assert!(!body.contains("viewer-file-flat"));
    assert!(body.contains("File metadata reports 2 rows"));
    let preview = body.find("id=\"dataset-preview\"").unwrap();
    let readme = body.find("class=\"readme-bar\"").unwrap();
    assert!(
        preview < readme,
        "preview must precede the real README chrome"
    );
    assert!(body[readme..].contains("class=\"markdown readme-body\" hx-disable"));
    assert!(body[readme..].contains(">Grouped</h1>"));
    let selected = text(
        fx.get(
            &format!("/datasets/acme/grouped?commit={sha}&config=tiny&split=test"),
            "",
        )
        .await,
    )
    .await;
    assert!(selected.contains("row-03"));
    let mismatched = fx
        .get(
            &format!(
                "/datasets/acme/grouped?commit={sha}&file=data%2Ftrain-000.parquet&split=test"
            ),
            "",
        )
        .await;
    assert_eq!(mismatched.status(), StatusCode::NOT_FOUND);

    // Malformed metadata must not be guessed; fall back to path selection.
    let repo2 = fx.dataset("fallback", false).await;
    let pointer = store_lfs(&fx.hub, &repo2, &train).await;
    let sha2 = commit_files(
        &fx.hub,
        &repo2,
        None,
        &[
            (
                "README.md",
                b"---\nconfigs: not-a-list\n---\n# Broken metadata\n".to_vec(),
            ),
            ("data/train.parquet", pointer.to_bytes()),
        ],
    )
    .await;
    let fallback = text(
        fx.get(
            &format!("/datasets/acme/fallback?commit={sha2}&file=data%2Ftrain.parquet"),
            "",
        )
        .await,
    )
    .await;
    assert!(fallback.contains("viewer-file-flat"));
    assert!(!fallback.contains("viewer-group"));
    assert!(fallback.contains("data/train.parquet"));
}

#[tokio::test]
async fn partial_mirror_is_missing_not_empty_and_unclaimed_objects_are_not_probed() {
    let fx = Fixture::start().await;
    let repo = fx.dataset("partial", false).await;
    fx.hub
        .db
        .create_planned_mirror(
            &NewMirror::new(&repo.id, &fx.upstream, "remote/dataset", RepoType::Dataset),
            false,
            "mirror_sync",
            "{}",
        )
        .await
        .unwrap();
    let present_bytes = paged_parquet(2);
    let present_pointer = store_lfs(&fx.hub, &repo, &present_bytes).await;

    // A different, private repo owns these exact bytes. A public pointer
    // cannot use the viewer as an oracle for even the object's size.
    let owner = fx.dataset("private-owner", true).await;
    let unclaimed_pointer = store_lfs(&fx.hub, &owner, &paged_parquet(9)).await;
    // An object is claimed but its bytes were deleted from the store.
    let deleted_pointer = store_lfs(&fx.hub, &repo, &paged_parquet(6)).await;
    assert_ne!(present_pointer.oid(), unclaimed_pointer.oid());
    assert_ne!(present_pointer.oid(), deleted_pointer.oid());
    assert!(fx.hub.store.delete(deleted_pointer.oid()).await.unwrap());

    let sha = commit_files(
        &fx.hub,
        &repo,
        None,
        &[
            ("a-missing.parquet", unclaimed_pointer.to_bytes()),
            ("b-deleted.parquet", deleted_pointer.to_bytes()),
            ("c-present.parquet", present_pointer.to_bytes()),
        ],
    )
    .await;

    let missing = text(
        fx.get(
            &format!("/datasets/acme/partial?commit={sha}&file=a-missing.parquet"),
            "",
        )
        .await,
    )
    .await;
    assert!(missing.contains("Missing file"));
    assert!(missing.contains("not available locally"));
    assert!(missing.contains("dataset-preview"));
    assert!(!missing.contains("No Parquet files"));
    assert!(!missing.contains("File metadata reports"));
    assert!(!missing.contains("row-08"));
    assert!(fx.reads.lock().unwrap().is_empty());

    let deleted = text(
        fx.get(
            &format!("/datasets/acme/partial?commit={sha}&file=b-deleted.parquet"),
            "",
        )
        .await,
    )
    .await;
    assert!(deleted.contains("Missing file"));
    assert!(!deleted.contains("No Parquet files"));
    assert_eq!(
        *fx.reads.lock().unwrap(),
        [ReadCall::Head(deleted_pointer.oid().clone())]
    );
    fx.reads.lock().unwrap().clear();

    let present = text(
        fx.get(
            &format!("/datasets/acme/partial?commit={sha}&file=c-present.parquet"),
            "",
        )
        .await,
    )
    .await;
    assert!(present.contains("viewer-table"));
    assert!(present.contains("row-01"));
    assert!(present.contains("File metadata reports 2 rows"));
    fx.assert_ranges(&present_pointer);
}

#[tokio::test]
async fn malformed_oversized_and_unsupported_files_report_explicit_states() {
    let fx = Fixture::start().await;
    let repo = fx.dataset("bad", false).await;

    let truncated_bytes = paged_parquet(4);
    let truncated = store_lfs(
        &fx.hub,
        &repo,
        &truncated_bytes[..truncated_bytes.len() / 2],
    )
    .await;

    let mut bad_footer = paged_parquet(4);
    let len = bad_footer.len();
    bad_footer[len - 8..len - 4].copy_from_slice(&((512 * 1024 + 1) as u32).to_le_bytes());
    let bad_footer_pointer = store_lfs(&fx.hub, &repo, &bad_footer).await;

    let wide_schema = Arc::new(Schema::new(
        (0..65)
            .map(|i| Field::new(format!("c{i}"), DataType::Int32, false))
            .collect::<Vec<_>>(),
    ));
    let wide_batch = RecordBatch::try_new(
        wide_schema.clone(),
        (0..65)
            .map(|_| Arc::new(Int32Array::from(vec![1])) as ArrayRef)
            .collect::<Vec<ArrayRef>>(),
    )
    .unwrap();
    let wide = parquet_bytes(wide_schema, wide_batch, WriterProperties::builder().build());
    let wide_pointer = store_lfs(&fx.hub, &repo, &wide).await;

    let time_schema = Arc::new(Schema::new(vec![Field::new(
        "clock",
        DataType::Time32(TimeUnit::Millisecond),
        false,
    )]));
    let time_batch = RecordBatch::try_new(
        time_schema.clone(),
        vec![Arc::new(Time32MillisecondArray::from(vec![12])) as ArrayRef],
    )
    .unwrap();
    let time_bytes = parquet_bytes(time_schema, time_batch, WriterProperties::builder().build());
    let time_pointer = store_lfs(&fx.hub, &repo, &time_bytes).await;

    let nested: StructArray = vec![(
        Arc::new(Field::new("value", DataType::Int32, false)),
        Arc::new(Int32Array::from(vec![1])) as ArrayRef,
    )]
    .into();
    let nested_schema = Arc::new(Schema::new(vec![Field::new(
        "nested",
        nested.data_type().clone(),
        false,
    )]));
    let nested_batch = RecordBatch::try_new(nested_schema.clone(), vec![Arc::new(nested)]).unwrap();
    let nested_bytes = parquet_bytes(
        nested_schema,
        nested_batch,
        WriterProperties::builder().build(),
    );
    let nested_pointer = store_lfs(&fx.hub, &repo, &nested_bytes).await;

    let sha = commit_files(
        &fx.hub,
        &repo,
        None,
        &[
            ("a-truncated.parquet", truncated.to_bytes()),
            ("b-footer.parquet", bad_footer_pointer.to_bytes()),
            ("c-wide.parquet", wide_pointer.to_bytes()),
            ("d-time.parquet", time_pointer.to_bytes()),
            ("e-nested.parquet", nested_pointer.to_bytes()),
        ],
    )
    .await;

    let truncated = text(
        fx.get(
            &format!("/datasets/acme/bad?commit={sha}&file=a-truncated.parquet"),
            "",
        )
        .await,
    )
    .await;
    assert!(truncated.contains("Read error"));

    let footer = text(
        fx.get(
            &format!("/datasets/acme/bad?commit={sha}&file=b-footer.parquet"),
            "",
        )
        .await,
    )
    .await;
    assert!(footer.contains("Unsupported file"));
    assert!(footer.contains("footer"));

    let wide = text(
        fx.get(
            &format!("/datasets/acme/bad?commit={sha}&file=c-wide.parquet"),
            "",
        )
        .await,
    )
    .await;
    assert!(wide.contains("Unsupported file"));
    assert!(wide.contains("columns"));

    let time = text(
        fx.get(
            &format!("/datasets/acme/bad?commit={sha}&file=d-time.parquet"),
            "",
        )
        .await,
    )
    .await;
    assert!(time.contains("Unsupported file"));
    assert!(time.contains("Column type"));

    let nested = text(
        fx.get(
            &format!("/datasets/acme/bad?commit={sha}&file=e-nested.parquet"),
            "",
        )
        .await,
    )
    .await;
    assert!(nested.contains("Unsupported file"));
    assert!(nested.contains("Only flat Parquet schemas"));
    assert!(!nested.contains("viewer-table"));
}

#[tokio::test]
async fn oversized_row_group_and_page_are_reported_as_unsupported() {
    let fx = Fixture::start().await;
    let repo = fx.dataset("limits", false).await;

    let row_schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
    let row_batch = RecordBatch::try_new(
        row_schema.clone(),
        vec![Arc::new(Int32Array::from(vec![0; 100_001])) as ArrayRef],
    )
    .unwrap();
    let row_bytes = parquet_bytes(row_schema, row_batch, WriterProperties::builder().build());
    let row_pointer = store_lfs(&fx.hub, &repo, &row_bytes).await;

    let page_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let page_batch = RecordBatch::try_new(
        page_schema.clone(),
        vec![Arc::new(StringArray::from(vec!["a".repeat(9 * 1024 * 1024)])) as ArrayRef],
    )
    .unwrap();
    let page_bytes = parquet_bytes(
        page_schema,
        page_batch,
        WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .set_dictionary_enabled(false)
            .set_statistics_enabled(EnabledStatistics::None)
            .build(),
    );
    let page_pointer = store_lfs(&fx.hub, &repo, &page_bytes).await;

    let sha = commit_files(
        &fx.hub,
        &repo,
        None,
        &[
            ("rows.parquet", row_pointer.to_bytes()),
            ("page.parquet", page_pointer.to_bytes()),
        ],
    )
    .await;

    let rows = text(
        fx.get(
            &format!("/datasets/acme/limits?commit={sha}&file=rows.parquet"),
            "",
        )
        .await,
    )
    .await;
    assert!(rows.contains("Unsupported file"));
    assert!(rows.contains("row group"));

    let page = text(
        fx.get(
            &format!("/datasets/acme/limits?commit={sha}&file=page.parquet"),
            "",
        )
        .await,
    )
    .await;
    assert!(page.contains("Unsupported file"));
    assert!(page.contains("page"));
}

#[tokio::test]
async fn unsupported_dictionary_and_v2_pages_do_not_decode() {
    let fx = Fixture::start().await;
    let repo = fx.dataset("encodings", false).await;
    let schema = Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, false)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(StringArray::from(vec!["x".repeat(4097)]))],
    )
    .unwrap();
    let dictionary = parquet_bytes(
        schema.clone(),
        batch.clone(),
        WriterProperties::builder()
            .set_dictionary_enabled(true)
            .build(),
    );
    let v2 = parquet_bytes(
        schema,
        batch,
        WriterProperties::builder()
            .set_writer_version(WriterVersion::PARQUET_2_0)
            .set_dictionary_enabled(false)
            .build(),
    );
    let sha = commit_files(
        &fx.hub,
        &repo,
        None,
        &[("dict.parquet", dictionary), ("v2.parquet", v2)],
    )
    .await;
    for (file, message) in [
        ("dict.parquet", "dictionary value"),
        ("v2.parquet", "Only Parquet V1"),
    ] {
        let body = text(
            fx.get(
                &format!("/datasets/acme/encodings?commit={sha}&file={file}"),
                "",
            )
            .await,
        )
        .await;
        assert!(body.contains("Unsupported file"), "{file}");
        assert!(body.contains(message), "{file}");
        assert!(!body.contains("viewer-table"), "{file}");
    }
    assert!(
        fx.reads.lock().unwrap().is_empty(),
        "regular Git files should not probe LFS"
    );
}

#[tokio::test]
async fn regular_git_rows_decode_and_escaped_fragment_limit_is_enforced() {
    let fx = Fixture::start().await;
    let repo = fx.dataset("cap", false).await;
    let schema = Arc::new(Schema::new(
        (0..40)
            .map(|i| Field::new(format!("c{i}"), DataType::Utf8, false))
            .collect::<Vec<_>>(),
    ));
    let column = Arc::new(StringArray::from(vec!["&".repeat(256); 25])) as ArrayRef;
    let batch = RecordBatch::try_new(schema.clone(), vec![column; 40]).unwrap();
    let escaped = parquet_bytes(
        schema,
        batch,
        WriterProperties::builder()
            .set_dictionary_enabled(false)
            .build(),
    );
    commit_files(
        &fx.hub,
        &repo,
        None,
        &[
            ("a-plain.parquet", paged_parquet(2)),
            ("b-escaped.parquet", escaped),
        ],
    )
    .await;

    let plain = text(fx.get("/datasets/acme/cap", "").await).await;
    assert!(plain.contains("row-01"));
    let capped = text(
        fx.get("/datasets/acme/cap?file=b-escaped.parquet", "")
            .await,
    )
    .await;
    assert!(capped.contains("The rendered preview exceeds the 512 KiB limit."));
    assert!(!capped.contains("viewer-table"));
    assert!(capped.len() <= 512 * 1024);
    assert!(fx.reads.lock().unwrap().is_empty());
}

#[tokio::test]
async fn empty_dataset_and_unknown_preview_path_are_distinct() {
    let fx = Fixture::start().await;
    let repo = fx.dataset("empty", false).await;
    let sha = commit_files(&fx.hub, &repo, None, &[("README.md", b"no data".to_vec())]).await;

    let body = text(fx.get("/datasets/acme/empty", "").await).await;
    assert!(body.contains("dataset-preview"));
    assert!(body.contains("No Parquet files in this revision."));
    assert!(!body.contains("Missing file"));

    let traversal = fx
        .get(
            &format!("/datasets/acme/empty?commit={sha}&file=../../etc/passwd"),
            "",
        )
        .await;
    assert_eq!(traversal.status(), StatusCode::NOT_FOUND);
    assert!(!text(traversal).await.contains("root:"));
}

#[tokio::test]
#[ignore = "requires a disposable loopback S3-compatible service; see docs/storage.md"]
async fn s3_parquet_preview_uses_bounded_ranges() {
    let addr: SocketAddr = std::env::var("MELTFACE_TEST_S3_ADDR")
        .unwrap()
        .parse()
        .unwrap();
    assert!(addr.ip().is_loopback());
    assert!(std::env::var("AWS_ACCESS_KEY_ID").is_ok_and(|s| s == "melt-test-key"));
    assert!(std::env::var("AWS_SECRET_ACCESS_KEY").is_ok_and(|s| s == "melt-test-secret"));
    assert!(std::env::var_os("AWS_SESSION_TOKEN").is_none());

    let fx = Fixture::with_s3(Some(addr)).await;
    let repo = fx.dataset("s3-paged", false).await;
    let bytes = paged_parquet(60);
    let pointer = store_lfs(&fx.hub, &repo, &bytes).await;
    let sha = commit_files(
        &fx.hub,
        &repo,
        None,
        &[("data/paged.parquet", pointer.to_bytes())],
    )
    .await;
    let body = text(
        fx.get(
            &format!("/datasets/acme/s3-paged?commit={sha}&file=data%2Fpaged.parquet&page=2"),
            "",
        )
        .await,
    )
    .await;
    assert!(body.contains("row-25"));
    assert!(body.contains("row-49"));
    assert!(!body.contains("row-01"));
    assert!(body.contains("File metadata reports 60 rows; showing rows 26-50"));
    fx.assert_ranges(&pointer);
}
