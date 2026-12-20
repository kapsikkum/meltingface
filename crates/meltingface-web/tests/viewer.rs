use std::net::SocketAddr;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
    Time32MillisecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::response::Response;
use bytes::Bytes;
use meltingface_api::AppState;
use meltingface_auth::AuthConfig;
use meltingface_core::{Config, RepoId, RepoType, S3Config};
use meltingface_db::Repo;
use meltingface_git::{CommitBuilder, RefExpect, Signature};
use meltingface_service::{users, Hub};
use meltingface_store::{read_stream, LfsPointer};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::metadata::ParquetMetaDataReader;
use parquet::file::properties::WriterProperties;
use tower::ServiceExt;

const PASSWORD: &str = "test-password";

struct Fixture {
    _temp: tempfile::TempDir,
    hub: Arc<Hub>,
    router: axum::Router,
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
                "test/viewer/{}",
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
    assert!(body.contains("60 total rows in this file"));
    assert!(body.contains("Int64"));
    assert!(body.contains("Utf8"));
    assert!(body.contains("Boolean"));
    assert!(body.contains("Float64"));
    assert!(body.contains("row-01"));
    assert!(!body.contains("row-25"));
    assert!(body.contains(&format!(
        "/datasets/acme/paged?commit={sha}&file=data%2Fpaged.parquet&page=2"
    )));

    let page2_path = format!("/datasets/acme/paged?commit={sha}&file=data%2Fpaged.parquet&page=2");
    let page2 = text(fx.get(&page2_path, "").await).await;
    assert!(page2.contains("row-25"));
    assert!(page2.contains("row-49"));
    assert!(!page2.contains("row-01"));
    assert!(page2.contains("Page 2"));

    let page3_path = format!("/datasets/acme/paged?commit={sha}&file=data%2Fpaged.parquet&page=3");
    let page3 = text(fx.get(&page3_path, "").await).await;
    assert!(page3.contains("row-50"));
    assert!(page3.contains("row-59"));
    assert!(!page3.contains("row-25"));
    assert!(!page3.contains("rel=\"next\""));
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
    assert!(body.contains("&lt;script&gt;alert"));
    assert!(body.contains("&lt;b&gt;payload&lt;/b&gt;"));
    assert!(body.contains("viewer-ellipsis"));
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
        .any(|value| value.to_str() == Ok("Cookie")));
    let body = text(allowed).await;
    assert!(body.contains("row-01"));
    assert!(body.contains("3 total rows in this file"));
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
    assert!(current.contains("30 total rows in this file"));
    assert!(current.contains("row-25"));
    assert!(!current.contains("2 total rows in this file"));

    let old_url = format!("/datasets/acme/pinned?commit={old_sha}&file=rev.parquet");
    let old = text(fx.get(&old_url, "").await).await;
    assert!(old.contains(&old_sha));
    assert!(old.contains("2 total rows in this file"));
    assert!(old.contains("row-01"));
    assert!(!old.contains("row-25"));
    assert!(!old.contains(&new_sha));
    assert!(!old.contains("page=2"));
}

#[tokio::test]
async fn split_grouping_uses_declared_metadata_and_falls_back_to_paths() {
    let fx = Fixture::start().await;
    let repo = fx.dataset("grouped", false).await;
    let train = paged_parquet(2);
    let test = paged_parquet(2);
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
    let present_bytes = paged_parquet(2);
    let present_pointer = store_lfs(&fx.hub, &repo, &present_bytes).await;

    // An object exists in the shared store, but this repository has no claim to it.
    let unclaimed_pointer = store_object(&fx.hub, &paged_parquet(2)).await;
    // An object is claimed but its bytes were deleted from the store.
    let deleted_pointer = store_lfs(&fx.hub, &repo, &paged_parquet(2)).await;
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

    let present = text(
        fx.get(
            &format!("/datasets/acme/partial?commit={sha}&file=c-present.parquet"),
            "",
        )
        .await,
    )
    .await;
    assert!(present.contains("viewer-table"));
    assert!(present.contains("2 total rows in this file"));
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

    let sha = commit_files(
        &fx.hub,
        &repo,
        None,
        &[
            ("a-truncated.parquet", truncated.to_bytes()),
            ("b-footer.parquet", bad_footer_pointer.to_bytes()),
            ("c-wide.parquet", wide_pointer.to_bytes()),
            ("d-time.parquet", time_pointer.to_bytes()),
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
    assert!(body.contains("60 total rows in this file"));
}
