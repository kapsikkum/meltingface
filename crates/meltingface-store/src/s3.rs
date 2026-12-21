//! Private S3-compatible content-addressed LFS storage.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::TryStreamExt;
use object_store::aws::{AmazonS3, AmazonS3Builder, S3ConditionalPut};
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService,
};
use object_store::path::Path as Key;
use object_store::{
    ClientOptions, GetOptions, GetRange, GetResult, MultipartUpload, ObjectStore, ObjectStoreExt,
    PutMode, PutOptions, RetryConfig,
};
use tokio::fs::File;
use tokio::io::AsyncReadExt;
use tokio::sync::Mutex;
use tokio_util::io::StreamReader;

use crate::stage::{stage, verify_size};
use crate::store::LocalWriteTarget;
use crate::{BlobReader, BlobStore, ByteStream, Oid, StoreError};

const PART_BYTES: usize = 16 * 1024 * 1024;
const MAX_PARTS: u64 = 10_000;
const STRIPES: usize = 128;

// Delegate all transport and retry behavior to the SDK and reqwest. The
// transport hook keeps signed headers off proxies and redirects and out of
// HTTP header debug output.
#[derive(Clone, Debug)]
struct PrivateTransport(reqwest::Client);

impl PrivateTransport {
    fn new(allow_http: bool) -> Result<Self, StoreError> {
        reqwest::Client::builder()
            .https_only(!allow_http)
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .no_gzip()
            .no_brotli()
            .no_zstd()
            .no_deflate()
            .connect_timeout(Duration::from_secs(5))
            .read_timeout(Duration::from_secs(30))
            .build()
            .map(Self)
            .map_err(|_| StoreError::Remote("could not configure HTTP transport"))
    }
}

impl HttpConnector for PrivateTransport {
    fn connect(&self, _: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(self.clone()))
    }
}

#[async_trait]
impl HttpService for PrivateTransport {
    async fn call(&self, mut request: HttpRequest) -> Result<HttpResponse, HttpError> {
        // The SDK's public MultipartUpload::complete always overwrites.
        // Its own conditional-completion path also adds this standard S3
        // header after signing. Leave initiation and all other requests alone.
        if request.method() == reqwest::Method::POST
            && request
                .uri()
                .query()
                .is_some_and(|query| query.starts_with("uploadId="))
        {
            request.headers_mut().insert(
                "if-none-match",
                reqwest::header::HeaderValue::from_static("*"),
            );
        }
        for name in ["authorization", "x-amz-security-token"] {
            if let Some(value) = request.headers_mut().get_mut(name) {
                value.set_sensitive(true);
            }
        }
        self.0.call(request).await
    }
}

/// S3-compatible blob store with local staging and bounded multipart uploads.
pub struct S3BlobStore {
    client: Arc<AmazonS3>,
    prefix: Key,
    tmp: PathBuf,
    locks: [Mutex<()>; STRIPES],
}

impl S3BlobStore {
    /// Build using process-only AWS credentials. Do not use the SDK's broad
    /// environment config: endpoints and key prefixes come only from the hub config.
    pub async fn new(
        tmp: PathBuf,
        bucket: &str,
        region: &str,
        prefix: &str,
        endpoint: Option<&str>,
        allow_http: bool,
        virtual_hosted_style: bool,
    ) -> Result<Self, StoreError> {
        if bucket.is_empty()
            || !bucket
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'-'))
            || region.is_empty()
            || !region
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            return Err(StoreError::Remote("invalid bucket or region"));
        }
        if !prefix.is_empty()
            && prefix.split('/').any(|part| {
                part.is_empty()
                    || matches!(part, "." | "..")
                    || !part
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
            })
        {
            return Err(StoreError::Remote("invalid key prefix"));
        }
        let prefix = Key::from(if prefix.is_empty() {
            "blobs/sha256".to_owned()
        } else {
            format!("{prefix}/blobs/sha256")
        });
        let mut builder = AmazonS3Builder::new()
            .with_bucket_name(bucket)
            .with_region(region)
            .with_virtual_hosted_style_request(virtual_hosted_style)
            .with_http_connector(PrivateTransport::new(allow_http)?)
            .with_retry(RetryConfig {
                max_retries: 4,
                retry_timeout: Duration::from_secs(30),
                ..Default::default()
            })
            .with_conditional_put(S3ConditionalPut::ETagMatch);
        if let Some(endpoint) = endpoint {
            let url = url::Url::parse(endpoint)
                .map_err(|_| StoreError::Remote("invalid endpoint URL"))?;
            if !(url.scheme() == "https" || allow_http && url.scheme() == "http")
                || url.host().is_none()
                || !url.username().is_empty()
                || url.password().is_some()
                || url.query().is_some()
                || url.fragment().is_some()
                || url.path() != "/"
            {
                return Err(StoreError::Remote(
                    "endpoint must be an HTTP(S) origin without credentials",
                ));
            }
            builder = builder.with_endpoint(url.as_str().trim_end_matches('/'));
        }
        let secret = |name| std::env::var(name).ok().filter(|s| !s.is_empty());
        let (Some(key), Some(value)) =
            (secret("AWS_ACCESS_KEY_ID"), secret("AWS_SECRET_ACCESS_KEY"))
        else {
            return Err(StoreError::Remote(
                "set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY in the process environment",
            ));
        };
        builder = builder
            .with_access_key_id(key)
            .with_secret_access_key(value);
        if let Some(token) = secret("AWS_SESSION_TOKEN") {
            builder = builder.with_token(token);
        }
        let client = builder
            .build()
            .map_err(|_| StoreError::Remote("could not configure client"))?;
        tokio::fs::create_dir_all(&tmp).await?;
        Ok(Self {
            client: Arc::new(client),
            prefix,
            tmp,
            locks: std::array::from_fn(|_| Mutex::new(())),
        })
    }

    fn key(&self, oid: &Oid) -> Key {
        let (ab, cd) = oid.fanout();
        self.prefix.clone().join(ab).join(cd).join(oid.as_str())
    }

    fn lock(&self, oid: &Oid) -> &Mutex<()> {
        let stripe = u8::from_str_radix(&oid.as_str()[..2], 16).expect("validated oid");
        &self.locks[usize::from(stripe) % STRIPES]
    }

    async fn publish(&self, key: &Key, path: &Path, size: u64) -> Result<(), StoreError> {
        let mut file = File::open(path).await?;
        if size <= PART_BYTES as u64 {
            let mut data = vec![0; size as usize];
            file.read_exact(&mut data).await?;
            return self
                .client
                .put_opts(
                    key,
                    data.into(),
                    PutOptions {
                        mode: PutMode::Create,
                        ..Default::default()
                    },
                )
                .await
                .map(|_| ())
                .map_err(|_| StoreError::Remote("PUT failed"));
        }
        if size.div_ceil(PART_BYTES as u64) > MAX_PARTS {
            return Err(StoreError::Remote(
                "blob exceeds configured multipart capacity",
            ));
        }
        // If the caller drops the future during initiation, the task still
        // receives the upload ID and drops its guard, which schedules abort.
        let client = self.client.clone();
        let key = key.clone();
        let mut upload = tokio::spawn(async move {
            client
                .put_multipart(&key)
                .await
                .map(|upload| PendingUpload(Some(upload)))
                .map_err(|_| StoreError::Remote("multipart initiation failed"))
        })
        .await
        .map_err(|_| StoreError::Remote("multipart initiation interrupted"))??;
        let result = async {
            let mut remaining = size;
            while remaining != 0 {
                let len = remaining.min(PART_BYTES as u64) as usize;
                let mut part = vec![0; len];
                file.read_exact(&mut part).await?;
                upload
                    .active()
                    .put_part(part.into())
                    .await
                    .map_err(|_| StoreError::Remote("multipart part failed"))?;
                remaining -= len as u64;
            }
            upload
                .active()
                .complete()
                .await
                .map_err(|_| StoreError::Remote("multipart completion failed"))?;
            Ok(())
        }
        .await;
        // Await cleanup on ordinary failures, including one-shot CLI commands.
        // Keep the guard armed across the await in case the caller cancels it.
        if result.is_err() {
            abort_upload(upload.active()).await;
        }
        upload.0 = None;
        result
    }
}

#[async_trait]
impl BlobStore for S3BlobStore {
    fn local_write_target(&self, _oid: &Oid) -> Option<LocalWriteTarget> {
        Some(LocalWriteTarget {
            staging: self.tmp.clone(),
            destination: None,
        })
    }

    async fn exists(&self, oid: &Oid) -> Result<bool, StoreError> {
        match self.size(oid).await {
            Ok(_) => Ok(true),
            Err(StoreError::NotFound(_)) => Ok(false),
            Err(err) => Err(err),
        }
    }

    async fn size(&self, oid: &Oid) -> Result<u64, StoreError> {
        self.client
            .head(&self.key(oid))
            .await
            .map(|meta| meta.size)
            .map_err(|err| read_error(err, oid, "HEAD failed"))
    }

    async fn open_read(&self, oid: &Oid) -> Result<BlobReader, StoreError> {
        let result = self
            .client
            .get(&self.key(oid))
            .await
            .map_err(|err| read_error(err, oid, "GET failed"))?;
        Ok(reader(result))
    }

    async fn open_range(
        &self,
        oid: &Oid,
        start: u64,
        len: Option<u64>,
    ) -> Result<BlobReader, StoreError> {
        let size = self.size(oid).await?;
        if start > size {
            return Err(StoreError::RangeNotSatisfiable { start, size });
        }
        let end = len.map_or(size, |len| start.saturating_add(len).min(size));
        if start == end {
            return Ok(Box::new(tokio::io::empty()));
        }
        let range = start..end;
        let opts = GetOptions {
            range: (range != (0..size)).then(|| GetRange::Bounded(range.clone())),
            ..Default::default()
        };
        let result = self
            .client
            .get_opts(&self.key(oid), opts)
            .await
            .map_err(|err| read_error(err, oid, "ranged GET failed"))?;
        if result.range != range || result.meta.size != size {
            return Err(StoreError::Remote("unexpected GET range or size"));
        }
        Ok(reader(result))
    }

    async fn put_stream(
        &self,
        expected: Option<(Oid, u64)>,
        stream: ByteStream,
    ) -> Result<(Oid, u64), StoreError> {
        let (path, oid, size) = stage(&self.tmp, expected, stream).await?;
        let _guard = self.lock(&oid).lock().await;
        match self.size(&oid).await {
            Ok(actual) => verify_size(actual, size)?,
            Err(StoreError::NotFound(_)) => {
                if let Err(err) = self.publish(&self.key(&oid), &path, size).await {
                    // A response can be lost after publication, or another
                    // trusted writer can win the create. Confirm by HEAD.
                    if let Ok(actual) = self.size(&oid).await {
                        verify_size(actual, size)?;
                    } else {
                        return Err(err);
                    }
                }
            }
            Err(err) => return Err(err),
        }
        Ok((oid, size))
    }

    async fn delete(&self, oid: &Oid) -> Result<bool, StoreError> {
        let _guard = self.lock(oid).lock().await;
        if !self.exists(oid).await? {
            return Ok(false);
        }
        self.client
            .delete(&self.key(oid))
            .await
            .map_err(|_| StoreError::Remote("DELETE failed"))?;
        Ok(true)
    }

    async fn list(&self) -> Result<Vec<Oid>, StoreError> {
        let mut listing = self.client.list(Some(&self.prefix));
        let mut objects = Vec::new();
        while let Some(meta) = listing
            .try_next()
            .await
            .map_err(|_| StoreError::Remote("LIST failed"))?
        {
            if let Some(name) = meta.location.filename() {
                if let Ok(oid) = Oid::from_hex(name) {
                    if self.key(&oid) == meta.location {
                        objects.push(oid);
                    }
                }
            }
        }
        objects.sort_unstable();
        Ok(objects)
    }
}

fn reader(result: GetResult) -> BlobReader {
    Box::new(StreamReader::new(
        result
            .into_stream()
            .map_err(|_| io::Error::other("S3 blob stream interrupted")),
    ))
}

fn read_error(err: object_store::Error, oid: &Oid, operation: &'static str) -> StoreError {
    if matches!(err, object_store::Error::NotFound { .. }) {
        StoreError::NotFound(oid.clone())
    } else {
        StoreError::Remote(operation)
    }
}

struct PendingUpload(Option<Box<dyn MultipartUpload>>);

impl PendingUpload {
    fn active(&mut self) -> &mut dyn MultipartUpload {
        self.0.as_deref_mut().expect("pending multipart upload")
    }
}

impl Drop for PendingUpload {
    fn drop(&mut self) {
        if let Some(mut upload) = self.0.take() {
            tokio::spawn(async move {
                abort_upload(upload.as_mut()).await;
            });
        }
    }
}

async fn abort_upload(upload: &mut dyn MultipartUpload) {
    if let Err(err) = upload.abort().await {
        if !matches!(err, object_store::Error::NotFound { .. }) {
            tracing::warn!(
                "S3 multipart abort failed; bucket lifecycle must clean up abandoned parts"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::extract::{Request, State};
    use axum::http::{Method, StatusCode};
    use axum::response::{IntoResponse, Response};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tempfile::TempDir;
    use tokio::sync::Notify;

    const TEST_SIZE: usize = PART_BYTES + 1;
    const COMPLETE_QUERY: &str = "uploadId=test-upload";
    const INIT_RESULT: &str =
        "<InitiateMultipartUploadResult><UploadId>test-upload</UploadId></InitiateMultipartUploadResult>";

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Fault {
        PartError,
        DelayInitiation,
        CompletionRace,
    }

    struct Faults {
        mode: Fault,
        heads: AtomicUsize,
        completions: AtomicUsize,
        parts: AtomicUsize,
        initiating: Notify,
        release_initiation: Notify,
        aborted: Notify,
    }

    async fn fault_server(State(faults): State<Arc<Faults>>, request: Request) -> Response {
        let query = request.uri().query().unwrap_or_default();
        let response = match *request.method() {
            Method::HEAD => {
                let heads = faults.heads.fetch_add(1, Ordering::Relaxed);
                if faults.mode == Fault::CompletionRace
                    && faults.completions.load(Ordering::Relaxed) != 0
                {
                    return Response::builder()
                        .header("content-length", TEST_SIZE.to_string())
                        .body(Body::empty())
                        .unwrap();
                }
                if heads == 0 && faults.mode == Fault::PartError {
                    (StatusCode::SERVICE_UNAVAILABLE, "")
                } else {
                    (StatusCode::NOT_FOUND, "")
                }
            }
            Method::POST if query.starts_with("uploads") => {
                if faults.mode == Fault::DelayInitiation {
                    faults.initiating.notify_one();
                    faults.release_initiation.notified().await;
                }
                (StatusCode::OK, INIT_RESULT)
            }
            Method::PUT if query.contains("partNumber=") => {
                faults.parts.fetch_add(1, Ordering::Relaxed);
                if faults.mode == Fault::CompletionRace {
                    // Consume the entire body before acknowledging the part.
                    axum::body::to_bytes(request.into_body(), PART_BYTES)
                        .await
                        .unwrap();
                    return Response::builder()
                        .header("etag", "\"test-part\"")
                        .body(Body::empty())
                        .unwrap();
                }
                (
                    StatusCode::FORBIDDEN,
                    "<Error><Code>AccessDenied</Code></Error>",
                )
            }
            Method::DELETE if query == COMPLETE_QUERY => {
                faults.aborted.notify_one();
                (StatusCode::NO_CONTENT, "")
            }
            Method::POST
                if query == COMPLETE_QUERY
                    && faults.mode == Fault::CompletionRace
                    && request
                        .headers()
                        .get("if-none-match")
                        .is_some_and(|value| value == "*") =>
            {
                faults.completions.fetch_add(1, Ordering::Relaxed);
                (
                    StatusCode::PRECONDITION_FAILED,
                    "<Error><Code>PreconditionFailed</Code></Error>",
                )
            }
            _ => (StatusCode::BAD_REQUEST, "unexpected operation"),
        };
        response.into_response()
    }

    async fn fault_fixture(
        mode: Fault,
    ) -> (
        S3BlobStore,
        TempDir,
        Arc<Faults>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let faults = Arc::new(Faults {
            mode,
            heads: 0.into(),
            completions: 0.into(),
            parts: 0.into(),
            initiating: Notify::new(),
            release_initiation: Notify::new(),
            aborted: Notify::new(),
        });
        let app = axum::Router::new()
            .fallback(fault_server)
            .with_state(faults.clone());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = AmazonS3Builder::new()
            .with_bucket_name("melt-test")
            .with_region("us-east-1")
            .with_endpoint(endpoint)
            .with_allow_http(true)
            .with_access_key_id("fixture")
            .with_secret_access_key("fixture")
            .with_http_connector(PrivateTransport::new(true).unwrap())
            .with_retry(RetryConfig {
                max_retries: 1,
                retry_timeout: Duration::from_secs(5),
                ..Default::default()
            })
            .build()
            .unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let store = S3BlobStore {
            client: Arc::new(client),
            prefix: Key::from("blobs/sha256"),
            tmp: tmp.path().to_owned(),
            locks: std::array::from_fn(|_| Mutex::new(())),
        };
        (store, tmp, faults, server)
    }

    fn multipart_stream() -> ByteStream {
        crate::read_stream(io::Cursor::new(vec![7_u8; TEST_SIZE]), 64 * 1024)
    }

    #[tokio::test]
    async fn retries_transient_head_and_aborts_failed_multipart() {
        let (store, tmp, faults, server) = fault_fixture(Fault::PartError).await;
        assert!(matches!(
            store.put_stream(None, multipart_stream()).await,
            Err(StoreError::Remote("multipart part failed"))
        ));
        tokio::time::timeout(Duration::from_secs(5), faults.aborted.notified())
            .await
            .unwrap();
        assert!(faults.heads.load(Ordering::Relaxed) >= 3);
        assert_eq!(faults.completions.load(Ordering::Relaxed), 0);
        assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 0);
        server.abort();
    }

    #[tokio::test]
    async fn aborts_when_initiation_finishes_after_cancellation() {
        let (store, tmp, faults, server) = fault_fixture(Fault::DelayInitiation).await;
        let put = tokio::spawn(async move { store.put_stream(None, multipart_stream()).await });
        tokio::time::timeout(Duration::from_secs(5), faults.initiating.notified())
            .await
            .unwrap();
        put.abort();
        assert!(put.await.unwrap_err().is_cancelled());
        faults.release_initiation.notify_one();
        tokio::time::timeout(Duration::from_secs(5), faults.aborted.notified())
            .await
            .unwrap();
        assert_eq!(faults.parts.load(Ordering::Relaxed), 0);
        assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 0);
        server.abort();
    }

    #[tokio::test]
    async fn conditional_completion_preserves_another_writers_blob() {
        let (store, tmp, faults, server) = fault_fixture(Fault::CompletionRace).await;
        let (_, size) = store.put_stream(None, multipart_stream()).await.unwrap();
        assert_eq!(size, TEST_SIZE as u64);
        assert_eq!(faults.parts.load(Ordering::Relaxed), 2);
        assert_eq!(faults.completions.load(Ordering::Relaxed), 1);
        tokio::time::timeout(Duration::from_secs(5), faults.aborted.notified())
            .await
            .unwrap();
        assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 0);
        server.abort();
    }
}
