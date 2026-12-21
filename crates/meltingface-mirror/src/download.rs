//! Resumable, hash-verifying download of LFS content into the blob store.
//!
//! One object at a time:
//!
//! 1. Skip if the blob is already in the store.
//! 2. Stream into `<tmp>/mirror/<oid>.part`. If the part file exists from an
//!    interrupted run, ask for `Range: bytes=<len>-`: `206` appends, `200`
//!    restarts. A `416`, an oversized part, or a short body is handled by
//!    deleting or keeping the part and retrying.
//! 3. Re-hash the finished part file and compare with the pointer oid. A
//!    mismatch deletes the part and fails without retrying.
//! 4. Hand the part file to [`BlobStore::put_stream`] as a stream (the store
//!    re-hashes and atomically renames it), then delete the part file.
//!
//! Concurrency: downloads of the same part file (same temp root and oid) are
//! serialised by a process-wide lock, so two tasks never interleave writes into
//! one `.part`. The second task finds the blob in the store and returns a cache
//! hit. Separate processes sharing a temp root are not coordinated; give each
//! process its own temp root.
//!
//! Fallback: the caller passes every source it has for the object (the
//! presigned LFS batch href first, the resolve URL second). Sources are tried
//! in order on every attempt, so a dead CDN still completes via `resolve`.
//!
//! Retries: exponential backoff (base 1 s, doubling, capped at 60 s, 5
//! attempts by default) with `Retry-After` from 429/503 taking precedence.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex as StdMutex, PoisonError, Weak};
use std::time::Duration;

use futures::StreamExt;
use meltingface_store::{BlobStore, ByteStream, Oid};
use reqwest::header::CONTENT_RANGE;
use reqwest::{StatusCode, Url};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::bandwidth::TokenBucket;
use crate::client::UpstreamClient;
use crate::error::{redact_url, MirrorError, MirrorResult};

/// Progress callback: called with the number of bytes written since the last
/// call. The job layer sums these into `bytes_done`.
pub type ProgressFn = dyn Fn(u64) + Send + Sync;

/// Default number of attempts per object.
pub const DEFAULT_MAX_ATTEMPTS: u32 = 5;

/// Default first backoff.
pub const DEFAULT_BACKOFF_BASE: Duration = Duration::from_secs(1);

/// Default backoff ceiling.
pub const DEFAULT_BACKOFF_MAX: Duration = Duration::from_secs(60);

/// Longest `Retry-After` we are willing to sit out between attempts.
const MAX_RETRY_AFTER: Duration = Duration::from_secs(300);

type PartLocks = StdMutex<HashMap<PathBuf, Weak<tokio::sync::Mutex<()>>>>;

static PART_LOCKS: LazyLock<PartLocks> = LazyLock::new(|| StdMutex::new(HashMap::new()));

/// Exclusive, process-wide access to one part file.
async fn lock_part(part: &Path) -> tokio::sync::OwnedMutexGuard<()> {
    let lock = {
        let mut locks = PART_LOCKS.lock().unwrap_or_else(PoisonError::into_inner);
        locks.retain(|_, weak| weak.strong_count() > 0);
        match locks.get(part).and_then(Weak::upgrade) {
            Some(lock) => lock,
            None => {
                let lock = Arc::new(tokio::sync::Mutex::new(()));
                locks.insert(part.to_path_buf(), Arc::downgrade(&lock));
                lock
            }
        }
    };
    lock.lock_owned().await
}

/// Read buffer for the verification pass.
const HASH_BUF: usize = 256 * 1024;

/// One place bytes can be fetched from.
#[derive(Clone)]
pub struct DownloadSource {
    /// URL to GET.
    pub url: Url,
    /// Headers the upstream demanded for this URL (LFS `action.header`).
    pub headers: Vec<(String, String)>,
    /// Whether the endpoint token may be attached (only used when the URL is
    /// on the endpoint origin).
    pub authorized: bool,
    /// Short label used in reports and logs (`lfs-batch`, `resolve`).
    pub label: String,
}

impl std::fmt::Debug for DownloadSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let headers: Vec<(&str, &str)> = self
            .headers
            .iter()
            .map(|(name, _)| (name.as_str(), "<redacted>"))
            .collect();
        f.debug_struct("DownloadSource")
            .field("url", &redact_url(&self.url))
            .field("headers", &headers)
            .field("authorized", &self.authorized)
            .field("label", &self.label)
            .finish()
    }
}

impl DownloadSource {
    /// Build a source with no extra headers.
    pub fn new(url: Url, label: impl Into<String>) -> Self {
        Self {
            url,
            headers: Vec::new(),
            authorized: false,
            label: label.into(),
        }
    }

    /// Attach headers from an LFS `download` action.
    #[must_use]
    pub fn with_headers(mut self, headers: Vec<(String, String)>) -> Self {
        self.headers = headers;
        self
    }

    /// Allow the upstream token to be attached for the endpoint origin.
    #[must_use]
    pub fn with_authorized(mut self, authorized: bool) -> Self {
        self.authorized = authorized;
        self
    }
}

/// Retry schedule.
#[derive(Debug, Clone)]
pub struct RetryPolicy {
    /// Total attempts (including the first).
    pub max_attempts: u32,
    /// Delay before the second attempt; doubles afterwards.
    pub base: Duration,
    /// Upper bound for a single delay.
    pub max_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: DEFAULT_MAX_ATTEMPTS,
            base: DEFAULT_BACKOFF_BASE,
            max_delay: DEFAULT_BACKOFF_MAX,
        }
    }
}

impl RetryPolicy {
    /// Backoff for attempt `attempt` (1-based; attempt 1 does not sleep).
    pub fn delay(&self, attempt: u32) -> Duration {
        let exponent = attempt.saturating_sub(1).min(16);
        let factor = 1u32 << exponent;
        self.base
            .checked_mul(factor)
            .unwrap_or(self.max_delay)
            .min(self.max_delay)
    }
}

/// Outcome of a successful download.
#[derive(Debug, Clone)]
pub struct DownloadReport {
    /// Content oid.
    pub oid: Oid,
    /// Content size in bytes.
    pub size: u64,
    /// Label of the source that delivered the bytes (`cache` when the blob was
    /// already present).
    pub source: String,
    /// Attempts used (`0` for a cache hit).
    pub attempts: u32,
    /// Bytes already on disk when the successful attempt started.
    pub resumed_from: u64,
}

/// Downloader bound to one client, one temp root, and one retry policy.
pub struct Downloader {
    client: Arc<UpstreamClient>,
    tmp_root: PathBuf,
    retry: RetryPolicy,
    bucket: Option<Arc<TokenBucket>>,
}

impl Downloader {
    /// New downloader writing part files under `<tmp_root>/mirror/`.
    pub fn new(client: Arc<UpstreamClient>, tmp_root: impl Into<PathBuf>) -> Self {
        Self {
            client,
            tmp_root: tmp_root.into(),
            retry: RetryPolicy::default(),
            bucket: None,
        }
    }

    /// Replace the retry schedule.
    #[must_use]
    pub fn with_retry(mut self, retry: RetryPolicy) -> Self {
        self.retry = retry;
        self
    }

    /// Share a bandwidth bucket with other downloads.
    #[must_use]
    pub fn with_bandwidth(mut self, bucket: Arc<TokenBucket>) -> Self {
        self.bucket = Some(bucket);
        self
    }

    /// Path of the resume file for `oid`.
    pub fn part_path(&self, oid: &Oid) -> PathBuf {
        self.tmp_root.join("mirror").join(format!("{oid}.part"))
    }

    /// Client used for transfers.
    pub fn client(&self) -> &UpstreamClient {
        &self.client
    }

    /// Fetch `expected` from the first source that works and store it.
    pub async fn download(
        &self,
        store: &dyn BlobStore,
        expected: (Oid, u64),
        sources: &[DownloadSource],
        progress: Option<&ProgressFn>,
    ) -> MirrorResult<DownloadReport> {
        self.download_inner(store, expected, sources, progress, None)
            .await
    }

    /// Verify bytes independently of global blob presence. A repository's
    /// partial file can resume, but never a partial file from another repo.
    pub async fn download_for_repo(
        &self,
        store: &dyn BlobStore,
        expected: (Oid, u64),
        sources: &[DownloadSource],
        repo: &str,
    ) -> MirrorResult<DownloadReport> {
        if repo.is_empty() || !repo.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-') {
            return Err(MirrorError::Config("invalid mirror repository id".into()));
        }
        self.download_inner(store, expected, sources, None, Some(repo))
            .await
    }

    async fn download_inner(
        &self,
        store: &dyn BlobStore,
        expected: (Oid, u64),
        sources: &[DownloadSource],
        progress: Option<&ProgressFn>,
        repo: Option<&str>,
    ) -> MirrorResult<DownloadReport> {
        let (oid, size) = expected;
        if sources.is_empty() {
            return Err(MirrorError::Config(format!(
                "no download sources for {oid}"
            )));
        }
        if repo.is_none() && store.exists(&oid).await? {
            return Ok(DownloadReport {
                oid,
                size,
                source: "cache".to_owned(),
                attempts: 0,
                resumed_from: 0,
            });
        }

        let part = match repo {
            Some(repo) => self
                .tmp_root
                .join("mirror")
                .join(format!("{repo}-{oid}.part")),
            None => self.part_path(&oid),
        };
        let _guard = lock_part(&part).await;
        if repo.is_none() && store.exists(&oid).await? {
            return Ok(DownloadReport {
                oid,
                size,
                source: "cache".to_owned(),
                attempts: 0,
                resumed_from: 0,
            });
        }
        if let Some(parent) = part.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        match tokio::fs::metadata(&part).await {
            // A part file larger than the expected size is garbage.
            Ok(meta) if meta.len() > size => {
                tokio::fs::remove_file(&part).await?;
            }
            Ok(_) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }

        let max_attempts = self.retry.max_attempts.max(1);
        let mut last: Option<MirrorError> = None;
        let mut attempt = 0u32;
        let mut any_retryable = false;

        while attempt < max_attempts {
            attempt += 1;
            any_retryable = false;
            for source in sources {
                match self
                    .try_source(store, &oid, size, &part, source, progress)
                    .await
                {
                    Ok(mut report) => {
                        report.attempts = attempt;
                        return Ok(report);
                    }
                    Err(err) => {
                        if err.is_retryable() {
                            any_retryable = true;
                        }
                        tracing::debug!(
                            oid = %oid,
                            source = %source.label,
                            attempt,
                            error = %err,
                            "download source failed"
                        );
                        last = Some(err);
                    }
                }
            }

            if !any_retryable || attempt >= max_attempts {
                break;
            }

            let delay = self.retry_delay(attempt, last.as_ref());
            tracing::debug!(
                oid = %oid,
                attempt,
                delay_ms = delay.as_millis(),
                "waiting before retrying download"
            );
            tokio::time::sleep(delay).await;
        }

        let last = match last {
            Some(err) if !any_retryable => return Err(err),
            Some(err) => err,
            None => MirrorError::Transient("no source attempted".to_owned()),
        };
        Err(MirrorError::DownloadFailed {
            attempts: attempt,
            last: last.to_string(),
        })
    }

    /// Wait before attempt `attempt + 1`: the upstream's `Retry-After` (capped)
    /// when it sent one, exponential backoff otherwise.
    fn retry_delay(&self, attempt: u32, last: Option<&MirrorError>) -> Duration {
        match last.and_then(MirrorError::retry_after) {
            Some(hint) => hint.min(MAX_RETRY_AFTER),
            None => self.retry.delay(attempt),
        }
    }

    /// One attempt against one source.
    async fn try_source(
        &self,
        store: &dyn BlobStore,
        oid: &Oid,
        size: u64,
        part: &Path,
        source: &DownloadSource,
        progress: Option<&ProgressFn>,
    ) -> MirrorResult<DownloadReport> {
        let mut existing = match tokio::fs::metadata(part).await {
            Ok(meta) => meta.len(),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => 0,
            Err(err) => return Err(err.into()),
        };
        if existing > size {
            tokio::fs::remove_file(part).await?;
            existing = 0;
        }

        // Complete part file from a previous run: verify instead of re-fetching.
        if existing == size && size > 0 {
            return self
                .finish(store, oid, size, part, source.label.clone(), existing)
                .await;
        }

        let safe_url = redact_url(&source.url);
        let response = self
            .client
            .fetch(
                &source.url,
                &source.headers,
                (existing > 0).then_some(existing),
                source.authorized,
            )
            .await?;

        let append = match response.status() {
            StatusCode::PARTIAL_CONTENT => true,
            StatusCode::OK => false,
            StatusCode::RANGE_NOT_SATISFIABLE => {
                // Our resume offset is bogus; start over next attempt.
                let _ = tokio::fs::remove_file(part).await;
                return Err(MirrorError::Transient(format!(
                    "{safe_url} rejected range bytes={existing}-"
                )));
            }
            _ if response.status().is_success() => {
                return Err(MirrorError::Decode {
                    message: format!(
                        "{safe_url} returned unexpected status {}",
                        response.status()
                    ),
                });
            }
            _ => return Err(self.client.error_from_response(&source.url, response).await),
        };

        let resumed_from = if append {
            let header = response
                .headers()
                .get(CONTENT_RANGE)
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default()
                .to_owned();
            let start = parse_content_range_start(&header).ok_or_else(|| MirrorError::Decode {
                message: format!(
                    "{safe_url} sent a partial response without a usable Content-Range ({header:?})"
                ),
            })?;
            if start != existing {
                let _ = tokio::fs::remove_file(part).await;
                return Err(MirrorError::Transient(format!(
                    "{safe_url} resumed at byte {start}, expected {existing}"
                )));
            }
            if let Some(total) = parse_content_range_total(&header) {
                if total != size {
                    return Err(MirrorError::Transient(format!(
                        "{safe_url} reports a total of {total} bytes, expected {size}"
                    )));
                }
            }
            existing
        } else {
            0
        };
        if response
            .content_length()
            .is_some_and(|length| length > size - resumed_from)
        {
            if append {
                let _ = tokio::fs::remove_file(part).await;
            }
            return Err(MirrorError::Transient(format!(
                "{safe_url} announced more than the declared {size} bytes"
            )));
        }

        let mut file = if append {
            tokio::fs::OpenOptions::new()
                .append(true)
                .open(part)
                .await?
        } else {
            tokio::fs::File::create(part).await?
        };

        let mut written = resumed_from;
        let mut body = response.bytes_stream();
        while let Some(chunk) = body.next().await {
            let chunk = chunk.map_err(MirrorError::from)?;
            let len = chunk.len() as u64;
            if written + len > size {
                drop(file);
                let _ = tokio::fs::remove_file(part).await;
                return Err(MirrorError::Transient(format!(
                    "{safe_url} sent more than the declared {size} bytes"
                )));
            }
            if let Some(bucket) = &self.bucket {
                bucket.acquire(len).await;
            }
            file.write_all(&chunk).await?;
            written += len;
            if let Some(callback) = progress {
                callback(len);
            }
        }
        file.flush().await?;
        file.sync_all().await?;
        drop(file);

        if written != size {
            // Keep the part file: the next attempt resumes from here.
            return Err(MirrorError::Transient(format!(
                "{safe_url} sent {written} of {size} bytes"
            )));
        }

        self.finish(store, oid, size, part, source.label.clone(), resumed_from)
            .await
    }

    /// Verify the finished part file, move it into the store, delete it.
    async fn finish(
        &self,
        store: &dyn BlobStore,
        oid: &Oid,
        size: u64,
        part: &Path,
        source: String,
        resumed_from: u64,
    ) -> MirrorResult<DownloadReport> {
        let actual = hash_file(part).await?;
        if &actual != oid {
            let _ = tokio::fs::remove_file(part).await;
            if resumed_from > 0 {
                // The corruption may sit in the reused prefix; a clean restart
                // can still succeed, so let the retry loop try once more.
                return Err(MirrorError::Transient(format!(
                    "resumed part file hashed to {actual}, expected {oid}; restarting"
                )));
            }
            return Err(MirrorError::HashMismatch {
                expected: oid.clone(),
                actual,
            });
        }

        // Re-stream the part file into the store: the store hashes again while
        // writing its own temp file and renames atomically.
        let file = tokio::fs::File::open(part).await?;
        let stream: ByteStream = Box::pin(tokio_util::io::ReaderStream::new(file));
        let (stored_oid, stored_size) = store.put_stream(Some((oid.clone(), size)), stream).await?;
        tokio::fs::remove_file(part).await?;
        Ok(DownloadReport {
            oid: stored_oid,
            size: stored_size,
            source,
            attempts: 0,
            resumed_from,
        })
    }
}

/// Convenience wrapper around [`Downloader`] for callers that do not keep one.
pub async fn download_to_store(
    client: &UpstreamClient,
    store: &dyn BlobStore,
    expected: (Oid, u64),
    sources: &[DownloadSource],
    tmp_root: &Path,
    progress: Option<&ProgressFn>,
) -> MirrorResult<DownloadReport> {
    Downloader::new(Arc::new(client.clone()), tmp_root)
        .download(store, expected, sources, progress)
        .await
}

/// Hash a file with sha256 (used after a download; the store hashes again).
pub async fn hash_file(path: &Path) -> MirrorResult<Oid> {
    let mut file = tokio::fs::File::open(path).await?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; HASH_BUF];
    loop {
        let read = file.read(&mut buffer).await?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Oid::from_hex(hex::encode(hasher.finalize())).map_err(|err| MirrorError::Decode {
        message: format!("invalid digest: {err}"),
    })
}

/// Parse the total length of `bytes <start>-<end>/<total>` (`*` is unknown).
fn parse_content_range_total(value: &str) -> Option<u64> {
    let rest = value.trim().strip_prefix("bytes ")?;
    let (_range, total) = rest.split_once('/')?;
    total.trim().parse().ok()
}

/// Parse the start offset of `bytes <start>-<end>/<total>`.
fn parse_content_range_start(value: &str) -> Option<u64> {
    let rest = value.trim().strip_prefix("bytes ")?;
    let (range, _total) = rest.split_once('/')?;
    let (start, _end) = range.split_once('-')?;
    start.trim().parse().ok()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use meltingface_core::{RepoId, RepoType};
    use meltingface_store::{BlobStore, FsBlobStore};
    use secrecy::SecretString;
    use tempfile::TempDir;

    use super::*;
    use crate::client::LFS_MIME;
    use crate::testutil::{blob_bytes, serve, Mock};
    use crate::upstream::UpstreamConfig;

    struct Harness {
        _dir: TempDir,
        endpoint: String,
        store: FsBlobStore,
        client: Arc<UpstreamClient>,
        tmp_root: PathBuf,
    }

    impl Harness {
        async fn new(mock: &Arc<Mock>) -> Self {
            let dir = tempfile::tempdir().expect("tempdir");
            let addr = serve(mock.clone()).await;
            let endpoint = format!("http://{addr}");
            let cfg =
                UpstreamConfig::with_allowlist(&endpoint, &[endpoint.as_str()]).expect("config");
            let client = Arc::new(UpstreamClient::new(cfg).expect("client"));
            let store = FsBlobStore::new(dir.path().join("store"))
                .await
                .expect("store");
            let tmp_root = dir.path().join("tmp");
            Self {
                _dir: dir,
                endpoint,
                store,
                client,
                tmp_root,
            }
        }

        fn downloader(&self) -> Downloader {
            Downloader::new(self.client.clone(), &self.tmp_root)
        }
    }

    fn repo() -> RepoId {
        RepoId::parse("acme/tiny").expect("repo")
    }

    #[tokio::test]
    async fn batch_action_download_is_stored() {
        let bytes = blob_bytes(4096);
        let mock = Arc::new(Mock::new(bytes.clone()));
        let harness = Harness::new(&mock).await;
        let oid = mock.oid();
        let expected = (oid.clone(), mock.len());

        let batch = harness
            .client
            .lfs_batch_download(RepoType::Model, &repo(), std::slice::from_ref(&expected))
            .await
            .expect("batch");
        assert_eq!(batch.transfer.as_deref(), Some("basic"));
        assert_eq!(batch.objects.len(), 1);
        let source = harness
            .client
            .batch_item_source(&batch.objects[0], None)
            .expect("batch source");
        assert_eq!(source.label, "lfs-batch");

        let seen = Arc::new(AtomicU64::new(0));
        let counter = {
            let seen = seen.clone();
            move |delta: u64| {
                seen.fetch_add(delta, Ordering::SeqCst);
            }
        };
        let report = harness
            .downloader()
            .download(
                &harness.store,
                expected,
                &[source],
                Some(&counter as &ProgressFn),
            )
            .await
            .expect("download");

        assert_eq!(report.source, "lfs-batch");
        assert_eq!(report.size, bytes.len() as u64);
        assert_eq!(report.attempts, 1);
        assert_eq!(seen.load(Ordering::SeqCst), bytes.len() as u64);
        assert!(harness.store.exists(&oid).await.expect("exists"));
        assert_eq!(
            tokio::fs::read(harness.store.path(&oid))
                .await
                .expect("blob"),
            bytes
        );
        assert!(
            !tokio::fs::try_exists(harness.downloader().part_path(&oid))
                .await
                .expect("try_exists"),
            "part file should be gone after a successful download"
        );

        let request = mock
            .requests()
            .into_iter()
            .find(|request| request.method == "POST")
            .expect("batch request");
        assert!(
            request.path.ends_with("/info/lfs/objects/batch"),
            "{}",
            request.path
        );
        assert!(
            request.path.starts_with("/acme/tiny.git/"),
            "{}",
            request.path
        );
        assert_eq!(request.accept.as_deref(), Some(LFS_MIME));
        assert_eq!(request.content_type.as_deref(), Some(LFS_MIME));
        let body: serde_json::Value =
            serde_json::from_str(&request.body).expect("batch request body");
        assert_eq!(body["operation"], "download");
        assert_eq!(body["hash_algo"], "sha256");
        assert_eq!(body["transfers"][0], "basic");
        assert_eq!(body["objects"][0]["oid"], oid.as_str());
        assert_eq!(body["objects"][0]["size"], mock.len());
    }

    #[tokio::test]
    async fn cache_hit_skips_transfer() {
        let bytes = blob_bytes(1024);
        let mock = Arc::new(Mock::new(bytes.clone()));
        let harness = Harness::new(&mock).await;
        let oid = mock.oid();
        let expected = (oid.clone(), mock.len());
        let source = DownloadSource::new(mock.url("/cdn/x"), "cdn");

        let downloader = harness.downloader();
        downloader
            .download(
                &harness.store,
                expected.clone(),
                std::slice::from_ref(&source),
                None,
            )
            .await
            .expect("first download");
        let requests_after_first = mock.request_count();
        let report = downloader
            .download(&harness.store, expected, &[source], None)
            .await
            .expect("second download");
        assert_eq!(report.source, "cache");
        assert_eq!(report.attempts, 0);
        assert_eq!(mock.request_count(), requests_after_first);
    }

    #[tokio::test]
    async fn per_object_error_falls_back_to_resolve_url() {
        let bytes = blob_bytes(2048);
        let mock = Arc::new(Mock::new(bytes.clone()));
        mock.set_batch_error();
        let harness = Harness::new(&mock).await;
        let oid = mock.oid();
        let expected = (oid.clone(), mock.len());

        let batch = harness
            .client
            .lfs_batch_download(RepoType::Model, &repo(), std::slice::from_ref(&expected))
            .await
            .expect("batch request itself succeeds");
        assert_eq!(batch.objects.len(), 1);
        let error = batch.objects[0].error.as_ref().expect("per-object error");
        assert_eq!(error.code, 404);

        let resolve = harness
            .client
            .resolve_url(
                RepoType::Model,
                &repo(),
                "0123456789abcdef0123456789abcdef01234567",
                "model.safetensors",
            )
            .expect("resolve url");
        let fallback = DownloadSource::new(resolve, "resolve").with_authorized(true);
        let source = harness
            .client
            .batch_item_source(&batch.objects[0], Some(fallback))
            .expect("fallback source");
        assert_eq!(source.label, "resolve");

        let report = harness
            .downloader()
            .download(&harness.store, expected, &[source], None)
            .await
            .expect("download via resolve");
        assert_eq!(report.source, "resolve");
        assert_eq!(
            tokio::fs::read(harness.store.path(&oid))
                .await
                .expect("blob"),
            bytes
        );
        let resolve_request = mock
            .requests()
            .into_iter()
            .find(|request| request.path.contains("/resolve/"))
            .expect("resolve request");
        assert!(
            resolve_request.path.starts_with("/acme/tiny/resolve/"),
            "{}",
            resolve_request.path
        );
        assert_eq!(
            resolve_request.authorization.as_deref(),
            None,
            "no token configured, so nothing to send"
        );
    }

    #[tokio::test]
    async fn hash_mismatch_fails_and_removes_part_file() {
        let bytes = blob_bytes(1024);
        let mut corrupted = bytes.clone();
        corrupted[10] ^= 0xff;
        let mock = Arc::new(Mock::new(bytes));
        mock.set_served(corrupted);
        let harness = Harness::new(&mock).await;
        let oid = mock.oid();
        let expected = (oid.clone(), mock.len());
        let source = DownloadSource::new(mock.url("/cdn/blob"), "cdn");

        let error = harness
            .downloader()
            .download(&harness.store, expected, &[source], None)
            .await
            .expect_err("hash mismatch");
        assert!(
            matches!(error, MirrorError::HashMismatch { .. }),
            "{error:?}"
        );
        assert!(!harness.store.exists(&oid).await.expect("exists"));
        assert!(
            !tokio::fs::try_exists(harness.downloader().part_path(&oid))
                .await
                .expect("try_exists"),
            "part file must be removed on hash mismatch"
        );
        assert_eq!(
            mock.request_count(),
            1,
            "a hash mismatch must not be retried"
        );
    }

    #[tokio::test]
    async fn resumes_with_range_when_part_file_exists() {
        let bytes = blob_bytes(8192);
        let mock = Arc::new(Mock::new(bytes.clone()));
        let harness = Harness::new(&mock).await;
        let oid = mock.oid();
        let expected = (oid.clone(), mock.len());

        let part = harness.downloader().part_path(&oid);
        tokio::fs::create_dir_all(part.parent().expect("parent"))
            .await
            .expect("part dir");
        tokio::fs::write(&part, &bytes[..3000]).await.expect("part");

        let source = DownloadSource::new(mock.url("/cdn/x"), "cdn");
        let report = harness
            .downloader()
            .download(&harness.store, expected, &[source], None)
            .await
            .expect("resumed download");
        assert_eq!(report.resumed_from, 3000);
        assert_eq!(
            tokio::fs::read(harness.store.path(&oid))
                .await
                .expect("blob"),
            bytes
        );
        let request = mock.requests().into_iter().next().expect("request");
        assert_eq!(request.method, "GET");
        assert_eq!(request.range.as_deref(), Some("bytes=3000-"));
        assert_eq!(mock.request_count(), 1);
    }

    #[tokio::test]
    async fn restarts_when_server_ignores_range() {
        let bytes = blob_bytes(4096);
        let mock = Arc::new(Mock::new(bytes.clone()));
        mock.set_force_200(true);
        let harness = Harness::new(&mock).await;
        let oid = mock.oid();
        let expected = (oid.clone(), mock.len());

        let part = harness.downloader().part_path(&oid);
        tokio::fs::create_dir_all(part.parent().expect("parent"))
            .await
            .expect("part dir");
        tokio::fs::write(&part, vec![0xAA; 1000])
            .await
            .expect("part");

        let source = DownloadSource::new(mock.url("/cdn/x"), "cdn");
        let report = harness
            .downloader()
            .download(&harness.store, expected, &[source], None)
            .await
            .expect("restarted download");
        assert_eq!(report.resumed_from, 0);
        assert_eq!(
            tokio::fs::read(harness.store.path(&oid))
                .await
                .expect("blob"),
            bytes
        );
        let request = mock.requests().into_iter().next().expect("request");
        assert_eq!(request.range.as_deref(), Some("bytes=1000-"));
        assert_eq!(mock.request_count(), 1);
    }

    fn fast_retry() -> RetryPolicy {
        RetryPolicy {
            max_attempts: 3,
            base: Duration::from_millis(1),
            max_delay: Duration::from_millis(5),
        }
    }

    #[test]
    fn retry_after_wins_over_backoff_and_is_capped() {
        let downloader = Downloader::new(
            Arc::new(UpstreamClient::new(UpstreamConfig::huggingface()).expect("client")),
            "/nonexistent",
        )
        .with_retry(RetryPolicy {
            max_attempts: 5,
            base: Duration::from_secs(1),
            max_delay: Duration::from_secs(60),
        });
        let limited = |secs| MirrorError::RateLimited {
            url: "https://x".to_owned(),
            retry_after: Some(Duration::from_secs(secs)),
        };
        assert_eq!(
            downloader.retry_delay(1, Some(&limited(7))),
            Duration::from_secs(7)
        );
        assert_eq!(
            downloader.retry_delay(1, Some(&limited(3600))),
            MAX_RETRY_AFTER
        );
        let no_hint = MirrorError::RateLimited {
            url: "https://x".to_owned(),
            retry_after: None,
        };
        assert_eq!(
            downloader.retry_delay(3, Some(&no_hint)),
            Duration::from_secs(4)
        );
        assert_eq!(downloader.retry_delay(3, None), Duration::from_secs(4));
    }

    #[tokio::test]
    async fn honours_retry_after_on_429() {
        let bytes = blob_bytes(512);
        let mock = Arc::new(Mock::new(bytes.clone()));
        mock.set_rate_limit(1, 1);
        let harness = Harness::new(&mock).await;
        let oid = mock.oid();
        let expected = (oid.clone(), mock.len());
        let source = DownloadSource::new(mock.url("/cdn/x"), "cdn");

        // Backoff is 1 ms, so waiting about a second can only come from the
        // `Retry-After` header. Only a lower bound is asserted: sleeping never
        // wakes early, so this cannot flake under load.
        let started = Instant::now();
        let report = harness
            .downloader()
            .with_retry(fast_retry())
            .download(&harness.store, expected, &[source], None)
            .await
            .expect("download after retry");
        assert_eq!(report.attempts, 2);
        assert!(
            started.elapsed() >= Duration::from_millis(900),
            "Retry-After: 1 should be honoured, waited {:?}",
            started.elapsed()
        );
        assert_eq!(mock.request_count(), 2);
        assert_eq!(
            tokio::fs::read(harness.store.path(&oid))
                .await
                .expect("blob"),
            bytes
        );
    }

    #[tokio::test]
    async fn resume_with_wrong_content_range_restarts() {
        let bytes = blob_bytes(4096);
        let mock = Arc::new(Mock::new(bytes.clone()));
        mock.set_bad_content_range(true);
        let harness = Harness::new(&mock).await;
        let oid = mock.oid();
        let expected = (oid.clone(), mock.len());
        let part = harness.downloader().part_path(&oid);
        tokio::fs::create_dir_all(part.parent().expect("parent"))
            .await
            .expect("part dir");
        tokio::fs::write(&part, &bytes[..1000]).await.expect("part");

        let source = DownloadSource::new(mock.url("/cdn/x"), "cdn");
        let report = harness
            .downloader()
            .with_retry(fast_retry())
            .download(&harness.store, expected, &[source], None)
            .await
            .expect("restarted download");
        assert_eq!(report.attempts, 2);
        assert_eq!(report.resumed_from, 0);
        let requests = mock.requests();
        assert_eq!(requests[0].range.as_deref(), Some("bytes=1000-"));
        assert_eq!(requests[1].range, None, "second attempt starts from zero");
        assert_eq!(
            tokio::fs::read(harness.store.path(&oid))
                .await
                .expect("blob"),
            bytes
        );
    }

    #[tokio::test]
    async fn corrupt_resume_prefix_is_retried_from_scratch() {
        let bytes = blob_bytes(4096);
        let mock = Arc::new(Mock::new(bytes.clone()));
        let harness = Harness::new(&mock).await;
        let oid = mock.oid();
        let expected = (oid.clone(), mock.len());
        let part = harness.downloader().part_path(&oid);
        tokio::fs::create_dir_all(part.parent().expect("parent"))
            .await
            .expect("part dir");
        tokio::fs::write(&part, vec![0x55; 1000])
            .await
            .expect("part");

        let source = DownloadSource::new(mock.url("/cdn/x"), "cdn");
        let report = harness
            .downloader()
            .with_retry(fast_retry())
            .download(&harness.store, expected, &[source], None)
            .await
            .expect("recovered download");
        assert_eq!(report.attempts, 2);
        assert_eq!(
            tokio::fs::read(harness.store.path(&oid))
                .await
                .expect("blob"),
            bytes
        );
    }

    #[tokio::test]
    async fn oversized_body_is_rejected_and_not_stored() {
        let bytes = blob_bytes(1024);
        let mock = Arc::new(Mock::new(bytes.clone()));
        let mut longer = bytes.clone();
        longer.extend_from_slice(&[0u8; 512]);
        mock.set_served(longer);
        let harness = Harness::new(&mock).await;
        let oid = mock.oid();
        let expected = (oid.clone(), mock.len());
        let source = DownloadSource::new(mock.url("/cdn/x"), "cdn");

        let error = harness
            .downloader()
            .with_retry(fast_retry())
            .download(&harness.store, expected, &[source], None)
            .await
            .expect_err("oversized body");
        assert!(
            matches!(error, MirrorError::DownloadFailed { .. }),
            "{error:?}"
        );
        assert!(!harness.store.exists(&oid).await.expect("exists"));
        let part = harness.downloader().part_path(&oid);
        let size = tokio::fs::metadata(&part)
            .await
            .map(|meta| meta.len())
            .unwrap_or(0);
        assert!(
            size <= 1024,
            "never writes past the declared size, wrote {size}"
        );
    }

    #[tokio::test]
    async fn concurrent_downloads_of_one_oid_share_one_transfer() {
        let bytes = blob_bytes(64 * 1024);
        let mock = Arc::new(Mock::new(bytes.clone()));
        let harness = Harness::new(&mock).await;
        let oid = mock.oid();
        let expected = (oid.clone(), mock.len());
        let source = DownloadSource::new(mock.url("/cdn/x"), "cdn");

        let downloader = Arc::new(harness.downloader());
        let store = Arc::new(harness.store);
        let mut tasks = Vec::new();
        for _ in 0..6 {
            let downloader = downloader.clone();
            let store = store.clone();
            let expected = expected.clone();
            let source = source.clone();
            tasks.push(tokio::spawn(async move {
                downloader
                    .download(store.as_ref(), expected, &[source], None)
                    .await
            }));
        }
        for task in tasks {
            task.await.expect("join").expect("download");
        }
        assert_eq!(mock.request_count(), 1, "later tasks must hit the cache");
        assert_eq!(
            tokio::fs::read(store.path(&oid)).await.expect("blob"),
            bytes
        );
    }

    #[tokio::test]
    async fn presigned_headers_do_not_follow_a_cross_origin_redirect() {
        let bytes = blob_bytes(128);
        let first = Arc::new(Mock::new(bytes.clone()));
        let second = Arc::new(Mock::new(bytes.clone()));
        let first_addr = serve(first.clone()).await;
        let second_addr = serve(second.clone()).await;
        first.set_redirect(format!("http://{second_addr}/cdn/x"));

        let dir = tempfile::tempdir().expect("tempdir");
        let endpoint = format!("http://{first_addr}");
        let other = format!("http://{second_addr}");
        let cfg = UpstreamConfig::with_allowlist(&endpoint, &[endpoint.as_str(), other.as_str()])
            .expect("config");
        let client = Arc::new(UpstreamClient::new(cfg).expect("client"));
        let store = FsBlobStore::new(dir.path().join("store"))
            .await
            .expect("store");
        let source = DownloadSource::new(first.url("/redirect"), "presigned")
            .with_headers(vec![("x-amz-signature".to_owned(), "sig".to_owned())]);
        Downloader::new(client, dir.path().join("tmp"))
            .download(&store, (first.oid(), first.len()), &[source], None)
            .await
            .expect("download");

        let header = |mock: &Mock| {
            mock.requests()
                .into_iter()
                .next()
                .expect("request")
                .headers
                .into_iter()
                .any(|(name, _)| name == "x-amz-signature")
        };
        assert!(header(&first), "headers go to the issuing origin");
        assert!(!header(&second), "headers must not follow the redirect");
    }

    #[tokio::test]
    async fn redirect_to_private_address_is_blocked() {
        let bytes = blob_bytes(64);
        let mock = Arc::new(Mock::new(bytes));
        let harness = Harness::new(&mock).await;
        let expected = (mock.oid(), mock.len());
        let source = DownloadSource::new(mock.url("/redirect"), "redirect");

        mock.set_redirect("https://10.0.0.1/blob");
        let error = harness
            .downloader()
            .download(
                &harness.store,
                expected.clone(),
                std::slice::from_ref(&source),
                None,
            )
            .await
            .expect_err("private IP redirect");
        assert!(
            matches!(error, MirrorError::RedirectBlocked { .. }),
            "{error:?}"
        );

        mock.set_redirect("http://127.0.0.1:1/blob");
        let error = harness
            .downloader()
            .download(&harness.store, expected, &[source], None)
            .await
            .expect_err("plain http redirect");
        assert!(
            matches!(error, MirrorError::RedirectBlocked { .. }),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn redirect_loop_is_cut_off() {
        let mock = Arc::new(Mock::new(blob_bytes(64)));
        let harness = Harness::new(&mock).await;
        let expected = (mock.oid(), mock.len());
        mock.set_redirect(mock.url("/redirect").to_string());
        let source = DownloadSource::new(mock.url("/redirect"), "loop");

        let error = harness
            .downloader()
            .download(&harness.store, expected, &[source], None)
            .await
            .expect_err("redirect loop");
        assert!(
            matches!(error, MirrorError::TooManyRedirects { .. }),
            "{error:?}"
        );
        assert_eq!(
            mock.request_count(),
            6,
            "limit of 5 redirects plus the first hop"
        );
    }

    #[tokio::test]
    async fn redirect_within_allowlisted_origin_is_followed() {
        let bytes = blob_bytes(256);
        let mock = Arc::new(Mock::new(bytes.clone()));
        let harness = Harness::new(&mock).await;
        let oid = mock.oid();
        let expected = (oid.clone(), mock.len());
        let target = mock.url("/cdn/real").to_string();
        mock.set_redirect(target);
        let source = DownloadSource::new(mock.url("/redirect"), "redirect");

        let report = harness
            .downloader()
            .download(&harness.store, expected, &[source], None)
            .await
            .expect("redirect followed");
        assert_eq!(report.size, bytes.len() as u64);
        assert_eq!(
            tokio::fs::read(harness.store.path(&oid))
                .await
                .expect("blob"),
            bytes
        );
        assert_eq!(mock.request_count(), 2);
    }

    #[tokio::test]
    async fn token_is_not_forwarded_to_a_cdn_host() {
        let bytes = blob_bytes(128);
        let endpoint_mock = Arc::new(Mock::new(bytes.clone()));
        let cdn_mock = Arc::new(Mock::new(bytes.clone()));
        let endpoint_addr = serve(endpoint_mock.clone()).await;
        let cdn_addr = serve(cdn_mock.clone()).await;
        endpoint_mock.set_batch_href_prefix(format!("http://{cdn_addr}/cdn"));

        let dir = tempfile::tempdir().expect("tempdir");
        let endpoint = format!("http://{endpoint_addr}");
        let cdn = format!("http://{cdn_addr}");
        let cfg = UpstreamConfig::with_allowlist(&endpoint, &[endpoint.as_str(), cdn.as_str()])
            .expect("config")
            .with_token(Some(SecretString::from("hf_test_token".to_owned())));
        let client = Arc::new(UpstreamClient::new(cfg).expect("client"));
        let store = FsBlobStore::new(dir.path().join("store"))
            .await
            .expect("store");
        let oid = endpoint_mock.oid();
        let expected = (oid.clone(), endpoint_mock.len());

        let batch = client
            .lfs_batch_download(RepoType::Model, &repo(), std::slice::from_ref(&expected))
            .await
            .expect("batch");
        let source = client
            .batch_item_source(&batch.objects[0], None)
            .expect("source");
        assert!(source.url.as_str().starts_with(&cdn));
        assert!(source.authorized, "batch marked the object authenticated");

        Downloader::new(client.clone(), dir.path().join("tmp"))
            .download(&store, expected, &[source], None)
            .await
            .expect("download");

        let batch_request = endpoint_mock
            .requests()
            .into_iter()
            .find(|request| request.method == "POST")
            .expect("batch request");
        assert_eq!(
            batch_request.authorization.as_deref(),
            Some("Bearer hf_test_token")
        );

        let cdn_request = cdn_mock.requests().into_iter().next().expect("cdn request");
        assert_eq!(
            cdn_request.authorization, None,
            "the hub token must never reach a CDN host"
        );
    }

    #[tokio::test]
    async fn download_to_store_wrapper_works() {
        let bytes = blob_bytes(700);
        let mock = Arc::new(Mock::new(bytes.clone()));
        let harness = Harness::new(&mock).await;
        let oid = mock.oid();
        let source = DownloadSource::new(mock.url("/cdn/x"), "cdn");
        let report = download_to_store(
            &harness.client,
            &harness.store,
            (oid.clone(), mock.len()),
            &[source],
            &harness.tmp_root,
            None,
        )
        .await
        .expect("download");
        assert_eq!(report.size, bytes.len() as u64);
        assert_eq!(
            tokio::fs::read(harness.store.path(&oid))
                .await
                .expect("blob"),
            bytes
        );
        assert!(harness.endpoint.starts_with("http://127.0.0.1:"));
    }
}
