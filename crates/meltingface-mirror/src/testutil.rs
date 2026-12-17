//! Test-only mock of the parts of a Hub we talk to.
//!
//! A single axum server on `127.0.0.1:0` dispatching on the request path:
//!
//! * `POST .../info/lfs/objects/batch` — replies with a download action for
//!   each requested object (or a per-object error), pointing at `/cdn/<oid>`.
//! * `GET /cdn/<oid>`, `GET /blob/<oid>` — serves the blob, honouring `Range`.
//! * `GET /redirect` — 302 to a configurable target (SSRF tests).
//! * `GET /api/...` — a small repo-info document.
//! * `GET /missing` — 404.
//!
//! Every request is recorded so tests can assert on headers, ranges, and the
//! exact batch body.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use axum::body::{to_bytes, Body};
use axum::extract::{Request, State};
use axum::http::HeaderMap;
use axum::response::Response;
use axum::Router;
use meltingface_store::Oid;
use reqwest::header::{HeaderName, ACCEPT, AUTHORIZATION, CONTENT_TYPE, RANGE};
use reqwest::Url;
use sha2::{Digest, Sha256};
use std::net::SocketAddr;

/// One recorded upstream request.
#[derive(Debug, Clone)]
pub(crate) struct Recorded {
    pub method: String,
    pub path: String,
    pub range: Option<String>,
    pub authorization: Option<String>,
    pub content_type: Option<String>,
    pub accept: Option<String>,
    pub body: String,
    pub headers: Vec<(String, String)>,
}

/// Configurable mock Hub.
#[derive(Debug)]
pub(crate) struct Mock {
    blob: Vec<u8>,
    base: Mutex<Option<String>>,
    requests: Mutex<Vec<Recorded>>,
    served: Mutex<Option<Vec<u8>>>,
    batch_error: AtomicBool,
    batch_href_prefix: Mutex<Option<String>>,
    fail_first: AtomicUsize,
    retry_after: AtomicU64,
    force_200: AtomicBool,
    bad_content_range: AtomicBool,
    redirect: Mutex<Option<String>>,
}

impl Mock {
    /// Mock serving `blob` at `/cdn/<oid>` and `/blob/<oid>`.
    pub(crate) fn new(blob: Vec<u8>) -> Self {
        Self {
            blob,
            base: Mutex::new(None),
            requests: Mutex::new(Vec::new()),
            served: Mutex::new(None),
            batch_error: AtomicBool::new(false),
            batch_href_prefix: Mutex::new(None),
            fail_first: AtomicUsize::new(0),
            retry_after: AtomicU64::new(0),
            force_200: AtomicBool::new(false),
            bad_content_range: AtomicBool::new(false),
            redirect: Mutex::new(None),
        }
    }

    /// sha256 of the served blob.
    pub(crate) fn oid(&self) -> Oid {
        oid_of(&self.blob)
    }

    /// Size of the served blob.
    pub(crate) fn len(&self) -> u64 {
        self.blob.len() as u64
    }

    /// Absolute URL of `path` on this mock.
    pub(crate) fn url(&self, path: &str) -> Url {
        let base = self
            .base
            .lock()
            .expect("base lock")
            .clone()
            .expect("base set");
        Url::parse(&format!("{base}{path}")).expect("mock url")
    }

    /// Recorded requests.
    pub(crate) fn requests(&self) -> Vec<Recorded> {
        self.requests.lock().expect("requests lock").clone()
    }

    /// Number of recorded requests.
    pub(crate) fn request_count(&self) -> usize {
        self.requests.lock().expect("requests lock").len()
    }

    /// Answer LFS batch requests with a per-object error.
    pub(crate) fn set_batch_error(&self) {
        self.batch_error.store(true, Ordering::SeqCst);
    }

    /// Point LFS download actions at another server (cross-host CDN).
    pub(crate) fn set_batch_href_prefix(&self, prefix: impl Into<String>) {
        *self.batch_href_prefix.lock().expect("href lock") = Some(prefix.into());
    }

    /// Serve different bytes than the ones advertised in the batch action.
    pub(crate) fn set_served(&self, bytes: Vec<u8>) {
        *self.served.lock().expect("served lock") = Some(bytes);
    }

    /// Reply 429 with `Retry-After: retry_after_secs` for the first `count`
    /// blob requests.
    pub(crate) fn set_rate_limit(&self, count: usize, retry_after_secs: u64) {
        self.fail_first.store(count, Ordering::SeqCst);
        self.retry_after.store(retry_after_secs, Ordering::SeqCst);
    }

    /// Ignore `Range` and always answer with the full body.
    pub(crate) fn set_force_200(&self, force: bool) {
        self.force_200.store(force, Ordering::SeqCst);
    }

    /// Answer ranged requests with a 206 whose `Content-Range` starts at 0.
    pub(crate) fn set_bad_content_range(&self, bad: bool) {
        self.bad_content_range.store(bad, Ordering::SeqCst);
    }

    /// Answer `/redirect` with a 302 to `target`.
    pub(crate) fn set_redirect(&self, target: impl Into<String>) {
        *self.redirect.lock().expect("redirect lock") = Some(target.into());
    }

    fn set_base(&self, base: String) {
        *self.base.lock().expect("base lock") = Some(base);
    }

    fn record(&self, request: Recorded) {
        self.requests.lock().expect("requests lock").push(request);
    }

    fn content(&self) -> Vec<u8> {
        self.served
            .lock()
            .expect("served lock")
            .clone()
            .unwrap_or_else(|| self.blob.clone())
    }

    fn take_failure(&self) -> bool {
        let remaining = self.fail_first.load(Ordering::SeqCst);
        if remaining == 0 {
            return false;
        }
        self.fail_first.store(remaining - 1, Ordering::SeqCst);
        true
    }

    fn retry_after(&self) -> u64 {
        self.retry_after.load(Ordering::SeqCst)
    }

    fn batch_reply(&self, body: &[u8]) -> String {
        let base = self
            .base
            .lock()
            .expect("base lock")
            .clone()
            .unwrap_or_default();
        let prefix = self
            .batch_href_prefix
            .lock()
            .expect("href lock")
            .clone()
            .unwrap_or_else(|| format!("{base}/cdn"));
        let request: serde_json::Value =
            serde_json::from_slice(body).unwrap_or(serde_json::Value::Null);
        let objects = request
            .get("objects")
            .and_then(|value| value.as_array())
            .cloned()
            .unwrap_or_default();
        let mut replies = Vec::new();
        for object in objects {
            let oid = object
                .get("oid")
                .and_then(|value| value.as_str())
                .unwrap_or_default()
                .to_owned();
            let size = object
                .get("size")
                .and_then(|value| value.as_u64())
                .unwrap_or_default();
            if self.batch_error.load(Ordering::SeqCst) {
                replies.push(serde_json::json!({
                    "oid": oid,
                    "size": size,
                    "error": { "code": 404, "message": "Object does not exist" },
                }));
            } else {
                replies.push(serde_json::json!({
                    "oid": oid,
                    "size": size,
                    "authenticated": true,
                    "actions": {
                        "download": {
                            "href": format!("{prefix}/{oid}"),
                            "header": {},
                            "expires_in": 3600,
                        }
                    },
                }));
            }
        }
        serde_json::json!({ "transfer": "basic", "objects": replies }).to_string()
    }
}

/// sha256 of a byte slice.
pub(crate) fn oid_of(bytes: &[u8]) -> Oid {
    // Same shape as the store's own hashing: `hex::encode` over the digest
    // avoids depending on the digest crate's output type.
    Oid::from_hex(hex::encode(Sha256::digest(bytes))).expect("digest")
}

/// Deterministic pseudo-random test payload.
pub(crate) fn blob_bytes(len: usize) -> Vec<u8> {
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    (0..len)
        .map(|_| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) as u8
        })
        .collect()
}

/// Start the mock on an ephemeral port and return its address.
pub(crate) async fn serve(mock: Arc<Mock>) -> SocketAddr {
    let app = Router::new().fallback(dispatch).with_state(mock.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock server");
    let addr = listener.local_addr().expect("mock address");
    mock.set_base(format!("http://{addr}"));
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    addr
}

fn header(headers: &HeaderMap, name: HeaderName) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
}

async fn dispatch(State(mock): State<Arc<Mock>>, request: Request) -> Response {
    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    let range = header(request.headers(), RANGE);
    let recorded = Recorded {
        method: method.as_str().to_owned(),
        path: path.clone(),
        range: range.clone(),
        authorization: header(request.headers(), AUTHORIZATION),
        content_type: header(request.headers(), CONTENT_TYPE),
        accept: header(request.headers(), ACCEPT),
        body: String::new(),
        headers: request
            .headers()
            .iter()
            .map(|(name, value)| {
                (
                    name.as_str().to_owned(),
                    value.to_str().unwrap_or_default().to_owned(),
                )
            })
            .collect(),
    };
    let body = to_bytes(request.into_body(), 1 << 20)
        .await
        .unwrap_or_default();

    if method == axum::http::Method::POST && path.ends_with("/info/lfs/objects/batch") {
        mock.record(Recorded {
            body: String::from_utf8_lossy(&body).into_owned(),
            ..recorded
        });
        return reply(200, &[], mock.batch_reply(&body).into_bytes());
    }
    mock.record(recorded);

    if path.starts_with("/api/") {
        let document = serde_json::json!({
            "id": "acme/tiny",
            "sha": "0123456789abcdef0123456789abcdef01234567",
            "private": false,
            "gated": false,
            "siblings": [{ "rfilename": "config.json" }],
        });
        return reply(200, &[], document.to_string().into_bytes());
    }
    if path.starts_with("/redirect") {
        let target = mock
            .redirect
            .lock()
            .expect("redirect lock")
            .clone()
            .unwrap_or_else(|| "/".to_owned());
        return reply(302, &[("location", target)], Vec::new());
    }
    if path.starts_with("/missing") {
        return reply(404, &[], b"not found".to_vec());
    }
    if mock.take_failure() {
        let retry_after = mock.retry_after().to_string();
        return reply(
            429,
            &[("retry-after", retry_after)],
            b"too many requests".to_vec(),
        );
    }

    let content = mock.content();
    serve_bytes(
        range,
        &content,
        mock.force_200.load(Ordering::SeqCst),
        mock.bad_content_range.load(Ordering::SeqCst),
    )
}

/// Serve `bytes` honouring a `Range: bytes=N-` request header.
fn serve_bytes(range: Option<String>, bytes: &[u8], force_200: bool, bad_range: bool) -> Response {
    let total = bytes.len();
    if !force_200 {
        if let Some(start) = range
            .as_deref()
            .and_then(|value| value.strip_prefix("bytes="))
            .and_then(|value| value.split('-').next())
            .and_then(|value| value.parse::<usize>().ok())
        {
            if start < total {
                let body = bytes[start..].to_vec();
                let first = if bad_range { 0 } else { start };
                let content_range = format!("bytes {first}-{}/{total}", total - 1);
                return reply(206, &[("content-range", content_range)], body);
            }
            return reply(
                416,
                &[("content-range", format!("bytes */{total}"))],
                Vec::new(),
            );
        }
    }
    reply(
        200,
        &[("content-length", total.to_string())],
        bytes.to_vec(),
    )
}

fn reply(status: u16, headers: &[(&str, String)], body: Vec<u8>) -> Response {
    let mut builder = axum::http::Response::builder().status(status);
    for (name, value) in headers {
        builder = builder.header(*name, value.as_str());
    }
    builder.body(Body::from(body)).expect("mock response")
}
