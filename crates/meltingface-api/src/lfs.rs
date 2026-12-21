//! Git LFS: batch (download and upload), blob transfer, and lock stubs.
//!
//! Protocol: the git-lfs batch API (`docs/api/batch.md`).
//!
//! * **Download**: actions point at `GET /{repo}.git/lfs/objects/{oid}` on this
//!   same server (no signed tokens, no redirects); the blob streams from the
//!   content-addressed store and honours `Range` so `git lfs` can resume. An
//!   object is only offered when the blob exists *and* `repo_lfs_refs` says this
//!   repository references it: the store is shared between repositories, so
//!   existence alone would leak blobs across repos.
//! * **Upload**: writing needs `write` on the repository (a read-only token
//!   gets `403`, mirrors are read-only too). Objects already in the store get
//!   **no** `actions` at all, which the client reads as "already uploaded".
//!   Otherwise the response carries an `upload` and a `verify` action pointing
//!   at this server with a short-lived HMAC in the query string, because the
//!   git-lfs client sends upload `PUT` requests **without an
//!   `Authorization` header**.
//!
//! The signature covers `repo_uuid|oid|size|expires` (HMAC-SHA256 under a key
//! derived from the server secret with the `lfs-upload-v1` label), so a leaked
//! URL cannot be repointed at another repository or another object, and it
//! stops working after [`UPLOAD_URL_LIFETIME_SECS`]. A successful upload writes
//! a *repo-scoped grant*; only that grant (or an existing `repo_lfs_refs` row)
//! lets the following commit or push claim the blob.
//! `PUT /lfs/upload/{oid}` streams the body into the blob store, which hashes
//! and size-checks it before the blob becomes visible; nothing is marked as
//! referenced until the commit that adds the pointer succeeds.

use std::collections::BTreeSet;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::{Body, Bytes, HttpBody};
use axum::response::Response;
use futures::StreamExt;
use http::header::{self, HeaderName, HeaderValue};
use http::{HeaderMap, Method, StatusCode};
use meltingface_auth::{Action, Actor};
use meltingface_core::{HfError, RepoId, RepoType};
use meltingface_db::Repo;
use meltingface_service::quota::quota_objects;
use meltingface_service::secret::{
    sign_lfs_upload, verify_lfs_upload, LfsGrantError, LfsUploadGrant,
};
use meltingface_service::{db_error, ensure_writable};
use meltingface_store::{ByteStream, Oid, StoreError};
use serde_json::{json, Value};
use tokio_util::io::ReaderStream;

use crate::error::header_value;
use crate::resolve::{plan_range, RangePlan, RangeUnsatisfiable};
use crate::state::AppState;
use crate::util::{query_pairs, query_value};

/// Content type every LFS response uses.
pub const LFS_CONTENT_TYPE: &str = "application/vnd.git-lfs+json";

/// Largest accepted batch body; git-lfs sends at most a few hundred objects.
const BATCH_BODY_LIMIT: usize = 16 * 1024 * 1024;

/// Maximum number of objects accepted in one LFS batch request.
pub const MAX_BATCH_OBJECTS: usize = 1000;

/// Parse error used when a batch exceeds [`MAX_BATCH_OBJECTS`].
const BATCH_OBJECT_LIMIT_MESSAGE: &str = "batch request exceeds the object count limit";

/// Read buffer for streamed blobs.
const STREAM_BUFFER: usize = 64 * 1024;

/// Maximum silence between upload body chunks before the request is rejected.
const UPLOAD_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// Maximum total time one LFS upload body may take.
const UPLOAD_BODY_DEADLINE: Duration = Duration::from_secs(6 * 60 * 60);

/// Deadline for reading a small LFS batch request body.
const BATCH_BODY_DEADLINE: Duration = Duration::from_secs(30);

/// Deadline for reading a small LFS verify request body.
const VERIFY_BODY_DEADLINE: Duration = Duration::from_secs(15);

/// Realm in `LFS-Authenticate` (never `WWW-Authenticate`: git-lfs must not make
/// a browser prompt).
const REALM: &str = "Basic realm=\"meltingface\"";

/// How long an upload/verify URL stays valid, in seconds. The client uploads
/// immediately, so one hour is generous.
pub const UPLOAD_URL_LIFETIME_SECS: u64 = 3600;

/// Read buffer for bodies streamed into the blob store.
const UPLOAD_BUFFER: usize = 64 * 1024;

/// Largest single object accepted through LFS.
///
/// `huggingface_hub` refuses plain-HTTP files above 50 GB anyway,
/// so this is a server-side guard against a client that
/// declares an absurd size, not a functional limit.
pub const MAX_UPLOAD_BYTES: u64 = 64 * 1024 * 1024 * 1024;

/// Largest `POST /lfs/verify` body accepted (the client sends `{oid, size}`).
const VERIFY_BODY_LIMIT: usize = 64 * 1024;

/// One object of a batch request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchObject {
    /// Lowercase hex sha256.
    pub oid: String,
    /// Declared size; `None` when the client omitted it.
    pub size: Option<u64>,
}

/// A parsed batch request (the fields this server acts on).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchRequest {
    /// `download` or `upload`.
    pub operation: String,
    /// `sha256` unless the client said otherwise.
    pub hash_algo: Option<String>,
    /// Objects to transfer.
    pub objects: Vec<BatchObject>,
}

/// What happened to one requested object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BatchOutcome {
    /// The object can be downloaded from this URL.
    Download {
        /// Absolute download URL.
        href: String,
        /// Real byte size in the store.
        size: u64,
    },
    /// The object must be uploaded through the signed URL.
    Upload {
        /// Signed `PUT` URL.
        upload_href: String,
        /// Signed `POST` verification URL.
        verify_href: String,
        /// Size the upload must produce.
        size: u64,
        /// Seconds the URLs stay valid.
        expires_in: u64,
    },
    /// The object is already in the store: no `actions`, which the client reads
    /// as "skip the upload".
    Present {
        /// Real byte size in the store.
        size: u64,
    },
    /// Per-object failure; the batch response stays `200`.
    Failure {
        /// HTTP-ish LFS error code (`404`, `422`, ...).
        code: u16,
        /// Human readable reason.
        message: String,
    },
}

/// One entry of a batch response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchEntry {
    /// Requested oid (echoed even when invalid).
    pub oid: String,
    /// One outcome per requested object.
    pub outcome: BatchOutcome,
}

/// Parse a batch request body.
///
/// Deliberately hand-rolled on [`serde_json::Value`]: only four fields matter and
/// the error messages are client-visible.
pub fn parse_batch(body: &[u8]) -> Result<BatchRequest, String> {
    let value: Value =
        serde_json::from_slice(body).map_err(|err| format!("invalid JSON body: {err}"))?;
    let Some(root) = value.as_object() else {
        return Err("batch request must be a JSON object".into());
    };

    let operation = root
        .get("operation")
        .and_then(Value::as_str)
        .ok_or("batch request is missing `operation`")?
        .to_owned();
    let hash_algo = match root.get("hash_algo") {
        None | Some(Value::Null) => None,
        Some(value) => Some(
            value
                .as_str()
                .ok_or("`hash_algo` must be a string")?
                .to_owned(),
        ),
    };

    let objects = root
        .get("objects")
        .and_then(Value::as_array)
        .ok_or("batch request is missing the `objects` array")?;
    if objects.len() > MAX_BATCH_OBJECTS {
        return Err(BATCH_OBJECT_LIMIT_MESSAGE.to_owned());
    }
    let mut parsed = Vec::with_capacity(objects.len());
    for object in objects {
        let Some(fields) = object.as_object() else {
            return Err("every batch object must be a JSON object".into());
        };
        let oid = fields
            .get("oid")
            .and_then(Value::as_str)
            .ok_or("batch object is missing `oid`")?
            .to_owned();
        let size = match fields.get("size") {
            None | Some(Value::Null) => None,
            Some(value) => {
                let size = value
                    .as_u64()
                    .ok_or("batch object `size` must be a non-negative integer")?;
                Some(size)
            }
        };
        parsed.push(BatchObject { oid, size });
    }

    Ok(BatchRequest {
        operation,
        hash_algo,
        objects: parsed,
    })
}

/// Build the batch response body.
///
/// `authorization` is the caller's raw `Authorization` header: when present the
/// object is marked `authenticated` and the header is echoed into the download
/// action, which is what `git lfs` expects for protected object URLs.
pub fn batch_response(entries: &[BatchEntry], authorization: Option<&str>) -> Value {
    let objects: Vec<Value> = entries
        .iter()
        .map(|entry| match &entry.outcome {
            BatchOutcome::Download { href, size } => {
                let mut action = json!({ "href": href });
                if let Some(value) = authorization {
                    action["header"] = json!({ "Authorization": value });
                }
                json!({
                    "oid": entry.oid,
                    "size": size,
                    "authenticated": authorization.is_some(),
                    "actions": { "download": action },
                })
            }
            BatchOutcome::Upload {
                upload_href,
                verify_href,
                size,
                expires_in,
            } => json!({
                "oid": entry.oid,
                "size": size,
                "authenticated": true,
                "actions": {
                    "upload": { "href": upload_href, "expires_in": expires_in },
                    "verify": { "href": verify_href },
                },
            }),
            BatchOutcome::Present { size } => json!({
                "oid": entry.oid,
                "size": size,
                "authenticated": authorization.is_some(),
            }),
            BatchOutcome::Failure { code, message } => json!({
                "oid": entry.oid,
                "error": { "code": code, "message": message },
            }),
        })
        .collect();

    json!({
        "transfer": "basic",
        "hash_algo": "sha256",
        "objects": objects,
    })
}

/// `POST /{repo}[.git]/info/lfs/objects/batch`.
pub async fn batch(
    state: &AppState,
    actor: &Actor,
    headers: &HeaderMap,
    repo_type: RepoType,
    id: &RepoId,
    body: Body,
) -> Response {
    let bytes = match tokio::time::timeout(
        BATCH_BODY_DEADLINE,
        axum::body::to_bytes(body, BATCH_BODY_LIMIT),
    )
    .await
    {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(_)) => {
            return lfs_error(
                StatusCode::PAYLOAD_TOO_LARGE,
                "batch request body is too large",
            )
        }
        Err(_) => return lfs_error(StatusCode::REQUEST_TIMEOUT, "batch request body timed out"),
    };

    let request = match parse_batch(&bytes) {
        Ok(request) => request,
        Err(message) if message == BATCH_OBJECT_LIMIT_MESSAGE => {
            return lfs_error(StatusCode::PAYLOAD_TOO_LARGE, &message)
        }
        Err(message) => return lfs_error(StatusCode::UNPROCESSABLE_ENTITY, &message),
    };

    if let Some(algo) = request.hash_algo.as_deref() {
        if algo != "sha256" {
            return lfs_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                &format!("unsupported hash_algo {algo:?}, this server stores sha256"),
            );
        }
    }

    let uploading = match request.operation.as_str() {
        "download" => false,
        "upload" => true,
        other => {
            return lfs_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                &format!("unsupported operation {other:?}"),
            )
        }
    };
    let action = if uploading {
        Action::Write
    } else {
        Action::Read
    };
    let repo = match load(state, actor, repo_type, id, action).await {
        Ok(repo) => repo,
        Err(response) => return response,
    };
    // Mirrored repositories are read-only, exactly like `git receive-pack`.
    // Disabled repositories also reject LFS writes for every caller.
    if uploading {
        if let Err(err) = ensure_writable(&repo) {
            return lfs_hf_error(err);
        }
        if repo.disabled {
            return lfs_hf_error(HfError::Disabled);
        }
    }

    let authorization = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok());

    let entries = if uploading {
        upload_entries(state, &repo, &request.objects).await
    } else {
        match download_entries(state, &repo, repo_type, &request.objects).await {
            Ok(entries) => entries,
            Err(response) => return response,
        }
    };

    json_response(StatusCode::OK, &batch_response(&entries, authorization))
}

/// Per-object answers for `operation: "download"`.
async fn download_entries(
    state: &AppState,
    repo: &Repo,
    repo_type: RepoType,
    objects: &[BatchObject],
) -> Result<Vec<BatchEntry>, Response> {
    let referenced = referenced_oids(state, repo).await?;

    let mut entries = Vec::with_capacity(objects.len());
    for object in objects {
        let Ok(oid) = Oid::from_hex(&object.oid) else {
            entries.push(failure(object, 422, "oid must be a lowercase hex sha256"));
            continue;
        };
        if !referenced.contains(oid.as_str()) {
            entries.push(failure(object, 404, "Object does not exist"));
            continue;
        }
        match state.hub.store.size(&oid).await {
            Ok(size) => {
                if object.size.is_some_and(|declared| declared != size) {
                    tracing::debug!(
                        oid = %oid,
                        declared = ?object.size,
                        stored = size,
                        "batch declared a different object size; serving the stored size"
                    );
                }
                let href = format!(
                    "{}/{}{}.git/lfs/objects/{}",
                    state.public_url,
                    repo_type.url_prefix(),
                    repo.full_id(),
                    oid.as_str()
                );
                entries.push(BatchEntry {
                    oid: object.oid.clone(),
                    outcome: BatchOutcome::Download { href, size },
                });
            }
            Err(StoreError::NotFound(_)) => {
                entries.push(failure(object, 404, "Object does not exist"))
            }
            Err(_) => entries.push(failure(object, 503, "Object store unavailable")),
        }
    }
    Ok(entries)
}

/// Per-object answers for `operation: "upload"`.
///
/// An object that is already stored gets no actions (the client then skips the
/// upload); anything else gets signed `upload`/`verify` URLs.
async fn upload_entries(state: &AppState, repo: &Repo, objects: &[BatchObject]) -> Vec<BatchEntry> {
    let mut entries = Vec::with_capacity(objects.len());
    for object in objects {
        let Ok(oid) = Oid::from_hex(&object.oid) else {
            entries.push(failure(object, 422, "oid must be a lowercase hex sha256"));
            continue;
        };
        let Some(declared) = object.size else {
            entries.push(failure(object, 422, "upload objects need a `size`"));
            continue;
        };
        if declared > MAX_UPLOAD_BYTES {
            entries.push(failure(
                object,
                413,
                &format!("object is {declared} bytes, above the {MAX_UPLOAD_BYTES} byte limit"),
            ));
            continue;
        }
        match state.hub.blob_claimable(&repo.id, &oid).await {
            Ok(true) => match state.hub.store.size(&oid).await {
                Ok(size) if size == declared => {
                    entries.push(BatchEntry {
                        oid: object.oid.clone(),
                        outcome: BatchOutcome::Present { size },
                    });
                    continue;
                }
                Ok(_) => {
                    entries.push(failure(object, 422, "Object does not match declared size"));
                    continue;
                }
                Err(StoreError::NotFound(_)) => {}
                Err(_) => {
                    entries.push(failure(object, 503, "Object store unavailable"));
                    continue;
                }
            },
            Ok(false) => {}
            Err(err) => {
                tracing::error!(oid = %oid, error = %err, "could not check the blob store");
                entries.push(failure(object, 500, "Object store unavailable"));
                continue;
            }
        }
        let (upload_href, verify_href) = upload_urls(state, repo, &oid, declared);
        entries.push(BatchEntry {
            oid: object.oid.clone(),
            outcome: BatchOutcome::Upload {
                upload_href,
                verify_href,
                size: declared,
                expires_in: UPLOAD_URL_LIFETIME_SECS,
            },
        });
    }
    entries
}

/// Build `(upload, verify)` signed URLs for one object.
fn upload_urls(state: &AppState, repo: &Repo, oid: &Oid, size: u64) -> (String, String) {
    let expires = unix_now().saturating_add(UPLOAD_URL_LIFETIME_SECS);
    let token = sign_lfs_upload(
        &state.hub.lfs_upload_key,
        &repo.id,
        oid.as_str(),
        size,
        expires,
    );
    let base = state.public_url.trim_end_matches('/');
    let upload = format!(
        "{base}/lfs/upload/{}?repo={}&size={size}&expires={expires}&token={token}",
        oid.as_str(),
        repo.id
    );
    let verify = format!(
        "{base}/lfs/verify/{}?repo={}&size={size}&expires={expires}&token={token}",
        oid.as_str(),
        repo.id
    );
    (upload, verify)
}

fn failure(object: &BatchObject, code: u16, message: &str) -> BatchEntry {
    BatchEntry {
        oid: object.oid.clone(),
        outcome: BatchOutcome::Failure {
            code,
            message: message.to_owned(),
        },
    }
}

/// `PUT /lfs/upload/{oid}?repo=&size=&expires=&token=`.
///
/// The client sends the raw body with **no** `Authorization` header, so the
/// query string is the only credential. The body streams into the store, which
/// verifies the declared size and the sha256 before the blob becomes visible.
pub async fn upload(
    state: &AppState,
    oid: &str,
    query: Option<&str>,
    headers: &HeaderMap,
    body: Body,
) -> Response {
    let Ok(oid) = Oid::from_hex(oid) else {
        return lfs_error(StatusCode::NOT_FOUND, "Object does not exist");
    };
    let grant = match UploadGrant::parse(query) {
        Ok(grant) => grant,
        Err(message) => return lfs_error(StatusCode::FORBIDDEN, message),
    };
    if let Err(response) = grant.authorize(&state.hub.lfs_upload_key, &oid) {
        return response;
    }
    if grant.size > MAX_UPLOAD_BYTES {
        return lfs_error(
            StatusCode::PAYLOAD_TOO_LARGE,
            &format!(
                "object is {} bytes, above the {} byte limit",
                grant.size, MAX_UPLOAD_BYTES
            ),
        );
    }
    // The URL was signed for one repository; the grant it produces must point at
    // a repository that still exists and is writable.
    let repo = match upload_repo(state, &grant.repo_id).await {
        Ok(repo) => repo,
        Err(response) => return response,
    };

    // A declared length that disagrees with the signature is rejected before
    // any bytes are written.
    if let Some(length) = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
    {
        if length != grant.size {
            return lfs_error(
                StatusCode::BAD_REQUEST,
                &format!(
                    "Content-Length {length} does not match the declared size {}",
                    grant.size
                ),
            );
        }
    }

    // Reserve bounded physical disk space before touching the database quota
    // or reading the body. The RAII guard holds the reservation and upload slot
    // through staging and the final store commit.
    let _storage = match state.hub.upload_storage.reserve(grant.size).await {
        Ok(storage) => storage,
        Err(err) => return lfs_hf_error(err),
    };

    let objects = match quota_objects([(&oid, grant.size)]) {
        Ok(objects) => objects,
        Err(err) => return lfs_error(err.status(), &err.message()),
    };
    let reservation = match state.hub.reserve_lfs(&repo.id, objects, false).await {
        Ok(reservation) => reservation,
        Err(err) => return lfs_hf_error(err),
    };
    let stream = timed_upload_stream(body);
    match tokio::time::timeout(
        UPLOAD_BODY_DEADLINE,
        state
            .hub
            .store
            .put_stream(Some((oid.clone(), grant.size)), stream),
    )
    .await
    {
        Ok(Ok(_)) => {}
        Ok(Err(err @ (StoreError::SizeMismatch { .. } | StoreError::HashMismatch { .. }))) => {
            reservation.release().await;
            return lfs_error(
                StatusCode::BAD_REQUEST,
                &format!("upload did not match the declared object: {err}"),
            );
        }
        Ok(Err(StoreError::Io(err))) if err.kind() == io::ErrorKind::TimedOut => {
            reservation.release().await;
            return lfs_error(StatusCode::REQUEST_TIMEOUT, "Upload timed out");
        }
        Ok(Err(err)) => {
            reservation.release().await;
            tracing::error!(oid = %oid, error = %err, "LFS upload failed");
            return lfs_error(StatusCode::INTERNAL_SERVER_ERROR, "Upload failed");
        }
        Err(_) => {
            reservation.release().await;
            return lfs_error(StatusCode::REQUEST_TIMEOUT, "Upload timed out");
        }
    }
    // Repo-scoped proof of upload: the only thing that lets this repository's
    // commit or push claim the blob (the store itself is shared).
    if let Err(err) = reservation.finish_upload().await {
        tracing::error!(repo = %repo.id, oid = %oid, error = %err, "could not record the upload grant");
        return lfs_error(err.status(), &err.message());
    }

    axum::response::IntoResponse::into_response(StatusCode::OK)
}

/// Load the repository a signed upload URL was minted for.
///
/// Mirrors are read-only by construction, so they can never accumulate blobs.
async fn upload_repo(state: &AppState, repo_id: &str) -> Result<Repo, Response> {
    match state.hub.db.repo_by_id(repo_id).await {
        Ok(Some(repo)) if repo.mirror_id.is_some() => Err(lfs_error(
            StatusCode::FORBIDDEN,
            "this repository is a mirror; uploads are refused",
        )),
        Ok(Some(repo)) if repo.disabled => Err(lfs_hf_error(HfError::Disabled)),
        Ok(Some(repo)) => Ok(repo),
        Ok(None) => Err(lfs_error(StatusCode::NOT_FOUND, "Repository not found.")),
        Err(err) => Err(lfs_hf_error(db_error(err))),
    }
}

/// `POST /lfs/verify/{oid}?repo=&size=&expires=&token=`.
///
/// The client posts `{"oid","size"}` here with auth headers; only the status
/// matters. The signed query and the repo's claim are both required: batch
/// can mint a verify URL before this repo has uploaded the object.
pub async fn verify(state: &AppState, oid: &str, query: Option<&str>, body: Body) -> Response {
    let Ok(oid) = Oid::from_hex(oid) else {
        return lfs_error(StatusCode::NOT_FOUND, "Object does not exist");
    };

    // Fall back to the JSON body when the query string carries no size, which
    // keeps hand-written clients working.
    let bytes = match tokio::time::timeout(
        VERIFY_BODY_DEADLINE,
        axum::body::to_bytes(body, VERIFY_BODY_LIMIT),
    )
    .await
    {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(_)) => return lfs_error(StatusCode::BAD_REQUEST, "verify body is too large"),
        Err(_) => return lfs_error(StatusCode::REQUEST_TIMEOUT, "verify body timed out"),
    };
    let body_fields: Option<(String, u64)> =
        serde_json::from_slice::<Value>(&bytes)
            .ok()
            .and_then(|value| {
                let object = value.as_object()?;
                let oid = object.get("oid")?.as_str()?.to_owned();
                let size = object.get("size")?.as_u64()?;
                Some((oid, size))
            });

    let grant = match UploadGrant::parse(query) {
        Ok(grant) => grant,
        Err(message) => return lfs_error(StatusCode::FORBIDDEN, message),
    };
    if let Err(response) = grant.authorize(&state.hub.lfs_upload_key, &oid) {
        return response;
    }
    let repo = match upload_repo(state, &grant.repo_id).await {
        Ok(repo) => repo,
        Err(response) => return response,
    };
    if let Some((body_oid, body_size)) = body_fields {
        if body_oid != oid.as_str() || body_size != grant.size {
            return lfs_error(
                StatusCode::BAD_REQUEST,
                "verify body does not match the signed object",
            );
        }
    }

    match state.hub.blob_claimable(&repo.id, &oid).await {
        Ok(true) => {}
        Ok(false) => return lfs_error(StatusCode::NOT_FOUND, "Object does not exist"),
        Err(err) => return lfs_hf_error(err),
    }
    match state.hub.store.size(&oid).await {
        Ok(size) if size == grant.size => json_response(StatusCode::OK, &json!({})),
        Ok(_) => lfs_error(
            StatusCode::NOT_FOUND,
            "the stored object does not match the declared size",
        ),
        Err(StoreError::NotFound(_)) => lfs_error(StatusCode::NOT_FOUND, "Object does not exist"),
        Err(_) => lfs_error(StatusCode::SERVICE_UNAVAILABLE, "Object store unavailable"),
    }
}

/// A parsed and (optionally) verified upload URL grant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadGrant {
    /// Repository UUID the URL was signed for.
    pub repo_id: String,
    /// Declared object size.
    pub size: u64,
    /// Expiry, seconds since the UNIX epoch.
    pub expires: u64,
    /// Hex HMAC.
    pub token: String,
}

impl UploadGrant {
    /// Parse `repo`, `size`, `expires` and `token` from a query string.
    pub fn parse(query: Option<&str>) -> Result<Self, &'static str> {
        let pairs = query_pairs(query);
        let repo_id = query_value(&pairs, "repo").ok_or("missing `repo` in the upload URL")?;
        let size = query_value(&pairs, "size")
            .ok_or("missing `size` in the upload URL")?
            .parse::<u64>()
            .map_err(|_| "`size` must be a non-negative integer")?;
        let expires = query_value(&pairs, "expires")
            .ok_or("missing `expires` in the upload URL")?
            .parse::<u64>()
            .map_err(|_| "`expires` must be a UNIX timestamp")?;
        let token = query_value(&pairs, "token").ok_or("missing `token` in the upload URL")?;
        Ok(Self {
            repo_id: repo_id.to_owned(),
            size,
            expires,
            token: token.to_owned(),
        })
    }

    /// Check expiry and signature against `oid`.
    ///
    /// The MAC binds the repository, so a URL minted for one repository can
    /// never be used to store a blob for another.
    pub fn authorize(&self, key: &[u8; 32], oid: &Oid) -> Result<(), Response> {
        let grant = LfsUploadGrant {
            repo_id: self.repo_id.clone(),
            oid: oid.as_str().to_owned(),
            size: self.size,
            expires: self.expires,
        };
        verify_lfs_upload(key, &grant, &self.token, unix_now()).map_err(|err| match err {
            LfsGrantError::Expired => lfs_error(StatusCode::FORBIDDEN, "upload URL has expired"),
            LfsGrantError::Invalid => lfs_error(StatusCode::FORBIDDEN, "invalid upload token"),
        })
    }
}

/// Seconds since the UNIX epoch.
fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or_default()
}

/// `GET|HEAD /{repo}[.git]/lfs/objects/{oid}`.
pub async fn object(
    state: &AppState,
    actor: &Actor,
    method: &Method,
    headers: &HeaderMap,
    repo_type: RepoType,
    id: &RepoId,
    oid: &str,
) -> Response {
    let repo = match load(state, actor, repo_type, id, Action::Read).await {
        Ok(repo) => repo,
        Err(response) => return response,
    };
    let Ok(oid) = Oid::from_hex(oid) else {
        return lfs_error(StatusCode::NOT_FOUND, "Object does not exist");
    };
    match state
        .hub
        .db
        .repo_references_lfs_oid(&repo.id, oid.as_str())
        .await
    {
        Ok(true) => {}
        Ok(false) => return lfs_error(StatusCode::NOT_FOUND, "Object does not exist"),
        Err(err) => return lfs_hf_error(db_error(err)),
    }

    let size = match state.hub.store.size(&oid).await {
        Ok(size) => size,
        Err(StoreError::NotFound(_)) => {
            return lfs_error(StatusCode::NOT_FOUND, "Object does not exist")
        }
        Err(_) => return lfs_error(StatusCode::SERVICE_UNAVAILABLE, "Object store unavailable"),
    };

    let range = headers
        .get(header::RANGE)
        .and_then(|value| value.to_str().ok());
    let plan = match plan_range(size, range) {
        Ok(plan) => plan,
        Err(RangeUnsatisfiable) => return range_not_satisfiable(size),
    };

    let mut response_headers = HeaderMap::new();
    let insert = |name: &'static str, value: String| -> Option<(HeaderName, HeaderValue)> {
        header_value(&value).map(|value| (HeaderName::from_static(name), value))
    };
    for (name, value) in [
        insert("content-length", plan.length().to_string()),
        insert("accept-ranges", "bytes".to_owned()),
        insert("content-type", "application/octet-stream".to_owned()),
        insert("x-content-type-options", "nosniff".to_owned()),
        insert("etag", format!("\"{}\"", oid.as_str())),
        plan.content_range(size)
            .and_then(|range| insert("content-range", range)),
    ]
    .into_iter()
    .flatten()
    {
        response_headers.insert(name, value);
    }

    let body = if method == Method::HEAD {
        Body::empty()
    } else {
        match state
            .hub
            .store
            .open_range(&oid, plan.start(), Some(plan.length()))
            .await
        {
            Ok(reader) => Body::from_stream(ReaderStream::with_capacity(reader, STREAM_BUFFER)),
            Err(StoreError::NotFound(_)) => {
                return lfs_error(StatusCode::NOT_FOUND, "Object does not exist")
            }
            Err(_) => {
                return lfs_error(StatusCode::SERVICE_UNAVAILABLE, "Object store unavailable")
            }
        }
    };

    if method == Method::GET
        && !headers.contains_key(header::RANGE)
        && matches!(plan, RangePlan::Full { .. })
    {
        state.hub.record_file_response(&repo.id);
    }

    let mut response = Response::new(body);
    *response.status_mut() = plan.status();
    *response.headers_mut() = response_headers;
    response
}

/// `POST .../info/lfs/locks/verify` and `GET .../info/lfs/locks`.
///
/// File locking is not supported: both answer an empty list so the
/// `git lfs` client stops warning about a missing locks API.
pub async fn locks(
    state: &AppState,
    actor: &Actor,
    method: &Method,
    repo_type: RepoType,
    id: &RepoId,
) -> Response {
    let verify = method == Method::POST;
    let action = if verify { Action::Write } else { Action::Read };
    if let Err(response) = load(state, actor, repo_type, id, action).await {
        return response;
    }

    let body = if verify {
        json!({ "ours": [], "theirs": [], "next_cursor": "" })
    } else {
        json!({ "locks": [], "next_cursor": "" })
    };
    json_response(StatusCode::OK, &body)
}

/// Load a repo and check `action` against it.
async fn load(
    state: &AppState,
    actor: &Actor,
    repo_type: RepoType,
    id: &RepoId,
    action: Action,
) -> Result<Repo, Response> {
    let repo = match state.hub.find_repo(repo_type, id).await {
        Ok(Some(repo)) => repo,
        Ok(None) => return Err(lfs_hf_error(HfError::repo_not_found(actor.is_anonymous()))),
        Err(err) => return Err(lfs_hf_error(err)),
    };
    if let Err(err) = state.hub.authorize(actor, &repo, action).await {
        return Err(lfs_hf_error(err));
    }
    Ok(repo)
}

/// Oids this repository references, as a set for membership tests.
async fn referenced_oids(state: &AppState, repo: &Repo) -> Result<BTreeSet<String>, Response> {
    match state.hub.db.list_repo_lfs_oids(&repo.id).await {
        Ok(oids) => Ok(oids.into_iter().collect()),
        Err(err) => Err(lfs_hf_error(db_error(err))),
    }
}

/// LFS-flavoured error response: `{"message": ...}` and, on `401`,
/// `LFS-Authenticate` instead of `WWW-Authenticate`.
fn lfs_error(status: StatusCode, message: &str) -> Response {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(LFS_CONTENT_TYPE),
    );
    if status == StatusCode::UNAUTHORIZED {
        headers.insert(
            HeaderName::from_static("lfs-authenticate"),
            HeaderValue::from_static(REALM),
        );
    }
    let mut response = Response::new(Body::from(json!({ "message": message }).to_string()));
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    response
}

/// Map a [`HfError`] onto an LFS error, logging internals.
fn lfs_hf_error(err: HfError) -> Response {
    if let HfError::Internal(error) = &err {
        tracing::error!(error = %error, "internal error");
    }
    let status = err.status();
    let message = err.message();
    let mut response = lfs_error(status, &message);
    if let Some(code) = err
        .code()
        .filter(|_| matches!(err, HfError::QuotaExceeded | HfError::InsufficientStorage))
    {
        response
            .headers_mut()
            .insert(crate::error::X_ERROR_CODE, HeaderValue::from_static(code));
    }
    response
}

/// JSON body with the LFS content type.
fn json_response(status: StatusCode, body: &Value) -> Response {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(LFS_CONTENT_TYPE),
    );
    let mut response = Response::new(Body::from(body.to_string()));
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    response
}

/// `416` for an unsatisfiable `Range`, with the total size.
fn range_not_satisfiable(size: u64) -> Response {
    let mut headers = HeaderMap::new();
    if let Some(value) = header_value(&format!("bytes */{size}")) {
        headers.insert(header::CONTENT_RANGE, value);
    }
    headers.insert(
        HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(LFS_CONTENT_TYPE),
    );
    let mut response = Response::new(Body::from(
        json!({ "message": "Range not satisfiable" }).to_string(),
    ));
    *response.status_mut() = StatusCode::RANGE_NOT_SATISFIABLE;
    *response.headers_mut() = headers;
    response
}

/// Wrap an upload body with an idle deadline and fixed read buffer.
///
/// The store rejects the first stream error immediately and drops the stream,
/// so a timed-out body cannot continue writing staging data.
fn timed_upload_stream(body: Body) -> ByteStream {
    let reader = BodyReader::new(body);
    let stream = Box::pin(ReaderStream::with_capacity(reader, UPLOAD_BUFFER));
    Box::pin(futures::stream::unfold(stream, |mut stream| async move {
        match tokio::time::timeout(UPLOAD_IDLE_TIMEOUT, stream.next()).await {
            Ok(Some(item)) => Some((item, stream)),
            Ok(None) => None,
            Err(_) => Some((
                Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "upload body idle timeout",
                )),
                stream,
            )),
        }
    }))
}

/// `AsyncRead` over an axum [`Body`], so an upload can stream into the blob store
/// without buffering the whole file.
///
/// The store hashes and size-checks while writing, so this reader does not need
/// its own limit: a body that is too long or too short fails verification and
/// leaves the store unchanged.
pub struct BodyReader {
    body: Body,
    chunk: Option<Bytes>,
    offset: usize,
}

impl BodyReader {
    /// Wrap a request body.
    pub fn new(body: Body) -> Self {
        Self {
            body,
            chunk: None,
            offset: 0,
        }
    }
}

impl tokio::io::AsyncRead for BodyReader {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        out: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if out.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        loop {
            if let Some(chunk) = this.chunk.take() {
                let remaining = &chunk[this.offset..];
                if !remaining.is_empty() {
                    let take = remaining.len().min(out.remaining());
                    out.put_slice(&remaining[..take]);
                    if take < remaining.len() {
                        this.offset += take;
                        this.chunk = Some(chunk);
                    } else {
                        this.offset = 0;
                    }
                    return Poll::Ready(Ok(()));
                }
                this.offset = 0;
            }
            match Pin::new(&mut this.body).poll_frame(context) {
                Poll::Ready(Some(Ok(frame))) => match frame.into_data() {
                    Ok(data) => {
                        if !data.is_empty() {
                            this.chunk = Some(data);
                            this.offset = 0;
                        }
                    }
                    Err(_) => continue,
                },
                Poll::Ready(Some(Err(err))) => {
                    return Poll::Ready(Err(io::Error::other(format!(
                        "request body stream failed: {err}"
                    ))))
                }
                Poll::Ready(None) => return Poll::Ready(Ok(())),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header_text(headers: &HeaderMap, name: &str) -> String {
        headers
            .get(name)
            .unwrap_or_else(|| panic!("missing header {name}"))
            .to_str()
            .expect("header text")
            .to_owned()
    }

    #[test]
    fn parses_download_batch() {
        let body = br#"{"operation":"download","transfers":["basic"],
            "ref":{"name":"refs/heads/main"},
            "objects":[{"oid":"aa","size":12},{"oid":"bb"}],
            "hash_algo":"sha256"}"#;
        let request = parse_batch(body).expect("parse");
        assert_eq!(request.operation, "download");
        assert_eq!(request.hash_algo.as_deref(), Some("sha256"));
        assert_eq!(
            request.objects,
            vec![
                BatchObject {
                    oid: "aa".into(),
                    size: Some(12)
                },
                BatchObject {
                    oid: "bb".into(),
                    size: None
                },
            ]
        );
    }

    #[test]
    fn rejects_malformed_batches() {
        assert!(parse_batch(b"not json").is_err());
        assert!(parse_batch(br#"{"objects":[]}"#).is_err()); // no operation
        assert!(parse_batch(br#"{"operation":"download"}"#).is_err()); // no objects
        assert!(parse_batch(br#"{"operation":"download","objects":[{"size":1}]}"#).is_err());
        assert!(
            parse_batch(br#"{"operation":"download","objects":[{"oid":"a","size":-1}]}"#).is_err()
        );
        assert!(parse_batch(br#"{"operation":"download","objects":[{"oid":1}]}"#).is_err());
    }

    #[test]
    fn caps_batch_object_count() {
        let objects: Vec<Value> = (0..=MAX_BATCH_OBJECTS)
            .map(|_| json!({ "oid": "a".repeat(64), "size": 1 }))
            .collect();
        let body = json!({ "operation": "upload", "objects": objects });
        let err = parse_batch(body.to_string().as_bytes()).expect_err("over count cap");
        assert_eq!(err, BATCH_OBJECT_LIMIT_MESSAGE);
    }

    #[test]
    fn shapes_batch_response() {
        let entries = vec![
            BatchEntry {
                oid: "a".repeat(64),
                outcome: BatchOutcome::Download {
                    href: "http://host/org/model.git/lfs/objects/aaa".into(),
                    size: 42,
                },
            },
            BatchEntry {
                oid: "b".repeat(64),
                outcome: BatchOutcome::Failure {
                    code: 404,
                    message: "Object does not exist".into(),
                },
            },
        ];

        let anonymous = batch_response(&entries, None);
        assert_eq!(anonymous["transfer"], "basic");
        assert_eq!(anonymous["hash_algo"], "sha256");
        let objects = anonymous["objects"].as_array().expect("objects");
        assert_eq!(objects.len(), 2);
        assert_eq!(objects[0]["size"], 42);
        assert_eq!(objects[0]["authenticated"], false);
        assert_eq!(
            objects[0]["actions"]["download"]["href"],
            "http://host/org/model.git/lfs/objects/aaa"
        );
        assert!(objects[0]["actions"]["download"].get("header").is_none());
        assert_eq!(objects[1]["error"]["code"], 404);
        assert_eq!(objects[1]["error"]["message"], "Object does not exist");
        assert!(objects[1].get("actions").is_none());

        let authenticated = batch_response(&entries, Some("Bearer melt_x"));
        assert_eq!(authenticated["objects"][0]["authenticated"], true);
        assert_eq!(
            authenticated["objects"][0]["actions"]["download"]["header"]["Authorization"],
            "Bearer melt_x"
        );
    }

    #[test]
    fn lfs_errors_use_lfs_authenticate() {
        let response = lfs_error(StatusCode::UNAUTHORIZED, "Credentials needed");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(header_text(response.headers(), "lfs-authenticate"), REALM);
        assert!(response.headers().get("www-authenticate").is_none());
        assert_eq!(
            header_text(response.headers(), "content-type"),
            LFS_CONTENT_TYPE
        );

        let forbidden = lfs_error(StatusCode::FORBIDDEN, "read-only token");
        assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);
        assert!(forbidden.headers().get("lfs-authenticate").is_none());
    }
    #[test]
    fn upload_urls_are_signed_per_object() {
        let secret = [7u8; 32];
        let oid = Oid::from_hex("a".repeat(64)).expect("oid");
        let expires = 4_000_000_000;
        let token = sign_lfs_upload(&secret, "repo-uuid", oid.as_str(), 42, expires);
        assert_eq!(token.len(), 64, "hex encoded HMAC-SHA256");

        let grant = UploadGrant {
            repo_id: "repo-uuid".into(),
            size: 42,
            expires,
            token: token.clone(),
        };
        assert!(grant.authorize(&secret, &oid).is_ok());

        // Another object, size or repository invalidates the MAC.
        let other_oid = Oid::from_hex("b".repeat(64)).expect("oid");
        assert!(grant.authorize(&secret, &other_oid).is_err());
        let mut wrong_size = grant.clone();
        wrong_size.size = 43;
        assert!(wrong_size.authorize(&secret, &oid).is_err());
        let mut wrong_repo = grant.clone();
        wrong_repo.repo_id = "other-uuid".into();
        assert!(wrong_repo.authorize(&secret, &oid).is_err());
        // A different secret rejects it too.
        assert!(grant.authorize(&[8u8; 32], &oid).is_err());

        // Expiry is enforced before the MAC.
        let mut expired = grant.clone();
        expired.expires = 1;
        assert!(expired.authorize(&secret, &oid).is_err());
    }

    #[test]
    fn parses_upload_grants() {
        let grant = UploadGrant::parse(Some("repo=1111&size=99&expires=4000000000&token=abcdef"))
            .expect("parse");
        assert_eq!(grant.repo_id, "1111");
        assert_eq!(grant.size, 99);
        assert_eq!(grant.expires, 4_000_000_000);
        assert_eq!(grant.token, "abcdef");

        assert!(UploadGrant::parse(Some("repo=1&size=99&expires=1")).is_err());
        assert!(UploadGrant::parse(Some("repo=1&size=x&expires=1&token=t")).is_err());
        assert!(UploadGrant::parse(None).is_err());
    }

    #[test]
    fn upload_batch_response_shape() {
        let entries = vec![
            BatchEntry {
                oid: "a".repeat(64),
                outcome: BatchOutcome::Upload {
                    upload_href: "http://host/lfs/upload/aa?size=5&token=t".into(),
                    verify_href: "http://host/lfs/verify/aa?size=5&token=t".into(),
                    size: 5,
                    expires_in: 3600,
                },
            },
            BatchEntry {
                oid: "b".repeat(64),
                outcome: BatchOutcome::Present { size: 9 },
            },
        ];
        let value = batch_response(&entries, Some("Bearer melt_x"));
        let objects = value["objects"].as_array().expect("objects");
        assert_eq!(value["transfer"], "basic");
        assert_eq!(objects[0]["actions"]["upload"]["expires_in"], 3600);
        assert_eq!(
            objects[0]["actions"]["upload"]["href"],
            "http://host/lfs/upload/aa?size=5&token=t"
        );
        assert_eq!(
            objects[0]["actions"]["verify"]["href"],
            "http://host/lfs/verify/aa?size=5&token=t"
        );
        // No `chunk_size`: announcing it would switch the client to the
        // multi-part protocol.
        assert!(objects[0]["actions"]["upload"].get("header").is_none());
        // An object already in the store gets no actions at all.
        assert!(objects[1].get("actions").is_none());
        assert_eq!(objects[1]["size"], 9);
        assert!(objects[1].get("error").is_none());
    }

    #[tokio::test]
    async fn body_reader_streams_the_whole_body() {
        let payload = vec![b'a'; 200_000];
        let mut reader = BodyReader::new(Body::from(payload.clone()));
        let mut out = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut reader, &mut out)
            .await
            .expect("read body");
        assert_eq!(out, payload);
    }
}
