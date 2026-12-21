//! The Xet CAS surface: the write-token route plus the ingest subset of `/xet`.
//!
//! Protocol details are in `docs/xet-ingest.md`. The domain layer lives in
//! `meltingface-service::xet` (tokens, stores, concurrency) and
//! `meltingface-xet` (formats, validation, reconstruction); this module only
//! turns HTTP into calls and HTTP statuses.
//!
//! `casUrl` is `{public_url}/xet/{repo_uuid}` (no trailing slash). The client
//! appends `/v1/...` and keys its local shard cache and staging by the full URL.
//!
//! | request | answer |
//! |---|---|
//! | `GET  /api/{t}/{repo}/xet-write-token/{rev}` | token JSON + `X-Xet-*` headers |
//! | `GET  /api/{t}/{repo}/xet-read-token/{rev}?file=…` | file-scoped read token (opt-in) |
//! | `GET  {casUrl}/v1/reconstructions/{hash}` | verified file layout (opt-in) |
//! | `GET  {casUrl}/v1/fetch_term?grant=…` | signed xorb byte range (opt-in) |
//! | `GET  {casUrl}/v1/chunks/{prefix}/{hash}` | `404` — disables global dedupe |
//! | `POST {casUrl}/v1/xorb-grants/{prefix}/{hash}` | `404` — forces direct xorb upload |
//! | `POST {casUrl}/v1/xorbs/{prefix}/{hash}` | ingest, `{"was_inserted":bool}` |
//! | `HEAD {casUrl}/v1/xorbs/{prefix}/{hash}` | `200`/`404` |
//! | `POST {casUrl}/v2/shards` | `404` — the client falls back to v1 |
//! | `POST {casUrl}/v1/shards` | reconstruct, `{"result":1,"shard_hash":"<hex>"}` |
//! | `POST {casUrl}/v1/telemetry` | `200 {}` (fire and forget) |
//!
//! Two rules from the spec are load bearing:
//!
//! * the grant route must answer `404` and not `501`, because only `404` maps to
//!   `Unavailable` in the client and makes it take the direct path
//!   (`xet:xet_client/src/cas_client/remote_client.rs:521-524`);
//! * a `5xx`, `408`, or `429` is retryable in hf_xet 1.8.2. Validation and
//!   body-deadline failures therefore use non-retryable client errors.

use std::time::Duration;

use axum::body::Body;
use axum::response::{IntoResponse, Response};
use futures::StreamExt;
use http::header::{self, HeaderName, HeaderValue};
use http::{HeaderMap, Method, StatusCode};
use meltingface_auth::{Action, Actor};
use meltingface_core::{HfError, RepoId, RepoType, Revision};
use meltingface_db::{now, Repo};
use meltingface_service::db_error;
use meltingface_service::quota::{quota_objects, RESERVATION_TTL};
use meltingface_service::xet::valid_repo_id;
use meltingface_store::{LocalWriteTarget, StoreError};
use meltingface_xet::format::shard::shard_hash;
use meltingface_xet::ingest::prepare_shard;
use meltingface_xet::read::MAX_MANIFEST_BYTES;
use meltingface_xet::{max_stored_xorb_bytes, MerkleHash, XetError, XetTokenClaims, XetTokens};
use serde_json::json;
use tokio::time::Instant;

use crate::error::{json_error, method_not_allowed, ApiError, X_ERROR_CODE};
use crate::state::AppState;
use crate::upload::{bounded_stream, worker, BODY_IDLE_TIMEOUT, SLOT_WAIT};

/// Lifetime of a minted CAS token, in seconds.
///
/// The client refreshes 30 s before expiry, which costs one cheap GET, so a
/// long life only saves requests; two hours keeps a slow `upload_folder`
/// from needing a refresh mid-batch.
pub const TOKEN_TTL_SECS: u64 = 2 * 60 * 60;

/// Reserved CAS path prefix.
pub const CAS_PATH: &str = "/xet";

/// Maximum total time an xorb body may take to arrive.
const XORB_BODY_DEADLINE: Duration = Duration::from_secs(15 * 60);

/// Maximum total time a shard body may take to arrive.
const SHARD_BODY_DEADLINE: Duration = Duration::from_secs(30 * 60);

/// Whether `path` belongs to the CAS surface (`/xet` and below).
///
/// CAS requests carry the Xet bearer token, not a Hub token, so the normal auth
/// extractor must not interpret them.
pub fn is_cas_path(path: &str) -> bool {
    path == CAS_PATH || path.starts_with("/xet/")
}

/// Segment a xorb/shard path may use for the (ignored) storage prefix.
///
/// The openapi document says `default-merkledb`, the 1.8.x client sends its
/// configured `data.default_prefix` (`default`). The prefix never selects
/// storage here, so any single well-formed segment is accepted.
const MAX_PREFIX_LEN: usize = 64;

/// One parsed CAS request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CasRequest {
    /// `.../v1/xorbs/{prefix}/{hash}` (POST upload, HEAD existence).
    Xorb {
        /// Storage prefix, accepted and ignored.
        prefix: String,
        /// 64-character hex xorb merkle hash from the URL.
        hash: String,
    },
    /// `.../v1/shards`.
    Shard,
    /// `.../v1/telemetry` (accepted and discarded).
    Telemetry,
    /// `.../v1/reconstructions/{hash}`.
    Reconstruction(String),
    /// `.../v1/fetch_term?grant=...`.
    FetchTerm,
    /// Anything else, including every `/v2/*` and grant/chunk path.
    NotFound,
}

/// Parse the operation segments after `xet/{repo_uuid}`.
pub fn parse_cas(tail: &[&str]) -> CasRequest {
    match tail {
        ["v1", "xorbs", prefix, hash] => match (prefix_segment(prefix), hash_segment(hash)) {
            (true, true) => CasRequest::Xorb {
                prefix: (*prefix).to_owned(),
                hash: (*hash).to_owned(),
            },
            _ => CasRequest::NotFound,
        },
        ["v1", "shards"] => CasRequest::Shard,
        ["v1", "telemetry"] => CasRequest::Telemetry,
        ["v1", "reconstructions", hash] if hash_segment(hash) => {
            CasRequest::Reconstruction((*hash).to_owned())
        }
        ["v1", "fetch_term"] => CasRequest::FetchTerm,
        _ => CasRequest::NotFound,
    }
}

/// A single, non-empty path segment safe to echo into logs.
fn prefix_segment(prefix: &str) -> bool {
    !prefix.is_empty()
        && prefix.len() <= MAX_PREFIX_LEN
        && prefix
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

/// A 64-character lowercase-or-uppercase hex merkle hash.
fn hash_segment(hash: &str) -> bool {
    hash.len() == 64 && hash.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// Stable per-repo CAS URL. hf_xet hashes the full endpoint when choosing its
/// shard cache and staging directories, so local dedupe stays repo-scoped too.
pub fn cas_url(public_url: &str, repo_uuid: &str) -> String {
    let base = public_url.trim_end_matches('/');
    format!(
        "{}{CAS_PATH}/{repo_uuid}",
        base.strip_suffix(CAS_PATH).unwrap_or(base)
    )
}

/// Read the `Authorization: Bearer <token>` value, if present.
///
/// The Scheme match is case-insensitive; `Basic` and anything else is rejected
/// (`None`) because CAS only ever presents a bearer token.
pub fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let (scheme, token) = value.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    let token = token.trim();
    (!token.is_empty()).then_some(token)
}

/// Verify the request's bearer token as a write token for the URL's repository.
pub fn verify_write_token(
    tokens: &XetTokens,
    headers: &HeaderMap,
    now: u64,
    repo_uuid: &str,
) -> Result<XetTokenClaims, XetError> {
    let token = bearer_token(headers)
        .ok_or_else(|| XetError::BadToken("missing Bearer token".to_owned()))?;
    tokens.verify_write_for_repo(token, now, repo_uuid)
}

/// Whether a declared body length already exceeds `max` (cheap early rejection).
pub fn over_cap(declared: Option<u64>, max: u64) -> bool {
    declared.is_some_and(|length| length > max)
}

/// `Content-Length` as a number, when present and well formed.
fn content_length(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(header::CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .trim()
        .parse()
        .ok()
}

/// Whether the query string carries `?name=1` (also accepts `true`/empty).
pub fn query_flag(query: Option<&str>, name: &str) -> bool {
    let Some(query) = query else {
        return false;
    };
    query.split('&').any(|pair| {
        let (key, value) = match pair.split_once('=') {
            Some((key, value)) => (key, value),
            None => (pair, ""),
        };
        key == name && !matches!(value, "0" | "false" | "False")
    })
}

/// `GET /api/{t}/{repo}/xet-write-token/{rev}`.
///
/// Requires write access to the repository; mirrors refuse uploads with `403`
/// because they are read-only by construction.
pub async fn write_token(
    state: &AppState,
    actor: &Actor,
    repo_type: RepoType,
    id: &RepoId,
    revision: &Revision,
    query: Option<&str>,
) -> Response {
    let Some(xet) = state.hub.xet.as_ref() else {
        // 2.x has no fallback to LFS, so this aborts the upload with a readable
        // error instead of pretending the route exists.
        return json_error(
            StatusCode::NOT_FOUND,
            "xet upload ingest is disabled on this server (set MELT_XET_ENABLED=1)",
        );
    };

    let repo = match state.hub.find_repo(repo_type, id).await {
        Ok(Some(repo)) => repo,
        Ok(None) => {
            return ApiError::new(HfError::repo_not_found(actor.is_anonymous())).into_response()
        }
        Err(err) => return ApiError::new(err).into_response(),
    };
    if repo.mirror_id.is_some() {
        return ApiError::new(HfError::Forbidden)
            .with_message("this repository is a mirror; uploads are refused")
            .into_response();
    }
    if let Err(err) = state.hub.authorize(actor, &repo, Action::Write).await {
        return ApiError::new(err).into_response();
    }

    // `create_pr` sends the literal revision `None`, which cannot exist yet.
    let create_pr = query_flag(query, "create_pr");
    let revision_text = revision.as_str();
    if !(create_pr && revision_text == "None") {
        match revision_acceptable(state, &repo, revision_text).await {
            Ok(true) => {}
            Ok(false) => {
                return ApiError::new(HfError::RevisionNotFound)
                    .with_message("revision not found.")
                    .into_response()
            }
            Err(err) => return ApiError::new(err).into_response(),
        }
    }

    let exp = now().max(0) as u64 + TOKEN_TTL_SECS;
    let claims = XetTokenClaims::write(repo.id.clone(), revision_text, exp);
    let url = cas_url(&state.public_url, &claims.repo_uuid);
    match xet.tokens().response(&claims, &url) {
        Ok(body) => token_response(&body),
        Err(err) => xet_error_response(&err),
    }
}

/// A revision is acceptable when it is a branch (or a pull request reference),
/// or when the repo has no commits yet (the first upload to a fresh repo must
/// not be rejected).
///
/// Tags and raw commit ids are refused: a write token is only ever minted for a
/// place the following commit route can actually write to, so a client cannot
/// ingest blobs under a revision that can never reference them.
async fn revision_acceptable(
    state: &AppState,
    repo: &Repo,
    revision: &str,
) -> Result<bool, HfError> {
    let git = match state.hub.open_git(repo) {
        Ok(git) => git,
        Err(err) => {
            // No readable bare repo yet: let the commit route judge, do not
            // block a first upload on a repository that is still being created.
            tracing::debug!(error = %err, "cannot open the repo to validate the xet revision");
            return Ok(true);
        }
    };
    match git.resolve_rev(revision).await {
        Ok(resolved) => Ok(resolved
            .ref_name
            .as_deref()
            .is_some_and(|name| name.starts_with("refs/heads/") || name.starts_with("refs/pr/"))),
        Err(HfError::RevisionNotFound) => {
            // An empty repository resolves nothing, not even its default branch.
            match git.resolve_rev(&repo.default_branch).await {
                Ok(_) => Ok(false),
                Err(HfError::RevisionNotFound) => Ok(true),
                Err(err) => Err(err),
            }
        }
        Err(err) => Err(err),
    }
}

/// Serialize the token body and attach the three `X-Xet-*` headers.
pub(crate) fn token_response(body: &meltingface_xet::XetTokenResponse) -> Response {
    let payload = match serde_json::to_string(body) {
        Ok(payload) => payload,
        Err(err) => {
            tracing::error!(error = %err, "serializing xet token response");
            return json_error(StatusCode::INTERNAL_SERVER_ERROR, "Internal error.");
        }
    };
    let mut response = Response::new(Body::from(payload));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    for (name, value) in body.headers() {
        let Ok(name) = HeaderName::from_bytes(name.as_bytes()) else {
            continue;
        };
        let Ok(value) = HeaderValue::from_str(&value) else {
            continue;
        };
        response.headers_mut().insert(name, value);
    }
    response
}

/// Everything under `/xet`: the CAS subset the 1.8.x uploader uses.
pub async fn cas(
    state: &AppState,
    method: &Method,
    headers: &HeaderMap,
    tail: &[String],
    query: Option<&str>,
    body: Body,
) -> Response {
    let Some((repo_uuid, operation)) = tail.split_first() else {
        return json_error(StatusCode::NOT_FOUND, "Not Found");
    };
    if !valid_repo_id(repo_uuid) {
        return json_error(StatusCode::NOT_FOUND, "Not Found");
    }
    let segments: Vec<&str> = operation.iter().map(String::as_str).collect();
    match parse_cas(&segments) {
        CasRequest::Xorb { prefix, hash } => {
            if *method == Method::POST {
                xorb_upload(state, headers, repo_uuid, &prefix, &hash, body).await
            } else if *method == Method::HEAD {
                xorb_head(state, headers, repo_uuid, &prefix, &hash).await
            } else {
                method_not_allowed(&[Method::POST, Method::HEAD])
            }
        }
        CasRequest::Shard => {
            if *method == Method::POST {
                shard_upload(state, headers, repo_uuid, body).await
            } else {
                method_not_allowed(&[Method::POST])
            }
        }
        CasRequest::Telemetry => {
            if *method == Method::POST {
                if let Err(response) = ingest_context(state, headers, repo_uuid).await {
                    return response;
                }
                // Fire and forget: the client ignores the body entirely
                // (`xet:xet_client/src/cas_client/telemetry/sink.rs:85-90`).
                json_response(StatusCode::OK, &json!({}))
            } else {
                method_not_allowed(&[Method::POST])
            }
        }
        CasRequest::Reconstruction(hash) if *method == Method::GET => {
            crate::xet_read::reconstruction(state, headers, repo_uuid, &hash).await
        }
        CasRequest::FetchTerm if *method == Method::GET => {
            crate::xet_read::fetch(state, headers, repo_uuid, query).await
        }
        CasRequest::Reconstruction(_) | CasRequest::FetchTerm => method_not_allowed(&[Method::GET]),
        CasRequest::NotFound => json_error(StatusCode::NOT_FOUND, "Not Found"),
    }
}

/// `POST {casUrl}/v1/xorbs/{prefix}/{hash}`: store a footerless xorb body.
async fn xorb_upload(
    state: &AppState,
    headers: &HeaderMap,
    repo_uuid: &str,
    prefix: &str,
    hash: &str,
    body: Body,
) -> Response {
    let (xet, repo) = match ingest_context(state, headers, repo_uuid).await {
        Ok(context) => context,
        Err(response) => return response,
    };
    let Ok(hash) = MerkleHash::from_hex(hash) else {
        return xet_error_response(&XetError::BadXorb(
            "the URL hash is not 64 hex characters".to_owned(),
        ));
    };
    if over_cap(content_length(headers), xet.limits().max_xorb_bytes) {
        return xet_error_response(&XetError::XorbTooLarge {
            size: content_length(headers).unwrap_or_default(),
            max: xet.limits().max_xorb_bytes,
        });
    }

    let store = match xet.repo_store_view(&repo.id) {
        Ok(store) => store,
        Err(err) => return hf_error_response(err),
    };
    match store.xorbs().exists(&hash).await {
        Ok(true) => return json_response(StatusCode::OK, &json!({ "was_inserted": false })),
        Ok(false) => {}
        Err(err) => return xet_error_response(&err),
    }
    let Ok(Some(slot)) = tokio::time::timeout(SLOT_WAIT, xet.xorb_slot()).await else {
        return cas_busy();
    };
    if let Err(response) = ingest_context(state, headers, repo_uuid).await {
        return response;
    }
    match store.xorbs().exists(&hash).await {
        Ok(true) => return json_response(StatusCode::OK, &json!({ "was_inserted": false })),
        Ok(false) => {}
        Err(err) => return xet_error_response(&err),
    }
    // Reserve before reading the stream. Content-Length is untrusted, so always
    // reserve for the configured maximum body plus the worst-case rebuilt footer.
    let storage = match state
        .hub
        .upload_storage
        .reserve(vec![(
            LocalWriteTarget {
                staging: store.tmp_dir(),
                destination: Some(store.xorbs().path(&hash)),
            },
            max_stored_xorb_bytes(xet.limits().max_xorb_bytes),
        )])
        .await
    {
        Ok(storage) => storage,
        Err(err) => return hf_error_response(err),
    };
    match worker(move |cancel| async move {
        let (_slot, _storage) = (slot, storage);
        let stream = bounded_stream(
            body.into_data_stream()
                .map(|item| item.map_err(std::io::Error::other)),
            cancel,
            Instant::now() + XORB_BODY_DEADLINE,
            Some(BODY_IDLE_TIMEOUT),
        );
        store.xorbs().put_footerless_stream(&hash, stream).await
    })
    .await
    {
        Ok(Ok(was_inserted)) => {
            tracing::debug!(xorb = %hash, prefix, was_inserted, "xet xorb upload");
            json_response(StatusCode::OK, &json!({ "was_inserted": was_inserted }))
        }
        Ok(Err(err)) => xet_error_response(&err),
        Err(err) => hf_error_response(HfError::Internal(err.into())),
    }
}

fn cas_busy() -> Response {
    let mut response = json_error(
        StatusCode::SERVICE_UNAVAILABLE,
        "Xet upload capacity is busy",
    );
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from_static("5"));
    response
}

/// `HEAD {casUrl}/v1/xorbs/{prefix}/{hash}`: does this repo already hold it?
///
/// The 1.8.x uploader never calls this; it exists so the CAS surface answers the
/// same question the upload does instead of leaking a `404` shaped hole.
async fn xorb_head(
    state: &AppState,
    headers: &HeaderMap,
    repo_uuid: &str,
    prefix: &str,
    hash: &str,
) -> Response {
    let (xet, repo) = match ingest_context(state, headers, repo_uuid).await {
        Ok(context) => context,
        Err(response) => return response,
    };
    let store = match xet.repo_store_view(&repo.id) {
        Ok(store) => store,
        Err(err) => return hf_error_response(err),
    };
    let Ok(hash) = MerkleHash::from_hex(hash) else {
        return json_error(StatusCode::NOT_FOUND, "Not Found");
    };
    match store.xorbs().exists(&hash).await {
        Ok(true) => {
            tracing::debug!(xorb = %hash, prefix, "xet xorb head");
            let mut response = Response::new(Body::empty());
            *response.status_mut() = StatusCode::OK;
            response
        }
        Ok(false) => json_error(StatusCode::NOT_FOUND, "Not Found"),
        Err(err) => xet_error_response(&err),
    }
}

/// `POST {casUrl}/v1/shards`: validate a shard and reconstruct every file it names.
///
/// Synchronous on purpose: the client's next request
/// is the commit that references these blobs, and the v1 shard POST has no read
/// timeout, so finishing here removes any need for cross-handler coordination.
async fn shard_upload(
    state: &AppState,
    headers: &HeaderMap,
    repo_uuid: &str,
    body: Body,
) -> Response {
    let (xet, repo) = match ingest_context(state, headers, repo_uuid).await {
        Ok(context) => context,
        Err(response) => return response,
    };
    let store = match xet.repo_store_view(&repo.id) {
        Ok(store) => store,
        Err(err) => return hf_error_response(err),
    };
    let max = xet.limits().max_shard_bytes;
    if over_cap(content_length(headers), max) {
        return xet_error_response(&XetError::ShardTooLarge {
            size: content_length(headers).unwrap_or_default(),
            max,
        });
    }

    let Ok(Some(slot)) = tokio::time::timeout(SLOT_WAIT, xet.shard_slot()).await else {
        return cas_busy();
    };
    let mut bytes = Vec::new();
    {
        // The shard metadata is bounded in memory. No local files are touched
        // until the plan reveals the exact targets and reconstruction sizes.
        let mut stream = bounded_stream(
            body.into_data_stream()
                .map(|item| item.map_err(std::io::Error::other)),
            tokio_util::sync::CancellationToken::new(),
            Instant::now() + SHARD_BODY_DEADLINE,
            Some(BODY_IDLE_TIMEOUT),
        );
        while let Some(item) = stream.next().await {
            let chunk = match item {
                Ok(chunk) => chunk,
                Err(err) => {
                    return xet_error_response(&XetError::BadShard(format!(
                        "could not read shard body: {err}"
                    )))
                }
            };
            if chunk.len() as u64 > max - bytes.len() as u64 {
                return xet_error_response(&XetError::ShardTooLarge {
                    size: max.saturating_add(1),
                    max,
                });
            }
            bytes.extend_from_slice(&chunk);
        }
    }
    if let Err(response) = ingest_context(state, headers, repo_uuid).await {
        return response;
    }
    let hub = state.hub.clone();
    match worker(move |cancel| async move {
        let _slot = slot;
        finish_shard(&hub, &repo, store, bytes, cancel).await
    })
    .await
    {
        Ok(response) => response,
        Err(err) => hf_error_response(HfError::Internal(err.into())),
    }
}

async fn finish_shard(
    hub: &meltingface_service::Hub,
    repo: &Repo,
    store: meltingface_service::xet::RepoXetStore,
    bytes: Vec<u8>,
    cancel: tokio_util::sync::CancellationToken,
) -> Response {
    let hash = shard_hash(&bytes);
    let tmp = store.tmp_dir();
    let prepared = match cancel
        .run_until_cancelled(prepare_shard(&bytes, store.xorbs()))
        .await
    {
        None => return xet_error_response(&XetError::BadShard("shard upload canceled".into())),
        Some(Ok(prepared)) => prepared,
        Some(Err(err)) => return xet_error_response(&err),
    };
    if prepared.is_empty() {
        return json_response(
            StatusCode::OK,
            &json!({ "result": 1, "shard_hash": hash.hex() }),
        );
    }
    let mut targets = vec![(
        LocalWriteTarget {
            staging: tmp.clone(),
            destination: Some(store.shards().path(&hash)),
        },
        bytes.len() as u64,
    )];
    for (oid, size) in prepared.objects() {
        let Some(target) = hub.store.local_write_target(oid) else {
            return hf_error_response(HfError::Internal(anyhow::anyhow!(
                "LFS upload storage layout is unavailable"
            )));
        };
        targets.push((target, size));
    }
    let storage = match hub.upload_storage.reserve(targets).await {
        Ok(storage) => storage,
        Err(err) => return hf_error_response(err),
    };
    let objects = match quota_objects(prepared.objects()) {
        Ok(objects) => objects,
        Err(err) => return hf_error_response(err),
    };
    let reservation = match hub.reserve_lfs(&repo.id, objects, false).await {
        Ok(reservation) => reservation,
        Err(err) => return hf_error_response(err),
    };
    let deadline = Instant::now() + RESERVATION_TTL.saturating_sub(Duration::from_secs(60 * 60));
    let stopped = || {
        if cancel.is_cancelled() || Instant::now() >= deadline {
            Err(XetError::BadShard(
                "shard reconstruction canceled or timed out".into(),
            ))
        } else {
            Ok(())
        }
    };
    let ingested = match prepared
        .ingest_with_input(
            hub.store.as_ref(),
            &tmp,
            |input| bounded_stream(input, cancel.clone(), deadline, None),
            stopped,
        )
        .await
    {
        Ok(prepared) => prepared,
        Err(XetError::Store(StoreError::Io(err)))
            if matches!(
                err.kind(),
                std::io::ErrorKind::TimedOut | std::io::ErrorKind::Interrupted
            ) && stopped().is_err() =>
        {
            reservation.release().await;
            return xet_error_response(&XetError::BadShard(
                "shard reconstruction canceled or timed out".into(),
            ));
        }
        Err(err) => {
            reservation.release().await;
            return xet_error_response(&err);
        }
    };
    if let Err(err) = reservation.finish_upload().await {
        return hf_error_response(err);
    }
    drop(storage);

    // Record the blob inventory plus a *repo-scoped* upload grant for every
    // reconstructed oid. `repo_lfs_refs` stays untouched: the commit that
    // references these oids does that, so a shard never makes an object
    // downloadable or claimable on its own.
    for file in &ingested {
        if cancel.is_cancelled() {
            break;
        }
        if let Some(manifest) = &file.read_manifest {
            // The verified receipt is additive. A disk error here must leave
            // ordinary HTTP reads and the existing upload path working.
            let target = LocalWriteTarget {
                staging: tmp.clone(),
                destination: Some(store.xorbs().manifest_path(&file.sha256)),
            };
            let Ok(_manifest_storage) = hub
                .upload_storage
                .reserve(vec![(target, MAX_MANIFEST_BYTES)])
                .await
            else {
                tracing::debug!(repo = %repo.id, oid = %file.sha256, "no reservation for Xet read manifest; using HTTP fallback");
                continue;
            };
            if let Err(err) = store.xorbs().record_manifest(manifest).await {
                tracing::warn!(repo = %repo.id, oid = %file.sha256, error = %err,
                    "cannot record Xet read manifest; using HTTP fallback");
            }
        }
    }
    let reconstructed: u64 = ingested.iter().map(|file| file.size).sum();
    tracing::debug!(
        shard = %hash,
        files = ingested.len(),
        bytes = reconstructed,
        "xet shard ingested"
    );

    json_response(
        StatusCode::OK,
        &json!({ "result": 1, "shard_hash": hash.hex() }),
    )
}

/// Verify the bearer against the URL's repository before looking up the repo.
///
/// Storage selection uses the signed claim, never an unchecked URL or body.
/// The token must still point at an existing, enabled, non-mirror repo.
async fn ingest_context<'a>(
    state: &'a AppState,
    headers: &HeaderMap,
    repo_uuid: &str,
) -> Result<(&'a meltingface_service::XetService, Repo), Response> {
    let Some(xet) = state.hub.xet.as_ref() else {
        return Err(json_error(StatusCode::NOT_FOUND, "Not Found"));
    };
    let claims = verify_write_token(xet.tokens(), headers, now().max(0) as u64, repo_uuid)
        .map_err(|err| xet_error_response(&err))?;

    let repo = match state.hub.db.repo_by_id(&claims.repo_uuid).await {
        Ok(Some(repo)) => repo,
        // The token outlived its repository, or was minted elsewhere.
        Ok(None) => return Err(xet_error_response(&XetError::WrongRepo)),
        Err(err) => return Err(hf_error_response(db_error(err))),
    };
    if repo.mirror_id.is_some() {
        return Err(json_error(
            StatusCode::FORBIDDEN,
            "this repository is a mirror; uploads are refused",
        ));
    }
    if repo.disabled {
        return Err(json_error(
            StatusCode::FORBIDDEN,
            "Access to this resource is disabled.",
        ));
    }
    tracing::debug!(repo = %repo.full_id(), "xet ingest for repository");
    Ok((xet, repo))
}

/// Map a [`XetError`] onto the CAS response: the exact status, a JSON body, and
/// the Hub `X-Error-Code` so a client can tell rejections apart.
fn xet_error_response(err: &XetError) -> Response {
    if matches!(err, XetError::Io(err) | XetError::Store(StoreError::Io(err)) if err.kind() == std::io::ErrorKind::StorageFull)
    {
        return hf_error_response(HfError::InsufficientStorage);
    }
    tracing::warn!(code = err.error_code(), message = %err.message(), "Xet request rejected");
    if err.status_code() >= 500 {
        tracing::error!(error = %err, "xet ingest failure");
    } else {
        tracing::debug!(status = err.status_code(), error = %err, "xet request rejected");
    }
    let status =
        StatusCode::from_u16(err.status_code()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let mut response = json_error(status, &err.message());
    if let Ok(value) = HeaderValue::from_str(err.error_code()) {
        response
            .headers_mut()
            .insert(HeaderName::from_static(X_ERROR_CODE), value);
    }
    response
}

/// Map a Hub error (database, blob store) onto a CAS response.
fn hf_error_response(err: HfError) -> Response {
    if matches!(err, HfError::QuotaExceeded | HfError::InsufficientStorage) {
        return ApiError::new(err).into_response();
    }
    if let HfError::Internal(detail) = &err {
        tracing::error!(error = %detail, "xet backend failure");
    }
    json_error(err.status(), &err.message())
}

/// `200` with a JSON body.
fn json_response(status: StatusCode, body: &serde_json::Value) -> Response {
    let mut response = Response::new(Body::from(body.to_string()));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers_with(name: &'static str, value: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            HeaderName::from_static(name),
            HeaderValue::from_str(value).expect("header"),
        );
        headers
    }

    #[test]
    fn parses_the_cas_route_table() {
        let hash = "A".repeat(64);
        let expected = CasRequest::Xorb {
            prefix: "default".to_owned(),
            hash: hash.clone(),
        };
        assert_eq!(
            parse_cas(&["v1", "xorbs", "default", hash.as_str()]),
            expected
        );

        // The prefix is accepted and ignored, whatever the client calls it.
        for prefix in ["default", "default-merkledb", "x"] {
            assert!(matches!(
                parse_cas(&["v1", "xorbs", prefix, hash.as_str()]),
                CasRequest::Xorb { .. }
            ));
        }
        assert_eq!(parse_cas(&["v1", "shards"]), CasRequest::Shard);
        assert_eq!(parse_cas(&["v1", "telemetry"]), CasRequest::Telemetry);

        // v2 shards, grants and chunk probes must not exist: the client keys its
        // fallbacks off a 404 from exactly these paths.
        let lower = "a".repeat(64);
        let truncated = lower[..63].to_owned();
        let not_hex = "z".repeat(64);
        let tails: Vec<Vec<&str>> = vec![
            vec!["v2", "shards"],
            vec!["v1", "xorb-grants", "default", lower.as_str()],
            vec!["v1", "chunks", "default", lower.as_str()],
            vec!["v1", "xorbs", "default"],
            vec!["v1", "xorbs", "default", "short"],
            vec!["v1", "xorbs", "default", truncated.as_str()],
            vec!["v1", "xorbs", "default", not_hex.as_str()],
            vec!["v1", "xorbs", "", lower.as_str()],
            vec!["v1", "xorbs", "default", lower.as_str(), "extra"],
            vec!["v1"],
            vec![],
        ];
        for tail in tails {
            assert_eq!(parse_cas(&tail), CasRequest::NotFound, "{tail:?}");
        }
    }

    #[test]
    fn builds_the_cas_url_without_a_trailing_slash() {
        let repo = "11111111-2222-4333-8444-555555555555";
        assert_eq!(
            cas_url("http://host:8080", repo),
            format!("http://host:8080/xet/{repo}")
        );
        assert_eq!(
            cas_url("https://hf.example.com/", repo),
            format!("https://hf.example.com/xet/{repo}")
        );
        assert_eq!(
            cas_url("https://hf.example.com/xet/", repo),
            format!("https://hf.example.com/xet/{repo}")
        );
    }

    #[test]
    fn extracts_only_bearer_tokens() {
        assert_eq!(
            bearer_token(&headers_with("authorization", "Bearer mfx1.abc.def")),
            Some("mfx1.abc.def")
        );
        assert_eq!(
            bearer_token(&headers_with("authorization", "bearer   spaced  ")),
            Some("spaced")
        );
        assert_eq!(
            bearer_token(&headers_with("authorization", "Basic dXNlcjpwdw==")),
            None
        );
        assert_eq!(
            bearer_token(&headers_with("authorization", "Bearer ")),
            None
        );
        assert_eq!(bearer_token(&HeaderMap::new()), None);
    }

    #[test]
    fn rejects_a_token_bound_to_another_repo() {
        let tokens = XetTokens::new([5u8; 32]);
        let now = 1_700_000_000;
        let claims = XetTokenClaims::write("repo-a-uuid", "main", now + TOKEN_TTL_SECS);
        let token = tokens.issue(&claims).expect("issue");
        let headers = headers_with("authorization", &format!("Bearer {token}"));

        let verified = verify_write_token(&tokens, &headers, now, "repo-a-uuid").expect("verify");
        assert_eq!(verified, claims);
        assert!(matches!(
            verify_write_token(&tokens, &headers, now, "repo-b-uuid"),
            Err(XetError::WrongRepo)
        ));
        assert!(matches!(
            verify_write_token(&tokens, &headers, now + TOKEN_TTL_SECS, "repo-a-uuid"),
            Err(XetError::TokenExpired)
        ));
    }

    #[test]
    fn caps_the_declared_body_length() {
        let max = 96 * 1024 * 1024;
        assert!(!over_cap(None, max));
        assert!(!over_cap(Some(0), max));
        assert!(!over_cap(Some(max), max));
        assert!(over_cap(Some(max + 1), max));
        assert!(over_cap(Some(u64::MAX), max));
        // `max_shard_bytes` is the shard cap, not the xorb cap.
        assert!(over_cap(Some(4 * 1024 * 1024 * 1024), 256 * 1024 * 1024));
    }

    #[test]
    fn reads_the_create_pr_flag() {
        assert!(query_flag(Some("create_pr=1"), "create_pr"));
        assert!(query_flag(Some("create_pr"), "create_pr"));
        assert!(query_flag(Some("a=1&create_pr=true"), "create_pr"));
        assert!(!query_flag(Some("create_pr=0"), "create_pr"));
        assert!(!query_flag(Some("create_pr=false"), "create_pr"));
        assert!(!query_flag(Some("other=1"), "create_pr"));
        assert!(!query_flag(None, "create_pr"));
    }

    #[test]
    fn xet_errors_keep_their_status_and_code() {
        let response = xet_error_response(&XetError::XorbTooLarge { size: 10, max: 5 });
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(
            response
                .headers()
                .get(X_ERROR_CODE)
                .map(|v| v.to_str().unwrap()),
            Some("PayloadTooLarge")
        );

        let response = xet_error_response(&XetError::WrongRepo);
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

        let response = xet_error_response(&XetError::BadShard("nope".to_owned()));
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
    #[test]
    fn cas_paths_never_use_the_hub_token() {
        // The dedicated router sends only these to the CAS handler, and the
        // auth extractor skips them, so an `mfx1.` bearer is never parsed as a
        // Hub token (and a Hub token never reaches the CAS verifier).
        assert!(is_cas_path("/xet"));
        assert!(is_cas_path("/xet/"));
        assert!(is_cas_path(
            "/xet/11111111-2222-4333-8444-555555555555/v1/shards"
        ));
        assert!(!is_cas_path("/xetfoo"));
        assert!(!is_cas_path("/api/models/acme/x/xet-write-token/main"));
        assert!(!is_cas_path("/acme/model/resolve/main/x"));
    }
}
