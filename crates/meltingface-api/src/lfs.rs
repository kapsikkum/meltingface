//! Git LFS: batch (download half), blob download, and lock stubs.
//!
//! Wire spec: `docs/api-compat.md` §8.8 and §11 plus the git-lfs batch API
//! (`docs/api/batch.md`). Only the *download* half of the batch API is
//! implemented here — object upload belongs to M3's signed `PUT /lfs/upload`
//! route, so an `operation: "upload"` request answers `501` instead of handing
//! out actions that would fail later.
//!
//! Download actions point at `GET /{repo}.git/lfs/objects/{oid}` on this same
//! server (no signed tokens, no redirects), which streams the blob from the
//! content-addressed store and honours `Range` so `git lfs` can resume.
//!
//! An object is only offered when the blob exists *and* `repo_lfs_refs` says
//! this repository references it: the store is shared between repositories, so
//! existence alone would leak blobs across repos.

use std::collections::BTreeSet;

use axum::body::Body;
use axum::response::Response;
use http::header::{self, HeaderName, HeaderValue};
use http::{HeaderMap, Method, StatusCode};
use meltingface_auth::{Action, Actor};
use meltingface_core::{HfError, RepoId, RepoType};
use meltingface_db::Repo;
use meltingface_service::db_error;
use meltingface_store::Oid;
use serde_json::{json, Value};
use tokio_util::io::ReaderStream;

use crate::error::header_value;
use crate::resolve::{plan_range, RangeUnsatisfiable};
use crate::state::AppState;

/// Content type every LFS response uses.
pub const LFS_CONTENT_TYPE: &str = "application/vnd.git-lfs+json";

/// Largest accepted batch body; git-lfs sends at most a few hundred objects.
const BATCH_BODY_LIMIT: usize = 16 * 1024 * 1024;

/// Read buffer for streamed blobs.
const STREAM_BUFFER: usize = 64 * 1024;

/// Realm in `LFS-Authenticate` (never `WWW-Authenticate`: git-lfs must not make
/// a browser prompt).
const REALM: &str = "Basic realm=\"meltingface\"";

/// Message used for the unimplemented upload half.
pub const UPLOAD_TODO: &str = "upload via LFS not implemented yet";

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
    let repo = match load(state, actor, repo_type, id, Action::Read).await {
        Ok(repo) => repo,
        Err(response) => return response,
    };

    let bytes = match axum::body::to_bytes(body, BATCH_BODY_LIMIT).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return lfs_error(
                StatusCode::PAYLOAD_TOO_LARGE,
                "batch request body is too large",
            )
        }
    };

    let request = match parse_batch(&bytes) {
        Ok(request) => request,
        Err(message) => return lfs_error(StatusCode::UNPROCESSABLE_ENTITY, &message),
    };

    match request.operation.as_str() {
        "download" => {}
        // The signed upload route lands in M3; the batch API must not hand out
        // actions that cannot work.
        "upload" => return lfs_error(StatusCode::NOT_IMPLEMENTED, UPLOAD_TODO),
        other => {
            return lfs_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                &format!("unsupported operation {other:?}"),
            )
        }
    }
    if let Some(algo) = request.hash_algo.as_deref() {
        if algo != "sha256" {
            return lfs_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                &format!("unsupported hash_algo {algo:?}, this server stores sha256"),
            );
        }
    }

    let referenced = match referenced_oids(state, &repo).await {
        Ok(oids) => oids,
        Err(response) => return response,
    };

    let authorization = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok());

    let mut entries = Vec::with_capacity(request.objects.len());
    for object in request.objects {
        let Ok(oid) = Oid::from_hex(&object.oid) else {
            entries.push(BatchEntry {
                oid: object.oid,
                outcome: BatchOutcome::Failure {
                    code: 422,
                    message: "oid must be a lowercase hex sha256".into(),
                },
            });
            continue;
        };
        if !referenced.contains(oid.as_str()) {
            entries.push(BatchEntry {
                oid: object.oid,
                outcome: BatchOutcome::Failure {
                    code: 404,
                    message: "Object does not exist".into(),
                },
            });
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
                    oid: object.oid,
                    outcome: BatchOutcome::Download { href, size },
                });
            }
            Err(_) => entries.push(BatchEntry {
                oid: object.oid,
                outcome: BatchOutcome::Failure {
                    code: 404,
                    message: "Object does not exist".into(),
                },
            }),
        }
    }

    json_response(StatusCode::OK, &batch_response(&entries, authorization))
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
        Err(_) => return lfs_error(StatusCode::NOT_FOUND, "Object does not exist"),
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
            Err(_) => return lfs_error(StatusCode::NOT_FOUND, "Object does not exist"),
        }
    };

    let mut response = Response::new(body);
    *response.status_mut() = plan.status();
    *response.headers_mut() = response_headers;
    response
}

/// `POST .../info/lfs/locks/verify` and `GET .../info/lfs/locks`.
///
/// File locking is a non-goal (plan §4.4): both answer an empty list so the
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
    lfs_error(status, &message)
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

        let todo = lfs_error(StatusCode::NOT_IMPLEMENTED, UPLOAD_TODO);
        assert_eq!(todo.status(), StatusCode::NOT_IMPLEMENTED);
        assert!(todo.headers().get("lfs-authenticate").is_none());
    }
}
