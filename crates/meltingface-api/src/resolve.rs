//! `resolve`: the download path (`GET|HEAD /{repo}/resolve/{rev}/{path}`).
//!
//! The wire contract is in `docs/api-compat.md` §1 and plan §4.2. The headers
//! that matter to huggingface_hub are `X-Repo-Commit` (always), a strong quoted
//! `ETag` (git blob sha1 for regular files, real sha256 for LFS), and
//! `Content-Length`; LFS adds `X-Linked-Etag`/`X-Linked-Size`, which take
//! precedence client-side. Ranges answer `206` + `Content-Range`, and an
//! unsatisfiable range answers `416` + `Content-Range: bytes */<size>`.
//!
//! We never compress and refuse symlinks/submodules. An opted-in server can
//! advertise verified Xet layouts on negotiated LFS HEAD requests.

use axum::body::Body;
use axum::response::{IntoResponse, Response};
use http::header::{self, HeaderName, HeaderValue};
use http::{HeaderMap, Method, StatusCode};
use meltingface_auth::{Action, Actor};
use meltingface_core::{HfError, RepoId, RepoType, Revision};
use meltingface_git::EntryKind;
use meltingface_store::StoreError;
use tokio_util::io::ReaderStream;

use crate::error::{header_value, ApiError, X_REPO_COMMIT};
use crate::state::AppState;

/// Read buffer for streaming LFS bodies.
const STREAM_BUFFER: usize = 64 * 1024;

/// What the resolve headers are computed from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileMeta {
    /// Real content size in bytes (LFS size, not the pointer size).
    pub size: u64,
    /// Raw hex digest: git blob sha1 for regular files, sha256 for LFS.
    pub etag: String,
    /// `(sha256, size)` for LFS entries; `None` for regular files.
    pub linked: Option<(String, u64)>,
}

/// The requested range lies outside the file (`416`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RangeUnsatisfiable;

/// The byte range a response covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangePlan {
    /// Whole file (`200`).
    Full {
        /// Body length.
        length: u64,
    },
    /// Partial content (`206`).
    Partial {
        /// First byte offset.
        start: u64,
        /// Body length.
        length: u64,
    },
}

impl RangePlan {
    /// Response status.
    pub fn status(&self) -> StatusCode {
        match self {
            Self::Full { .. } => StatusCode::OK,
            Self::Partial { .. } => StatusCode::PARTIAL_CONTENT,
        }
    }

    /// First byte of the body.
    pub fn start(&self) -> u64 {
        match self {
            Self::Full { .. } => 0,
            Self::Partial { start, .. } => *start,
        }
    }

    /// Body length in bytes.
    pub fn length(&self) -> u64 {
        match self {
            Self::Full { length } => *length,
            Self::Partial { length, .. } => *length,
        }
    }

    /// `Content-Range` value for a partial response.
    pub fn content_range(&self, total: u64) -> Option<String> {
        match self {
            Self::Full { .. } => None,
            Self::Partial { start, length } => {
                let end = start + length.saturating_sub(1);
                Some(format!("bytes {start}-{end}/{total}"))
            }
        }
    }
}

/// Parse a `Range` header against a file of `size` bytes.
///
/// Accepted: `bytes=N-`, `bytes=N-M`, `bytes=-N`. Multiple or malformed ranges
/// are ignored (whole file, `200`) because clients never send them and
/// answering them correctly is wasteful. `Err(RangeUnsatisfiable)` means `416`.
pub fn plan_range(size: u64, header: Option<&str>) -> Result<RangePlan, RangeUnsatisfiable> {
    let full = RangePlan::Full { length: size };
    let Some(header) = header else {
        return Ok(full);
    };
    let header = header.trim();
    let Some(spec) = header.strip_prefix("bytes=") else {
        return Ok(full);
    };
    if spec.contains(',') {
        return Ok(full);
    }
    let Some((start, end)) = spec.split_once('-') else {
        return Ok(full);
    };
    let (start, end) = (start.trim(), end.trim());

    if start.is_empty() {
        let Ok(suffix) = end.parse::<u64>() else {
            return Ok(full);
        };
        if suffix == 0 || size == 0 {
            return Err(RangeUnsatisfiable);
        }
        let start = size.saturating_sub(suffix);
        return Ok(RangePlan::Partial {
            start,
            length: size - start,
        });
    }

    let Ok(start) = start.parse::<u64>() else {
        return Ok(full);
    };
    if start >= size {
        return Err(RangeUnsatisfiable);
    }
    let end = if end.is_empty() {
        size - 1
    } else {
        match end.parse::<u64>() {
            Ok(end) => end.min(size - 1),
            Err(_) => return Ok(full),
        }
    };
    if end < start {
        return Err(RangeUnsatisfiable);
    }
    Ok(RangePlan::Partial {
        start,
        length: end - start + 1,
    })
}

/// Headers shared by `HEAD` and `GET` resolve responses.
pub fn resolve_headers(
    meta: &FileMeta,
    plan: &RangePlan,
    commit: &str,
    filename: &str,
) -> HeaderMap {
    let mut headers = HeaderMap::new();
    let insert = |headers: &mut HeaderMap, name: &'static str, value: String| {
        if let Some(value) = header_value(&value) {
            headers.insert(HeaderName::from_static(name), value);
        }
    };

    insert(&mut headers, "content-length", plan.length().to_string());
    insert(&mut headers, "accept-ranges", "bytes".into());
    insert(&mut headers, X_REPO_COMMIT, commit.to_owned());
    insert(&mut headers, "etag", format!("\"{}\"", meta.etag));
    if let Some((linked_etag, linked_size)) = &meta.linked {
        insert(&mut headers, "x-linked-etag", format!("\"{linked_etag}\""));
        insert(&mut headers, "x-linked-size", linked_size.to_string());
    }
    insert(
        &mut headers,
        "content-type",
        "application/octet-stream".into(),
    );
    insert(&mut headers, "x-content-type-options", "nosniff".into());
    if let Some(value) = content_disposition(filename) {
        insert(&mut headers, "content-disposition", value);
    }
    if let Some(range) = plan.content_range(meta.size) {
        insert(&mut headers, "content-range", range);
    }
    headers
}

fn content_disposition(filename: &str) -> Option<String> {
    let name = filename.rsplit('/').next().unwrap_or(filename);
    if name.is_empty() {
        return None;
    }
    let sanitized: String = name
        .chars()
        .map(|ch| {
            if ch == '"' || ch == '\\' || !ch.is_ascii() || ch.is_ascii_control() {
                '_'
            } else {
                ch
            }
        })
        .collect();
    Some(format!("attachment; filename=\"{sanitized}\""))
}

/// Handle a resolve request; all failures become [`ApiError`] responses.
#[allow(clippy::too_many_arguments)]
pub async fn handle(
    state: &AppState,
    actor: &Actor,
    method: &Method,
    headers: &HeaderMap,
    repo_type: RepoType,
    id: &RepoId,
    revision: &Revision,
    path: &str,
) -> Response {
    match resolve(state, actor, method, headers, repo_type, id, revision, path).await {
        Ok(response) => response,
        Err(error) => error.into_response(),
    }
}

#[allow(clippy::too_many_arguments)]
async fn resolve(
    state: &AppState,
    actor: &Actor,
    method: &Method,
    headers: &HeaderMap,
    repo_type: RepoType,
    id: &RepoId,
    revision: &Revision,
    path: &str,
) -> Result<Response, ApiError> {
    let repo = state
        .hub
        .find_repo(repo_type, id)
        .await
        .map_err(ApiError::from)?
        .ok_or_else(|| ApiError::new(HfError::repo_not_found(actor.is_anonymous())))?;
    state
        .hub
        .authorize(actor, &repo, Action::Read)
        .await
        .map_err(ApiError::from)?;

    let git = state.hub.open_git(&repo).map_err(ApiError::from)?;
    let resolved = git
        .resolve_rev(revision.as_str())
        .await
        .map_err(ApiError::from)?;
    let commit = resolved.commit;

    let entry = git
        .get_entry(&commit, path)
        .await
        .map_err(|err| ApiError::from(err).with_commit(commit.clone()))?;
    if entry.kind != EntryKind::File {
        return Err(ApiError::new(HfError::EntryNotFound).with_commit(commit));
    }

    let range = headers
        .get(header::RANGE)
        .and_then(|value| value.to_str().ok());

    if let Some(pointer) = &entry.lfs {
        let oid = pointer.oid();
        // The blob store is shared between repositories: serving any blob whose
        // oid appears in a tree would leak private objects across repos. Only a
        // repository that uploaded the object (repo-scoped grant) or references
        // it may serve it.
        if !state
            .hub
            .blob_claimable(&repo.id, oid)
            .await
            .map_err(|err| ApiError::new(err).with_commit(commit.clone()))?
        {
            return Err(ApiError::new(HfError::EntryNotFound)
                .with_commit(commit)
                .with_message(format!(
                    "LFS object {oid} is not available in this repository"
                )));
        }

        let size = pointer.size();
        let store_failure = |err| match err {
            StoreError::NotFound(_) => ApiError::new(HfError::EntryNotFound)
                .with_commit(commit.clone())
                .with_message(format!("LFS object {oid} is not mirrored on this server")),
            err => {
                ApiError::new(HfError::Internal(anyhow::anyhow!(err))).with_commit(commit.clone())
            }
        };
        let stored = state.hub.store.size(oid).await.map_err(store_failure)?;
        if stored != size {
            return Err(store_failure(StoreError::SizeMismatch {
                expected: size,
                actual: stored,
            }));
        }
        let plan = match plan_range(size, range) {
            Ok(plan) => plan,
            Err(RangeUnsatisfiable) => return Ok(range_not_satisfiable(&commit, size)),
        };
        let meta = FileMeta {
            size,
            etag: oid.as_str().to_owned(),
            linked: Some((oid.as_str().to_owned(), size)),
        };
        let mut response_headers = resolve_headers(&meta, &plan, &commit, path);
        crate::xet_read::advertise(
            state,
            &repo,
            actor,
            method,
            headers,
            crate::xet_read::ResolvedFile {
                commit: &commit,
                path,
                oid,
                size,
            },
            &mut response_headers,
        )
        .await;

        let body = if method == Method::HEAD {
            Body::empty()
        } else {
            let reader = state
                .hub
                .store
                .open_range(oid, plan.start(), Some(plan.length()))
                .await
                .map_err(store_failure)?;
            Body::from_stream(ReaderStream::with_capacity(reader, STREAM_BUFFER))
        };
        if method == Method::GET
            && !headers.contains_key(header::RANGE)
            && matches!(plan, RangePlan::Full { .. })
        {
            state.hub.record_file_response(&repo.id);
        }
        return Ok(respond(plan.status(), response_headers, body));
    }

    let size = entry.size;
    let plan = match plan_range(size, range) {
        Ok(plan) => plan,
        Err(RangeUnsatisfiable) => return Ok(range_not_satisfiable(&commit, size)),
    };
    let meta = FileMeta {
        size,
        etag: entry.blob_oid.clone(),
        linked: None,
    };
    let response_headers = resolve_headers(&meta, &plan, &commit, path);

    let body = if method == Method::HEAD {
        Body::empty()
    } else {
        let bytes = git
            .read_blob(&entry.blob_oid, None)
            .await
            .map_err(|err| ApiError::from(err).with_commit(commit.clone()))?;
        let start = usize::try_from(plan.start()).unwrap_or(usize::MAX);
        let length = usize::try_from(plan.length()).unwrap_or(bytes.len());
        let end = start.saturating_add(length).min(bytes.len());
        let slice = if start <= bytes.len() {
            bytes[start..end].to_vec()
        } else {
            Vec::new()
        };
        Body::from(slice)
    };
    if method == Method::GET
        && !headers.contains_key(header::RANGE)
        && matches!(plan, RangePlan::Full { .. })
    {
        state.hub.record_file_response(&repo.id);
    }
    Ok(respond(plan.status(), response_headers, body))
}

fn respond(status: StatusCode, headers: HeaderMap, body: Body) -> Response {
    let mut response = Response::new(body);
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    response
}

fn range_not_satisfiable(commit: &str, size: u64) -> Response {
    let mut headers = HeaderMap::new();
    if let Some(value) = header_value(commit) {
        headers.insert(HeaderName::from_static(X_REPO_COMMIT), value);
    }
    if let Some(value) = header_value(&format!("bytes */{size}")) {
        headers.insert(header::CONTENT_RANGE, value);
    }
    headers.insert(
        HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    (
        StatusCode::RANGE_NOT_SATISFIABLE,
        headers,
        axum::Json(serde_json::json!({ "error": "Range not satisfiable" })),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta(size: u64, lfs: bool) -> FileMeta {
        FileMeta {
            size,
            etag: if lfs { "a".repeat(64) } else { "b".repeat(40) },
            linked: lfs.then(|| ("a".repeat(64), size)),
        }
    }

    fn header(headers: &HeaderMap, name: &str) -> String {
        headers
            .get(name)
            .unwrap_or_else(|| panic!("missing header {name}"))
            .to_str()
            .expect("header text")
            .to_owned()
    }

    #[test]
    fn no_range_is_full() {
        assert_eq!(plan_range(100, None), Ok(RangePlan::Full { length: 100 }));
        assert_eq!(
            plan_range(100, Some("bytes=0-")),
            Ok(RangePlan::Partial {
                start: 0,
                length: 100
            })
        );
        assert_eq!(
            plan_range(100, Some("bytes=0-99")),
            Ok(RangePlan::Partial {
                start: 0,
                length: 100
            })
        );
    }

    #[test]
    fn range_forms() {
        assert_eq!(
            plan_range(100, Some("bytes=10-19")),
            Ok(RangePlan::Partial {
                start: 10,
                length: 10
            })
        );
        assert_eq!(
            plan_range(100, Some("bytes=90-200")),
            Ok(RangePlan::Partial {
                start: 90,
                length: 10
            })
        );
        assert_eq!(
            plan_range(100, Some("bytes=-10")),
            Ok(RangePlan::Partial {
                start: 90,
                length: 10
            })
        );
        assert_eq!(
            plan_range(5, Some("bytes=-50")),
            Ok(RangePlan::Partial {
                start: 0,
                length: 5
            })
        );
        // Malformed or multi-range headers are ignored.
        assert_eq!(
            plan_range(100, Some("items=0-1")),
            Ok(RangePlan::Full { length: 100 })
        );
        assert_eq!(
            plan_range(100, Some("bytes=0-1,5-6")),
            Ok(RangePlan::Full { length: 100 })
        );
        assert_eq!(
            plan_range(100, Some("bytes=abc-def")),
            Ok(RangePlan::Full { length: 100 })
        );
    }

    #[test]
    fn unsatisfiable_ranges() {
        assert_eq!(plan_range(100, Some("bytes=100-")), Err(RangeUnsatisfiable));
        assert_eq!(
            plan_range(100, Some("bytes=200-300")),
            Err(RangeUnsatisfiable)
        );
        assert_eq!(plan_range(100, Some("bytes=-0")), Err(RangeUnsatisfiable));
        assert_eq!(plan_range(0, Some("bytes=0-")), Err(RangeUnsatisfiable));
    }

    #[test]
    fn partial_content_range() {
        let plan = RangePlan::Partial {
            start: 5,
            length: 20,
        };
        assert_eq!(plan.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(plan.content_range(25), Some("bytes 5-24/25".into()));
        assert_eq!(RangePlan::Full { length: 25 }.content_range(25), None);
    }

    #[test]
    fn regular_headers() {
        let meta = meta(1234, false);
        let plan = RangePlan::Full { length: 1234 };
        let headers = resolve_headers(
            &meta,
            &plan,
            "0123456789abcdef0123456789abcdef01234567",
            "config.json",
        );
        assert_eq!(header(&headers, "content-length"), "1234");
        assert_eq!(header(&headers, "accept-ranges"), "bytes");
        assert_eq!(
            header(&headers, "x-repo-commit"),
            "0123456789abcdef0123456789abcdef01234567"
        );
        assert_eq!(header(&headers, "etag"), format!("\"{}\"", "b".repeat(40)));
        assert!(headers.get("x-linked-etag").is_none());
        assert_eq!(header(&headers, "content-type"), "application/octet-stream");
        assert_eq!(header(&headers, "x-content-type-options"), "nosniff");
        assert_eq!(
            header(&headers, "content-disposition"),
            "attachment; filename=\"config.json\""
        );
        assert!(headers.get("content-range").is_none());
    }

    #[test]
    fn lfs_headers_and_ranges() {
        let meta = meta(3_000_000, true);
        let plan = RangePlan::Partial {
            start: 1024,
            length: 512,
        };
        let headers = resolve_headers(
            &meta,
            &plan,
            "c".repeat(40).as_str(),
            "nested/dir/model.bin",
        );
        assert_eq!(header(&headers, "content-length"), "512");
        assert_eq!(header(&headers, "content-range"), "bytes 1024-1535/3000000");
        assert_eq!(
            header(&headers, "x-linked-etag"),
            format!("\"{}\"", "a".repeat(64))
        );
        assert_eq!(header(&headers, "x-linked-size"), "3000000");
        assert_eq!(
            header(&headers, "content-disposition"),
            "attachment; filename=\"model.bin\""
        );
    }

    #[test]
    fn sanitizes_disposition() {
        assert_eq!(
            content_disposition("a\"b\\c.txt").as_deref(),
            Some("attachment; filename=\"a_b_c.txt\"")
        );
        assert!(content_disposition("").is_none());
    }
}
