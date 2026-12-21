//! `commit`: `POST /api/{t}/{repo}/commit/{rev}`.
//!
//! The wire body is NDJSON: one `{"key": ..., "value": {...}}` object per line
//! with exactly five possible keys — `header`, `file`, `lfsFile`, `deletedFile`
//! and `deletedFolder`. `huggingface_hub` streams the lines, so this module
//! parses incrementally and never buffers the whole body:
//!
//! * a single line (one base64 file) is capped at [`MAX_LINE_BYTES`];
//! * all inline file content together is capped at [`MAX_INLINE_BYTES`];
//! * anything above that must go through LFS, which is what the
//!   `preupload`/batch path is for.
//!
//! `?create_pr=1` commits to a fresh `refs/pr/N` and must answer with a
//! `pullRequestUrl` matching `.*/discussions/(\d+)`, while `commitUrl` must
//! contain the literal `/commit/` — the client derives `repo_url` from the
//! latter with `split("/commit/")[0]` and raises `RuntimeError: Unexpected
//! response from the hub` when the former does not match.
//!
//! A `409` from a stale `parentCommit` reaches the client as
//! `HfHubHTTPError`; the mapping itself lives in `meltingface-service::commit`.

use std::future::poll_fn;
use std::pin::Pin;
use std::sync::Arc;

use crate::auth::AuthActor;
use axum::body::{Body, HttpBody};
use axum::response::{IntoResponse, Response};
use axum::Json;
use meltingface_auth::Action;
use meltingface_core::{HfError, RepoId, RepoType, Revision};
use meltingface_service::write_fence::WriteFence;
use meltingface_service::{ensure_writable, AppliedCommit, CommitHeader, CommitOp, CommitPlan};
use serde_json::{json, Value};

use crate::error::ApiError;
use crate::state::AppState;
use crate::util::{base64_decode, query_pairs, query_value, truthy};

/// Longest single NDJSON line. One base64 file per line arrives here, so this is
/// the effective inline file size limit.
pub const MAX_LINE_BYTES: usize = 16 * 1024 * 1024;

/// Total decoded inline content accepted per commit, across all `file` lines.
pub const MAX_INLINE_BYTES: usize = 100 * 1024 * 1024;

/// Most operations accepted in one commit (the 2.x pipeline keeps batches far
/// below this; the cap only stops hostile payloads).
pub const MAX_OPERATIONS: usize = 100_000;

/// Incremental NDJSON parser.
///
/// Feed it one line at a time with [`push_line`](Self::push_line), then call
/// [`finish`](Self::finish) to get the plan. The limits are enforced as lines
/// arrive, so a malicious stream is rejected before it can exhaust memory.
#[derive(Debug, Default)]
pub struct LineParser {
    plan: CommitPlan,
    header_seen: bool,
    inline_bytes: usize,
}

impl LineParser {
    /// A parser with no lines consumed.
    pub fn new() -> Self {
        Self::default()
    }

    /// Parse one line (without its trailing newline).
    pub fn push_line(&mut self, line: &[u8]) -> Result<(), HfError> {
        if line.len() > MAX_LINE_BYTES {
            return Err(HfError::BadRequest(format!(
                "commit line is {} bytes, above the {MAX_LINE_BYTES} byte limit",
                line.len()
            )));
        }
        let line = trim_ascii(line);
        if line.is_empty() {
            return Ok(());
        }
        let value: Value = serde_json::from_slice(line)
            .map_err(|err| HfError::BadRequest(format!("invalid NDJSON line: {err}")))?;
        let Some(object) = value.as_object() else {
            return Err(HfError::BadRequest(
                "every commit line must be a JSON object".into(),
            ));
        };
        let key = object
            .get("key")
            .and_then(Value::as_str)
            .ok_or_else(|| HfError::BadRequest("commit line is missing `key`".into()))?;
        let fields = object
            .get("value")
            .and_then(Value::as_object)
            .ok_or_else(|| HfError::BadRequest("commit line is missing `value`".into()))?;

        match key {
            "header" => {
                if self.header_seen {
                    return Err(HfError::BadRequest(
                        "commit payload has more than one header line".into(),
                    ));
                }
                let summary = string_field(fields, "summary", "")?;
                let description = string_field(fields, "description", "")?;
                let parent_commit = optional_string(fields, "parentCommit")?;
                if let Some(parent) = &parent_commit {
                    if parent.len() != 40 || !parent.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                        return Err(HfError::BadRequest(format!(
                            "`parentCommit` must be a 40 character commit id, got {parent:?}"
                        )));
                    }
                }
                self.plan.header = CommitHeader {
                    summary,
                    description,
                    parent_commit,
                };
                self.header_seen = true;
            }
            "file" => {
                let path = string_field(fields, "path", "")?;
                if path.is_empty() {
                    return Err(HfError::BadRequest("`file` needs a `path`".into()));
                }
                let encoding = string_field(fields, "encoding", "base64")?;
                let content = string_field(fields, "content", "")?;
                let decoded = match encoding.as_str() {
                    "" | "base64" => base64_decode(&content).ok_or_else(|| {
                        HfError::BadRequest(format!("`file` content for {path:?} is not base64"))
                    })?,
                    "utf-8" | "utf8" => content.into_bytes(),
                    other => {
                        return Err(HfError::BadRequest(format!(
                            "unsupported file encoding {other:?}"
                        )))
                    }
                };
                self.account_inline(&path, decoded.len())?;
                self.push_op(CommitOp::File {
                    path,
                    content: decoded,
                })?;
            }
            "lfsFile" => {
                let path = string_field(fields, "path", "")?;
                if path.is_empty() {
                    return Err(HfError::BadRequest("`lfsFile` needs a `path`".into()));
                }
                let algo = string_field(fields, "algo", "sha256")?;
                if !algo.is_empty() && algo != "sha256" {
                    return Err(HfError::BadRequest(format!(
                        "unsupported lfs algorithm {algo:?}, this server stores sha256"
                    )));
                }
                let oid = optional_string(fields, "oid")?.ok_or_else(|| {
                    HfError::BadRequest(format!("`lfsFile` for {path:?} is missing `oid`"))
                })?;
                let size = match fields.get("size") {
                    None | Some(Value::Null) => None,
                    Some(value) => Some(value.as_u64().ok_or_else(|| {
                        HfError::BadRequest("`lfsFile.size` must be a non-negative integer".into())
                    })?),
                };
                self.push_op(CommitOp::LfsFile { path, oid, size })?;
            }
            "deletedFile" => {
                let path = string_field(fields, "path", "")?;
                if path.is_empty() {
                    return Err(HfError::BadRequest("`deletedFile` needs a `path`".into()));
                }
                self.push_op(CommitOp::DeletedFile { path })?;
            }
            "deletedFolder" => {
                let path = string_field(fields, "path", "")?;
                if path.is_empty() {
                    return Err(HfError::BadRequest(
                        "`deletedFolder` needs a `path` (the repository root cannot be deleted)"
                            .into(),
                    ));
                }
                self.push_op(CommitOp::DeletedFolder { path })?;
            }
            other => {
                return Err(HfError::BadRequest(format!(
                    "unknown commit key {other:?}, expected one of header, file, lfsFile, deletedFile, deletedFolder"
                )))
            }
        }
        Ok(())
    }

    /// Finish parsing. A payload without a `header` is rejected: it would have no
    /// commit message.
    pub fn finish(self) -> Result<CommitPlan, HfError> {
        if !self.header_seen {
            return Err(HfError::BadRequest(
                "commit payload is missing the `header` line".into(),
            ));
        }
        if self.plan.ops.is_empty() {
            return Err(HfError::BadRequest(
                "commit payload has no file operations".into(),
            ));
        }
        Ok(self.plan)
    }

    fn push_op(&mut self, op: CommitOp) -> Result<(), HfError> {
        if self.plan.ops.len() >= MAX_OPERATIONS {
            return Err(HfError::BadRequest(format!(
                "commit has more than {MAX_OPERATIONS} operations"
            )));
        }
        self.plan.ops.push(op);
        Ok(())
    }

    fn account_inline(&mut self, path: &str, bytes: usize) -> Result<(), HfError> {
        self.inline_bytes = self.inline_bytes.saturating_add(bytes);
        if self.inline_bytes > MAX_INLINE_BYTES {
            return Err(HfError::BadRequest(format!(
                "inline content above {MAX_INLINE_BYTES} bytes; store {path:?} through LFS instead"
            )));
        }
        Ok(())
    }
}

/// Parse a whole NDJSON body (tests and the non-streaming `application/json`
/// fallback use this).
pub fn parse_ndjson(body: &[u8]) -> Result<CommitPlan, HfError> {
    let mut parser = LineParser::new();
    let mut start = 0;
    for (index, byte) in body.iter().enumerate() {
        if *byte == b'\n' {
            parser.push_line(&body[start..index])?;
            start = index + 1;
        }
        if index + 1 - start > MAX_LINE_BYTES {
            return Err(HfError::BadRequest(
                "commit line is above the line limit".into(),
            ));
        }
    }
    if start < body.len() {
        parser.push_line(&body[start..])?;
    }
    parser.finish()
}

/// Parse the JSON shape used by hand-written clients and the test harness:
/// `{summary, description, files, lfsFiles, deletedFiles}`.
pub fn parse_json(body: &[u8]) -> Result<CommitPlan, HfError> {
    let value: Value = serde_json::from_slice(body)
        .map_err(|err| HfError::BadRequest(format!("invalid JSON body: {err}")))?;
    let Some(root) = value.as_object() else {
        return Err(HfError::BadRequest(
            "commit body must be a JSON object".into(),
        ));
    };

    let mut plan = CommitPlan {
        header: CommitHeader {
            summary: string_field(root, "summary", "")?,
            description: string_field(root, "description", "")?,
            parent_commit: optional_string(root, "parentCommit")?,
        },
        ops: Vec::new(),
    };

    let mut inline = 0usize;
    if let Some(files) = root.get("files") {
        let files = files
            .as_array()
            .ok_or_else(|| HfError::BadRequest("`files` must be an array".into()))?;
        for file in files {
            let fields = file
                .as_object()
                .ok_or_else(|| HfError::BadRequest("`files` entries must be objects".into()))?;
            let path = string_field(fields, "path", "")?;
            if path.is_empty() {
                return Err(HfError::BadRequest("`files` entries need a `path`".into()));
            }
            let content = string_field(fields, "content", "")?;
            let decoded = match string_field(fields, "encoding", "base64")?.as_str() {
                "" | "base64" => base64_decode(&content).ok_or_else(|| {
                    HfError::BadRequest(format!("`files` content for {path:?} is not base64"))
                })?,
                "utf-8" | "utf8" => content.into_bytes(),
                other => {
                    return Err(HfError::BadRequest(format!(
                        "unsupported file encoding {other:?}"
                    )))
                }
            };
            inline = inline.saturating_add(decoded.len());
            if inline > MAX_INLINE_BYTES {
                return Err(HfError::BadRequest(
                    "inline content above the commit limit".into(),
                ));
            }
            plan.ops.push(CommitOp::File {
                path,
                content: decoded,
            });
        }
    }

    if let Some(files) = root.get("lfsFiles") {
        let files = files
            .as_array()
            .ok_or_else(|| HfError::BadRequest("`lfsFiles` must be an array".into()))?;
        for file in files {
            let fields = file
                .as_object()
                .ok_or_else(|| HfError::BadRequest("`lfsFiles` entries must be objects".into()))?;
            let path = string_field(fields, "path", "")?;
            let oid = optional_string(fields, "oid")?.ok_or_else(|| {
                HfError::BadRequest(format!("`lfsFiles` entry {path:?} needs an `oid`"))
            })?;
            let size = match fields.get("size") {
                None | Some(Value::Null) => None,
                Some(value) => Some(value.as_u64().ok_or_else(|| {
                    HfError::BadRequest("`lfsFiles[].size` must be a non-negative integer".into())
                })?),
            };
            plan.ops.push(CommitOp::LfsFile { path, oid, size });
        }
    }

    if let Some(files) = root.get("deletedFiles") {
        let files = files
            .as_array()
            .ok_or_else(|| HfError::BadRequest("`deletedFiles` must be an array".into()))?;
        for file in files {
            let path = file
                .as_str()
                .map(str::to_owned)
                .or_else(|| {
                    file.as_object()
                        .and_then(|fields| fields.get("path"))
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                })
                .ok_or_else(|| {
                    HfError::BadRequest(
                        "`deletedFiles` entries must be paths or objects with a `path`".into(),
                    )
                })?;
            if path.is_empty() {
                return Err(HfError::BadRequest(
                    "`deletedFiles` entries need a `path`".into(),
                ));
            }
            plan.ops.push(CommitOp::DeletedFile { path });
        }
    }

    if plan.ops.is_empty() {
        return Err(HfError::BadRequest(
            "commit payload has no file operations".into(),
        ));
    }
    Ok(plan)
}

fn trim_ascii(mut bytes: &[u8]) -> &[u8] {
    while let Some((first, rest)) = bytes.split_first() {
        if first.is_ascii_whitespace() {
            bytes = rest;
        } else {
            break;
        }
    }
    while let Some((last, rest)) = bytes.split_last() {
        if last.is_ascii_whitespace() {
            bytes = rest;
        } else {
            break;
        }
    }
    bytes
}

fn string_field(
    fields: &serde_json::Map<String, Value>,
    key: &str,
    default: &str,
) -> Result<String, HfError> {
    match fields.get(key) {
        None | Some(Value::Null) => Ok(default.to_owned()),
        Some(Value::String(text)) => Ok(text.clone()),
        Some(_) => Err(HfError::BadRequest(format!("`{key}` must be a string"))),
    }
}

fn optional_string(
    fields: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<Option<String>, HfError> {
    match fields.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => Ok(Some(text.clone())),
        Some(_) => Err(HfError::BadRequest(format!("`{key}` must be a string"))),
    }
}

/// Read the NDJSON body incrementally from the HTTP body.
async fn read_plan(body: Body) -> Result<CommitPlan, HfError> {
    let mut body = body;
    let mut parser = LineParser::new();
    let mut pending: Vec<u8> = Vec::new();

    while let Some(frame) = poll_fn(|context| Pin::new(&mut body).poll_frame(context)).await {
        let frame = frame
            .map_err(|err| HfError::BadRequest(format!("commit body stream failed: {err}")))?;
        let Ok(data) = frame.into_data() else {
            continue;
        };
        pending.extend_from_slice(&data);
        while let Some(index) = pending.iter().position(|byte| *byte == b'\n') {
            let line: Vec<u8> = pending.drain(..=index).collect();
            parser.push_line(&line[..index])?;
        }
        if pending.len() > MAX_LINE_BYTES {
            return Err(HfError::BadRequest(format!(
                "commit line is above the {MAX_LINE_BYTES} byte limit"
            )));
        }
    }

    if !pending.is_empty() {
        parser.push_line(&pending)?;
    }
    parser.finish()
}

/// `POST /api/{t}/{repo}/commit/{rev}`.
#[allow(clippy::too_many_arguments)]
pub async fn handle(
    state: &AppState,
    actor: &AuthActor,
    headers: &http::HeaderMap,
    repo_type: RepoType,
    id: &RepoId,
    revision: &Revision,
    query: Option<&str>,
    body: Body,
) -> Response {
    match commit(state, actor, headers, repo_type, id, revision, query, body).await {
        Ok(response) => response,
        Err(error) => error.into_response(),
    }
}

#[allow(clippy::too_many_arguments)]
async fn commit(
    state: &AppState,
    actor: &AuthActor,
    headers: &http::HeaderMap,
    repo_type: RepoType,
    id: &RepoId,
    revision: &Revision,
    query: Option<&str>,
    body: Body,
) -> Result<Response, ApiError> {
    let repo = state
        .hub
        .find_repo(repo_type, id)
        .await
        .map_err(ApiError::from)?
        .ok_or_else(|| ApiError::new(HfError::repo_not_found(actor.0.is_anonymous())))?;
    state
        .hub
        .authorize(&actor.0, &repo, Action::Write)
        .await
        .map_err(ApiError::from)?;
    ensure_writable(&repo).map_err(ApiError::from)?;
    let fence = WriteFence::new(&state.hub.db, &repo, actor.1.as_ref())?;

    let pairs = query_pairs(query);
    let create_pr = query_value(&pairs, "create_pr").is_some_and(truthy);

    // `huggingface_hub` always streams NDJSON; the JSON shape is for hand-written
    // clients and the compatibility tests.
    let json_body = headers
        .get(http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            let value = value.to_ascii_lowercase();
            value.starts_with("application/json") && !value.contains("ndjson")
        });
    let plan = if json_body {
        let bytes = axum::body::to_bytes(body, MAX_INLINE_BYTES)
            .await
            .map_err(|_| ApiError::new(HfError::BadRequest("commit body is too large".into())))?;
        parse_json(&bytes).map_err(ApiError::from)?
    } else {
        read_plan(body).await.map_err(ApiError::from)?
    };
    // Git writes in a blocking task. Client disconnect must not cancel the
    // database half of publication while Git is still moving the ref.
    let plan = Arc::new(plan);
    let pending = Arc::clone(&plan);
    let hub = Arc::clone(&state.hub);
    let revision = revision.as_str().to_owned();
    let repo_id = repo.full_id();
    let applied = tokio::spawn(async move {
        hub.apply_commit(&fence, &revision, &pending, create_pr)
            .await
    })
    .await
    .map_err(|err| ApiError::from(HfError::Internal(err.into())))?
    .map_err(ApiError::from)?;

    Ok(Json(commit_json(
        &state.public_url,
        repo_type,
        &repo_id,
        &applied,
        &plan,
    ))
    .into_response())
}

/// Build the response body.
///
/// `commitUrl` contains the literal `/commit/` and `pullRequestUrl` (when the
/// commit created one) matches `.*/discussions/(\d+)`.
pub fn commit_json(
    public_url: &str,
    repo_type: RepoType,
    repo_id: &str,
    applied: &AppliedCommit,
    plan: &CommitPlan,
) -> Value {
    let base = format!(
        "{}/{}{}",
        public_url.trim_end_matches('/'),
        repo_type.url_prefix(),
        repo_id
    );
    let mut body = json!({
        "commitUrl": format!("{base}/commit/{}", applied.commit),
        "commitOid": applied.commit,
        "commitMessage": plan.header.summary,
        "commitDescription": plan.header.description,
        "branch": applied.branch,
    });
    if let Some(number) = applied.pull_request {
        body["pullRequestUrl"] = json!(format!("{base}/discussions/{number}"));
        body["prNum"] = json!(number);
    }
    body
}

#[cfg(test)]
mod tests {
    use super::*;

    fn line(key: &str, value: Value) -> String {
        json!({ "key": key, "value": value }).to_string()
    }

    fn body(lines: &[String]) -> String {
        let mut body = lines.join("\n");
        body.push('\n');
        body
    }

    #[test]
    fn parses_a_full_payload() {
        let payload = body(&[
            line(
                "header",
                json!({"summary": "add files", "description": "body", "parentCommit": "a".repeat(40)}),
            ),
            line(
                "file",
                json!({"path": "a.txt", "content": "aGVsbG8=", "encoding": "base64"}),
            ),
            line(
                "lfsFile",
                json!({"path": "w.bin", "algo": "sha256", "oid": "b".repeat(64)}),
            ),
            line("deletedFile", json!({"path": "old.txt"})),
            line("deletedFolder", json!({"path": "dir"})),
        ]);
        let plan = parse_ndjson(payload.as_bytes()).expect("parse");
        assert_eq!(plan.header.summary, "add files");
        assert_eq!(plan.header.description, "body");
        assert_eq!(
            plan.header.parent_commit.as_deref(),
            Some("a".repeat(40).as_str())
        );
        assert_eq!(plan.ops.len(), 4);
        assert_eq!(
            plan.ops[0],
            CommitOp::File {
                path: "a.txt".into(),
                content: b"hello".to_vec()
            }
        );
        assert_eq!(
            plan.ops[1],
            CommitOp::LfsFile {
                path: "w.bin".into(),
                oid: "b".repeat(64),
                size: None
            }
        );
        assert_eq!(
            plan.ops[2],
            CommitOp::DeletedFile {
                path: "old.txt".into()
            }
        );
        assert_eq!(plan.ops[3], CommitOp::DeletedFolder { path: "dir".into() });
    }

    #[test]
    fn copied_lfs_files_may_omit_size() {
        let payload = body(&[
            line("header", json!({"summary": "copy"})),
            line(
                "lfsFile",
                json!({"path": "w.bin", "algo": "sha256", "oid": "c".repeat(64)}),
            ),
        ]);
        let plan = parse_ndjson(payload.as_bytes()).expect("parse");
        assert!(matches!(&plan.ops[0], CommitOp::LfsFile { size: None, .. }));
    }

    #[test]
    fn utf8_encoding_is_accepted() {
        let payload = body(&[
            line("header", json!({"summary": "text"})),
            line(
                "file",
                json!({"path": "a.txt", "content": "hello", "encoding": "utf-8"}),
            ),
        ]);
        let plan = parse_ndjson(payload.as_bytes()).expect("parse");
        assert_eq!(
            plan.ops[0],
            CommitOp::File {
                path: "a.txt".into(),
                content: b"hello".to_vec()
            }
        );
    }

    #[test]
    fn rejects_unknown_keys_and_malformed_lines() {
        let cases = [
            body(&[line("copyFile", json!({"src": "a", "dst": "b"}))]),
            body(&[line("file", json!({"path": "a", "content": "aGVsbG8="}))]),
            body(&[line("file", json!({"path": "a", "content": "not base64!"}))]),
            body(&[line(
                "lfsFile",
                json!({"path": "w", "algo": "sha1", "oid": "x"}),
            )]),
            body(&[line(
                "lfsFile",
                json!({"path": "w", "oid": "c".repeat(64), "size": -1}),
            )]),
            body(&[line(
                "header",
                json!({"summary": "s", "parentCommit": "short"}),
            )]),
            "{not json}\n".to_owned(),
            // A header-only payload has nothing to commit.
            body(&[line("header", json!({"summary": "s"}))]),
            // Two headers.
            body(&[
                line("header", json!({"summary": "s1"})),
                line("header", json!({"summary": "s2"})),
                line("deletedFile", json!({"path": "a"})),
            ]),
        ];
        for payload in cases {
            assert!(parse_ndjson(payload.as_bytes()).is_err(), "{payload}");
        }
    }

    #[test]
    fn blank_lines_are_ignored() {
        let payload = format!(
            "\n{}\n\n{}\n\n",
            line("header", json!({"summary": "s"})),
            line("deletedFile", json!({"path": "a"})),
        );
        let plan = parse_ndjson(payload.as_bytes()).expect("parse");
        assert_eq!(plan.ops.len(), 1);
    }

    #[test]
    fn oversized_lines_are_rejected() {
        let mut payload = line("header", json!({"summary": "s"}));
        payload.push('\n');
        let content = "A".repeat(MAX_LINE_BYTES + 16);
        payload.push_str(&line("file", json!({"path": "a", "content": content})));
        payload.push('\n');
        let err = parse_ndjson(payload.as_bytes()).expect_err("too big");
        assert!(matches!(err, HfError::BadRequest(_)));
    }

    #[test]
    fn oversized_inline_content_is_rejected() {
        // The budget is enforced across lines, so fill it through the same
        // accounting the parser uses instead of allocating 100 MiB.
        let mut parser = LineParser::new();
        parser
            .account_inline("a", MAX_INLINE_BYTES)
            .expect("exactly the budget");
        let err = parser.account_inline("b", 1).expect_err("over budget");
        assert!(matches!(err, HfError::BadRequest(_)));
    }

    #[test]
    fn parses_the_json_shape() {
        let payload = json!({
            "summary": "json commit",
            "description": "",
            "files": [{"path": "a.txt", "content": "aGVsbG8=", "encoding": "base64"}],
            "lfsFiles": [{"path": "w.bin", "oid": "d".repeat(64), "size": 5}],
            "deletedFiles": ["old.txt"],
        });
        let plan = parse_json(payload.to_string().as_bytes()).expect("parse");
        assert_eq!(plan.ops.len(), 3);
        assert_eq!(plan.header.summary, "json commit");
    }

    #[test]
    fn response_shape_satisfies_the_client() {
        let plan = CommitPlan {
            header: CommitHeader {
                summary: "add model".into(),
                description: String::new(),
                parent_commit: None,
            },
            ops: vec![CommitOp::DeletedFile { path: "a".into() }],
        };
        let without_pr = commit_json(
            "http://host",
            RepoType::Model,
            "acme/tiny-model",
            &AppliedCommit {
                commit: "e".repeat(40),
                branch: "main".into(),
                pull_request: None,
                lfs_objects: Vec::new(),
                no_change: false,
            },
            &plan,
        );
        assert_eq!(
            without_pr["commitUrl"],
            format!("http://host/acme/tiny-model/commit/{}", "e".repeat(40))
        );
        assert_eq!(without_pr["commitOid"], "e".repeat(40));
        assert!(without_pr.get("pullRequestUrl").is_none());

        let with_pr = commit_json(
            "http://host/",
            RepoType::Dataset,
            "acme/tiny-data",
            &AppliedCommit {
                commit: "f".repeat(40),
                branch: "main".into(),
                pull_request: Some(7),
                lfs_objects: Vec::new(),
                no_change: false,
            },
            &plan,
        );
        assert_eq!(
            with_pr["pullRequestUrl"],
            "http://host/datasets/acme/tiny-data/discussions/7"
        );
        // The client splits on the literal `/commit/` and matches the PR URL
        // against `.*/discussions/(\d+)`.
        let commit_url = with_pr["commitUrl"].as_str().expect("commitUrl");
        assert!(commit_url.contains("/commit/"));
        let pr_url = with_pr["pullRequestUrl"].as_str().expect("pullRequestUrl");
        assert!(pr_url.ends_with("/discussions/7"));
    }
}
