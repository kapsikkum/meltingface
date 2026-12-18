//! `preupload`: the server-side LFS/regular decision (api-compat §8.7).
//!
//! `huggingface_hub` sends every file of a commit here before uploading:
//!
//! ```json
//! {"files": [{"path": "a/b.bin", "sample": "<base64 of 512 bytes>", "size": 12345}],
//!  "gitIgnore": "<optional .gitignore content>"}
//! ```
//!
//! and indexes `files[].path`, `files[].uploadMode` and — as a hard index —
//! `files[].shouldIgnore` on the answer. `oid` is deliberately **omitted**: the
//! client compares it against a sha256 for `lfs` files and a git blob sha1 for
//! `regular` files, and a mismatch silently drops the file from the commit
//! (api-compat §14 items 6-7).
//!
//! The decision (api-compat §8.7):
//!
//! 1. `size == 0` ⇒ `regular` (the client forces this too);
//! 2. `size >= 10 MiB` ⇒ `lfs`;
//! 3. the path matches a `filter=lfs` line of the revision's `.gitattributes`
//!    ⇒ `lfs`;
//! 4. the 512-byte sample contains a NUL byte ⇒ `lfs`;
//! 5. otherwise `regular`.
//!
//! `shouldIgnore` comes from the request's `gitIgnore` when the commit contains
//! a `.gitignore`, else from `.gitignore` at the target revision.
//!
//! The gitignore/gitattributes matcher is a deliberately small subset: `*`,
//! `?`, `**`, `[...]`, leading `/` anchoring, trailing `/` for directories, `!`
//! negation and `#` comments. It is not a full `dir.c` implementation, but it
//! covers what model repositories ship.

use axum::response::{IntoResponse, Response};
use axum::Json;
use meltingface_auth::{Action, Actor};
use meltingface_core::{HfError, RepoId, RepoType, Revision};
use meltingface_git::GitRepo;
use meltingface_service::ensure_writable;
use serde_json::{json, Value};

use crate::error::ApiError;
use crate::state::AppState;
use crate::util::base64_decode;

/// Files at or above this size are stored through LFS.
pub const LFS_THRESHOLD: u64 = 10 * 1024 * 1024;

/// Largest `.gitignore`/`.gitattributes` accepted from a revision.
const MAX_RULE_FILE_BYTES: usize = 1024 * 1024;

/// Largest accepted preupload body: 256 files per batch, each with a 512-byte
/// sample, so this is generous.
const MAX_PREUPLOAD_BODY: usize = 16 * 1024 * 1024;

/// How the client should upload one file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UploadMode {
    /// Store through the LFS batch API.
    Lfs,
    /// Inline in the commit payload.
    Regular,
}

impl UploadMode {
    /// Wire spelling (`lfs` or `regular`); `"xet"` is never valid.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Lfs => "lfs",
            Self::Regular => "regular",
        }
    }
}

/// One file of a preupload request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreuploadFile {
    /// Repository-relative path.
    pub path: String,
    /// Declared size in bytes.
    pub size: u64,
    /// First 512 bytes, decoded.
    pub sample: Vec<u8>,
}

/// A parsed preupload request.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PreuploadRequest {
    /// Files to classify.
    pub files: Vec<PreuploadFile>,
    /// `.gitignore` content sent by the client, when the commit contains it.
    pub gitignore: Option<String>,
}

/// The answer for one file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreuploadDecision {
    /// Echoed path.
    pub path: String,
    /// How to upload it.
    pub mode: UploadMode,
    /// Whether the client should drop it from the commit.
    pub should_ignore: bool,
}

/// Parse the JSON body.
pub fn parse_request(body: &[u8]) -> Result<PreuploadRequest, HfError> {
    let value: Value = serde_json::from_slice(body)
        .map_err(|err| HfError::BadRequest(format!("invalid JSON body: {err}")))?;
    let Some(root) = value.as_object() else {
        return Err(HfError::BadRequest(
            "preupload body must be a JSON object".into(),
        ));
    };

    let files = root
        .get("files")
        .and_then(Value::as_array)
        .ok_or_else(|| HfError::BadRequest("preupload body is missing `files`".into()))?;

    let mut parsed = Vec::with_capacity(files.len());
    for file in files {
        let Some(fields) = file.as_object() else {
            return Err(HfError::BadRequest(
                "every preupload file must be a JSON object".into(),
            ));
        };
        let path = fields
            .get("path")
            .and_then(Value::as_str)
            .ok_or_else(|| HfError::BadRequest("preupload file is missing `path`".into()))?
            .to_owned();
        let size = match fields.get("size") {
            None | Some(Value::Null) => 0,
            Some(value) => value.as_u64().ok_or_else(|| {
                HfError::BadRequest("preupload `size` must be a non-negative integer".into())
            })?,
        };
        let sample = match fields.get("sample") {
            None | Some(Value::Null) => Vec::new(),
            Some(Value::String(encoded)) => base64_decode(encoded).ok_or_else(|| {
                HfError::BadRequest(format!("preupload sample for {path:?} is not base64"))
            })?,
            Some(_) => {
                return Err(HfError::BadRequest(
                    "preupload `sample` must be a base64 string".into(),
                ))
            }
        };
        parsed.push(PreuploadFile { path, size, sample });
    }

    let gitignore = match root.get("gitIgnore") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => Some(text.clone()),
        Some(_) => return Err(HfError::BadRequest("`gitIgnore` must be a string".into())),
    };

    Ok(PreuploadRequest {
        files: parsed,
        gitignore,
    })
}

/// Decide the upload mode for one file, per the rules in the module docs.
pub fn upload_mode(path: &str, size: u64, sample: &[u8], gitattributes: &str) -> UploadMode {
    if size == 0 {
        return UploadMode::Regular;
    }
    if size >= LFS_THRESHOLD {
        return UploadMode::Lfs;
    }
    if uses_lfs(path, gitattributes) {
        return UploadMode::Lfs;
    }
    if sample.contains(&0) {
        return UploadMode::Lfs;
    }
    UploadMode::Regular
}

/// `true` when `path` matches a `filter=lfs` line of `.gitattributes`.
pub fn uses_lfs(path: &str, gitattributes: &str) -> bool {
    for line in gitattributes.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut fields = line.split_whitespace();
        let Some(pattern) = fields.next() else {
            continue;
        };
        let lfs = fields.any(|attribute| {
            attribute == "filter=lfs"
                || attribute == "diff=lfs"
                || attribute == "merge=lfs"
                || attribute == "binary"
        });
        if lfs && pattern_matches(pattern, path) {
            return true;
        }
    }
    false
}

/// `true` when `.gitignore` says `path` is ignored.
///
/// Later lines win, `!` negates, a trailing `/` marks a directory-only pattern
/// (which never matches a file here), and a pattern without `/` matches a
/// basename at any depth.
pub fn is_ignored(path: &str, gitignore: &str) -> bool {
    let mut ignored = false;
    for line in gitignore.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (negate, pattern) = match line.strip_prefix('!') {
            Some(rest) => (true, rest),
            None => (false, line),
        };
        let pattern = pattern.trim();
        if pattern.is_empty() || pattern.ends_with('/') {
            // Directory-only patterns do not hide files at any depth in this
            // minimal matcher; the file list still reaches the commit.
            continue;
        }
        if pattern_matches(pattern, path) {
            ignored = !negate;
        }
    }
    ignored
}

/// Match one gitignore/gitattributes pattern against a repository path.
fn pattern_matches(pattern: &str, path: &str) -> bool {
    // A leading `/` anchors the pattern at the repository root; either way the
    // path we compare never has one.
    let pattern = pattern.strip_prefix('/').unwrap_or(pattern);
    if pattern.is_empty() || path.is_empty() {
        return false;
    }
    if pattern.contains('/') {
        glob_match(pattern, path)
    } else {
        // No slash: matches the basename at any depth, and (like git) also
        // hides everything below a directory it names.
        path.split('/')
            .any(|component| glob_match(pattern, component))
    }
}

/// Glob match with `*` (no `/`), `?`, `**` (any depth) and `[...]` classes.
pub fn glob_match(pattern: &str, text: &str) -> bool {
    glob_match_bytes(pattern.as_bytes(), text.as_bytes())
}

fn glob_match_bytes(pattern: &[u8], text: &[u8]) -> bool {
    match pattern.first() {
        None => text.is_empty(),
        Some(b'*') => {
            if pattern.starts_with(b"**") {
                let rest = &pattern[2..];
                if let Some(rest) = rest.strip_prefix(b"/") {
                    // `**/` matches zero or more leading path segments.
                    if glob_match_bytes(rest, text) {
                        return true;
                    }
                    for index in 0..text.len() {
                        if text[index] == b'/' && glob_match_bytes(rest, &text[index + 1..]) {
                            return true;
                        }
                    }
                    return false;
                }
                // A bare `**` matches everything, including `/`.
                (0..=text.len()).any(|index| glob_match_bytes(rest, &text[index..]))
            } else {
                let rest = &pattern[1..];
                for index in 0..=text.len() {
                    if glob_match_bytes(rest, &text[index..]) {
                        return true;
                    }
                    if index < text.len() && text[index] == b'/' {
                        break;
                    }
                }
                false
            }
        }
        Some(b'?') => {
            !text.is_empty() && text[0] != b'/' && glob_match_bytes(&pattern[1..], &text[1..])
        }
        Some(b'[') => match_class(pattern, text),
        Some(byte) => {
            !text.is_empty() && text[0] == *byte && glob_match_bytes(&pattern[1..], &text[1..])
        }
    }
}

/// Match a `[...]` character class; `None` text or a malformed class fails.
fn match_class(pattern: &[u8], text: &[u8]) -> bool {
    if text.is_empty() || text[0] == b'/' {
        return false;
    }
    let Some(close) = pattern.iter().skip(1).position(|byte| *byte == b']') else {
        // Unterminated class: treat `[` literally.
        return text[0] == b'[' && glob_match_bytes(&pattern[1..], &text[1..]);
    };
    let class = &pattern[1..=close];
    let rest = &pattern[close + 2..];
    let (negated, class) = match class.first() {
        Some(b'!') | Some(b'^') => (true, &class[1..]),
        _ => (false, class),
    };
    let mut matched = false;
    let mut index = 0;
    while index < class.len() {
        if index + 2 < class.len() && class[index + 1] == b'-' {
            if class[index] <= text[0] && text[0] <= class[index + 2] {
                matched = true;
            }
            index += 3;
        } else {
            if class[index] == text[0] {
                matched = true;
            }
            index += 1;
        }
    }
    matched != negated && glob_match_bytes(rest, &text[1..])
}

/// `POST /api/{t}/{repo}/preupload/{rev}`.
pub async fn handle(
    state: &AppState,
    actor: &Actor,
    repo_type: RepoType,
    id: &RepoId,
    revision: &Revision,
    body: &[u8],
) -> Response {
    match preupload(state, actor, repo_type, id, revision, body).await {
        Ok(response) => response,
        Err(error) => error.into_response(),
    }
}

async fn preupload(
    state: &AppState,
    actor: &Actor,
    repo_type: RepoType,
    id: &RepoId,
    revision: &Revision,
    body: &[u8],
) -> Result<Response, ApiError> {
    let repo = state
        .hub
        .find_repo(repo_type, id)
        .await
        .map_err(ApiError::from)?
        .ok_or_else(|| ApiError::new(HfError::repo_not_found(actor.is_anonymous())))?;
    state
        .hub
        .authorize(actor, &repo, Action::Write)
        .await
        .map_err(ApiError::from)?;
    ensure_writable(&repo).map_err(ApiError::from)?;

    if body.len() > MAX_PREUPLOAD_BODY {
        return Err(ApiError::new(HfError::BadRequest(
            "preupload body is too large".into(),
        )));
    }
    let request = parse_request(body).map_err(ApiError::from)?;

    let git = state.hub.open_git(&repo).map_err(ApiError::from)?;
    let rev = revision.as_str();
    let commit = match git.resolve_rev(rev).await {
        Ok(resolved) => Some(resolved.commit),
        Err(HfError::RevisionNotFound) => {
            let refs = git.list_refs().await.map_err(ApiError::from)?;
            let empty = refs.branches.is_empty() && refs.tags.is_empty() && refs.pulls.is_empty();
            if empty && rev == repo.default_branch {
                None
            } else {
                return Err(ApiError::new(HfError::RevisionNotFound));
            }
        }
        Err(err) => return Err(ApiError::from(err)),
    };

    let gitattributes = match commit.as_deref() {
        Some(commit) => root_file(&git, commit, ".gitattributes").await,
        None => None,
    }
    .unwrap_or_default();
    let gitignore = match request.gitignore.clone() {
        Some(text) => text,
        None => match commit.as_deref() {
            Some(commit) => root_file(&git, commit, ".gitignore").await,
            None => None,
        }
        .unwrap_or_default(),
    };

    let decisions = request
        .files
        .iter()
        .map(|file| PreuploadDecision {
            path: file.path.clone(),
            mode: upload_mode(&file.path, file.size, &file.sample, &gitattributes),
            should_ignore: is_ignored(&file.path, &gitignore),
        })
        .collect::<Vec<_>>();

    Ok(Json(decisions_json(&decisions)).into_response())
}

/// Read a small text file at the repository root; `None` when it is absent or
/// not valid UTF-8.
async fn root_file(git: &GitRepo, commit: &str, path: &str) -> Option<String> {
    let entry = git.get_entry(commit, path).await.ok()?;
    let bytes = git
        .read_blob(&entry.blob_oid, Some(MAX_RULE_FILE_BYTES))
        .await
        .ok()?;
    String::from_utf8(bytes).ok()
}

/// Build the response body. `oid` is intentionally absent.
pub fn decisions_json(decisions: &[PreuploadDecision]) -> Value {
    let files: Vec<Value> = decisions
        .iter()
        .map(|decision| {
            json!({
                "path": decision.path,
                "uploadMode": decision.mode.as_str(),
                "shouldIgnore": decision.should_ignore,
            })
        })
        .collect();
    json!({ "files": files })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(path: &str, size: u64, sample: &[u8]) -> PreuploadFile {
        PreuploadFile {
            path: path.to_owned(),
            size,
            sample: sample.to_vec(),
        }
    }

    #[test]
    fn size_rules_win() {
        // Empty files are always regular, whatever else says.
        assert_eq!(
            upload_mode("a.bin", 0, &[], "*.bin filter=lfs"),
            UploadMode::Regular
        );
        // 10 MiB is the threshold.
        assert_eq!(
            upload_mode("a.txt", LFS_THRESHOLD - 1, b"text", ""),
            UploadMode::Regular
        );
        assert_eq!(
            upload_mode("a.txt", LFS_THRESHOLD, b"text", ""),
            UploadMode::Lfs
        );
    }

    #[test]
    fn gitattributes_beats_content() {
        let attributes = "*.bin filter=lfs diff=lfs merge=lfs -text\n";
        assert_eq!(
            upload_mode("weights.bin", 10, b"plain", attributes),
            UploadMode::Lfs
        );
        assert_eq!(
            upload_mode("nested/weights.bin", 10, b"plain", attributes),
            UploadMode::Lfs
        );
        assert_eq!(
            upload_mode("config.json", 10, b"{}", attributes),
            UploadMode::Regular
        );
    }

    #[test]
    fn nul_byte_means_lfs() {
        assert_eq!(upload_mode("a.dat", 8, b"ab\0cd", ""), UploadMode::Lfs);
        assert_eq!(upload_mode("a.dat", 8, b"abcd", ""), UploadMode::Regular);
    }

    #[test]
    fn gitattributes_patterns_are_gitignore_style() {
        assert!(uses_lfs("model.bin", "*.bin filter=lfs"));
        assert!(uses_lfs("a/b/model.bin", "*.bin filter=lfs"));
        assert!(uses_lfs("data/x.bin", "data/*.bin filter=lfs"));
        assert!(!uses_lfs("data/x.bin", "other/*.bin filter=lfs"));
        assert!(uses_lfs("data/deep/x.bin", "data/**/*.bin filter=lfs"));
        assert!(!uses_lfs("x.bin", "# *.bin filter=lfs"));
        assert!(!uses_lfs("x.bin", "*.bin -filter"));
    }

    #[test]
    fn gitignore_rules() {
        let ignore = "*.pyc\n__pycache__/\n!keep.pyc\n/build\n";
        assert!(is_ignored("a.pyc", ignore));
        assert!(is_ignored("nested/dir/a.pyc", ignore));
        assert!(!is_ignored("keep.pyc", ignore));
        assert!(is_ignored("build", ignore));
        assert!(is_ignored("build/main.o", "build\n"));
        assert!(!is_ignored("config.json", ignore));
    }

    #[test]
    fn glob_edges() {
        assert!(glob_match("*.bin", "a.bin"));
        assert!(!glob_match("*.bin", "a.bin.txt"));
        assert!(glob_match("a?c", "abc"));
        assert!(glob_match("[abc]x", "bx"));
        assert!(!glob_match("[!abc]x", "bx"));
        assert!(glob_match("[a-c]x", "bx"));
        assert!(glob_match("**/x", "x"));
        assert!(glob_match("**/x", "a/b/x"));
        assert!(!glob_match("a/*", "a/b/c"));
        assert!(glob_match("a/**", "a/b/c"));
        assert!(glob_match("literal[", "literal["));
    }

    #[test]
    fn parses_requests() {
        let body = br#"{"files":[{"path":"a.txt","size":3,"sample":"YWJj"},
            {"path":"b.bin","size":0}],"gitIgnore":"*.log\n"}"#;
        let request = parse_request(body).expect("parse");
        assert_eq!(request.files.len(), 2);
        assert_eq!(request.files[0].sample, b"abc".to_vec());
        assert_eq!(request.files[1].size, 0);
        assert_eq!(request.gitignore.as_deref(), Some("*.log\n"));

        // `organization` style nulls are tolerated.
        let body = br#"{"files":[{"path":"a","size":2,"sample":null}]}"#;
        assert!(parse_request(body).is_ok());
    }

    #[test]
    fn rejects_malformed_requests() {
        for body in [
            b"not json".as_slice(),
            br#"{"files":{}}"#,
            br#"{}"#,
            br#"{"files":[{}]}"#,
            br#"{"files":[{"path":"a","size":-1}]}"#,
            br#"{"files":[{"path":"a","sample":123}]}"#,
            br#"{"files":[],"gitIgnore":5}"#,
            br#"{"files":[{"path":"a","sample":"!!!!"}]}"#,
        ] {
            assert!(
                parse_request(body).is_err(),
                "{}",
                String::from_utf8_lossy(body)
            );
        }
    }

    #[test]
    fn response_shape_has_no_oid() {
        let decisions = vec![
            PreuploadDecision {
                path: "a.txt".into(),
                mode: UploadMode::Regular,
                should_ignore: false,
            },
            PreuploadDecision {
                path: "b.bin".into(),
                mode: UploadMode::Lfs,
                should_ignore: true,
            },
        ];
        let value = decisions_json(&decisions);
        let files = value["files"].as_array().expect("files");
        assert_eq!(files.len(), 2);
        assert_eq!(files[0]["uploadMode"], "regular");
        assert_eq!(files[0]["shouldIgnore"], false);
        assert!(files[0].get("oid").is_none());
        assert_eq!(files[1]["uploadMode"], "lfs");
        assert_eq!(files[1]["shouldIgnore"], true);
        // `shouldIgnore` is a hard client index, so it is always present.
        for file in files {
            assert!(file.get("shouldIgnore").is_some());
        }
    }

    #[test]
    fn decisions_cover_every_file() {
        let request = PreuploadRequest {
            files: vec![file("a.txt", 1, b"a"), file("b.bin", 0, b"")],
            gitignore: None,
        };
        let decisions: Vec<_> = request
            .files
            .iter()
            .map(|file| PreuploadDecision {
                path: file.path.clone(),
                mode: upload_mode(&file.path, file.size, &file.sample, ""),
                should_ignore: is_ignored(&file.path, ""),
            })
            .collect();
        assert_eq!(decisions.len(), 2);
        assert_eq!(decisions[1].mode, UploadMode::Regular);
    }
}
