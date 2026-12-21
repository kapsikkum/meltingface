//! `tree`: `GET /api/{t}/{repo}/tree/{rev}[/{path}]`.
//!
//! `list_repo_tree` is a bare JSON array of `RepoFile`/
//! `RepoFolder` items, paginated with a GitHub-style **absolute**
//! `Link: <...>; rel="next"` — 0.x hands that URL straight to `requests`, so a
//! relative URL fails. `list_repo_files` is `recursive=true` filtered to files.
//!
//! `type`, `path` and `oid` are hard indexes client-side; `size` is mandatory
//! for files only, and `lfs` (when present) needs `oid`, `size` and
//! `pointerSize`. `xetHash` is never sent: it seeds the client's on-disk tree
//! cache and, with `hf_xet`, switches downloads to the Xet path.
//!
//! `lastCommit` (`expand=true`) is optional and read with `.get`, so it is
//! omitted here: it would cost one git log walk per entry.

use axum::response::{IntoResponse, Response};
use axum::Json;
use http::header::HeaderName;
use http::Uri;
use meltingface_auth::{Action, Actor};
use meltingface_core::{HfError, RepoId, RepoType, Revision};
use meltingface_git::{EntryKind, GitRepo, TreeEntry};

use crate::error::{header_value, ApiError, X_REPO_COMMIT};
use crate::state::AppState;
use crate::util::{query_pairs, query_value, truthy};

/// Page size when the client sends no `limit` (`list_repo_tree` follows).
pub const DEFAULT_TREE_LIMIT: usize = 1000;
/// Largest page the tree endpoint will serve.
pub const MAX_TREE_LIMIT: usize = 1000;

/// Look up the repo, authorize a read, and open its git handle.
///
/// Shared by `tree`, `paths-info`, `refs` and `commits`: all four are
/// read-only views of the same bare repository.
pub(crate) async fn open_for_read(
    state: &AppState,
    actor: &Actor,
    repo_type: RepoType,
    id: &RepoId,
) -> Result<GitRepo, ApiError> {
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
    state.hub.open_git(&repo).map_err(ApiError::from)
}

/// Cursor/limit pagination as used by `tree` and `commits`.
///
/// HF's cursor is opaque; the client only echoes the URL back, so the cursor is
/// the plain offset into the listing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Page {
    /// Number of items to skip.
    pub offset: usize,
    /// Maximum number of items to return.
    pub limit: usize,
}

impl Page {
    /// Parse `cursor` and `limit` from a raw query string.
    pub(crate) fn parse(
        query: Option<&str>,
        default_limit: usize,
        max_limit: usize,
    ) -> Result<Self, ApiError> {
        let pairs = query_pairs(query);
        let limit = match query_value(&pairs, "limit") {
            Some(raw) => raw
                .trim()
                .parse::<usize>()
                .map_err(|_| ApiError::new(HfError::BadRequest("invalid limit".into())))?
                .clamp(1, max_limit),
            None => default_limit.min(max_limit),
        };
        let offset = match query_value(&pairs, "cursor") {
            Some(raw) => raw
                .trim()
                .parse::<usize>()
                .map_err(|_| ApiError::new(HfError::BadRequest("invalid cursor".into())))?,
            None => 0,
        };
        Ok(Self { offset, limit })
    }
}

/// Absolute `next` URL: the original query with `cursor`/`limit`/`p` replaced.
///
/// The URL is prefixed with `public_url` because clients request it verbatim;
/// the effective page size is written back so paging stays consistent after a
/// clamp.
pub(crate) fn next_link(
    public_url: &str,
    path: &str,
    query: Option<&str>,
    cursor: usize,
    limit: usize,
) -> String {
    let mut params: Vec<String> = query
        .map(|query| query.split('&'))
        .into_iter()
        .flatten()
        .filter(|pair| !pair.is_empty())
        .filter(|pair| {
            let key = pair.split('=').next().unwrap_or(pair);
            key != "cursor" && key != "limit" && key != "p"
        })
        .map(str::to_owned)
        .collect();
    params.push(format!("limit={limit}"));
    params.push(format!("cursor={cursor}"));
    format!("{public_url}{path}?{}", params.join("&"))
}

/// Insert a single-line header when it is valid ASCII.
pub(crate) fn insert_header(response: &mut Response, name: HeaderName, value: &str) {
    if let Some(value) = header_value(value) {
        response.headers_mut().insert(name, value);
    }
}

/// JSON for one tree entry: `RepoFile` when `type == "file"`, else `RepoFolder`.
///
/// `size` is the real content size (the LFS size for pointers) while
/// `lfs.pointerSize` is the pointer blob size, matching what the client's
/// `snapshot_download` expects.
pub fn entry_json(entry: &TreeEntry) -> serde_json::Value {
    let directory = entry.kind == EntryKind::Directory;
    let mut map = serde_json::Map::new();
    map.insert(
        "type".into(),
        if directory { "directory" } else { "file" }.into(),
    );
    map.insert("oid".into(), entry.blob_oid.as_str().into());
    map.insert("path".into(), entry.path.as_str().into());
    if !directory {
        let mut size = entry.size;
        if let Some(pointer) = &entry.lfs {
            size = pointer.size();
            map.insert(
                "lfs".into(),
                serde_json::json!({
                    "oid": pointer.oid().as_str(),
                    "size": pointer.size(),
                    "pointerSize": entry.size,
                }),
            );
        }
        map.insert("size".into(), size.into());
    }
    serde_json::Value::Object(map)
}

/// The bare JSON array both `tree` and `paths-info` return.
pub fn items_json(entries: &[TreeEntry]) -> serde_json::Value {
    serde_json::Value::Array(entries.iter().map(entry_json).collect())
}

/// Handle `tree`; failures become [`ApiError`] responses.
pub async fn handle(
    state: &AppState,
    actor: &Actor,
    repo_type: RepoType,
    id: &RepoId,
    revision: &Revision,
    path: &str,
    uri: &Uri,
) -> Response {
    match list(state, actor, repo_type, id, revision, path, uri).await {
        Ok(response) => response,
        Err(error) => error.into_response(),
    }
}

async fn list(
    state: &AppState,
    actor: &Actor,
    repo_type: RepoType,
    id: &RepoId,
    revision: &Revision,
    path: &str,
    uri: &Uri,
) -> Result<Response, ApiError> {
    let git = open_for_read(state, actor, repo_type, id).await?;
    let resolved = git
        .resolve_rev(revision.as_str())
        .await
        .map_err(ApiError::from)?;
    let pairs = query_pairs(uri.query());
    let recursive = query_value(&pairs, "recursive").is_some_and(truthy);
    let page = Page::parse(uri.query(), DEFAULT_TREE_LIMIT, MAX_TREE_LIMIT)?;

    let entries = if path.is_empty() {
        git.list_tree_at_commit(&resolved.commit, "", recursive)
            .await
            .map_err(ApiError::from)?
    } else {
        // `list_tree_at_commit` yields a single entry for a file; look the path up
        // first so a missing path is `EntryNotFound` instead of an empty array.
        match git.get_entry_at_commit(&resolved.commit, path).await {
            Ok(entry) if entry.kind == EntryKind::Directory => git
                .list_tree_at_commit(&resolved.commit, path, recursive)
                .await
                .map_err(ApiError::from)?,
            Ok(entry) => vec![entry],
            Err(error) => return Err(ApiError::from(error)),
        }
    };

    let total = entries.len();
    let start = page.offset.min(total);
    let end = start.saturating_add(page.limit).min(total);
    let mut response = Json(items_json(&entries[start..end])).into_response();
    response.headers_mut().insert(
        HeaderName::from_static(X_REPO_COMMIT),
        header_value(&resolved.commit).expect("commit ids are ASCII"),
    );
    if end < total {
        let link = format!(
            "<{}>; rel=\"next\"",
            next_link(&state.public_url, uri.path(), uri.query(), end, page.limit)
        );
        insert_header(&mut response, HeaderName::from_static("link"), &link);
    }
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;
    use meltingface_store::{LfsPointer, Oid};

    fn file(path: &str, size: u64) -> TreeEntry {
        TreeEntry {
            path: path.into(),
            kind: EntryKind::File,
            blob_oid: "b".repeat(40),
            size,
            lfs: None,
        }
    }

    fn folder(path: &str) -> TreeEntry {
        TreeEntry {
            path: path.into(),
            kind: EntryKind::Directory,
            blob_oid: "c".repeat(40),
            size: 0,
            lfs: None,
        }
    }

    #[test]
    fn file_shape() {
        let value = entry_json(&file("config.json", 554));
        assert_eq!(value["type"], "file");
        assert_eq!(value["path"], "config.json");
        assert_eq!(value["size"], 554);
        assert_eq!(value["oid"], "b".repeat(40));
        assert!(value.get("lfs").is_none());
        assert!(value.get("xetHash").is_none());
    }

    #[test]
    fn folder_shape() {
        let value = entry_json(&folder("checkpoints"));
        assert_eq!(value["type"], "directory");
        assert_eq!(value["path"], "checkpoints");
        assert_eq!(value["oid"], "c".repeat(40));
        assert!(value.get("size").is_none());
    }

    #[test]
    fn lfs_shape() {
        let entry = TreeEntry {
            path: "model.safetensors".into(),
            kind: EntryKind::File,
            blob_oid: "b".repeat(40),
            size: 134,
            lfs: Some(LfsPointer::new(
                Oid::from_hex("a".repeat(64)).expect("oid"),
                548_123_560,
            )),
        };
        let value = entry_json(&entry);
        assert_eq!(value["type"], "file");
        assert_eq!(value["size"], 548_123_560);
        assert_eq!(value["lfs"]["oid"], "a".repeat(64));
        assert_eq!(value["lfs"]["size"], 548_123_560);
        assert_eq!(value["lfs"]["pointerSize"], 134);
    }

    #[test]
    fn array_shape() {
        let value = items_json(&[file("a.txt", 1), folder("dir")]);
        let items = value.as_array().expect("array");
        assert_eq!(items.len(), 2);
        assert_eq!(items[1]["type"], "directory");
    }

    #[test]
    fn pagination_defaults_and_clamps() {
        let page = Page::parse(None, DEFAULT_TREE_LIMIT, MAX_TREE_LIMIT).expect("page");
        assert_eq!(page.offset, 0);
        assert_eq!(page.limit, DEFAULT_TREE_LIMIT);
        let page = Page::parse(Some("limit=999999"), 1000, 1000).expect("page");
        assert_eq!(page.limit, 1000);
        let page = Page::parse(Some("limit=0"), 1000, 1000).expect("page");
        assert_eq!(page.limit, 1);
        let page = Page::parse(Some("cursor=17&limit=5"), 1000, 1000).expect("page");
        assert_eq!(page.offset, 17);
        assert_eq!(page.limit, 5);
        assert!(Page::parse(Some("cursor=nope"), 1000, 1000).is_err());
    }

    #[test]
    fn next_link_is_absolute_and_replaces_cursor() {
        let link = next_link(
            "http://127.0.0.1:8080",
            "/api/models/acme/tiny/tree/main",
            Some("recursive=true&limit=99999&cursor=0"),
            1000,
            1000,
        );
        assert_eq!(
            link,
            "http://127.0.0.1:8080/api/models/acme/tiny/tree/main?recursive=true&limit=1000&cursor=1000"
        );
        let link = next_link("http://h", "/api/models/m/tree/main", None, 1000, 1000);
        assert_eq!(
            link,
            "http://h/api/models/m/tree/main?limit=1000&cursor=1000"
        );
        // A `p` page parameter must not survive into the cursor URL.
        let link = next_link(
            "http://h",
            "/api/models/m/commits/main",
            Some("p=2&limit=50"),
            100,
            50,
        );
        assert_eq!(
            link,
            "http://h/api/models/m/commits/main?limit=50&cursor=100"
        );
    }
}
