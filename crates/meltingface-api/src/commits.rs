//! `commits`: `GET /api/{t}/{repo}/commits/{rev}`.
//!
//! `list_repo_commits` (api-compat §5.2) pages with the same absolute
//! `Link: rel="next"` rule as `tree` and reads `id`, `authors[].user`, `date`,
//! `title` and `message` off every item; `formatted` is optional and only sent
//! when the request carries `expand[]=formatted` (the literal query key is
//! `expand[]`). Newest first.
//!
//! Paging accepts `p` (1-based page), `limit`, or the `cursor` URL parameter
//! this module emits, mirroring what HF serves.

use axum::response::{IntoResponse, Response};
use axum::Json;
use http::header::HeaderName;
use http::Uri;
use meltingface_auth::Actor;
use meltingface_core::{HfError, RepoId, RepoType, Revision};
use meltingface_git::CommitInfo;

use crate::error::ApiError;
use crate::state::AppState;
use crate::tree::{insert_header, next_link, open_for_read};
use crate::util::{iso8601, query_pairs, query_value, query_values};

/// Page size when the client sends no `limit`.
pub const DEFAULT_COMMIT_LIMIT: usize = 50;
/// Largest commit page the endpoint serves.
pub const MAX_COMMIT_LIMIT: usize = 100;

/// One resolved page request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CommitPage {
    /// Commits to skip from the tip.
    skip: usize,
    /// Commits to return.
    limit: usize,
}

impl CommitPage {
    fn parse(query: Option<&str>) -> Result<Self, ApiError> {
        let pairs = query_pairs(query);
        let limit = match query_value(&pairs, "limit") {
            Some(raw) => raw
                .trim()
                .parse::<usize>()
                .map_err(|_| ApiError::new(HfError::BadRequest("invalid limit".into())))?
                .clamp(1, MAX_COMMIT_LIMIT),
            None => DEFAULT_COMMIT_LIMIT,
        };
        let skip = if let Some(raw) = query_value(&pairs, "p") {
            let page = raw
                .trim()
                .parse::<usize>()
                .map_err(|_| ApiError::new(HfError::BadRequest("invalid page".into())))?;
            page.saturating_sub(1).saturating_mul(limit)
        } else if let Some(raw) = query_value(&pairs, "cursor") {
            raw.trim()
                .parse::<usize>()
                .map_err(|_| ApiError::new(HfError::BadRequest("invalid cursor".into())))?
        } else {
            0
        };
        Ok(Self { skip, limit })
    }
}

/// JSON for one commit.
///
/// `formatted` is only included when `formatted` is set; HF serves HTML there
/// and clients read it with `.get`, so the plain text is enough.
pub fn commit_json(commit: &CommitInfo, formatted: bool) -> serde_json::Value {
    let mut map = serde_json::Map::new();
    map.insert("id".into(), commit.sha.as_str().into());
    map.insert(
        "authors".into(),
        serde_json::Value::Array(vec![serde_json::json!({ "user": commit.author_name })]),
    );
    map.insert("date".into(), iso8601(commit.time).into());
    map.insert("title".into(), commit.title.as_str().into());
    map.insert("message".into(), commit.message.as_str().into());
    if formatted {
        map.insert(
            "formatted".into(),
            serde_json::json!({
                "title": commit.title.as_str(),
                "message": commit.message.as_str(),
            }),
        );
    }
    serde_json::Value::Object(map)
}

/// The bare JSON array of commits.
pub fn commits_json(commits: &[CommitInfo], formatted: bool) -> serde_json::Value {
    serde_json::Value::Array(
        commits
            .iter()
            .map(|commit| commit_json(commit, formatted))
            .collect(),
    )
}

/// `expand[]=formatted` (also accepts a bare `expand`).
fn wants_formatted(pairs: &[(String, String)]) -> bool {
    let mut values = query_values(pairs, "expand[]");
    values.extend(query_values(pairs, "expand"));
    values
        .iter()
        .flat_map(|value| value.split(','))
        .any(|value| value.trim().eq_ignore_ascii_case("formatted"))
}

/// Handle `commits`; failures become [`ApiError`] responses.
pub async fn handle(
    state: &AppState,
    actor: &Actor,
    repo_type: RepoType,
    id: &RepoId,
    revision: &Revision,
    uri: &Uri,
) -> Response {
    match commits(state, actor, repo_type, id, revision, uri).await {
        Ok(response) => response,
        Err(error) => error.into_response(),
    }
}

async fn commits(
    state: &AppState,
    actor: &Actor,
    repo_type: RepoType,
    id: &RepoId,
    revision: &Revision,
    uri: &Uri,
) -> Result<Response, ApiError> {
    let git = open_for_read(state, actor, repo_type, id).await?;
    let resolved = git
        .resolve_rev(revision.as_str())
        .await
        .map_err(ApiError::from)?;
    let page = CommitPage::parse(uri.query())?;
    let pairs = query_pairs(uri.query());
    let formatted = wants_formatted(&pairs);

    // Fetch one extra row to know whether a `next` page exists.
    let mut commits = git
        .log(&resolved.commit, page.skip, page.limit + 1)
        .await
        .map_err(ApiError::from)?;
    let has_more = commits.len() > page.limit;
    commits.truncate(page.limit);

    let mut response = Json(commits_json(&commits, formatted)).into_response();
    if has_more {
        let link = format!(
            "<{}>; rel=\"next\"",
            next_link(
                &state.public_url,
                uri.path(),
                uri.query(),
                page.skip + page.limit,
                page.limit,
            )
        );
        insert_header(&mut response, HeaderName::from_static("link"), &link);
    }
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn commit(title: &str) -> CommitInfo {
        CommitInfo {
            sha: "a".repeat(40),
            parents: vec!["b".repeat(40)],
            author_name: "alice".into(),
            author_email: "alice@example.com".into(),
            time: 1_767_225_600,
            title: title.into(),
            message: format!("{title}\n\nbody"),
        }
    }

    #[test]
    fn commit_shape() {
        let value = commit_json(&commit("commit title"), false);
        assert_eq!(value["id"], "a".repeat(40));
        assert_eq!(value["authors"][0]["user"], "alice");
        assert_eq!(value["date"], "2026-01-01T00:00:00.000Z");
        assert_eq!(value["title"], "commit title");
        assert_eq!(value["message"], "commit title\n\nbody");
        assert!(value.get("formatted").is_none());
    }

    #[test]
    fn formatted_only_when_asked() {
        let value = commit_json(&commit("t"), true);
        assert_eq!(value["formatted"]["title"], "t");
        assert_eq!(value["formatted"]["message"], "t\n\nbody");
        let array = commits_json(&[commit("t")], false);
        assert!(array[0].get("formatted").is_none());
    }

    #[test]
    fn expand_key_is_literal_brackets() {
        let pairs = query_pairs(Some("expand%5B%5D=formatted"));
        assert!(wants_formatted(&pairs));
        let pairs = query_pairs(Some("expand=formatted"));
        assert!(wants_formatted(&pairs));
        let pairs = query_pairs(Some("expand=author"));
        assert!(!wants_formatted(&pairs));
        assert!(!wants_formatted(&[]));
    }

    #[test]
    fn page_parsing() {
        let page = CommitPage::parse(None).expect("page");
        assert_eq!((page.skip, page.limit), (0, DEFAULT_COMMIT_LIMIT));
        let page = CommitPage::parse(Some("p=2&limit=10")).expect("page");
        assert_eq!((page.skip, page.limit), (10, 10));
        let page = CommitPage::parse(Some("cursor=30&limit=10")).expect("page");
        assert_eq!((page.skip, page.limit), (30, 10));
        let page = CommitPage::parse(Some("limit=1000")).expect("page");
        assert_eq!(page.limit, MAX_COMMIT_LIMIT);
        assert!(CommitPage::parse(Some("p=zero")).is_err());
    }
}
