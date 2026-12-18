//! `refs`: `GET /api/{t}/{repo}/refs[?include_prs=1]`.
//!
//! `list_repo_refs` (api-compat §5.1) indexes `branches`, `tags` and `converts`
//! unconditionally, so all three are always present; `converts` is unused and
//! stays `[]`. `pullRequests` is read only when the caller asked with
//! `include_prs=1`, so it is emitted only then. Every element needs `name`,
//! `ref` and `targetCommit`.

use axum::response::{IntoResponse, Response};
use axum::Json;
use meltingface_auth::Actor;
use meltingface_core::{RepoId, RepoType};
use meltingface_git::Refs;

use crate::error::ApiError;
use crate::state::AppState;
use crate::tree::open_for_read;
use crate::util::{query_pairs, query_value, truthy};

fn git_ref(name: &str, full_ref: &str, target: &str) -> serde_json::Value {
    serde_json::json!({
        "name": name,
        "ref": full_ref,
        "targetCommit": target,
    })
}

/// Build the `GitRefs` JSON object from git's reference listing.
pub fn refs_json(refs: &Refs, include_prs: bool) -> serde_json::Value {
    let branches: Vec<serde_json::Value> = refs
        .branches
        .iter()
        .map(|(name, target)| git_ref(name, &format!("refs/heads/{name}"), target))
        .collect();
    let tags: Vec<serde_json::Value> = refs
        .tags
        .iter()
        .map(|(name, target)| git_ref(name, &format!("refs/tags/{name}"), target))
        .collect();

    let mut map = serde_json::Map::new();
    map.insert("branches".into(), serde_json::Value::Array(branches));
    map.insert("converts".into(), serde_json::Value::Array(Vec::new()));
    map.insert("tags".into(), serde_json::Value::Array(tags));
    if include_prs {
        let pulls: Vec<serde_json::Value> = refs
            .pulls
            .iter()
            // Git reports full names (`refs/pr/1`); HF uses the same string for
            // both `name` and `ref`.
            .map(|(name, target)| git_ref(name, name, target))
            .collect();
        map.insert("pullRequests".into(), serde_json::Value::Array(pulls));
    }
    serde_json::Value::Object(map)
}

/// Handle `refs`; failures become [`ApiError`] responses.
pub async fn handle(
    state: &AppState,
    actor: &Actor,
    repo_type: RepoType,
    id: &RepoId,
    query: Option<&str>,
) -> Response {
    match refs(state, actor, repo_type, id, query).await {
        Ok(response) => response,
        Err(error) => error.into_response(),
    }
}

async fn refs(
    state: &AppState,
    actor: &Actor,
    repo_type: RepoType,
    id: &RepoId,
    query: Option<&str>,
) -> Result<Response, ApiError> {
    let git = open_for_read(state, actor, repo_type, id).await?;
    let refs = git.list_refs().await.map_err(ApiError::from)?;
    let pairs = query_pairs(query);
    let include_prs = query_value(&pairs, "include_prs").is_some_and(truthy);
    Ok(Json(refs_json(&refs, include_prs)).into_response())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Refs {
        Refs {
            branches: vec![
                ("dev/feature".into(), "a".repeat(40)),
                ("main".into(), "b".repeat(40)),
            ],
            tags: vec![("v1".into(), "c".repeat(40))],
            pulls: vec![("refs/pr/1".into(), "d".repeat(40))],
        }
    }

    #[test]
    fn shape_without_prs() {
        let value = refs_json(&sample(), false);
        let branches = value["branches"].as_array().expect("branches");
        assert_eq!(branches.len(), 2);
        assert_eq!(branches[1]["name"], "main");
        assert_eq!(branches[1]["ref"], "refs/heads/main");
        assert_eq!(branches[1]["targetCommit"], "b".repeat(40));
        assert_eq!(branches[0]["ref"], "refs/heads/dev/feature");
        assert_eq!(value["tags"][0]["name"], "v1");
        assert_eq!(value["tags"][0]["ref"], "refs/tags/v1");
        assert!(value["converts"].as_array().expect("converts").is_empty());
        assert!(value.get("pullRequests").is_none());
    }

    #[test]
    fn shape_with_prs() {
        let value = refs_json(&sample(), true);
        let pulls = value["pullRequests"].as_array().expect("pullRequests");
        assert_eq!(pulls.len(), 1);
        assert_eq!(pulls[0]["name"], "refs/pr/1");
        assert_eq!(pulls[0]["ref"], "refs/pr/1");
        assert_eq!(pulls[0]["targetCommit"], "d".repeat(40));
    }

    #[test]
    fn empty_repo_still_has_mandatory_keys() {
        let value = refs_json(&Refs::default(), false);
        assert!(value["branches"].as_array().expect("branches").is_empty());
        assert!(value["tags"].as_array().expect("tags").is_empty());
        assert_eq!(value["converts"], serde_json::json!([]));
    }
}
