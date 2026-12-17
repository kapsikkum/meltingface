//! `paths-info`: `POST /api/{t}/{repo}/paths-info/{rev}`.
//!
//! `get_paths_info` (api-compat §4) posts an **form-encoded** body — `paths`
//! repeated plus `expand` — and expects the same `RepoFile`/`RepoFolder`
//! objects as the tree endpoint. Unknown paths are silently omitted: a 404 for
//! one path would break `create_commit`'s copy operations and
//! `HfFileSystem.info`.
//!
//! JSON is accepted as well (no client line sends it) because it costs a few
//! lines and makes the endpoint easy to poke at by hand.

use axum::response::{IntoResponse, Response};
use axum::Json;
use meltingface_auth::Actor;
use meltingface_core::{HfError, RepoId, RepoType, Revision};

use crate::error::ApiError;
use crate::state::AppState;
use crate::tree::{entry_json, open_for_read};
use crate::util::{percent_decode, query_value, truthy};

/// Parsed `paths-info` request body.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct PathsRequest {
    /// Paths to look up, in request order.
    pub paths: Vec<String>,
    /// `expand=true`; accepted and ignored (`lastCommit` is optional).
    pub expand: bool,
}

/// Split an `application/x-www-form-urlencoded` body, decoding `%XX` and `+`.
pub fn form_pairs(body: &str) -> Vec<(String, String)> {
    body.split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            (decode_form(key), decode_form(value))
        })
        .collect()
}

fn decode_form(input: &str) -> String {
    percent_decode(&input.replace('+', " "))
}

/// Parse the request body: form-encoded by default, JSON when it looks like it.
pub fn parse_request(body: &[u8]) -> Result<PathsRequest, ApiError> {
    let text = String::from_utf8_lossy(body);
    let trimmed = text.trim_start();
    if trimmed.starts_with('{') {
        return parse_json(trimmed);
    }

    let pairs = form_pairs(&text);
    let mut request = PathsRequest {
        paths: pairs
            .iter()
            .filter(|(key, _)| key == "paths" || key == "paths[]")
            .flat_map(|(_, value)| split_values(value))
            .collect(),
        expand: false,
    };
    if let Some(value) = query_value(&pairs, "expand") {
        request.expand = truthy(value);
    }
    Ok(request)
}

/// `requests` may serialise a list either repeated or comma-joined.
fn split_values(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .map(str::to_owned)
        .collect()
}

fn parse_json(text: &str) -> Result<PathsRequest, ApiError> {
    let value: serde_json::Value = serde_json::from_str(text)
        .map_err(|_| ApiError::new(HfError::BadRequest("invalid JSON body".into())))?;
    let object = value
        .as_object()
        .ok_or_else(|| ApiError::new(HfError::BadRequest("invalid JSON body".into())))?;
    let paths = match object.get("paths") {
        Some(serde_json::Value::Array(items)) => items
            .iter()
            .filter_map(|item| item.as_str())
            .map(str::to_owned)
            .collect(),
        Some(serde_json::Value::String(path)) => vec![path.clone()],
        Some(_) => return Err(ApiError::new(HfError::BadRequest("invalid paths".into()))),
        None => Vec::new(),
    };
    let expand = match object.get("expand") {
        Some(serde_json::Value::Bool(flag)) => *flag,
        Some(serde_json::Value::String(text)) => truthy(text),
        _ => false,
    };
    Ok(PathsRequest { paths, expand })
}

/// Handle `paths-info`; failures become [`ApiError`] responses.
pub async fn handle(
    state: &AppState,
    actor: &Actor,
    repo_type: RepoType,
    id: &RepoId,
    revision: &Revision,
    body: &[u8],
) -> Response {
    match info(state, actor, repo_type, id, revision, body).await {
        Ok(response) => response,
        Err(error) => error.into_response(),
    }
}

async fn info(
    state: &AppState,
    actor: &Actor,
    repo_type: RepoType,
    id: &RepoId,
    revision: &Revision,
    body: &[u8],
) -> Result<Response, ApiError> {
    let request = parse_request(body)?;
    let git = open_for_read(state, actor, repo_type, id).await?;
    let resolved = git
        .resolve_rev(revision.as_str())
        .await
        .map_err(ApiError::from)?;

    let mut items = Vec::with_capacity(request.paths.len());
    for path in &request.paths {
        match git.get_entry(&resolved.commit, path).await {
            Ok(entry) => items.push(entry_json(&entry)),
            // Unknown paths are omitted, not 404s.
            Err(HfError::EntryNotFound) => continue,
            Err(error) => return Err(ApiError::from(error)),
        }
    }
    Ok(Json(serde_json::Value::Array(items)).into_response())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_form_body() {
        let request =
            parse_request(b"paths=README.md&paths=dir%2Fsub&expand=false").expect("request");
        assert_eq!(request.paths, vec!["README.md", "dir/sub"]);
        assert!(!request.expand);
    }

    #[test]
    fn form_decodes_plus_and_unicode() {
        let request = parse_request(b"paths=a+b.txt&paths=caf%C3%A9.txt").expect("request");
        assert_eq!(request.paths, vec!["a b.txt", "caf\u{e9}.txt"]);
    }

    #[test]
    fn expand_forms() {
        for (body, expected) in [
            (&b"paths=x&expand=true"[..], true),
            (&b"paths=x&expand=True"[..], true),
            (&b"paths=x&expand=false"[..], false),
            (&b"paths=x"[..], false),
        ] {
            let request = parse_request(body).expect("request");
            assert_eq!(
                request.expand,
                expected,
                "{}",
                String::from_utf8_lossy(body)
            );
        }
    }

    #[test]
    fn parses_json_body() {
        let request = parse_request(br#"{"paths": ["a", "b"], "expand": true}"#).expect("request");
        assert_eq!(request.paths, vec!["a", "b"]);
        assert!(request.expand);
        assert!(parse_request(br#"{"paths": 3}"#).is_err());
        assert!(parse_request(b"not json").expect("form").paths.is_empty());
    }

    #[test]
    fn empty_body_lists_nothing() {
        assert_eq!(
            parse_request(b"").expect("request"),
            PathsRequest::default()
        );
    }
}
