//! Branches and tags.
//!
//! * `POST /api/{t}/{repo}/branch/{branch}` with `{}` or
//!   `{"startingPoint": "<rev>"}`; `409` when the branch exists (`exist_ok`
//!   swallows it) and `400` for names such as `refs/pr/5`.
//! * `DELETE /api/{t}/{repo}/branch/{branch}`; `404` when it does not exist.
//! * `POST /api/{t}/{repo}/tag/{rev}` with `{"tag": "...", "message": "..."}`;
//!   the revision is in the path, the tag name in the body. `message` should
//!   become an annotated tag — this implementation writes a lightweight tag and
//!   ignores the message (reported as a known gap).
//! * `DELETE /api/{t}/{repo}/tag/{tag}`.
//!
//! Names are validated before they reach gix: `refs/...`, `HEAD` and trailing
//! slashes are refused with `400`, mirroring the HF Hub.

use axum::body::Body;
use axum::response::{IntoResponse, Response};
use axum::Json;
use meltingface_auth::Action;
use meltingface_core::{HfError, RepoId, RepoType, Revision};
use meltingface_db::Repo;
use meltingface_service::write_fence::WriteFence;
use meltingface_service::{ensure_writable, validate_branch_name, validate_tag_name};
use serde_json::{json, Value};
use tokio::sync::OwnedMutexGuard;

use crate::auth::AuthActor;
use crate::error::ApiError;
use crate::state::AppState;

/// Cap for the tiny JSON bodies of branch/tag creation.
pub const MAX_REF_BODY: usize = 64 * 1024;

/// `POST /api/{t}/{repo}/branch/{branch}`.
pub async fn create_branch(
    state: &AppState,
    actor: &AuthActor,
    repo_type: RepoType,
    id: &RepoId,
    branch: &str,
    body: Body,
) -> Response {
    match create_branch_inner(state, actor, repo_type, id, branch, body).await {
        Ok(response) => response,
        Err(error) => error.into_response(),
    }
}

async fn create_branch_inner(
    state: &AppState,
    actor: &AuthActor,
    repo_type: RepoType,
    id: &RepoId,
    branch: &str,
    body: Body,
) -> Result<Response, ApiError> {
    let repo = load(state, actor, repo_type, id, Action::Write).await?;
    validate_branch_name(branch).map_err(ApiError::from)?;

    let bytes = axum::body::to_bytes(body, MAX_REF_BODY)
        .await
        .map_err(|_| ApiError::new(HfError::BadRequest("request body is too large".into())))?;
    let start = parse_starting_point(&bytes)?;

    let (guard, repo, fence) = lock_for_write(state, actor, repo_type, id, &repo).await?;
    let start = start.unwrap_or_else(|| repo.default_branch.clone());
    let git = state.hub.open_git(&repo).map_err(ApiError::from)?;
    state
        .hub
        .recover_quota_publications(Some(&repo.id))
        .await
        .map_err(ApiError::from)?;
    let resolved = git.resolve_rev(&start).await.map_err(ApiError::from)?;
    let hub = state.hub.clone();
    let branch = branch.to_owned();
    tokio::spawn(async move {
        let _guard = guard;
        hub.publish_existing_tip(
            &repo,
            &git,
            &resolved.commit,
            git.create_branch_checked(&branch, &resolved.commit, fence.before_ref_update()),
        )
        .await
    })
    .await
    .map_err(|err| ApiError::from(HfError::Internal(err.into())))?
    .map_err(ApiError::from)?;
    Ok(Json(json!({})).into_response())
}

/// `DELETE /api/{t}/{repo}/branch/{branch}`.
pub async fn delete_branch(
    state: &AppState,
    actor: &AuthActor,
    repo_type: RepoType,
    id: &RepoId,
    branch: &str,
) -> Response {
    match delete_branch_inner(state, actor, repo_type, id, branch).await {
        Ok(response) => response,
        Err(error) => error.into_response(),
    }
}

async fn delete_branch_inner(
    state: &AppState,
    actor: &AuthActor,
    repo_type: RepoType,
    id: &RepoId,
    branch: &str,
) -> Result<Response, ApiError> {
    let repo = load(state, actor, repo_type, id, Action::Write).await?;
    validate_branch_name(branch).map_err(ApiError::from)?;
    let (guard, repo, fence) = lock_for_write(state, actor, repo_type, id, &repo).await?;
    let git = state.hub.open_git(&repo).map_err(ApiError::from)?;
    state
        .hub
        .recover_quota_publications(Some(&repo.id))
        .await
        .map_err(ApiError::from)?;
    let branch = branch.to_owned();
    tokio::spawn(async move {
        let _guard = guard;
        git.delete_branch_checked(&branch, fence.before_ref_update())
            .await
    })
    .await
    .map_err(|err| ApiError::from(HfError::Internal(err.into())))?
    .map_err(ApiError::from)?;
    Ok(Json(json!({})).into_response())
}

/// `POST /api/{t}/{repo}/tag/{rev}`.
pub async fn create_tag(
    state: &AppState,
    actor: &AuthActor,
    repo_type: RepoType,
    id: &RepoId,
    revision: &Revision,
    body: Body,
) -> Response {
    match create_tag_inner(state, actor, repo_type, id, revision, body).await {
        Ok(response) => response,
        Err(error) => error.into_response(),
    }
}

async fn create_tag_inner(
    state: &AppState,
    actor: &AuthActor,
    repo_type: RepoType,
    id: &RepoId,
    revision: &Revision,
    body: Body,
) -> Result<Response, ApiError> {
    let repo = load(state, actor, repo_type, id, Action::Write).await?;

    let bytes = axum::body::to_bytes(body, MAX_REF_BODY)
        .await
        .map_err(|_| ApiError::new(HfError::BadRequest("request body is too large".into())))?;
    let (tag, _message) = parse_tag(&bytes)?;
    validate_tag_name(&tag).map_err(ApiError::from)?;

    let (guard, repo, fence) = lock_for_write(state, actor, repo_type, id, &repo).await?;
    let git = state.hub.open_git(&repo).map_err(ApiError::from)?;
    state
        .hub
        .recover_quota_publications(Some(&repo.id))
        .await
        .map_err(ApiError::from)?;
    let resolved = git
        .resolve_rev(revision.as_str())
        .await
        .map_err(ApiError::from)?;
    // `message` is accepted but the ref stays lightweight; the git crate has no
    // annotated tag writer yet.
    let hub = state.hub.clone();
    tokio::spawn(async move {
        let _guard = guard;
        hub.publish_existing_tip(
            &repo,
            &git,
            &resolved.commit,
            git.create_tag_checked(&tag, &resolved.commit, fence.before_ref_update()),
        )
        .await
    })
    .await
    .map_err(|err| ApiError::from(HfError::Internal(err.into())))?
    .map_err(ApiError::from)?;
    Ok(Json(json!({})).into_response())
}

/// `DELETE /api/{t}/{repo}/tag/{tag}`.
pub async fn delete_tag(
    state: &AppState,
    actor: &AuthActor,
    repo_type: RepoType,
    id: &RepoId,
    tag: &str,
) -> Response {
    match delete_tag_inner(state, actor, repo_type, id, tag).await {
        Ok(response) => response,
        Err(error) => error.into_response(),
    }
}

async fn delete_tag_inner(
    state: &AppState,
    actor: &AuthActor,
    repo_type: RepoType,
    id: &RepoId,
    tag: &str,
) -> Result<Response, ApiError> {
    let repo = load(state, actor, repo_type, id, Action::Write).await?;
    validate_tag_name(tag).map_err(ApiError::from)?;
    let (guard, repo, fence) = lock_for_write(state, actor, repo_type, id, &repo).await?;
    let git = state.hub.open_git(&repo).map_err(ApiError::from)?;
    state
        .hub
        .recover_quota_publications(Some(&repo.id))
        .await
        .map_err(ApiError::from)?;
    let tag = tag.to_owned();
    tokio::spawn(async move {
        let _guard = guard;
        git.delete_tag_checked(&tag, fence.before_ref_update())
            .await
    })
    .await
    .map_err(|err| ApiError::from(HfError::Internal(err.into())))?
    .map_err(ApiError::from)?;
    Ok(Json(json!({})).into_response())
}

async fn load(
    state: &AppState,
    actor: &AuthActor,
    repo_type: RepoType,
    id: &RepoId,
    action: Action,
) -> Result<Repo, ApiError> {
    let repo = state
        .hub
        .find_repo(repo_type, id)
        .await
        .map_err(ApiError::from)?
        .ok_or_else(|| ApiError::new(HfError::repo_not_found(actor.0.is_anonymous())))?;
    state
        .hub
        .authorize(&actor.0, &repo, action)
        .await
        .map_err(ApiError::from)?;
    ensure_writable(&repo).map_err(ApiError::from)?;
    Ok(repo)
}

async fn lock_for_write(
    state: &AppState,
    actor: &AuthActor,
    repo_type: RepoType,
    id: &RepoId,
    previous: &Repo,
) -> Result<(OwnedMutexGuard<()>, Repo, WriteFence), ApiError> {
    // Permissions and quota namespace may change while the request body is
    // read or while waiting for another ref writer. Never act on a stale row.
    let guard = state.hub.lock_push(&previous.id).await;
    let named = state
        .hub
        .find_repo(repo_type, id)
        .await?
        .ok_or_else(|| ApiError::from(HfError::RepoNotFound))?;
    if named.id != previous.id {
        return Err(HfError::Conflict("Repository changed; retry".into()).into());
    }
    let fence = WriteFence::new(&state.hub.db, previous, actor.1.as_ref())?;
    let (current, _) = fence.check().await?;
    Ok((guard, current, fence))
}

/// Parse `{}` / `{"startingPoint": "<rev>"}`.
pub fn parse_starting_point(bytes: &[u8]) -> Result<Option<String>, ApiError> {
    if bytes.is_empty() {
        return Ok(None);
    }
    let value: Value = serde_json::from_slice(bytes)
        .map_err(|err| ApiError::new(HfError::BadRequest(format!("invalid JSON body: {err}"))))?;
    let Some(fields) = value.as_object() else {
        return Err(ApiError::new(HfError::BadRequest(
            "request body must be a JSON object".into(),
        )));
    };
    match fields.get("startingPoint") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(revision)) if revision.is_empty() => Ok(None),
        Some(Value::String(revision)) => Ok(Some(revision.clone())),
        Some(_) => Err(ApiError::new(HfError::BadRequest(
            "`startingPoint` must be a string".into(),
        ))),
    }
}

/// Parse `{"tag": "...", "message": "..."?}`.
pub fn parse_tag(bytes: &[u8]) -> Result<(String, Option<String>), ApiError> {
    let value: Value = serde_json::from_slice(bytes)
        .map_err(|err| ApiError::new(HfError::BadRequest(format!("invalid JSON body: {err}"))))?;
    let Some(fields) = value.as_object() else {
        return Err(ApiError::new(HfError::BadRequest(
            "request body must be a JSON object".into(),
        )));
    };
    let tag = fields
        .get("tag")
        .and_then(Value::as_str)
        .ok_or_else(|| ApiError::new(HfError::BadRequest("`tag` is required".into())))?;
    if tag.is_empty() {
        return Err(ApiError::new(HfError::BadRequest(
            "`tag` must not be empty".into(),
        )));
    }
    let message = match fields.get("message") {
        None | Some(Value::Null) => None,
        Some(Value::String(message)) => Some(message.clone()),
        Some(_) => {
            return Err(ApiError::new(HfError::BadRequest(
                "`message` must be a string".into(),
            )))
        }
    };
    Ok((tag.to_owned(), message))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn starting_point_defaults_to_the_branch() {
        assert_eq!(parse_starting_point(b"").expect("empty"), None);
        assert_eq!(parse_starting_point(b"{}").expect("object"), None);
        assert_eq!(
            parse_starting_point(br#"{"startingPoint":null}"#).expect("null"),
            None
        );
        assert_eq!(
            parse_starting_point(br#"{"startingPoint":"0123"}"#).expect("rev"),
            Some("0123".to_owned())
        );
        assert!(parse_starting_point(br#"{"startingPoint":1}"#).is_err());
        assert!(parse_starting_point(b"[]").is_err());
    }

    #[test]
    fn tags_need_a_name() {
        assert_eq!(
            parse_tag(br#"{"tag":"v0.1"}"#).expect("tag"),
            ("v0.1".to_owned(), None)
        );
        assert_eq!(
            parse_tag(br#"{"tag":"v0.1","message":"first"}"#).expect("message"),
            ("v0.1".to_owned(), Some("first".to_owned()))
        );
        assert!(parse_tag(br#"{}"#).is_err());
        assert!(parse_tag(br#"{"tag":""}"#).is_err());
        assert!(parse_tag(br#"{"tag":"v","message":3}"#).is_err());
    }
}
