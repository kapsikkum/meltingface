//! Router, fallback dispatcher, and method guards.
//!
//! Requests not matched by a dedicated route land in [`dispatch`], which parses
//! the path with [`route::parse`] and hands the typed route to a handler. Unimplemented
//! HF routes answer `501` with a TODO instead of a misleading `404`.

use std::sync::Arc;

use axum::body::{to_bytes, Body};
use axum::extract::State;
use axum::response::Response;
use axum::routing::{any, get};
use axum::Router;
use http::{HeaderMap, Method, StatusCode, Uri};
use meltingface_auth::Actor;
use uuid::Uuid;

use crate::auth::AuthActor;
use crate::error::{json_error, method_not_allowed, not_implemented, X_REQUEST_ID};
use crate::list;
use crate::repo_info;
use crate::resolve;
use crate::route::{self, Route};
use crate::state::AppState;
use crate::whoami;
use crate::{
    branches, commit, commits, git_http, lfs, paths_info, preupload, refs, repos, tree, xet,
};

/// Build the router. `state` must already have been constructed by the binary;
/// the router itself is `Clone` and cheap.
///
/// The CAS surface (`/xet/...`) is mounted as its own route so it never goes
/// through [`dispatch`] and therefore never through the Hub
/// [`AuthActor`](crate::auth::AuthActor) extractor: CAS requests carry an
/// `mfx1.…` bearer that is *not* a Hub token and is verified by
/// [`xet::verify_write_token`] inside the handler.
pub fn router(state: Arc<AppState>) -> Router {
    let router = Router::new()
        .route("/healthz", get(healthz))
        .route("/api/validate-yaml", axum::routing::post(validate_yaml))
        .route("/xet", any(cas_entry))
        .route("/xet/{*rest}", any(cas_entry))
        .fallback(dispatch);
    let router = if state.hub.cfg.mcp_enabled {
        router.route(crate::MCP_PATH, any(crate::mcp::handle))
    } else {
        router
    };
    router.with_state(state)
}

async fn validate_yaml(
    axum::Json(payload): axum::Json<serde_json::Value>,
) -> (StatusCode, axum::Json<serde_json::Value>) {
    if payload["content"]
        .as_str()
        .is_some_and(meltingface_service::card::validate_card)
    {
        (
            StatusCode::OK,
            axum::Json(serde_json::json!({"warnings":[]})),
        )
    } else {
        (
            StatusCode::BAD_REQUEST,
            axum::Json(serde_json::json!({"errors":[{"message":"Invalid YAML metadata"}]})),
        )
    }
}

/// Entry point for the Xet CAS surface, outside the Hub auth extractor.
async fn cas_entry(
    State(state): State<Arc<AppState>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let request_id = headers
        .get(X_REQUEST_ID)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
        .unwrap_or_else(|| Uuid::new_v4().to_string());

    let response = match route::parse(uri.path()) {
        Route::Xet { tail } => xet::cas(&state, &method, &headers, &tail, uri.query(), body).await,
        _ => json_error(StatusCode::NOT_FOUND, "Not Found"),
    };
    finish(response, &request_id)
}

async fn healthz() -> &'static str {
    "ok"
}

/// Browser session identity, accepted only by the read-only resolve handler.
/// Explicit HTTP credentials still take precedence.
#[derive(Clone)]
pub struct ResolveSessionActor(pub Actor);

async fn dispatch(
    State(state): State<Arc<AppState>>,
    actor: AuthActor,
    session_actor: Option<axum::Extension<ResolveSessionActor>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let request_id = headers
        .get(X_REQUEST_ID)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
        .unwrap_or_else(|| Uuid::new_v4().to_string());

    let actor = actor.0;
    let route = route::parse(uri.path());
    let query = uri.query();

    let response = match route {
        Route::Resolve {
            repo_type,
            id,
            revision,
            path,
        } => {
            if let Some(response) = guard(&method, &GET_OR_HEAD) {
                response
            } else {
                let actor = match session_actor.as_ref() {
                    Some(session) if !headers.contains_key(http::header::AUTHORIZATION) => {
                        &session.0 .0
                    }
                    _ => &actor,
                };
                resolve::handle(
                    &state, actor, &method, &headers, repo_type, &id, &revision, &path,
                )
                .await
            }
        }
        Route::RepoInfo {
            repo_type,
            id,
            revision,
        } => {
            if let Some(response) = guard(&method, &GET_OR_HEAD) {
                response
            } else {
                repo_info::handle(&state, &actor, repo_type, &id, revision.as_ref(), query).await
            }
        }
        Route::RepoList { repo_type } => {
            if let Some(response) = guard(&method, &GET_OR_HEAD) {
                response
            } else {
                list::handle(&state, &actor, repo_type, query).await
            }
        }
        Route::Tree {
            repo_type,
            id,
            revision,
            path,
        } => {
            if let Some(response) = guard(&method, &GET_OR_HEAD) {
                response
            } else {
                tree::handle(&state, &actor, repo_type, &id, &revision, &path, &uri).await
            }
        }
        Route::PathsInfo {
            repo_type,
            id,
            revision,
        } => {
            if let Some(response) = guard(&method, &POST_ONLY) {
                response
            } else {
                match to_bytes(body, MAX_JSON_BODY).await {
                    Ok(bytes) => {
                        paths_info::handle(&state, &actor, repo_type, &id, &revision, &bytes).await
                    }
                    Err(_) => json_error(StatusCode::PAYLOAD_TOO_LARGE, "Request body too large"),
                }
            }
        }
        Route::Refs { repo_type, id } => {
            if let Some(response) = guard(&method, &GET_OR_HEAD) {
                response
            } else {
                refs::handle(&state, &actor, repo_type, &id, query).await
            }
        }
        Route::Commits {
            repo_type,
            id,
            revision,
        } => {
            if let Some(response) = guard(&method, &GET_OR_HEAD) {
                response
            } else {
                commits::handle(&state, &actor, repo_type, &id, &revision, &uri).await
            }
        }
        Route::GitInfoRefs { repo_type, id } => {
            if let Some(response) = guard(&method, &GET_OR_HEAD) {
                response
            } else {
                git_http::info_refs(&state, &actor, &headers, query, repo_type, &id).await
            }
        }
        Route::GitRpc {
            repo_type,
            id,
            service,
        } => {
            if let Some(response) = guard(&method, &POST_ONLY) {
                response
            } else {
                git_http::rpc(&state, &actor, &headers, repo_type, &id, service, body).await
            }
        }
        Route::LfsBatch { repo_type, id } => {
            if let Some(response) = guard(&method, &POST_ONLY) {
                response
            } else {
                lfs::batch(&state, &actor, &headers, repo_type, &id, body).await
            }
        }
        Route::LfsLocksVerify { repo_type, id } => {
            if let Some(response) = guard(&method, &GET_OR_POST) {
                response
            } else {
                lfs::locks(&state, &actor, &method, repo_type, &id).await
            }
        }
        Route::LfsObject { repo_type, id, oid } => {
            if let Some(response) = guard(&method, &GET_OR_HEAD) {
                response
            } else {
                lfs::object(&state, &actor, &method, &headers, repo_type, &id, &oid).await
            }
        }
        Route::LfsUpload { oid } => {
            if let Some(response) = guard(&method, &PUT_ONLY) {
                response
            } else {
                lfs::upload(&state, &oid, query, &headers, body).await
            }
        }
        Route::LfsVerify { oid } => {
            if let Some(response) = guard(&method, &POST_ONLY) {
                response
            } else {
                lfs::verify(&state, &oid, query, body).await
            }
        }
        Route::ReposCreate => {
            if let Some(response) = guard(&method, &POST_ONLY) {
                response
            } else {
                repos::create(&state, &actor, body).await
            }
        }
        Route::ReposDelete => {
            if let Some(response) = guard(&method, &DELETE_ONLY) {
                response
            } else {
                repos::delete(&state, &actor, body).await
            }
        }
        Route::ReposMove => {
            if let Some(response) = guard(&method, &POST_ONLY) {
                response
            } else {
                repos::move_repo(&state, &actor, body).await
            }
        }
        Route::Settings { repo_type, id } => {
            if let Some(response) = guard(&method, &PUT_ONLY) {
                response
            } else {
                repos::settings(&state, &actor, repo_type, &id, body).await
            }
        }
        Route::Preupload {
            repo_type,
            id,
            revision,
        } => {
            if let Some(response) = guard(&method, &POST_ONLY) {
                response
            } else {
                match to_bytes(body, MAX_JSON_BODY).await {
                    Ok(bytes) => {
                        preupload::handle(&state, &actor, repo_type, &id, &revision, &bytes).await
                    }
                    Err(_) => json_error(StatusCode::PAYLOAD_TOO_LARGE, "Request body too large"),
                }
            }
        }
        Route::Commit {
            repo_type,
            id,
            revision,
        } => {
            if let Some(response) = guard(&method, &POST_ONLY) {
                response
            } else {
                commit::handle(
                    &state, &actor, &headers, repo_type, &id, &revision, query, body,
                )
                .await
            }
        }
        Route::Branch {
            repo_type,
            id,
            name,
        } => {
            if let Some(response) = guard(&method, &POST_OR_DELETE) {
                response
            } else if method == Method::POST {
                branches::create_branch(&state, &actor, repo_type, &id, &name, body).await
            } else {
                branches::delete_branch(&state, &actor, repo_type, &id, &name).await
            }
        }
        Route::Tag {
            repo_type,
            id,
            name,
        } => {
            if let Some(response) = guard(&method, &POST_OR_DELETE) {
                response
            } else if method == Method::POST {
                // On create the path segment is the revision to tag.
                match meltingface_core::Revision::new(name.clone()) {
                    Ok(revision) => {
                        branches::create_tag(&state, &actor, repo_type, &id, &revision, body).await
                    }
                    Err(err) => json_error(StatusCode::BAD_REQUEST, &err.to_string()),
                }
            } else {
                branches::delete_tag(&state, &actor, repo_type, &id, &name).await
            }
        }
        Route::XetToken {
            repo_type,
            id,
            revision,
            write,
        } => {
            if let Some(response) = guard(&method, &GET_ONLY) {
                response
            } else if write {
                xet::write_token(&state, &actor, repo_type, &id, &revision, query).await
            } else {
                crate::xet_read::read_token(
                    &state, &actor, &headers, repo_type, &id, &revision, query,
                )
                .await
            }
        }
        Route::Xet { tail } => xet::cas(&state, &method, &headers, &tail, query, body).await,
        Route::UnsupportedApi { action } => match action.as_str() {
            // `whoami-v2` is the current shape; `/api/whoami` is the legacy
            // alias and answers the same body.
            "whoami" | "whoami-v2" => {
                if let Some(response) = guard(&method, &GET_ONLY) {
                    response
                } else {
                    whoami::handle(&state, &actor, &headers).await
                }
            }
            _ => not_implemented(&format!("GET|POST /api/{action} (later milestone)")),
        },
        Route::Unsupported { action, .. } => {
            not_implemented(&format!("repo action {action:?} (M3 write surface)"))
        }
        Route::Unknown => json_error(StatusCode::NOT_FOUND, "Not Found"),
    };

    finish(response, &request_id)
}

static GET_OR_HEAD: [Method; 2] = [Method::GET, Method::HEAD];
static POST_ONLY: [Method; 1] = [Method::POST];
static GET_ONLY: [Method; 1] = [Method::GET];
static GET_OR_POST: [Method; 2] = [Method::GET, Method::POST];
static PUT_ONLY: [Method; 1] = [Method::PUT];
static DELETE_ONLY: [Method; 1] = [Method::DELETE];
static POST_OR_DELETE: [Method; 2] = [Method::POST, Method::DELETE];

/// Cap for buffered JSON/form bodies. Git RPC bodies are streamed, never buffered.
const MAX_JSON_BODY: usize = 16 * 1024 * 1024;

/// `None` when the method is allowed, else a `405` response.
fn guard(method: &Method, allowed: &'static [Method]) -> Option<Response> {
    if allowed.iter().any(|candidate| candidate == method) {
        None
    } else {
        Some(method_not_allowed(allowed))
    }
}

fn finish(mut response: Response, request_id: &str) -> Response {
    if !response.headers().contains_key(X_REQUEST_ID) {
        if let Ok(value) = http::HeaderValue::from_str(request_id) {
            response
                .headers_mut()
                .insert(http::HeaderName::from_static(X_REQUEST_ID), value);
        }
    }
    response
}
