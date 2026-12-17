//! Router, fallback dispatcher, and method guards.
//!
//! Every non-`/healthz` request lands in [`dispatch`], which parses the path
//! with [`route::parse`] and hands the typed route to a handler. Unimplemented
//! HF routes answer `501` with a TODO instead of a misleading `404`.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::State;
use axum::response::Response;
use axum::routing::get;
use axum::Router;
use http::{HeaderMap, Method, StatusCode, Uri};
use uuid::Uuid;

use crate::auth::AuthActor;
use crate::error::{json_error, method_not_allowed, not_implemented, X_REQUEST_ID};
use crate::repo_info;
use crate::resolve;
use crate::route::{self, Route};
use crate::state::AppState;
use crate::{git_http, lfs};

/// Build the M1 router. `state` must already have been constructed by the
/// binary; the router itself is `Clone` and cheap.
pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .fallback(dispatch)
        .with_state(state)
}

async fn healthz() -> &'static str {
    "ok"
}

async fn dispatch(
    State(state): State<Arc<AppState>>,
    actor: AuthActor,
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
                resolve::handle(
                    &state, &actor, &method, &headers, repo_type, &id, &revision, &path,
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
        Route::RepoList { repo_type } => not_implemented(&format!(
            "GET /api/{} listing (repo search/filter/pagination)",
            repo_type.api_segment()
        )),
        Route::Tree { .. } => not_implemented("GET /api/{t}/{repo}/tree/{rev} (file listing)"),
        Route::PathsInfo { .. } => not_implemented("POST /api/{t}/{repo}/paths-info/{rev}"),
        Route::Refs { .. } => not_implemented("GET /api/{t}/{repo}/refs"),
        Route::Commits { .. } => not_implemented("GET /api/{t}/{repo}/commits/{rev}"),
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
        Route::UnsupportedApi { action } => {
            not_implemented(&format!("GET|POST /api/{action} (later milestone)"))
        }
        Route::Unsupported { action, .. } => {
            not_implemented(&format!("repo action {action:?} (M3 write surface)"))
        }
        Route::Unknown => json_error(StatusCode::NOT_FOUND, "Not Found"),
    };

    finish(response, &request_id)
}

static GET_OR_HEAD: [Method; 2] = [Method::GET, Method::HEAD];
static POST_ONLY: [Method; 1] = [Method::POST];
static GET_OR_POST: [Method; 2] = [Method::GET, Method::POST];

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
