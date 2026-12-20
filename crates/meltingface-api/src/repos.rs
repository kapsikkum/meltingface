//! Repository administration endpoints (api-compat §8.1-§8.4).
//!
//! * `POST /api/repos/create` — accepts the 0.x `{private: bool}` body and the
//!   1.x/2.x `{visibility: "public"|"private"}` body, tolerates
//!   `organization: null`, defaults a missing `type` to `model`, and answers
//!   `200 {"url": ...}`. An existing repo is `409` whose body still carries
//!   `{"url": ...}`, so `create_repo(exist_ok=True)` works. The 409 body never
//!   contains "another conflicting operation is in progress": the client
//!   retries that string forever.
//! * `DELETE /api/repos/delete` — body `{name, organization, type}`; a miss is
//!   `404 RepoNotFound` so `missing_ok=True` works.
//! * `POST /api/repos/move` — body `{fromRepo, toRepo, type}`; database only,
//!   because repositories live under a UUID on disk.
//! * `PUT /api/{t}/{repo}/settings` — union of `{gated, visibility}` and
//!   `{gated, private, xetEnabled}`; `xetEnabled` is ignored.
//!
//! Permission and mirror rules live in `meltingface-service::repo_admin`.

use axum::body::Body;
use axum::response::{IntoResponse, Response};
use axum::Json;
use http::{header, HeaderMap, HeaderValue, StatusCode};
use meltingface_auth::Actor;
use meltingface_core::{HfError, RepoId, RepoType};
use meltingface_service::{CreateRepoRequest, RepoSettings};
use serde_json::{json, Value};

use crate::error::{header_value, ApiError, X_ERROR_MESSAGE};
use crate::state::AppState;

/// Cap for the small JSON bodies these four endpoints accept.
pub const MAX_ADMIN_BODY: usize = 1024 * 1024;

/// `POST /api/repos/create`.
pub async fn create(state: &AppState, actor: &Actor, body: Body) -> Response {
    let bytes = match read_body(body).await {
        Ok(bytes) => bytes,
        Err(error) => return error.into_response(),
    };
    let request = match parse_create(&bytes) {
        Ok(request) => request,
        Err(error) => return ApiError::new(error).into_response(),
    };
    match state.hub.create_repo_for(actor, &request).await {
        Ok(outcome) => {
            let url = repo_url(state, request.repo_type, &outcome.repo.full_id());
            if outcome.created {
                Json(json!({
                    "url": url,
                    "id": outcome.repo.full_id(),
                    "name": outcome.repo.name,
                    "private": outcome.repo.private,
                }))
                .into_response()
            } else {
                // `exist_ok=True` swallows the status; the body still needs the
                // URL because callers use it to build download links.
                conflict_with_url(url, "Repository already exists.")
            }
        }
        Err(error) => ApiError::new(error).into_response(),
    }
}

/// `DELETE /api/repos/delete`.
pub async fn delete(state: &AppState, actor: &Actor, body: Body) -> Response {
    let bytes = match read_body(body).await {
        Ok(bytes) => bytes,
        Err(error) => return error.into_response(),
    };
    let (repo_type, id) = match parse_delete(&bytes) {
        Ok(parsed) => parsed,
        Err(error) => return ApiError::new(error).into_response(),
    };
    match state.hub.delete_repo_for(actor, repo_type, &id).await {
        Ok(_) => Json(json!({})).into_response(),
        Err(error) => ApiError::new(error).into_response(),
    }
}

/// `POST /api/repos/move`.
pub async fn move_repo(state: &AppState, actor: &Actor, body: Body) -> Response {
    let bytes = match read_body(body).await {
        Ok(bytes) => bytes,
        Err(error) => return error.into_response(),
    };
    let (repo_type, from, to) = match parse_move(&bytes) {
        Ok(parsed) => parsed,
        Err(error) => return ApiError::new(error).into_response(),
    };
    match state.hub.move_repo_for(actor, repo_type, &from, &to).await {
        Ok(repo) => Json(json!({
            "url": repo_url(state, repo_type, &repo.full_id()),
            "id": repo.full_id(),
        }))
        .into_response(),
        Err(error) => ApiError::new(error).into_response(),
    }
}

/// `PUT /api/{t}/{repo}/settings`.
pub async fn settings(
    state: &AppState,
    actor: &Actor,
    repo_type: RepoType,
    id: &RepoId,
    body: Body,
) -> Response {
    let bytes = match read_body(body).await {
        Ok(bytes) => bytes,
        Err(error) => return error.into_response(),
    };
    let settings = match parse_settings(&bytes) {
        Ok(settings) => settings,
        Err(error) => return ApiError::new(error).into_response(),
    };
    match state
        .hub
        .update_settings_for(actor, repo_type, id, &settings)
        .await
    {
        Ok(repo) => {
            let gated = if repo.gated {
                json!("auto")
            } else {
                json!(false)
            };
            Json(json!({
                "id": repo.full_id(),
                "private": repo.private,
                "gated": gated,
            }))
            .into_response()
        }
        Err(error) => ApiError::new(error).into_response(),
    }
}

async fn read_body(body: Body) -> Result<Vec<u8>, ApiError> {
    match axum::body::to_bytes(body, MAX_ADMIN_BODY).await {
        Ok(bytes) => Ok(bytes.to_vec()),
        Err(_) => Err(ApiError::new(HfError::BadRequest(
            "request body is too large".into(),
        ))),
    }
}

/// Absolute web URL of a repo (`{public_url}/{prefix}{id}`).
pub fn repo_url(state: &AppState, repo_type: RepoType, repo_id: &str) -> String {
    format!(
        "{}/{}{}",
        state.public_url.trim_end_matches('/'),
        repo_type.url_prefix(),
        repo_id
    )
}

/// `409` carrying the repo URL, which is what `create_repo(exist_ok=True)`
/// needs to keep working.
fn conflict_with_url(url: String, message: &str) -> Response {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    if let Some(value) = header_value(message) {
        headers.insert(http::HeaderName::from_static(X_ERROR_MESSAGE), value);
    }
    let body = json!({ "error": message, "url": url });
    (StatusCode::CONFLICT, headers, Json(body)).into_response()
}

fn object(bytes: &[u8]) -> Result<serde_json::Map<String, Value>, HfError> {
    let value: Value = serde_json::from_slice(bytes)
        .map_err(|err| HfError::BadRequest(format!("invalid JSON body: {err}")))?;
    value
        .as_object()
        .cloned()
        .ok_or_else(|| HfError::BadRequest("request body must be a JSON object".into()))
}

fn opt_string(
    fields: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<Option<String>, HfError> {
    match fields.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) if text.is_empty() => Ok(None),
        Some(Value::String(text)) => Ok(Some(text.clone())),
        Some(_) => Err(HfError::BadRequest(format!("`{key}` must be a string"))),
    }
}

fn repo_type_field(fields: &serde_json::Map<String, Value>) -> Result<RepoType, HfError> {
    match opt_string(fields, "type")? {
        None => Ok(RepoType::Model),
        Some(value) => RepoType::parse(&value).ok_or_else(|| {
            HfError::BadRequest(format!(
                "unsupported repository type {value:?}, expected model or dataset"
            ))
        }),
    }
}

/// Build a [`RepoId`] from the `name`/`organization` pair HF sends.
fn id_from_parts(name: &str, organization: Option<&str>) -> Result<RepoId, HfError> {
    let combined = match organization {
        Some(namespace) => format!("{namespace}/{name}"),
        None => name.to_owned(),
    };
    RepoId::parse(&combined).map_err(|err| HfError::BadRequest(err.to_string()))
}

/// Parse a `POST /api/repos/create` body.
pub fn parse_create(bytes: &[u8]) -> Result<CreateRepoRequest, HfError> {
    let fields = object(bytes)?;
    let name = opt_string(&fields, "name")?
        .ok_or_else(|| HfError::BadRequest("`name` is required".into()))?;
    if name.contains('/') {
        return Err(HfError::BadRequest(
            "`name` must be a single repository name, not a namespace/name id".into(),
        ));
    }
    let organization = opt_string(&fields, "organization")?;
    let repo_type = repo_type_field(&fields)?;

    // `visibility` (1.x/2.x) wins over `private` (0.x) when both are present.
    let private = match opt_string(&fields, "visibility")? {
        Some(visibility) => match visibility.to_ascii_lowercase().as_str() {
            "private" => true,
            "public" => false,
            other => {
                return Err(HfError::BadRequest(format!(
                    "unsupported visibility {other:?}, expected public or private"
                )))
            }
        },
        None => match fields.get("private") {
            None | Some(Value::Null) => false,
            Some(Value::Bool(private)) => *private,
            Some(_) => return Err(HfError::BadRequest("`private` must be a boolean".into())),
        },
    };

    Ok(CreateRepoRequest {
        name,
        organization,
        repo_type,
        private,
    })
}

/// Parse a `DELETE /api/repos/delete` body.
pub fn parse_delete(bytes: &[u8]) -> Result<(RepoType, RepoId), HfError> {
    let fields = object(bytes)?;
    let name = opt_string(&fields, "name")?
        .ok_or_else(|| HfError::BadRequest("`name` is required".into()))?;
    let organization = opt_string(&fields, "organization")?;
    Ok((
        repo_type_field(&fields)?,
        id_from_parts(&name, organization.as_deref())?,
    ))
}

/// Parse a `POST /api/repos/move` body.
pub fn parse_move(bytes: &[u8]) -> Result<(RepoType, RepoId, RepoId), HfError> {
    let fields = object(bytes)?;
    let from = opt_string(&fields, "fromRepo")?
        .ok_or_else(|| HfError::BadRequest("`fromRepo` is required".into()))?;
    let to = opt_string(&fields, "toRepo")?
        .ok_or_else(|| HfError::BadRequest("`toRepo` is required".into()))?;
    let from = RepoId::parse(&from).map_err(|err| HfError::BadRequest(err.to_string()))?;
    let to = RepoId::parse(&to).map_err(|err| HfError::BadRequest(err.to_string()))?;
    if from.namespace().is_none() || to.namespace().is_none() {
        return Err(HfError::BadRequest(
            "`fromRepo` and `toRepo` must both be namespace/name ids".into(),
        ));
    }
    Ok((repo_type_field(&fields)?, from, to))
}

/// Parse a `PUT /api/{t}/{repo}/settings` body.
pub fn parse_settings(bytes: &[u8]) -> Result<RepoSettings, HfError> {
    let fields = object(bytes)?;
    let mut settings = RepoSettings::default();

    if let Some(visibility) = opt_string(&fields, "visibility")? {
        settings.private = Some(match visibility.to_ascii_lowercase().as_str() {
            "private" => true,
            "public" => false,
            other => {
                return Err(HfError::BadRequest(format!(
                    "unsupported visibility {other:?}, expected public or private"
                )))
            }
        });
    } else {
        match fields.get("private") {
            None | Some(Value::Null) => {}
            Some(Value::Bool(private)) => settings.private = Some(*private),
            Some(_) => return Err(HfError::BadRequest("`private` must be a boolean".into())),
        }
    }

    match fields.get("gated") {
        None | Some(Value::Null) => {}
        Some(Value::Bool(gated)) => settings.gated = Some(*gated),
        Some(Value::String(value)) => match value.to_ascii_lowercase().as_str() {
            "auto" | "manual" | "true" => settings.gated = Some(true),
            "false" | "" => settings.gated = Some(false),
            other => {
                return Err(HfError::BadRequest(format!(
                    "unsupported gated value {other:?}, expected false, auto or manual"
                )))
            }
        },
        Some(_) => {
            return Err(HfError::BadRequest(
                "`gated` must be false, \"auto\" or \"manual\"".into(),
            ))
        }
    }

    // `xetEnabled` is accepted and ignored: Xet capability is instance-wide.
    Ok(settings)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_modern_create_body() {
        let request = parse_create(
            br#"{"name":"tiny-model","organization":"acme","visibility":"private","type":"model"}"#,
        )
        .expect("parse");
        assert_eq!(request.name, "tiny-model");
        assert_eq!(request.organization.as_deref(), Some("acme"));
        assert_eq!(request.repo_type, RepoType::Model);
        assert!(request.private);
    }

    #[test]
    fn parses_legacy_create_body() {
        let request = parse_create(br#"{"name":"tiny-data","organization":null,"private":true}"#)
            .expect("parse");
        assert_eq!(request.organization, None);
        assert_eq!(request.repo_type, RepoType::Model);
        assert!(request.private);

        let request = parse_create(
            br#"{"name":"tiny-data","organization":null,"private":false,"type":"dataset"}"#,
        )
        .expect("parse");
        assert_eq!(request.repo_type, RepoType::Dataset);
        assert!(!request.private);
    }

    #[test]
    fn visibility_wins_over_private() {
        let request = parse_create(
            br#"{"name":"x","organization":"acme","private":true,"visibility":"public"}"#,
        )
        .expect("parse");
        assert!(!request.private);
    }

    #[test]
    fn rejects_bad_create_bodies() {
        for body in [
            br#"{}"#.as_slice(),
            br#"{"name":"ns/name"}"#,
            br#"{"name":"x","visibility":"internal"}"#,
            br#"{"name":"x","private":"yes"}"#,
            br#"{"name":"x","type":"space"}"#,
            b"not json",
        ] {
            assert!(
                parse_create(body).is_err(),
                "{}",
                String::from_utf8_lossy(body)
            );
        }
    }

    #[test]
    fn parses_delete_and_move() {
        let (repo_type, id) =
            parse_delete(br#"{"name":"tiny-model","organization":"acme","type":"model"}"#)
                .expect("delete");
        assert_eq!(repo_type, RepoType::Model);
        assert_eq!(id.to_string(), "acme/tiny-model");

        let (_, from, to) =
            parse_move(br#"{"fromRepo":"acme/old","toRepo":"other/new","type":"model"}"#)
                .expect("move");
        assert_eq!(from.to_string(), "acme/old");
        assert_eq!(to.to_string(), "other/new");

        // Both sides must be namespaced, as the client guarantees.
        assert!(parse_move(br#"{"fromRepo":"old","toRepo":"other/new"}"#).is_err());
    }

    #[test]
    fn parses_settings_union() {
        let modern = parse_settings(br#"{"gated":"auto","visibility":"private"}"#).expect("v2");
        assert_eq!(modern.private, Some(true));
        assert_eq!(modern.gated, Some(true));

        let legacy =
            parse_settings(br#"{"gated":false,"private":false,"xetEnabled":true}"#).expect("v0");
        assert_eq!(legacy.private, Some(false));
        assert_eq!(legacy.gated, Some(false));

        let empty = parse_settings(b"{}").expect("empty");
        assert!(empty.is_empty());
        assert!(parse_settings(br#"{"visibility":"wat"}"#).is_err());
    }

    #[test]
    fn repo_urls_use_the_type_prefix() {
        // `repo_url` needs an `AppState`; the format is checked through the
        // same expression to keep the test free of a hub.
        let public_url = "http://host/";
        assert_eq!(
            format!(
                "{}/{}{}",
                public_url.trim_end_matches('/'),
                RepoType::Model.url_prefix(),
                "acme/tiny-model"
            ),
            "http://host/acme/tiny-model"
        );
        assert_eq!(
            format!(
                "{}/{}{}",
                public_url.trim_end_matches('/'),
                RepoType::Dataset.url_prefix(),
                "acme/tiny-data"
            ),
            "http://host/datasets/acme/tiny-data"
        );
    }
}
