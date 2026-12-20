//! `whoami`: `GET /api/whoami-v2` (and the legacy `GET /api/whoami`).
//!
//! Wire contract: `docs/api-compat.md` §7. Consumers index `name` and iterate
//! `orgs`; `id` and `auth.accessToken.{role,displayName}` are read with `.get`,
//! so they are optional but cheap here. An unknown or absent token is a `401`
//! (the client rewrites that message itself), which is what makes `hf auth whoami`
//! tell "not logged in" apart from "logged in".
//!
//! There is no separate session layer yet, so the only credential shape we can
//! report is `type: "access_token"`: every request that authenticates does so
//! with a token (or a password when the operator enabled password git auth).

use axum::response::{IntoResponse, Response};
use axum::Json;
use http::header::AUTHORIZATION;
use http::HeaderMap;
use meltingface_auth::{hash_token, parse_authorization, Actor, Credentials, Scope};
use meltingface_core::HfError;
use meltingface_db::User;
use serde_json::{Map, Value};

use crate::error::ApiError;
use crate::state::AppState;
use crate::util::iso8601;

/// The `auth.accessToken` block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccessTokenInfo {
    /// Label the user gave the token (`cli`, ...).
    pub display_name: String,
    /// `read`, `write` or `admin`.
    pub role: String,
    /// Unix seconds; `None` when the credential could not be traced to a row.
    pub created_at: Option<i64>,
}

impl AccessTokenInfo {
    /// Fallback when the presented credential is not a stored token (password
    /// git auth): report the *effective* reach instead of the token label.
    pub fn from_scope(scope: Scope, is_admin: bool) -> Self {
        let role = match scope {
            Scope::Read => "read",
            Scope::Write => "write",
            Scope::Full if is_admin => "admin",
            Scope::Full => "write",
        };
        Self {
            display_name: "password".to_owned(),
            role: role.to_owned(),
            created_at: None,
        }
    }
}

/// Build the `whoami-v2` body.
///
/// `orgs` is `(name, role_in_org)`; `role_in_org` is omitted when the caller's
/// membership row could not be read.
pub fn whoami_json(
    user: &User,
    orgs: &[(String, Option<String>)],
    token: &AccessTokenInfo,
) -> Value {
    let mut map = Map::new();
    map.insert("type".into(), Value::String("user".into()));
    map.insert("id".into(), Value::String(user.id.to_string()));
    map.insert("name".into(), Value::String(user.username.clone()));
    map.insert("fullname".into(), Value::String(user.username.clone()));
    if let Some(email) = &user.email {
        map.insert("email".into(), Value::String(email.clone()));
    }
    map.insert("emailVerified".into(), Value::Bool(false));
    map.insert("canPay".into(), Value::Bool(false));
    map.insert("periodEnd".into(), Value::Null);
    map.insert("isPro".into(), Value::Bool(false));
    map.insert("isAdmin".into(), Value::Bool(user.is_admin));

    let orgs: Vec<Value> = orgs
        .iter()
        .map(|(name, role)| {
            let mut org = Map::new();
            org.insert("name".into(), Value::String(name.clone()));
            org.insert("fullname".into(), Value::String(name.clone()));
            if let Some(role) = role {
                org.insert("roleInOrg".into(), Value::String(role.clone()));
            }
            Value::Object(org)
        })
        .collect();
    map.insert("orgs".into(), Value::Array(orgs));

    let mut access_token = Map::new();
    access_token.insert(
        "displayName".into(),
        Value::String(token.display_name.clone()),
    );
    access_token.insert("role".into(), Value::String(token.role.clone()));
    if let Some(created_at) = token.created_at {
        access_token.insert("createdAt".into(), Value::String(iso8601(created_at)));
    }
    map.insert(
        "auth".into(),
        serde_json::json!({
            "type": "access_token",
            "accessToken": Value::Object(access_token),
        }),
    );

    Value::Object(map)
}

/// Trace the presented credential back to its token row, for the label and
/// `createdAt` the client shows. Best effort: any failure just leaves `None`.
async fn token_info(state: &AppState, headers: &HeaderMap, actor: &Actor) -> AccessTokenInfo {
    let fallback = AccessTokenInfo::from_scope(actor.scope(), actor.is_admin());
    let Some(header) = headers.get(AUTHORIZATION) else {
        return fallback;
    };
    let Ok(header) = header.to_str() else {
        return fallback;
    };
    let Ok(credentials) = parse_authorization(header) else {
        return fallback;
    };
    let secret = match credentials {
        Credentials::Bearer(secret) => secret,
        Credentials::Basic { username, password } => {
            if !password.is_empty() {
                password
            } else if !username.is_empty() {
                username
            } else {
                return fallback;
            }
        }
    };
    let Ok(Some(token)) = state.hub.db.token_by_hash(&hash_token(&secret)).await else {
        return fallback;
    };
    AccessTokenInfo {
        display_name: token.name,
        role: token.scope,
        created_at: Some(token.created_at),
    }
}

/// Handle `whoami`; failures become [`ApiError`] responses.
pub async fn handle(state: &AppState, actor: &Actor, headers: &HeaderMap) -> Response {
    match whoami(state, actor, headers).await {
        Ok(response) => response,
        Err(error) => error.into_response(),
    }
}

async fn whoami(
    state: &AppState,
    actor: &Actor,
    headers: &HeaderMap,
) -> Result<Response, ApiError> {
    let Some(user_id) = actor.id() else {
        // Anonymous: the client turns this into "not logged in".
        return Err(ApiError::new(HfError::Unauthorized));
    };
    let user = state
        .hub
        .db
        .user_by_id(user_id)
        .await
        .map_err(|err| ApiError::new(HfError::Internal(anyhow::anyhow!(err))))?
        .ok_or_else(|| ApiError::new(HfError::Unauthorized))?;

    let orgs = state
        .hub
        .db
        .list_user_orgs(user.id)
        .await
        .map_err(|err| ApiError::new(HfError::Internal(anyhow::anyhow!(err))))?;
    let mut memberships = Vec::with_capacity(orgs.len());
    for org in orgs {
        let role = state
            .hub
            .db
            .org_member_role(org.id, user.id)
            .await
            .ok()
            .flatten();
        memberships.push((org.name, role));
    }

    let token = token_info(state, headers, actor).await;
    Ok(Json(whoami_json(&user, &memberships, &token)).into_response())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn user() -> User {
        User {
            id: 7,
            username: "alice".into(),
            email: Some("alice@example.com".into()),
            password_hash: None,
            is_admin: true,
            disabled: false,
            created_at: 0,
            display_name: None,
            bio: None,
            website: None,
            location: None,
            readme: String::new(),
        }
    }

    #[test]
    fn mandatory_fields() {
        let token = AccessTokenInfo {
            display_name: "cli".into(),
            role: "write".into(),
            created_at: Some(1_767_225_600),
        };
        let value = whoami_json(&user(), &[], &token);
        assert_eq!(value["type"], "user");
        assert_eq!(value["id"], "7");
        assert_eq!(value["name"], "alice");
        assert_eq!(value["fullname"], "alice");
        assert_eq!(value["email"], "alice@example.com");
        assert_eq!(value["orgs"], serde_json::json!([]));
        assert_eq!(value["auth"]["type"], "access_token");
        assert_eq!(value["auth"]["accessToken"]["displayName"], "cli");
        assert_eq!(value["auth"]["accessToken"]["role"], "write");
        assert_eq!(
            value["auth"]["accessToken"]["createdAt"],
            "2026-01-01T00:00:00.000Z"
        );
    }

    #[test]
    fn orgs_carry_their_role() {
        let token = AccessTokenInfo::from_scope(Scope::Read, false);
        let orgs = vec![
            ("acme".to_owned(), Some("admin".to_owned())),
            ("other".to_owned(), None),
        ];
        let value = whoami_json(&user(), &orgs, &token);
        assert_eq!(value["orgs"][0]["name"], "acme");
        assert_eq!(value["orgs"][0]["roleInOrg"], "admin");
        assert_eq!(value["orgs"][1]["name"], "other");
        assert!(value["orgs"][1].get("roleInOrg").is_none());
        assert_eq!(value["auth"]["accessToken"]["role"], "read");
        assert!(value["auth"]["accessToken"].get("createdAt").is_none());
    }

    #[test]
    fn scope_maps_to_hf_roles() {
        assert_eq!(AccessTokenInfo::from_scope(Scope::Read, true).role, "read");
        assert_eq!(
            AccessTokenInfo::from_scope(Scope::Write, true).role,
            "write"
        );
        assert_eq!(AccessTokenInfo::from_scope(Scope::Full, true).role, "admin");
        assert_eq!(
            AccessTokenInfo::from_scope(Scope::Full, false).role,
            "write"
        );
    }
}
