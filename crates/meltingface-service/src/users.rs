//! Users, access tokens, and organizations as the CLI and the API need them.
//!
//! This is the one place that combines the database rows with the credential
//! policy in `meltingface-auth`: names must not collide with a route
//! ([`is_reserved`]), a username must be free as a *namespace* before the
//! account is created, passwords are hashed with argon2id off the reactor
//! thread, and a token's plaintext is returned exactly once.
//!
//! Nothing here knows about HTTP; `melt admin` and (later) the registration
//! endpoints call these functions and map the [`HfError`] themselves.

use meltingface_auth::{generate_token, hash_password, hash_token, is_reserved};
use meltingface_core::HfError;
use meltingface_db::{DbError, OrgRole, Token, User};
use tokio::task::spawn_blocking;

use crate::error::db_error;
use crate::hub::Hub;

/// Longest accepted account or organization name.
pub const MAX_NAME_LEN: usize = 96;

/// Token scopes an operator may hand out.
pub const TOKEN_SCOPES: [&str; 2] = ["read", "write"];

/// A user-facing name segment: `[A-Za-z0-9._-]{1,96}`, not dot- or dash-led.
///
/// Mirrors the repo-id rules, since a username is also its namespace.
pub fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_NAME_LEN
        && !name.starts_with('.')
        && !name.starts_with('-')
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

/// Validate a name that is about to become an account or organization.
fn check_name(kind: &str, name: &str) -> Result<(), HfError> {
    if !valid_name(name) {
        return Err(HfError::BadRequest(format!(
            "invalid {kind} name {name:?}: use 1-{MAX_NAME_LEN} of [A-Za-z0-9._-], not starting with '.' or '-'"
        )));
    }
    if is_reserved(name) {
        return Err(HfError::BadRequest(format!(
            "{kind} name {name:?} is reserved"
        )));
    }
    Ok(())
}

/// Validate a token scope (`read` or `write`).
pub fn check_scope(scope: &str) -> Result<(), HfError> {
    if TOKEN_SCOPES.contains(&scope) {
        Ok(())
    } else {
        Err(HfError::BadRequest(format!(
            "invalid token scope {scope:?}: expected one of read, write"
        )))
    }
}

/// Hash a password without blocking the async runtime.
async fn hash_password_async(password: &str) -> Result<String, HfError> {
    let password = password.to_owned();
    spawn_blocking(move || hash_password(&password))
        .await
        .map_err(|err| HfError::Internal(anyhow::anyhow!("password hashing task failed: {err}")))?
        .map_err(|err| HfError::BadRequest(err.to_string()))
}

/// Create a user account and its personal namespace.
///
/// Fails with [`HfError::Conflict`] when the name is already a namespace, so the
/// message an operator sees contains "already exists".
pub async fn create_user(
    hub: &Hub,
    username: &str,
    email: Option<&str>,
    password: &str,
    is_admin: bool,
) -> Result<User, HfError> {
    check_name("user", username)?;
    if password.is_empty() {
        return Err(HfError::BadRequest("password must not be empty".into()));
    }

    let taken = hub.db.namespace_taken(username).await.map_err(db_error)?;
    if taken {
        return Err(HfError::Conflict(format!(
            "user {username:?} already exists (namespace is taken)"
        )));
    }

    let hash = hash_password_async(password).await?;
    hub.db
        .create_user(username, email, Some(&hash), is_admin)
        .await
        .map_err(|err| match err {
            DbError::Conflict(message) => {
                HfError::Conflict(format!("user {username:?} already exists: {message}"))
            }
            other => db_error(other),
        })
}

/// Every account, ordered by name.
pub async fn list_users(hub: &Hub) -> Result<Vec<User>, HfError> {
    hub.db.list_users().await.map_err(db_error)
}

/// Look an account up by name; [`HfError::BadRequest`] when it is missing.
pub async fn user_required(hub: &Hub, username: &str) -> Result<User, HfError> {
    hub.db
        .user_by_name(username)
        .await
        .map_err(db_error)?
        .ok_or_else(|| HfError::BadRequest(format!("user {username:?} does not exist")))
}

/// Mint an access token and return its plaintext. Only the sha256 is stored, so
/// this is the single moment the caller can see it.
pub async fn create_token(
    hub: &Hub,
    username: &str,
    name: &str,
    scope: &str,
) -> Result<String, HfError> {
    check_scope(scope)?;
    if name.is_empty() {
        return Err(HfError::BadRequest("token name must not be empty".into()));
    }
    let user = user_required(hub, username).await?;
    let plaintext = generate_token();
    hub.db
        .insert_token(user.id, name, &hash_token(&plaintext), scope, None)
        .await
        .map_err(db_error)?;
    Ok(plaintext)
}

/// Tokens owned by an account, newest first. Hashes are included; callers must
/// not print them.
pub async fn list_tokens(hub: &Hub, username: &str) -> Result<Vec<Token>, HfError> {
    let user = user_required(hub, username).await?;
    hub.db.list_user_tokens(user.id).await.map_err(db_error)
}

/// Delete every token of `username` with that label. `Ok(false)` when there was
/// nothing to revoke.
pub async fn revoke_token(hub: &Hub, username: &str, name: &str) -> Result<bool, HfError> {
    let user = user_required(hub, username).await?;
    let tokens = hub.db.list_user_tokens(user.id).await.map_err(db_error)?;
    let mut revoked = false;
    for token in tokens.into_iter().filter(|token| token.name == name) {
        revoked |= hub
            .db
            .revoke_token(user.id, token.id)
            .await
            .map_err(db_error)?;
    }
    Ok(revoked)
}

/// Revoke exactly one token owned by the caller, even when names repeat.
pub async fn revoke_token_by_id(hub: &Hub, user_id: i64, token_id: i64) -> Result<bool, HfError> {
    hub.db
        .revoke_token(user_id, token_id)
        .await
        .map_err(db_error)
}

/// Create an organization (and its namespace).
pub async fn create_org(hub: &Hub, name: &str) -> Result<String, HfError> {
    check_name("organization", name)?;
    let taken = hub.db.namespace_taken(name).await.map_err(db_error)?;
    if taken {
        return Err(HfError::Conflict(format!(
            "organization {name:?} already exists (namespace is taken)"
        )));
    }
    hub.db
        .create_org(name)
        .await
        .map(|org| org.name)
        .map_err(|err| match err {
            DbError::Conflict(message) => {
                HfError::Conflict(format!("organization {name:?} already exists: {message}"))
            }
            other => db_error(other),
        })
}

/// Add `username` to `org` with `role` (`read`, `write`, `admin`), or change an
/// existing member's role.
pub async fn add_org_member(
    hub: &Hub,
    org: &str,
    username: &str,
    role: &str,
) -> Result<(), HfError> {
    let role = OrgRole::parse(role).ok_or_else(|| {
        HfError::BadRequest(format!(
            "invalid role {role:?}: expected one of read, write, admin"
        ))
    })?;
    let org = hub
        .db
        .org_by_name(org)
        .await
        .map_err(db_error)?
        .ok_or_else(|| HfError::BadRequest(format!("organization {org:?} does not exist")))?;
    let user = user_required(hub, username).await?;
    hub.db
        .add_org_member(org.id, user.id, role)
        .await
        .map_err(db_error)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_ordinary_names() {
        for name in ["alice", "acme-corp", "bert_base", "v1.2", "model2"] {
            assert!(valid_name(name), "{name}");
        }
    }

    #[test]
    fn rejects_bad_names() {
        assert!(!valid_name(""));
        assert!(!valid_name(".git"));
        assert!(!valid_name("-dash"));
        assert!(!valid_name("has space"));
        assert!(!valid_name("a/b"));
        assert!(!valid_name("caf\u{e9}"));
        assert!(!valid_name(&"a".repeat(MAX_NAME_LEN + 1)));
    }

    #[test]
    fn reserved_names_are_refused_for_accounts() {
        assert!(check_name("user", "api").is_err());
        assert!(check_name("organization", "settings").is_err());
        assert!(check_name("user", "alice").is_ok());
    }

    #[test]
    fn scopes_are_read_or_write() {
        assert!(check_scope("read").is_ok());
        assert!(check_scope("write").is_ok());
        assert!(check_scope("admin").is_err());
        assert!(check_scope("").is_err());
    }
}
