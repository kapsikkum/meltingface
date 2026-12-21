//! Turning an `Authorization` header into an [`Actor`].

use std::sync::OnceLock;

use meltingface_db::{Db, TokenWithUser, User};

use crate::actor::{Actor, Scope};
use crate::denied::AuthDenied;
use crate::password::{hash_password, verify_password};
use crate::token::{self, hash_token, Credentials};

/// Credential policy knobs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct AuthConfig {
    /// Allow HTTP Basic with the account's *password* (git over HTTP sends the
    /// token in the password field, which is always allowed). Off by default:
    /// passwords must not become a second, unrotatable git credential.
    pub allow_password_git_auth: bool,
}

impl AuthConfig {
    /// Config with password-based git auth enabled.
    pub fn with_password_git_auth() -> Self {
        Self {
            allow_password_git_auth: true,
        }
    }
}

/// Resolve an optional `Authorization` header.
///
/// Returns `Ok(None)` for an absent header (anonymous request) and
/// [`AuthDenied::Unauthorized`] for headers that are present but unusable, so
/// callers can distinguish "no credentials" from "bad credentials".
pub async fn authenticate(
    db: &Db,
    header: Option<&str>,
    config: &AuthConfig,
) -> Result<Option<Actor>, AuthDenied> {
    Ok(authenticate_with_credential(db, header, config)
        .await?
        .map(|(actor, _)| actor))
}

/// Proof of the exact credential originally verified for an HTTP request.
/// Only retained in server memory, never logged or sent to Git.
#[derive(Clone)]
pub struct LiveCredential {
    user_id: i64,
    proof: CredentialProof,
}

#[derive(Clone)]
enum CredentialProof {
    Token { id: i64, hash: String },
    PasswordHash(String),
}

impl LiveCredential {
    /// Read live credentials and account attributes without touching last-used time.
    pub async fn revalidate(&self, db: &Db) -> Result<Actor, AuthDenied> {
        match &self.proof {
            CredentialProof::Token { id, hash } => db
                .token_with_user_by_hash(hash)
                .await
                .map_err(|err| internal(err, "token revalidation"))?
                .filter(|found| found.token.id == *id && found.user.id == self.user_id)
                .map(actor_from_token)
                .ok_or(AuthDenied::Unauthorized),
            CredentialProof::PasswordHash(hash) => db
                .user_by_id(self.user_id)
                .await
                .map_err(|err| internal(err, "password revalidation"))?
                .filter(|user| user.is_active() && user.password_hash.as_ref() == Some(hash))
                .map(actor_from_password)
                .ok_or(AuthDenied::Unauthorized),
        }
    }
}

pub async fn authenticate_with_credential(
    db: &Db,
    header: Option<&str>,
    config: &AuthConfig,
) -> Result<Option<(Actor, LiveCredential)>, AuthDenied> {
    let Some(header) = header else {
        return Ok(None);
    };
    let header = header.trim();
    if header.is_empty() {
        return Ok(None);
    }

    let credentials = token::parse_authorization(header).map_err(|err| {
        tracing::debug!(error = %err, "malformed Authorization header");
        AuthDenied::Unauthorized
    })?;

    match credentials {
        Credentials::Bearer(secret) => match token_actor(db, &secret).await? {
            Some(actor) => Ok(Some(actor)),
            None => Err(AuthDenied::Unauthorized),
        },
        Credentials::Basic { username, password } => {
            // git sends `<username>:<token>`; the username is advisory. Some
            // clients put the token in the username with an empty password.
            if let Some(actor) = token_actor(db, &password).await? {
                return Ok(Some(actor));
            }
            if password.is_empty() && token::is_token_shaped(&username) {
                if let Some(actor) = token_actor(db, &username).await? {
                    return Ok(Some(actor));
                }
            }
            if config.allow_password_git_auth && !username.is_empty() && !password.is_empty() {
                if let Some(user) = verified_password_user(db, &username, &password).await? {
                    let credential = LiveCredential {
                        user_id: user.id,
                        proof: CredentialProof::PasswordHash(
                            user.password_hash.clone().ok_or(AuthDenied::Unauthorized)?,
                        ),
                    };
                    return Ok(Some((actor_from_password(user), credential)));
                }
            }
            Err(AuthDenied::Unauthorized)
        }
    }
}

/// Like [`authenticate`] but rejects anonymous requests.
pub async fn authenticate_required(
    db: &Db,
    header: Option<&str>,
    config: &AuthConfig,
) -> Result<Actor, AuthDenied> {
    match authenticate(db, header, config).await? {
        Some(actor) => Ok(actor),
        None => Err(AuthDenied::Unauthorized),
    }
}

/// Authenticate a Bearer token without changing its last-used timestamp.
/// Checks the live token and account on each call; callers enforce their own scope policy.
pub async fn authenticate_bearer_without_touch(
    db: &Db,
    header: Option<&str>,
) -> Result<Actor, AuthDenied> {
    let Some(Ok(Credentials::Bearer(secret))) = header.map(token::parse_authorization) else {
        return Err(AuthDenied::Unauthorized);
    };
    db.token_with_user_by_hash(&hash_token(&secret))
        .await
        .map_err(|_| AuthDenied::Internal)?
        .map(actor_from_token)
        .ok_or(AuthDenied::Unauthorized)
}

/// Resolve a plaintext token to an actor, refreshing `last_used_at`.
async fn token_actor(
    db: &Db,
    plaintext: &str,
) -> Result<Option<(Actor, LiveCredential)>, AuthDenied> {
    let hash = hash_token(plaintext);
    let found = db
        .token_with_user_by_hash(&hash)
        .await
        .map_err(|err| internal(err, "token lookup"))?;

    let Some(found) = found else {
        return Ok(None);
    };

    // Best effort: a failed touch must not fail the request.
    if let Err(err) = db.touch_token_last_used(found.token.id).await {
        tracing::debug!(error = %err, "could not refresh token last_used_at");
    }

    let credential = LiveCredential {
        user_id: found.user.id,
        proof: CredentialProof::Token {
            id: found.token.id,
            hash,
        },
    };
    Ok(Some((actor_from_token(found), credential)))
}

fn actor_from_token(found: TokenWithUser) -> Actor {
    Actor::user(
        found.user.id,
        found.user.username,
        found.user.is_admin,
        Scope::from_token_scope(&found.token.scope),
    )
}

/// Resolve a username/password pair for browser login. HTTP Basic callers
/// must check their separate password-auth policy before calling this.
pub async fn password_actor(
    db: &Db,
    username: &str,
    password: &str,
) -> Result<Option<Actor>, AuthDenied> {
    Ok(verified_password_user(db, username, password)
        .await?
        .map(actor_from_password))
}

async fn verified_password_user(
    db: &Db,
    username: &str,
    password: &str,
) -> Result<Option<User>, AuthDenied> {
    let user: Option<User> = db
        .user_by_name(username)
        .await
        .map_err(|err| internal(err, "user lookup"))?;

    // Always burn one argon2 verification so unknown, disabled and
    // password-less accounts cost the same as a wrong password. Argon2 is
    // CPU-heavy, so it runs off the async worker threads.
    let (hash, known) = match user.filter(|user| user.is_active() && user.password_hash.is_some()) {
        Some(user) => (user.password_hash.clone().unwrap_or_default(), Some(user)),
        None => (String::new(), None),
    };
    let candidate = password.to_owned();
    let verified = tokio::task::spawn_blocking(move || {
        if hash.is_empty() {
            let _ = verify_password(&candidate, dummy_hash());
            false
        } else {
            verify_password(&candidate, &hash)
        }
    })
    .await
    .unwrap_or(false);
    Ok(known.filter(|_| verified))
}

fn actor_from_password(user: User) -> Actor {
    // Password logins are session-equivalent: no scope cap.
    Actor::user(user.id, user.username, user.is_admin, Scope::Full)
}

fn dummy_hash() -> &'static str {
    static HASH: OnceLock<String> = OnceLock::new();
    HASH.get_or_init(|| hash_password("meltingface-dummy").unwrap_or_default())
}

fn internal(err: meltingface_db::DbError, what: &'static str) -> AuthDenied {
    tracing::error!(error = %err, lookup = what, "authentication backend lookup failed");
    AuthDenied::Internal
}
