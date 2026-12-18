//! API access tokens.
//!
//! Only the sha256 of a token is stored; the plaintext is shown to the user
//! once, at creation time.

use crate::error::DbError;
use crate::time::now;
use crate::users::{User, USER_COLUMNS};
use crate::Db;
use crate::Result;

/// Columns selected for every [`Token`] query.
pub(crate) const TOKEN_COLUMNS: &str =
    "id, user_id, name, token_hash, scope, created_at, last_used_at, expires_at";

/// Minimum age of `last_used_at` before it is rewritten (seconds). Tokens are
/// used on every request, so without this the write pool would be hammered.
pub const LAST_USED_THROTTLE: i64 = 60;

/// A stored token.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct Token {
    /// Surrogate key.
    pub id: i64,
    /// Owning user.
    pub user_id: i64,
    /// Human label chosen by the user.
    pub name: String,
    /// Lowercase hex sha256 of the plaintext token.
    pub token_hash: String,
    /// `read` or `write`.
    pub scope: String,
    /// Unix seconds.
    pub created_at: i64,
    /// Unix seconds, throttled.
    pub last_used_at: Option<i64>,
    /// Unix seconds; `None` means it never expires.
    pub expires_at: Option<i64>,
}

impl Token {
    /// `true` when the token is still within its validity window.
    pub fn is_live(&self, at: i64) -> bool {
        self.expires_at.is_none_or(|expires| expires > at)
    }
}

/// A token together with its owner, as resolved for an incoming request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenWithUser {
    /// The presented token.
    pub token: Token,
    /// Its owner.
    pub user: User,
}

impl Db {
    /// Store a new token. `token_hash` is the sha256 hex digest of the plaintext.
    pub async fn insert_token(
        &self,
        user_id: i64,
        name: &str,
        token_hash: &str,
        scope: &str,
        expires_at: Option<i64>,
    ) -> Result<Token> {
        let sql = format!(
            r#"INSERT INTO tokens (user_id, name, token_hash, scope, created_at, expires_at)
               VALUES (?, ?, ?, ?, ?, ?)
               RETURNING {TOKEN_COLUMNS}"#
        );
        let token = sqlx::query_as::<_, Token>(&sql)
            .bind(user_id)
            .bind(name)
            .bind(token_hash)
            .bind(scope)
            .bind(now())
            .bind(expires_at)
            .fetch_one(self.write_pool())
            .await
            .map_err(|err| DbError::unique_conflict(err, "token already exists"))?;
        Ok(token)
    }

    /// Raw token row by hash, regardless of expiry or account state.
    pub async fn token_by_hash(&self, token_hash: &str) -> Result<Option<Token>> {
        let sql = format!("SELECT {TOKEN_COLUMNS} FROM tokens WHERE token_hash = ?");
        let token = sqlx::query_as::<_, Token>(&sql)
            .bind(token_hash)
            .fetch_optional(self.read_pool())
            .await?;
        Ok(token)
    }

    /// Resolve a presented token hash to its token and owner.
    ///
    /// Expired tokens and disabled owners yield `None`, so the caller does not
    /// have to special-case them (and gets the same response as an unknown
    /// token, which avoids leaking account state).
    pub async fn token_with_user_by_hash(&self, token_hash: &str) -> Result<Option<TokenWithUser>> {
        self.live_token_with_user(self.token_by_hash(token_hash).await?)
            .await
    }

    /// Revalidate the exact originating token for a derived credential.
    pub async fn token_with_user_by_id(&self, id: i64) -> Result<Option<TokenWithUser>> {
        let sql = format!("SELECT {TOKEN_COLUMNS} FROM tokens WHERE id = ?");
        let token = sqlx::query_as::<_, Token>(&sql)
            .bind(id)
            .fetch_optional(self.read_pool())
            .await?;
        self.live_token_with_user(token).await
    }

    async fn live_token_with_user(&self, token: Option<Token>) -> Result<Option<TokenWithUser>> {
        let Some(token) = token else {
            return Ok(None);
        };
        if !token.is_live(now()) {
            return Ok(None);
        }
        let user_sql = format!("SELECT {USER_COLUMNS} FROM users WHERE id = ? AND disabled = 0");
        let user = sqlx::query_as::<_, User>(&user_sql)
            .bind(token.user_id)
            .fetch_optional(self.read_pool())
            .await?;
        Ok(user.map(|user| TokenWithUser { token, user }))
    }

    /// Refresh `last_used_at`, but at most once per [`LAST_USED_THROTTLE`].
    ///
    /// Returns `true` when the row was actually written.
    pub async fn touch_token_last_used(&self, id: i64) -> Result<bool> {
        let at = now();
        let rows = sqlx::query(
            "UPDATE tokens SET last_used_at = ?
             WHERE id = ? AND (last_used_at IS NULL OR last_used_at < ?)",
        )
        .bind(at)
        .bind(id)
        .bind(at - LAST_USED_THROTTLE)
        .execute(self.write_pool())
        .await?
        .rows_affected();
        Ok(rows > 0)
    }

    /// Tokens owned by a user, newest first. Hashes are included; callers that
    /// render them must not.
    pub async fn list_user_tokens(&self, user_id: i64) -> Result<Vec<Token>> {
        let sql = format!(
            "SELECT {TOKEN_COLUMNS} FROM tokens WHERE user_id = ? ORDER BY created_at DESC, id DESC"
        );
        let tokens = sqlx::query_as::<_, Token>(&sql)
            .bind(user_id)
            .fetch_all(self.read_pool())
            .await?;
        Ok(tokens)
    }

    /// Delete a token the user owns; `false` when it did not exist.
    pub async fn revoke_token(&self, user_id: i64, token_id: i64) -> Result<bool> {
        let rows = sqlx::query("DELETE FROM tokens WHERE id = ? AND user_id = ?")
            .bind(token_id)
            .bind(user_id)
            .execute(self.write_pool())
            .await?
            .rows_affected();
        Ok(rows > 0)
    }

    /// Delete every token whose expiry has passed; returns the number removed.
    pub async fn delete_expired_tokens(&self) -> Result<u64> {
        let rows =
            sqlx::query("DELETE FROM tokens WHERE expires_at IS NOT NULL AND expires_at <= ?")
                .bind(now())
                .execute(self.write_pool())
                .await?
                .rows_affected();
        Ok(rows)
    }
}
