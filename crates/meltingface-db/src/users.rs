//! Users.

use crate::error::DbError;
use crate::time::now;
use crate::Db;
use crate::Result;

/// Columns selected for every [`User`] query.
pub(crate) const USER_COLUMNS: &str = "id, username, email, password_hash, is_admin, disabled, created_at, display_name, bio, website, location, readme";

/// Same columns qualified for joins (profile follow lists).
pub(crate) const USER_COLUMNS_QUALIFIED: &str = "u.id, u.username, u.email, u.password_hash, u.is_admin, u.disabled, u.created_at, u.display_name, u.bio, u.website, u.location, u.readme";

/// A user account.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct User {
    /// Surrogate key.
    pub id: i64,
    /// Login name; also the user's namespace.
    pub username: String,
    /// Optional e-mail address.
    pub email: Option<String>,
    /// Argon2id PHC string, `None` until a password is set.
    pub password_hash: Option<String>,
    /// Site administrator flag.
    pub is_admin: bool,
    /// Disabled accounts cannot authenticate.
    pub disabled: bool,
    /// Unix seconds.
    pub created_at: i64,
    /// Optional profile display name.
    pub display_name: Option<String>,
    /// Optional short biography.
    pub bio: Option<String>,
    /// Optional external website URL (http/https only).
    pub website: Option<String>,
    /// Optional location text.
    pub location: Option<String>,
    /// Editable Markdown profile README.
    pub readme: String,
}

impl User {
    /// `true` when the account may authenticate.
    pub fn is_active(&self) -> bool {
        !self.disabled
    }
}

impl Db {
    /// Create a user and its namespace in one transaction.
    ///
    /// Returns [`DbError::Conflict`] when the username (or the namespace) is
    /// already taken, case-insensitively.
    pub async fn create_user(
        &self,
        username: &str,
        email: Option<&str>,
        password_hash: Option<&str>,
        is_admin: bool,
    ) -> Result<User> {
        let created_at = now();
        let mut tx = self.write_pool().begin().await?;

        let sql = format!(
            r#"INSERT INTO users (username, email, password_hash, is_admin, created_at)
               VALUES (?, ?, ?, ?, ?)
               RETURNING {USER_COLUMNS}"#
        );
        let user = sqlx::query_as::<_, User>(&sql)
            .bind(username)
            .bind(email)
            .bind(password_hash)
            .bind(is_admin)
            .bind(created_at)
            .fetch_one(&mut *tx)
            .await
            .map_err(|err| DbError::unique_conflict(err, "username already taken"))?;

        sqlx::query(
            "INSERT INTO namespaces (name, kind, owner_id, created_at) VALUES (?, 'user', ?, ?)",
        )
        .bind(user.username.as_str())
        .bind(user.id)
        .bind(created_at)
        .execute(&mut *tx)
        .await
        .map_err(|err| DbError::unique_conflict(err, "namespace already taken"))?;

        tx.commit().await?;
        Ok(user)
    }

    /// Look a user up by exact username (case-insensitive).
    pub async fn user_by_name(&self, username: &str) -> Result<Option<User>> {
        let sql = format!("SELECT {USER_COLUMNS} FROM users WHERE username = ?");
        let user = sqlx::query_as::<_, User>(&sql)
            .bind(username)
            .fetch_optional(self.read_pool())
            .await?;
        Ok(user)
    }

    /// Look a user up by id.
    pub async fn user_by_id(&self, id: i64) -> Result<Option<User>> {
        let sql = format!("SELECT {USER_COLUMNS} FROM users WHERE id = ?");
        let user = sqlx::query_as::<_, User>(&sql)
            .bind(id)
            .fetch_optional(self.read_pool())
            .await?;
        Ok(user)
    }

    /// Like [`Db::user_by_id`] but maps a missing row to [`DbError::NotFound`].
    pub async fn user_required(&self, id: i64) -> Result<User> {
        self.user_by_id(id).await?.ok_or(DbError::NotFound)
    }

    /// Replace (or clear) the password hash.
    pub async fn set_user_password_hash(&self, id: i64, hash: Option<&str>) -> Result<()> {
        let rows = sqlx::query("UPDATE users SET password_hash = ? WHERE id = ?")
            .bind(hash)
            .bind(id)
            .execute(self.write_pool())
            .await?
            .rows_affected();
        if rows == 0 {
            return Err(DbError::NotFound);
        }
        Ok(())
    }

    /// Enable or disable an account.
    pub async fn set_user_disabled(&self, id: i64, disabled: bool) -> Result<()> {
        let rows = sqlx::query("UPDATE users SET disabled = ? WHERE id = ?")
            .bind(disabled)
            .bind(id)
            .execute(self.write_pool())
            .await?
            .rows_affected();
        if rows == 0 {
            return Err(DbError::NotFound);
        }
        Ok(())
    }

    /// Grant or revoke site administrator rights.
    pub async fn set_user_admin(&self, id: i64, is_admin: bool) -> Result<()> {
        let rows = sqlx::query("UPDATE users SET is_admin = ? WHERE id = ?")
            .bind(is_admin)
            .bind(id)
            .execute(self.write_pool())
            .await?
            .rows_affected();
        if rows == 0 {
            return Err(DbError::NotFound);
        }
        Ok(())
    }

    /// All users, ordered by name (admin UI).
    pub async fn list_users(&self) -> Result<Vec<User>> {
        let sql = format!("SELECT {USER_COLUMNS} FROM users ORDER BY username");
        let users = sqlx::query_as::<_, User>(&sql)
            .fetch_all(self.read_pool())
            .await?;
        Ok(users)
    }

    /// Replace the editable profile fields of a user.
    pub async fn update_user_profile(
        &self,
        id: i64,
        display_name: Option<&str>,
        bio: Option<&str>,
        website: Option<&str>,
        location: Option<&str>,
        readme: &str,
    ) -> Result<User> {
        let sql = format!(
            r#"UPDATE users
               SET display_name = ?, bio = ?, website = ?, location = ?, readme = ?
               WHERE id = ?
               RETURNING {USER_COLUMNS}"#
        );
        let user = sqlx::query_as::<_, User>(&sql)
            .bind(display_name)
            .bind(bio)
            .bind(website)
            .bind(location)
            .bind(readme)
            .bind(id)
            .fetch_optional(self.write_pool())
            .await?
            .ok_or(DbError::NotFound)?;
        Ok(user)
    }
}
