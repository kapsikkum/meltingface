//! User-to-user follows.
//!
//! Lists and counts only include active accounts: a disabled follower or
//! followee disappears from counts and pages without deleting the stored row.

use crate::error::DbError;
use crate::time::now;
use crate::users::{User, USER_COLUMNS_QUALIFIED};
use crate::Db;
use crate::Result;

impl Db {
    /// Record that `follower_id` follows `followee_id`.
    ///
    /// Returns `false` when the follow already existed (or when either account
    /// is not an active user). Self-follow is rejected.
    pub async fn follow_user(&self, follower_id: i64, followee_id: i64) -> Result<bool> {
        if follower_id == followee_id {
            return Err(DbError::Invalid("a user cannot follow themselves".to_owned()));
        }
        let rows = sqlx::query(
            r#"INSERT INTO follows (follower_id, followee_id, created_at)
               SELECT ?, ?, ?
               WHERE EXISTS (SELECT 1 FROM users WHERE id = ? AND disabled = 0)
                 AND EXISTS (SELECT 1 FROM users WHERE id = ? AND disabled = 0)
               ON CONFLICT (follower_id, followee_id) DO NOTHING"#,
        )
        .bind(follower_id)
        .bind(followee_id)
        .bind(now())
        .bind(follower_id)
        .bind(followee_id)
        .execute(self.write_pool())
        .await?
        .rows_affected();
        Ok(rows > 0)
    }

    /// Remove a follow edge. Returns `false` when nothing was stored.
    pub async fn unfollow_user(&self, follower_id: i64, followee_id: i64) -> Result<bool> {
        let rows = sqlx::query("DELETE FROM follows WHERE follower_id = ? AND followee_id = ?")
            .bind(follower_id)
            .bind(followee_id)
            .execute(self.write_pool())
            .await?
            .rows_affected();
        Ok(rows > 0)
    }

    /// Whether `follower_id` currently follows `followee_id`.
    pub async fn is_following(&self, follower_id: i64, followee_id: i64) -> Result<bool> {
        let row: Option<(i64,)> = sqlx::query_as(
            "SELECT 1 FROM follows WHERE follower_id = ? AND followee_id = ?",
        )
        .bind(follower_id)
        .bind(followee_id)
        .fetch_optional(self.read_pool())
        .await?;
        Ok(row.is_some())
    }

    /// `(followers, following)` counts for `user_id`, excluding disabled
    /// accounts on the other side of each edge.
    pub async fn follow_counts(&self, user_id: i64) -> Result<(i64, i64)> {
        let row: (i64, i64) = sqlx::query_as(
            r#"SELECT
                 (SELECT COUNT(*) FROM follows f
                  JOIN users u ON u.id = f.follower_id AND u.disabled = 0
                  WHERE f.followee_id = ?),
                 (SELECT COUNT(*) FROM follows f
                  JOIN users u ON u.id = f.followee_id AND u.disabled = 0
                  WHERE f.follower_id = ?)"#,
        )
        .bind(user_id)
        .bind(user_id)
        .fetch_one(self.read_pool())
        .await?;
        Ok(row)
    }

    /// Active users following `user_id`, newest follow first.
    pub async fn list_followers(
        &self,
        user_id: i64,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<User>> {
        let sql = format!(
            r#"SELECT {USER_COLUMNS_QUALIFIED}
               FROM follows f JOIN users u ON u.id = f.follower_id
               WHERE f.followee_id = ? AND u.disabled = 0
               ORDER BY f.created_at DESC, u.id ASC
               LIMIT ? OFFSET ?"#
        );
        let users = sqlx::query_as::<_, User>(&sql)
            .bind(user_id)
            .bind(limit.clamp(0, 1000))
            .bind(offset.max(0))
            .fetch_all(self.read_pool())
            .await?;
        Ok(users)
    }

    /// Active users followed by `user_id`, newest follow first.
    pub async fn list_following(
        &self,
        user_id: i64,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<User>> {
        let sql = format!(
            r#"SELECT {USER_COLUMNS_QUALIFIED}
               FROM follows f JOIN users u ON u.id = f.followee_id
               WHERE f.follower_id = ? AND u.disabled = 0
               ORDER BY f.created_at DESC, u.id ASC
               LIMIT ? OFFSET ?"#
        );
        let users = sqlx::query_as::<_, User>(&sql)
            .bind(user_id)
            .bind(limit.clamp(0, 1000))
            .bind(offset.max(0))
            .fetch_all(self.read_pool())
            .await?;
        Ok(users)
    }
}
