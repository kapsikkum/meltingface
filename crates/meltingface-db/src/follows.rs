//! User-to-user follows.
//!
//! Lists and counts only include active accounts: a disabled follower or
//! followee disappears from counts and pages without deleting the stored row.

use crate::error::DbError;
use crate::time::now;
use crate::Db;
use crate::Result;

/// Only the public fields needed for a follow list.
#[derive(Debug, sqlx::FromRow)]
pub struct FollowUser {
    pub username: String,
    pub display_name: Option<String>,
    pub bio: Option<String>,
}

impl Db {
    /// Record that `follower_id` follows `followee_id`.
    ///
    /// Returns `false` when the follow already existed. Both accounts must be
    /// active, distinct users.
    pub async fn follow_user(&self, follower_id: i64, followee_id: i64) -> Result<bool> {
        self.set_follow(follower_id, followee_id, true).await
    }

    /// Remove a follow edge between active users. Returns `false` when no
    /// edge was stored.
    pub async fn unfollow_user(&self, follower_id: i64, followee_id: i64) -> Result<bool> {
        self.set_follow(follower_id, followee_id, false).await
    }

    async fn set_follow(&self, follower_id: i64, followee_id: i64, follow: bool) -> Result<bool> {
        if follower_id == followee_id {
            return Err(DbError::Invalid(
                "a follow requires two distinct users".into(),
            ));
        }
        // Take the write lock before checking accounts so a concurrent disable
        // or deletion cannot slip between authorization and either mutation.
        let mut tx = self.write_pool().begin_with("BEGIN IMMEDIATE").await?;
        let (active,): (i64,) =
            sqlx::query_as("SELECT COUNT(*) FROM users WHERE id IN (?, ?) AND disabled = 0")
                .bind(follower_id)
                .bind(followee_id)
                .fetch_one(&mut *tx)
                .await?;
        if active != 2 {
            return Err(DbError::NotFound);
        }

        let mut mutation = if follow {
            sqlx::query(
                "INSERT INTO follows (follower_id, followee_id, created_at) VALUES (?, ?, ?) \
                 ON CONFLICT (follower_id, followee_id) DO NOTHING",
            )
        } else {
            sqlx::query("DELETE FROM follows WHERE follower_id = ? AND followee_id = ?")
        }
        .bind(follower_id)
        .bind(followee_id);
        if follow {
            mutation = mutation.bind(now());
        }
        let rows = mutation.execute(&mut *tx).await?.rows_affected();
        tx.commit().await?;
        Ok(rows > 0)
    }

    /// Whether the active user `follower_id` currently follows the active user `followee_id`.
    pub async fn is_following(&self, follower_id: i64, followee_id: i64) -> Result<bool> {
        let row: Option<(i64,)> = sqlx::query_as(
            r#"SELECT 1 FROM follows f
               JOIN users src ON src.id = f.follower_id AND src.disabled = 0
               JOIN users dst ON dst.id = f.followee_id AND dst.disabled = 0
               WHERE f.follower_id = ? AND f.followee_id = ?"#,
        )
        .bind(follower_id)
        .bind(followee_id)
        .fetch_optional(self.read_pool())
        .await?;
        Ok(row.is_some())
    }

    /// `(followers, following)` counts, excluding edges with a disabled account.
    pub async fn follow_counts(&self, user_id: i64) -> Result<(i64, i64)> {
        let row: Option<(i64, i64)> = sqlx::query_as(
            r#"SELECT
                 (SELECT COUNT(*) FROM follows f
                  JOIN users u ON u.id = f.follower_id AND u.disabled = 0
                  WHERE f.followee_id = subject.id),
                 (SELECT COUNT(*) FROM follows f
                  JOIN users u ON u.id = f.followee_id AND u.disabled = 0
                  WHERE f.follower_id = subject.id)
               FROM users subject WHERE subject.id = ? AND subject.disabled = 0"#,
        )
        .bind(user_id)
        .fetch_optional(self.read_pool())
        .await?;
        Ok(row.unwrap_or_default())
    }

    /// Active users following `user_id`, newest follow first.
    pub async fn list_followers(
        &self,
        user_id: i64,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<FollowUser>> {
        let users = sqlx::query_as::<_, FollowUser>(
            r#"SELECT u.username, u.display_name, u.bio
               FROM follows f JOIN users u ON u.id = f.follower_id
               JOIN users subject ON subject.id = f.followee_id AND subject.disabled = 0
               WHERE f.followee_id = ? AND u.disabled = 0
               ORDER BY f.created_at DESC, u.id ASC
               LIMIT ? OFFSET ?"#,
        )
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
    ) -> Result<Vec<FollowUser>> {
        let users = sqlx::query_as::<_, FollowUser>(
            r#"SELECT u.username, u.display_name, u.bio
               FROM follows f JOIN users u ON u.id = f.followee_id
               JOIN users subject ON subject.id = f.follower_id AND subject.disabled = 0
               WHERE f.follower_id = ? AND u.disabled = 0
               ORDER BY f.created_at DESC, u.id ASC
               LIMIT ? OFFSET ?"#,
        )
        .bind(user_id)
        .bind(limit.clamp(0, 1000))
        .bind(offset.max(0))
        .fetch_all(self.read_pool())
        .await?;
        Ok(users)
    }
}
