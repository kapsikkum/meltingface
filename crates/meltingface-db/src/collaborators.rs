//! Per-repo collaborators.
//!
//! Gated-repo access grants are stored here too, as a `read` collaboration.

use crate::error::DbError;
use crate::orgs::OrgRole;
use crate::Db;
use crate::Result;

/// Columns selected for every collaborator query.
pub(crate) const COLLABORATOR_COLUMNS: &str = "repo_id, user_id, role";

/// A collaborator grant.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct Collaborator {
    /// Repo UUID.
    pub repo_id: String,
    /// User id.
    pub user_id: i64,
    /// `read`, `write` or `admin`.
    pub role: String,
}

impl Collaborator {
    /// Parsed role.
    pub fn role(&self) -> Option<OrgRole> {
        OrgRole::parse(&self.role)
    }
}

impl Db {
    /// Add a collaborator or change their role.
    pub async fn upsert_collaborator(
        &self,
        repo_id: &str,
        user_id: i64,
        role: OrgRole,
    ) -> Result<Collaborator> {
        let sql = format!(
            r#"INSERT INTO repo_collaborators (repo_id, user_id, role)
               VALUES (?, ?, ?)
               ON CONFLICT (repo_id, user_id) DO UPDATE SET role = excluded.role
               RETURNING {COLLABORATOR_COLUMNS}"#
        );
        let collaborator = sqlx::query_as::<_, Collaborator>(&sql)
            .bind(repo_id)
            .bind(user_id)
            .bind(role.as_str())
            .fetch_one(self.write_pool())
            .await
            .map_err(|err| DbError::unique_conflict(err, "collaborator already exists"))?;
        Ok(collaborator)
    }

    /// The user's role on the repo, if any.
    pub async fn collaborator_role(&self, repo_id: &str, user_id: i64) -> Result<Option<String>> {
        let row: Option<(String,)> =
            sqlx::query_as("SELECT role FROM repo_collaborators WHERE repo_id = ? AND user_id = ?")
                .bind(repo_id)
                .bind(user_id)
                .fetch_optional(self.read_pool())
                .await?;
        Ok(row.map(|(role,)| role))
    }

    /// Remove a collaborator; `false` when there was nothing to remove.
    pub async fn remove_collaborator(&self, repo_id: &str, user_id: i64) -> Result<bool> {
        let rows = sqlx::query("DELETE FROM repo_collaborators WHERE repo_id = ? AND user_id = ?")
            .bind(repo_id)
            .bind(user_id)
            .execute(self.write_pool())
            .await?
            .rows_affected();
        Ok(rows > 0)
    }

    /// All collaborators of a repo.
    pub async fn list_collaborators(&self, repo_id: &str) -> Result<Vec<Collaborator>> {
        let sql = format!(
            r#"SELECT {COLLABORATOR_COLUMNS} FROM repo_collaborators
               WHERE repo_id = ?
               ORDER BY CASE role WHEN 'admin' THEN 0 WHEN 'write' THEN 1 ELSE 2 END, user_id"#
        );
        let collaborators = sqlx::query_as::<_, Collaborator>(&sql)
            .bind(repo_id)
            .fetch_all(self.read_pool())
            .await?;
        Ok(collaborators)
    }
}
