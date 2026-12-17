//! Audit trail for privileged actions.

use crate::error::DbError;
use crate::time::now;
use crate::Db;
use crate::Result;

/// Columns selected for every audit query.
pub(crate) const AUDIT_COLUMNS: &str = "id, actor, action, target, at, details";

/// One audit record.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct AuditEntry {
    /// Surrogate key.
    pub id: i64,
    /// Who acted: `user:<name>`, `token:<id>` or `anonymous`.
    pub actor: Option<String>,
    /// Dotted action name, e.g. `repo.delete`.
    pub action: String,
    /// What was acted on, e.g. `model:acme/bert`.
    pub target: Option<String>,
    /// Unix seconds.
    pub at: i64,
    /// Free-form JSON or text details.
    pub details: Option<String>,
}

impl Db {
    /// Append an entry and return its id.
    pub async fn record_audit(
        &self,
        actor: Option<&str>,
        action: &str,
        target: Option<&str>,
        details: Option<&str>,
    ) -> Result<i64> {
        let row: Option<(i64,)> = sqlx::query_as(
            "INSERT INTO audit_log (actor, action, target, at, details)
             VALUES (?, ?, ?, ?, ?)
             RETURNING id",
        )
        .bind(actor)
        .bind(action)
        .bind(target)
        .bind(now())
        .bind(details)
        .fetch_optional(self.write_pool())
        .await?;
        row.map(|(id,)| id)
            .ok_or_else(|| DbError::Invalid("audit insert returned no id".to_owned()))
    }

    /// Most recent entries, newest first.
    pub async fn recent_audit(&self, limit: i64) -> Result<Vec<AuditEntry>> {
        let sql =
            format!("SELECT {AUDIT_COLUMNS} FROM audit_log ORDER BY at DESC, id DESC LIMIT ?");
        let entries = sqlx::query_as::<_, AuditEntry>(&sql)
            .bind(limit.clamp(0, 1000))
            .fetch_all(self.read_pool())
            .await?;
        Ok(entries)
    }

    /// Entries for one target, newest first.
    pub async fn audit_for_target(&self, target: &str, limit: i64) -> Result<Vec<AuditEntry>> {
        let sql = format!(
            "SELECT {AUDIT_COLUMNS} FROM audit_log WHERE target = ? ORDER BY at DESC, id DESC LIMIT ?"
        );
        let entries = sqlx::query_as::<_, AuditEntry>(&sql)
            .bind(target)
            .bind(limit.clamp(0, 1000))
            .fetch_all(self.read_pool())
            .await?;
        Ok(entries)
    }
}
