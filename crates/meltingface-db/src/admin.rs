//! Read-only admin dashboard and job queue queries.
//!
//! Everything here is deliberately bounded: overview figures come from
//! aggregate SQL, and the job queue takes an explicit LIMIT/OFFSET. No query in
//! this module mutates state.

use crate::time::now;
use crate::{Db, Result};

/// Hub totals and state breakdowns for the admin overview.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct AdminCounts {
    /// All user rows.
    pub users: i64,
    /// Users with the site administrator flag.
    pub admins: i64,
    /// Disabled users.
    pub disabled_users: i64,
    /// Organization rows.
    pub orgs: i64,
    /// Model repositories.
    pub models: i64,
    /// Dataset repositories.
    pub datasets: i64,
    /// All mirrors.
    pub mirrors: i64,
    /// Mirrors in `pending`.
    pub mirrors_pending: i64,
    /// Mirrors in `syncing`.
    pub mirrors_syncing: i64,
    /// Mirrors in `ready`.
    pub mirrors_ready: i64,
    /// Mirrors in `error`.
    pub mirrors_error: i64,
    /// Mirrors in `paused`.
    pub mirrors_paused: i64,
    /// Jobs in `queued`.
    pub jobs_queued: i64,
    /// Jobs in `running`.
    pub jobs_running: i64,
    /// Jobs in `done`.
    pub jobs_done: i64,
    /// Jobs in `failed`.
    pub jobs_failed: i64,
}

/// Storage figures that are unambiguous from the database.
///
/// Logical bytes follow the quota contract: one LFS OID counts once per
/// namespace, even when several repositories or namespaces share one physical
/// object. Indexed physical bytes are unique `lfs_objects` rows recorded in the
/// database; they are not filesystem or object-store total usage.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct AdminStorage {
    /// Sum of per-namespace, per-OID logical LFS usage.
    pub logical_lfs_bytes: i64,
    /// Number of namespace/OID pairs contributing logical usage.
    pub logical_lfs_objects: i64,
    /// Unique LFS objects indexed in the database.
    pub indexed_lfs_objects: i64,
    /// Sum of indexed unique LFS object sizes.
    pub indexed_lfs_bytes: i64,
}

/// One job row joined to its mirror and local repository for admin links.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct AdminJobRow {
    /// Job id.
    pub id: i64,
    /// Job kind, e.g. `mirror_sync`.
    pub kind: String,
    /// `queued`, `running`, `done` or `failed`.
    pub state: String,
    /// Attempts started so far.
    pub attempts: i64,
    /// Attempt budget.
    pub max_attempts: i64,
    /// JSON progress payload, if any.
    pub progress: Option<String>,
    /// Last raw error (always redacted before display).
    pub error: Option<String>,
    /// Unix seconds.
    pub created_at: i64,
    /// Unix seconds.
    pub started_at: Option<i64>,
    /// Unix seconds.
    pub finished_at: Option<i64>,
    /// Unix seconds; backoff gate.
    pub run_after: i64,
    /// Related mirror id stored on the job, if any.
    pub mirror_id: Option<i64>,
    /// Whether the related mirror row still exists.
    pub mirror_exists: Option<i64>,
    /// Local repository id for the mirror, if any.
    pub local_repo_id: Option<String>,
    /// Local repository type (`model` or `dataset`).
    pub local_type: Option<String>,
    /// Local repository namespace.
    pub local_namespace: Option<String>,
    /// Local repository name.
    pub local_name: Option<String>,
}

impl Db {
    /// Overview counters and state breakdowns in one read-only query.
    pub async fn admin_counts(&self) -> Result<AdminCounts> {
        let counts = sqlx::query_as::<_, AdminCounts>(
            r#"SELECT
                 (SELECT COUNT(*) FROM users) AS users,
                 (SELECT COUNT(*) FROM users WHERE is_admin = 1) AS admins,
                 (SELECT COUNT(*) FROM users WHERE disabled = 1) AS disabled_users,
                 (SELECT COUNT(*) FROM orgs) AS orgs,
                 (SELECT COUNT(*) FROM repos WHERE "type" = 'model') AS models,
                 (SELECT COUNT(*) FROM repos WHERE "type" = 'dataset') AS datasets,
                 (SELECT COUNT(*) FROM mirrors) AS mirrors,
                 (SELECT COUNT(*) FROM mirrors WHERE state = 'pending') AS mirrors_pending,
                 (SELECT COUNT(*) FROM mirrors WHERE state = 'syncing') AS mirrors_syncing,
                 (SELECT COUNT(*) FROM mirrors WHERE state = 'ready') AS mirrors_ready,
                 (SELECT COUNT(*) FROM mirrors WHERE state = 'error') AS mirrors_error,
                 (SELECT COUNT(*) FROM mirrors WHERE state = 'paused') AS mirrors_paused,
                 (SELECT COUNT(*) FROM jobs WHERE state = 'queued') AS jobs_queued,
                 (SELECT COUNT(*) FROM jobs WHERE state = 'running') AS jobs_running,
                 (SELECT COUNT(*) FROM jobs WHERE state = 'done') AS jobs_done,
                 (SELECT COUNT(*) FROM jobs WHERE state = 'failed') AS jobs_failed"#,
        )
        .fetch_one(self.read_pool())
        .await?;
        Ok(counts)
    }

    /// Logical quota usage and indexed unique LFS payload bytes.
    pub async fn admin_storage(&self) -> Result<AdminStorage> {
        let at = now();
        let storage = sqlx::query_as::<_, AdminStorage>(
            r#"WITH per_namespace_oid AS (
                   SELECT COALESCE(lower(r.namespace), '') AS ns,
                          e.oid AS oid,
                          MAX(CASE WHEN e.used = 1 THEN e.size ELSE 0 END) AS used
                   FROM repos r
                   JOIN lfs_quota_entries e ON e.repo_id = r.id
                   WHERE e.expires_at IS NULL OR e.expires_at >= ?
                   GROUP BY COALESCE(lower(r.namespace), ''), e.oid
               )
               SELECT
                   COALESCE((SELECT SUM(used) FROM per_namespace_oid), 0) AS logical_lfs_bytes,
                   COALESCE((SELECT COUNT(*) FROM per_namespace_oid WHERE used > 0), 0) AS logical_lfs_objects,
                   (SELECT COUNT(*) FROM lfs_objects) AS indexed_lfs_objects,
                   COALESCE((SELECT SUM(size) FROM lfs_objects), 0) AS indexed_lfs_bytes"#,
        )
        .bind(at)
        .fetch_one(self.read_pool())
        .await?;
        Ok(storage)
    }

    /// Number of jobs matching the optional state and kind filters.
    pub async fn admin_job_count(&self, state: Option<&str>, kind: Option<&str>) -> Result<i64> {
        let row: (i64,) = sqlx::query_as(
            "SELECT COUNT(*) FROM jobs
             WHERE (? IS NULL OR state = ?)
               AND (? IS NULL OR kind = ?)",
        )
        .bind(state)
        .bind(state)
        .bind(kind)
        .bind(kind)
        .fetch_one(self.read_pool())
        .await?;
        Ok(row.0)
    }

    /// One bounded page of jobs, newest first, joined to mirror/repo links.
    pub async fn admin_jobs(
        &self,
        state: Option<&str>,
        kind: Option<&str>,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<AdminJobRow>> {
        let rows = sqlx::query_as::<_, AdminJobRow>(
            r#"SELECT j.id, j.kind, j.state, j.attempts, j.max_attempts, j.progress, j.error,
                      j.created_at, j.started_at, j.finished_at, j.run_after, j.mirror_id,
                      m.id AS mirror_exists,
                      r.id AS local_repo_id,
                      r."type" AS local_type,
                      r.namespace AS local_namespace,
                      r.name AS local_name
               FROM jobs j
               LEFT JOIN mirrors m ON m.id = j.mirror_id
               LEFT JOIN repos r ON r.id = m.repo_id
               WHERE (? IS NULL OR j.state = ?)
                 AND (? IS NULL OR j.kind = ?)
               ORDER BY j.id DESC
               LIMIT ? OFFSET ?"#,
        )
        .bind(state)
        .bind(state)
        .bind(kind)
        .bind(kind)
        .bind(limit.clamp(1, 101))
        .bind(offset.max(0))
        .fetch_all(self.read_pool())
        .await?;
        Ok(rows)
    }

    /// Distinct job kinds for the filter control, bounded to 50.
    pub async fn admin_job_kinds(&self, limit: i64) -> Result<Vec<String>> {
        let rows: Vec<(String,)> =
            sqlx::query_as("SELECT DISTINCT kind FROM jobs ORDER BY kind LIMIT ?")
                .bind(limit.clamp(1, 50))
                .fetch_all(self.read_pool())
                .await?;
        Ok(rows.into_iter().map(|(kind,)| kind).collect())
    }
}
