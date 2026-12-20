//! Read-only admin dashboard and job queue queries.
//!
//! Everything here is deliberately bounded: overview figures come from
//! aggregate SQL, and the job queue takes an explicit LIMIT/OFFSET. No query in
//! this module mutates state.

use sqlx::{QueryBuilder, Sqlite};

use crate::time::now;
use crate::{Db, Result};

/// Maximum byte length of a job kind in the admin view and its filters.
pub const ADMIN_JOB_KIND_MAX_BYTES: usize = 256;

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
/// object. Indexed bytes sum unique `lfs_objects` rows, not measurements of the
/// filesystem or object store.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct AdminStorage {
    /// Sum of per-namespace, per-OID logical LFS usage.
    pub logical_lfs_bytes: i64,
    /// Number of namespace/OID pairs contributing logical usage.
    pub logical_lfs_objects: i64,
    /// Additional live reserved bytes, after namespace/OID deduplication.
    pub reserved_lfs_bytes: i64,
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
    /// Job kind, e.g. `mirror_sync`, when within the display limit.
    pub kind: Option<String>,
    /// `queued`, `running`, `done` or `failed`.
    pub state: String,
    /// Attempts started so far.
    pub attempts: i64,
    /// Attempt budget.
    pub max_attempts: i64,
    /// Bounded JSON progress snapshot, if any.
    pub progress: Option<String>,
    /// Whether an error was recorded. Raw errors never leave this query.
    pub has_error: bool,
    /// Unix seconds.
    pub created_at: i64,
    /// Unix seconds.
    pub started_at: Option<i64>,
    /// Unix seconds.
    pub finished_at: Option<i64>,
    /// Whether the related mirror row still exists.
    pub mirror_exists: bool,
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
                          MAX(e.size) AS total,
                          MAX(CASE WHEN e.used = 1 THEN e.size ELSE 0 END) AS used,
                          MAX(e.used) AS has_reference
                   FROM repos r
                   JOIN lfs_quota_entries e ON e.repo_id = r.id
                   WHERE e.expires_at IS NULL OR e.expires_at >= ?
                   GROUP BY COALESCE(lower(r.namespace), ''), e.oid
               )
               SELECT
                   COALESCE((SELECT SUM(used) FROM per_namespace_oid), 0) AS logical_lfs_bytes,
                   (SELECT COUNT(*) FROM per_namespace_oid WHERE has_reference = 1) AS logical_lfs_objects,
                   COALESCE((SELECT SUM(total - used) FROM per_namespace_oid), 0) AS reserved_lfs_bytes,
                   (SELECT COUNT(*) FROM lfs_objects) AS indexed_lfs_objects,
                   COALESCE((SELECT SUM(size) FROM lfs_objects), 0) AS indexed_lfs_bytes"#,
        )
        .bind(at)
        .fetch_one(self.read_pool())
        .await?;
        Ok(storage)
    }

    /// One bounded page of jobs and its matching count from the same snapshot.
    pub async fn admin_jobs(
        &self,
        state: Option<&str>,
        kind: Option<&str>,
        limit: i64,
        offset: i64,
    ) -> Result<(Vec<AdminJobRow>, i64)> {
        let mut tx = self.read_pool().begin().await?;
        let mut count = QueryBuilder::new("SELECT COUNT(*) FROM jobs j");
        job_filters(&mut count, state, kind);
        let total = count.build_query_scalar().fetch_one(&mut *tx).await?;

        let mut page =
            QueryBuilder::new("SELECT j.id, CASE WHEN length(CAST(j.kind AS BLOB)) BETWEEN 1 AND ");
        page.push_bind(ADMIN_JOB_KIND_MAX_BYTES as i64)
            .push(r#" THEN j.kind END AS kind, j.state, j.attempts, j.max_attempts,
                      CASE WHEN length(CAST(j.progress AS BLOB)) <= 4096 THEN j.progress END AS progress,
                      (j.error IS NOT NULL AND j.error <> '') AS has_error,
                      j.created_at, j.started_at, j.finished_at,
                      (m.id IS NOT NULL) AS mirror_exists,
                      r."type" AS local_type,
                      r.namespace AS local_namespace,
                      r.name AS local_name
               FROM jobs j
               LEFT JOIN mirrors m ON m.id = j.mirror_id
               LEFT JOIN repos r ON r.id = m.repo_id"#);
        job_filters(&mut page, state, kind);
        page.push(" ORDER BY j.id DESC LIMIT ")
            .push_bind(limit.clamp(1, 101))
            .push(" OFFSET ")
            .push_bind(offset.max(0));
        let rows = page.build_query_as().fetch_all(&mut *tx).await?;
        tx.commit().await?;
        Ok((rows, total))
    }

    /// Distinct job kinds for the filter control, bounded to 50.
    pub async fn admin_job_kinds(&self, limit: i64) -> Result<Vec<String>> {
        let rows = sqlx::query_scalar(
            "SELECT DISTINCT kind FROM jobs
             WHERE length(CAST(kind AS BLOB)) BETWEEN 1 AND ? ORDER BY kind LIMIT ?",
        )
        .bind(ADMIN_JOB_KIND_MAX_BYTES as i64)
        .bind(limit.clamp(1, 50))
        .fetch_all(self.read_pool())
        .await?;
        Ok(rows)
    }
}

// Only add requested predicates so SQLite can use its job state/kind indexes.
fn job_filters<'a>(
    query: &mut QueryBuilder<'a, Sqlite>,
    state: Option<&'a str>,
    kind: Option<&'a str>,
) {
    if let Some(state) = state {
        query.push(" WHERE j.state = ").push_bind(state);
    }
    if let Some(kind) = kind {
        query
            .push(if state.is_some() { " AND" } else { " WHERE" })
            .push(" j.kind = ")
            .push_bind(kind);
    }
}
