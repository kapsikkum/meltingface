//! Upstream mirrors.

use meltingface_core::RepoType;

use crate::error::DbError;
use crate::time::now;
use crate::Db;
use crate::Result;

/// Columns selected for every mirror query.
pub(crate) const MIRROR_COLUMNS: &str =
    "id, repo_id, upstream_endpoint, upstream_repo, upstream_type,
    include_globs, exclude_globs, revisions, token_ref, schedule, last_sync_at,
    last_upstream_sha, state, created_at";

/// A mirror configuration.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct Mirror {
    /// Surrogate key; also stored on the repo row and on jobs.
    pub id: i64,
    /// Repo UUID this mirror populates.
    pub repo_id: String,
    /// Upstream base URL (must be on the configured allowlist).
    pub upstream_endpoint: String,
    /// Upstream repo id as the upstream spells it.
    pub upstream_repo: String,
    /// `model` or `dataset` upstream.
    pub upstream_type: String,
    /// JSON array of include globs.
    pub include_globs: String,
    /// JSON array of exclude globs.
    pub exclude_globs: String,
    /// JSON array of revisions to mirror (`["main"]`, `["*"]`, ...).
    pub revisions: String,
    /// Name of the encrypted upstream credential.
    pub token_ref: Option<String>,
    /// Scheduling hint, e.g. `6h`.
    pub schedule: Option<String>,
    /// Unix seconds of the last successful sync.
    pub last_sync_at: Option<i64>,
    /// Upstream sha recorded after the last sync.
    pub last_upstream_sha: Option<String>,
    /// `pending`, `syncing`, `ready`, `error` or `paused`.
    pub state: String,
    /// Unix seconds.
    pub created_at: i64,
}

impl Mirror {
    /// Parsed upstream repo type.
    pub fn kind(&self) -> RepoType {
        RepoType::parse(&self.upstream_type).unwrap_or(RepoType::Model)
    }

    /// Parsed include globs.
    pub fn include(&self) -> Vec<String> {
        serde_json::from_str(&self.include_globs).unwrap_or_default()
    }

    /// Parsed exclude globs.
    pub fn exclude(&self) -> Vec<String> {
        serde_json::from_str(&self.exclude_globs).unwrap_or_default()
    }

    /// Parsed revision list.
    pub fn revision_list(&self) -> Vec<String> {
        serde_json::from_str(&self.revisions).unwrap_or_default()
    }
}

/// Fields required to create a mirror.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewMirror {
    /// Repo UUID this mirror populates.
    pub repo_id: String,
    /// Upstream base URL.
    pub upstream_endpoint: String,
    /// Upstream repo id.
    pub upstream_repo: String,
    /// Upstream repo type.
    pub upstream_type: RepoType,
    /// Include globs.
    pub include_globs: Vec<String>,
    /// Exclude globs.
    pub exclude_globs: Vec<String>,
    /// Revisions to mirror.
    pub revisions: Vec<String>,
    /// Encrypted credential reference.
    pub token_ref: Option<String>,
    /// Scheduling hint.
    pub schedule: Option<String>,
}

impl NewMirror {
    /// Mirror of `upstream_repo` on `endpoint` with the default revision set.
    pub fn new(
        repo_id: impl Into<String>,
        endpoint: impl Into<String>,
        upstream_repo: impl Into<String>,
        upstream_type: RepoType,
    ) -> Self {
        Self {
            repo_id: repo_id.into(),
            upstream_endpoint: endpoint.into(),
            upstream_repo: upstream_repo.into(),
            upstream_type,
            include_globs: Vec::new(),
            exclude_globs: Vec::new(),
            revisions: vec!["main".to_owned()],
            token_ref: None,
            schedule: None,
        }
    }
}

impl Db {
    /// Minimal status for an already authorized local repo. No upstream or job data.
    pub async fn mirror_status_by_repo(
        &self,
        repo_id: &str,
    ) -> Result<Option<(String, Option<i64>)>> {
        let status = sqlx::query_as("SELECT state, last_sync_at FROM mirrors WHERE repo_id = ?")
            .bind(repo_id)
            .fetch_optional(self.read_pool())
            .await?;
        Ok(status)
    }

    /// Create a mirror row. [`DbError::Conflict`] when the repo already has one.
    pub async fn create_mirror(&self, new: &NewMirror) -> Result<Mirror> {
        let mut conn = self.write_pool().acquire().await?;
        insert_mirror(&mut conn, new).await
    }

    /// Register a mirror and its approved first job in one transaction. The
    /// scheduler must never see a mirror without its initial pinned job.
    pub async fn create_planned_mirror(
        &self,
        new: &NewMirror,
        gated: bool,
        kind: &str,
        payload: &str,
    ) -> Result<(Mirror, i64)> {
        let mut tx = self.write_pool().begin().await?;
        let mirror = insert_mirror(&mut tx, new).await?;
        sqlx::query("UPDATE repos SET mirror_id = ?, gated = ? WHERE id = ?")
            .bind(mirror.id)
            .bind(gated)
            .bind(&mirror.repo_id)
            .execute(&mut *tx)
            .await?;
        let payload: serde_json::Value = serde_json::from_str(payload)?;
        let payload = serde_json::json!({ "mirror_id": mirror.id, "approved": payload });
        let at = now();
        let job_id = sqlx::query_scalar(
            "INSERT INTO jobs (kind, payload, state, max_attempts, created_at, run_after, mirror_id)
             VALUES (?, ?, 'queued', ?, ?, ?, ?) RETURNING id",
        )
        .bind(kind)
        .bind(payload.to_string())
        .bind(crate::DEFAULT_MAX_ATTEMPTS)
        .bind(at)
        .bind(at)
        .bind(mirror.id)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok((mirror, job_id))
    }

    /// Mirror by id.
    pub async fn mirror_by_id(&self, id: i64) -> Result<Option<Mirror>> {
        let sql = format!("SELECT {MIRROR_COLUMNS} FROM mirrors WHERE id = ?");
        let mirror = sqlx::query_as::<_, Mirror>(&sql)
            .bind(id)
            .fetch_optional(self.read_pool())
            .await?;
        Ok(mirror)
    }

    /// Mirror attached to a repo.
    pub async fn mirror_by_repo(&self, repo_id: &str) -> Result<Option<Mirror>> {
        let sql = format!("SELECT {MIRROR_COLUMNS} FROM mirrors WHERE repo_id = ?");
        let mirror = sqlx::query_as::<_, Mirror>(&sql)
            .bind(repo_id)
            .fetch_optional(self.read_pool())
            .await?;
        Ok(mirror)
    }

    /// All mirrors, oldest first.
    pub async fn list_mirrors(&self) -> Result<Vec<Mirror>> {
        let sql = format!("SELECT {MIRROR_COLUMNS} FROM mirrors ORDER BY id");
        let mirrors = sqlx::query_as::<_, Mirror>(&sql)
            .fetch_all(self.read_pool())
            .await?;
        Ok(mirrors)
    }

    /// Set the mirror state (`pending`, `syncing`, `ready`, `error`, `paused`).
    pub async fn set_mirror_state(&self, id: i64, state: &str) -> Result<()> {
        let rows = sqlx::query("UPDATE mirrors SET state = ? WHERE id = ?")
            .bind(state)
            .bind(id)
            .execute(self.write_pool())
            .await?
            .rows_affected();
        if rows == 0 {
            return Err(DbError::NotFound);
        }
        Ok(())
    }

    /// Record a successful sync: upstream sha, timestamp, and `ready` state.
    pub async fn record_mirror_sync(
        &self,
        id: i64,
        upstream_sha: Option<&str>,
        at: Option<i64>,
    ) -> Result<()> {
        let rows = sqlx::query(
            "UPDATE mirrors
             SET last_upstream_sha = COALESCE(?, last_upstream_sha),
                 last_sync_at = ?,
                 state = 'ready'
             WHERE id = ?",
        )
        .bind(upstream_sha)
        .bind(at.unwrap_or_else(now))
        .bind(id)
        .execute(self.write_pool())
        .await?
        .rows_affected();
        if rows == 0 {
            return Err(DbError::NotFound);
        }
        Ok(())
    }

    /// Delete a mirror; the repo itself is left in place.
    pub async fn delete_mirror(&self, id: i64) -> Result<bool> {
        let rows = sqlx::query("DELETE FROM mirrors WHERE id = ?")
            .bind(id)
            .execute(self.write_pool())
            .await?
            .rows_affected();
        Ok(rows > 0)
    }
}

async fn insert_mirror(conn: &mut sqlx::SqliteConnection, new: &NewMirror) -> Result<Mirror> {
    let sql = format!(
        r#"INSERT INTO mirrors
             (repo_id, upstream_endpoint, upstream_repo, upstream_type, include_globs,
              exclude_globs, revisions, token_ref, schedule, state, created_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?)
           RETURNING {MIRROR_COLUMNS}"#
    );
    let mirror = sqlx::query_as::<_, Mirror>(&sql)
        .bind(new.repo_id.as_str())
        .bind(new.upstream_endpoint.as_str())
        .bind(new.upstream_repo.as_str())
        .bind(new.upstream_type.as_str())
        .bind(serde_json::to_string(&new.include_globs)?)
        .bind(serde_json::to_string(&new.exclude_globs)?)
        .bind(serde_json::to_string(&new.revisions)?)
        .bind(new.token_ref.as_deref())
        .bind(new.schedule.as_deref())
        .bind(now())
        .fetch_one(conn)
        .await
        .map_err(|err| DbError::unique_conflict(err, "repo already has a mirror"))?;
    Ok(mirror)
}
