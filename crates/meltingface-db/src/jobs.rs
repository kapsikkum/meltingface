//! Durable job queue with leases.
//!
//! Workers claim a job with a single `UPDATE ... RETURNING`, renew the lease
//! while they work, and report progress at most every couple of seconds. A
//! crashed worker's lease expires and the job becomes claimable again.

use crate::time::now;
use crate::Db;
use crate::Result;

/// Columns selected for every job query.
pub(crate) const JOB_COLUMNS: &str = "id, kind, payload, state, attempts, max_attempts, progress,
    error, created_at, started_at, finished_at, lease_until, lease_owner, run_after, mirror_id";

/// Default lease length in seconds.
pub const DEFAULT_LEASE: i64 = 120;

/// Default attempt budget before a job is marked failed.
pub const DEFAULT_MAX_ATTEMPTS: i64 = 5;

/// Job lifecycle state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobState {
    /// Waiting to be claimed.
    Queued,
    /// Claimed, lease held.
    Running,
    /// Finished successfully.
    Done,
    /// Out of attempts.
    Failed,
}

impl JobState {
    /// Database spelling.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Done => "done",
            Self::Failed => "failed",
        }
    }

    /// Parse the database spelling.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "queued" => Some(Self::Queued),
            "running" => Some(Self::Running),
            "done" => Some(Self::Done),
            "failed" => Some(Self::Failed),
            _ => None,
        }
    }
}

/// A queued or running job.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct Job {
    /// Surrogate key.
    pub id: i64,
    /// Job kind, e.g. `mirror_sync`.
    pub kind: String,
    /// JSON payload.
    pub payload: String,
    /// `queued`, `running`, `done` or `failed`.
    pub state: String,
    /// Attempts started so far.
    pub attempts: i64,
    /// Attempt budget.
    pub max_attempts: i64,
    /// JSON progress blob.
    pub progress: Option<String>,
    /// Last error message.
    pub error: Option<String>,
    /// Unix seconds.
    pub created_at: i64,
    /// Unix seconds.
    pub started_at: Option<i64>,
    /// Unix seconds.
    pub finished_at: Option<i64>,
    /// Unix seconds; expiry makes a running job claimable again.
    pub lease_until: Option<i64>,
    /// Random token of the worker holding the lease. Every fenced update checks
    /// it, so a worker that lost its lease cannot overwrite the new owner.
    pub lease_owner: Option<String>,
    /// Unix seconds; backoff gate.
    pub run_after: i64,
    /// Related mirror, when the job belongs to one.
    pub mirror_id: Option<i64>,
}

impl Job {
    /// Parsed state.
    pub fn state(&self) -> Option<JobState> {
        JobState::parse(&self.state)
    }

    /// `true` when the lease has expired at `at`.
    pub fn lease_expired(&self, at: i64) -> bool {
        self.state == JobState::Running.as_str() && self.lease_until.is_some_and(|until| until < at)
    }
}

impl Db {
    /// Queue a job. `payload` must be valid JSON; `run_after` defaults to now.
    pub async fn enqueue_job(
        &self,
        kind: &str,
        payload: &str,
        mirror_id: Option<i64>,
        run_after: Option<i64>,
    ) -> Result<Job> {
        let at = now();
        let sql = format!(
            r#"INSERT INTO jobs (kind, payload, state, attempts, max_attempts, created_at,
                                 run_after, mirror_id)
               VALUES (?, ?, 'queued', 0, ?, ?, ?, ?)
               RETURNING {JOB_COLUMNS}"#
        );
        let job = sqlx::query_as::<_, Job>(&sql)
            .bind(kind)
            .bind(payload)
            .bind(DEFAULT_MAX_ATTEMPTS)
            .bind(at)
            .bind(run_after.unwrap_or(at))
            .bind(mirror_id)
            .fetch_one(self.write_pool())
            .await?;
        Ok(job)
    }

    /// Claim the oldest claimable job, optionally restricted to `kind`.
    ///
    /// Claimable means `queued` and past its backoff, or `running` with an
    /// expired lease and attempts left (a crash-looping job that exhausted its
    /// budget is failed by [`Db::requeue_expired_jobs`] instead). The claim is atomic: the `UPDATE` both selects and
    /// stamps the row, so concurrent workers never get the same job.
    pub async fn claim_next_job(&self, kind: Option<&str>, lease_secs: i64) -> Result<Option<Job>> {
        self.claim_job(kind, None, "", lease_secs).await
    }

    /// Claim one specific job, or the next matching job when `id` is absent.
    ///
    /// `owner` is the caller's fencing token: pass the same value to
    /// [`Db::heartbeat_job`], [`Db::complete_job_if_leased`] and
    /// [`Db::fail_job_if_leased`]. An empty owner stores `NULL` and makes the
    /// job only usable through the unfenced helpers.
    pub async fn claim_job(
        &self,
        kind: Option<&str>,
        id: Option<i64>,
        owner: &str,
        lease_secs: i64,
    ) -> Result<Option<Job>> {
        let at = now();
        let lease_until = at + lease_secs.max(1);
        let sql = format!(
            r#"UPDATE jobs
               SET state = 'running',
                   attempts = attempts + 1,
                   started_at = ?1,
                   lease_until = ?2,
                   lease_owner = NULLIF(?5, ''),
                   error = NULL
               WHERE id = (
                    SELECT candidate.id FROM jobs AS candidate
                    WHERE ((candidate.state = 'queued' AND candidate.run_after <= ?1)
                           OR (candidate.state = 'running' AND candidate.lease_until IS NOT NULL
                               AND candidate.lease_until <= ?1 AND candidate.attempts < candidate.max_attempts))
                      AND (?3 IS NULL OR candidate.kind = ?3)
                      AND (?4 IS NULL OR candidate.id = ?4)
                      AND (candidate.mirror_id IS NULL OR NOT EXISTS (
                           SELECT 1 FROM jobs AS other WHERE other.mirror_id = candidate.mirror_id
                           AND other.id <> candidate.id AND other.state = 'running'
                      ))
                    ORDER BY candidate.run_after, candidate.id
                   LIMIT 1
               )
               RETURNING {JOB_COLUMNS}"#
        );
        let job = sqlx::query_as::<_, Job>(&sql)
            .bind(at)
            .bind(lease_until)
            .bind(kind)
            .bind(id)
            .bind(owner)
            .fetch_optional(self.write_pool())
            .await?;
        Ok(job)
    }

    /// Job by id.
    pub async fn job_by_id(&self, id: i64) -> Result<Option<Job>> {
        let sql = format!("SELECT {JOB_COLUMNS} FROM jobs WHERE id = ?");
        let job = sqlx::query_as::<_, Job>(&sql)
            .bind(id)
            .fetch_optional(self.read_pool())
            .await?;
        Ok(job)
    }

    /// Every queued or running job, oldest first. Read-only inventory for GC.
    pub async fn active_jobs(&self) -> Result<Vec<Job>> {
        let sql = format!(
            "SELECT {JOB_COLUMNS} FROM jobs
             WHERE state IN ('queued', 'running') ORDER BY id"
        );
        let jobs = sqlx::query_as::<_, Job>(&sql)
            .fetch_all(self.read_pool())
            .await?;
        Ok(jobs)
    }

    /// Extend the lease of a running job; `false` when it is no longer running.
    pub async fn renew_job_lease(&self, id: i64, lease_secs: i64) -> Result<bool> {
        let rows =
            sqlx::query("UPDATE jobs SET lease_until = ? WHERE id = ? AND state = 'running'")
                .bind(now() + lease_secs.max(1))
                .bind(id)
                .execute(self.write_pool())
                .await?
                .rows_affected();
        Ok(rows > 0)
    }

    /// Replace the JSON progress blob.
    pub async fn update_job_progress(&self, id: i64, progress: &str) -> Result<()> {
        sqlx::query("UPDATE jobs SET progress = ? WHERE id = ?")
            .bind(progress)
            .bind(id)
            .execute(self.write_pool())
            .await?;
        Ok(())
    }

    /// Extend the lease and replace the progress blob, but only while the
    /// caller still owns the lease.
    ///
    /// This is the heartbeat *and* the progress write in one statement: a
    /// worker whose lease expired — or that was superseded by another worker —
    /// gets `false` and must stop touching the row.
    pub async fn heartbeat_job(
        &self,
        id: i64,
        owner: &str,
        lease_secs: i64,
        progress: &str,
    ) -> Result<bool> {
        let at = now();
        let rows = sqlx::query(
            "UPDATE jobs SET lease_until = ?, progress = ?
             WHERE id = ? AND state = 'running' AND lease_owner = ?
               AND lease_until IS NOT NULL AND lease_until >= ?",
        )
        .bind(at + lease_secs.max(1))
        .bind(progress)
        .bind(id)
        .bind(owner)
        .bind(at)
        .execute(self.write_pool())
        .await?
        .rows_affected();
        Ok(rows > 0)
    }

    /// Mark a running job done, but only if its lease is still valid and owned.
    pub async fn complete_job_if_leased(&self, id: i64, owner: &str) -> Result<Option<Job>> {
        let at = now();
        let sql = format!(
            r#"UPDATE jobs
               SET state = 'done', finished_at = ?1, lease_until = NULL,
                   lease_owner = NULL, error = NULL
               WHERE id = ?2 AND state = 'running'
                 AND lease_owner = ?3
                 AND lease_until IS NOT NULL AND lease_until >= ?1
               RETURNING {JOB_COLUMNS}"#
        );
        let job = sqlx::query_as::<_, Job>(&sql)
            .bind(at)
            .bind(id)
            .bind(owner)
            .fetch_optional(self.write_pool())
            .await?;
        Ok(job)
    }

    /// Record a failure of a running job whose lease is still valid.
    ///
    /// Same retry/backoff rules as [`Db::fail_job`], with the lease check added
    /// so a stale worker cannot overwrite the attempts of the worker that
    /// reclaimed the job.
    pub async fn fail_job_if_leased(
        &self,
        id: i64,
        owner: &str,
        error: &str,
    ) -> Result<Option<Job>> {
        let at = now();
        let sql = format!(
            r#"UPDATE jobs
               SET error = ?2,
                   lease_until = NULL,
                   lease_owner = NULL,
                   state = CASE WHEN attempts >= max_attempts THEN 'failed' ELSE 'queued' END,
                   finished_at = CASE WHEN attempts >= max_attempts THEN ?1 ELSE NULL END,
                   run_after = CASE WHEN attempts >= max_attempts
                                    THEN run_after
                                    ELSE ?1 + (5 * (1 << MIN(attempts, 8))) END
               WHERE id = ?3 AND state = 'running'
                 AND lease_owner = ?4
                 AND lease_until IS NOT NULL AND lease_until >= ?1
               RETURNING {JOB_COLUMNS}"#
        );
        let job = sqlx::query_as::<_, Job>(&sql)
            .bind(at)
            .bind(error)
            .bind(id)
            .bind(owner)
            .fetch_optional(self.write_pool())
            .await?;
        Ok(job)
    }

    /// Mark a running job done; `None` when it is not running (finished, or
    /// its lease was lost and the job re-queued).
    pub async fn complete_job(&self, id: i64) -> Result<Option<Job>> {
        let sql = format!(
            r#"UPDATE jobs
               SET state = 'done', finished_at = ?1, lease_until = NULL,
                   lease_owner = NULL, error = NULL
               WHERE id = ?2 AND state = 'running'
               RETURNING {JOB_COLUMNS}"#
        );
        let job = sqlx::query_as::<_, Job>(&sql)
            .bind(now())
            .bind(id)
            .fetch_optional(self.write_pool())
            .await?;
        Ok(job)
    }

    /// Record a failure of a running job (`None` when it is not running).
    ///
    /// While attempts remain the job returns to `queued` with exponential
    /// backoff (`5 * 2^attempts` seconds, capped by the shift); otherwise it
    /// becomes `failed` and keeps its partial progress.
    pub async fn fail_job(&self, id: i64, error: &str) -> Result<Option<Job>> {
        let sql = format!(
            r#"UPDATE jobs
               SET error = ?2,
                   lease_until = NULL,
                   lease_owner = NULL,
                   state = CASE WHEN attempts >= max_attempts THEN 'failed' ELSE 'queued' END,
                   finished_at = CASE WHEN attempts >= max_attempts THEN ?1 ELSE NULL END,
                   run_after = CASE WHEN attempts >= max_attempts
                                    THEN run_after
                                    ELSE ?1 + (5 * (1 << MIN(attempts, 8))) END
               WHERE id = ?3 AND state = 'running'
               RETURNING {JOB_COLUMNS}"#
        );
        let job = sqlx::query_as::<_, Job>(&sql)
            .bind(now())
            .bind(error)
            .bind(id)
            .fetch_optional(self.write_pool())
            .await?;
        Ok(job)
    }

    /// Return every job with an expired lease to the queue.
    /// Jobs that already used their whole attempt budget become `failed`.
    pub async fn requeue_expired_jobs(&self) -> Result<u64> {
        let at = now();
        let mut tx = self.write_pool().begin().await?;
        sqlx::query(
            "UPDATE mirrors SET state = 'error' WHERE state <> 'paused' AND id IN (
                SELECT job.mirror_id FROM jobs job WHERE job.state = 'running'
                AND job.attempts >= job.max_attempts AND job.lease_until <= ?
                AND NOT EXISTS (SELECT 1 FROM jobs newer WHERE newer.mirror_id = job.mirror_id AND newer.id > job.id)
             )",
        )
        .bind(at)
        .execute(&mut *tx)
        .await?;
        let rows = sqlx::query(
            "UPDATE jobs
             SET state = CASE WHEN attempts >= max_attempts THEN 'failed' ELSE 'queued' END,
                 finished_at = CASE WHEN attempts >= max_attempts THEN ?1 ELSE NULL END,
                 error = CASE WHEN attempts >= max_attempts
                              THEN COALESCE(error, 'lease expired') ELSE error END,
                 lease_until = NULL,
                 lease_owner = NULL
              WHERE state = 'running' AND lease_until IS NOT NULL AND lease_until <= ?1",
        )
        .bind(at)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        tx.commit().await?;
        Ok(rows)
    }

    /// How many jobs of `kind` are waiting to run.
    pub async fn queued_job_count(&self, kind: Option<&str>) -> Result<i64> {
        let row: (i64,) = sqlx::query_as(
            "SELECT COUNT(*) FROM jobs
             WHERE state = 'queued' AND (? IS NULL OR kind = ?)",
        )
        .bind(kind)
        .bind(kind)
        .fetch_one(self.read_pool())
        .await?;
        Ok(row.0)
    }
}
