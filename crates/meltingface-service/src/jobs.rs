//! Background job worker pool and the mirror scheduler.
//!
//! Plan §5.2: a DB-backed `jobs` table, N workers that claim with a lease and
//! renew it while they work, and a scheduler tick that enqueues `mirror_sync`
//! for mirrors whose schedule elapsed and that have no active job.
//!
//! Ownership rules (M2 review):
//!
//! * A claim grabs the job **and** excludes other workers from the same mirror
//!   (`claim_job`: no second `running` row for one `mirror_id`).
//! * Progress writes are also the lease heartbeat (`Db::heartbeat_job`), and
//!   both completion and failure are fenced by the lease
//!   (`complete_job_if_leased`, `fail_job_if_leased`). A worker that lost its
//!   lease can no longer change attempts, backoff or the final state.
//! * Enqueueing is idempotent per mirror (`enqueue_sync` + the partial unique
//!   index from `0002_job_ownership.sql`), so `mirror add`, the scheduler and
//!   `melt mirror sync --wait` cannot stack duplicate jobs.

use std::sync::Arc;
use std::time::Duration;

use meltingface_core::HfError;
use meltingface_db::{now, Db, DbError, Job, DEFAULT_LEASE};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::error::db_error;
use crate::hub::Hub;
use crate::mirror::{self, MirrorSyncOptions, SyncOutcome};

/// Lease length of a claimed job in seconds.
pub const LEASE_SECS: i64 = DEFAULT_LEASE;

/// Idle poll interval when the queue is empty.
pub const IDLE_POLL: Duration = Duration::from_secs(5);

/// Scheduler tick.
pub const SCHEDULER_TICK: Duration = Duration::from_secs(60);

/// Worker tasks started by `melt serve`.
pub const DEFAULT_WORKERS: usize = 2;

/// How long shutdown waits for a worker that is mid-sync.
pub const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

// ---------------------------------------------------------------------------
// Schedule arithmetic
// ---------------------------------------------------------------------------

/// Parse a schedule hint (`6h`, `30m`, `45s`, `1d`, bare seconds) into seconds.
///
/// Empty, malformed, and zero values fall back to the 6 hour default so a typo
/// can never turn into a busy loop.
pub fn parse_schedule(schedule: Option<&str>) -> i64 {
    let Some(raw) = schedule else {
        return mirror::DEFAULT_SCHEDULE_SECS;
    };
    let raw = raw.trim().to_ascii_lowercase();
    if raw.is_empty() {
        return mirror::DEFAULT_SCHEDULE_SECS;
    }
    let (digits, factor) = match raw.char_indices().last() {
        Some((index, 'h')) => (&raw[..index], 3_600),
        Some((index, 'm')) => (&raw[..index], 60),
        Some((index, 's')) => (&raw[..index], 1),
        Some((index, 'd')) => (&raw[..index], 86_400),
        _ => (raw.as_str(), 1),
    };
    match digits.trim().parse::<i64>() {
        Ok(value) if value > 0 => value.saturating_mul(factor),
        _ => mirror::DEFAULT_SCHEDULE_SECS,
    }
}

/// Whether a mirror is due for a sync at `at` (unix seconds).
pub fn is_due(last_sync_at: Option<i64>, schedule_secs: i64, at: i64) -> bool {
    let schedule = schedule_secs.max(1);
    match last_sync_at {
        None => true,
        Some(last) => last.saturating_add(schedule) <= at,
    }
}

// ---------------------------------------------------------------------------
// Queue helpers
// ---------------------------------------------------------------------------

/// The queued or running job of a mirror, if any.
async fn active_job(db: &Db, mirror_id: i64) -> Result<Option<Job>, DbError> {
    let job = sqlx::query_as::<_, Job>(
        "SELECT * FROM jobs
         WHERE mirror_id = ? AND state IN ('queued', 'running')
         ORDER BY id LIMIT 1",
    )
    .bind(mirror_id)
    .fetch_optional(db.read_pool())
    .await?;
    Ok(job)
}

/// Queue a `mirror_sync` job for `mirror_id`, reusing an existing active one.
///
/// Idempotent: two callers racing (scheduler tick, `mirror add`, the CLI) end up
/// sharing one job. The partial unique index is the backstop; when the insert
/// loses that race we return the winner's row.
pub async fn enqueue_sync(db: &Db, mirror_id: i64) -> Result<Job, DbError> {
    if let Some(job) = active_job(db, mirror_id).await? {
        return Ok(job);
    }
    // Copy the latest job's payload until the first sync has published. A CLI
    // sync after a failed approval is a retry, not permission to discard pins.
    let at = now();
    let job = sqlx::query_as::<_, Job>(
        "INSERT INTO jobs (kind, payload, state, max_attempts, created_at, run_after, mirror_id)
         SELECT ?1, COALESCE((SELECT job.payload FROM jobs job
                              WHERE job.mirror_id = mirror.id AND job.kind = ?1
                                AND mirror.last_sync_at IS NULL ORDER BY job.id DESC LIMIT 1), ?2),
                'queued', ?3, ?4, ?4, mirror.id
         FROM mirrors mirror WHERE mirror.id = ?5
           AND NOT EXISTS (SELECT 1 FROM jobs active WHERE active.mirror_id = mirror.id
                           AND active.state IN ('queued', 'running'))
         RETURNING *",
    )
    .bind(mirror::JOB_KIND)
    .bind(serde_json::json!({ "mirror_id": mirror_id }).to_string())
    .bind(meltingface_db::DEFAULT_MAX_ATTEMPTS)
    .bind(at)
    .bind(mirror_id)
    .fetch_optional(db.write_pool())
    .await?;
    match job {
        Some(job) => Ok(job),
        None => active_job(db, mirror_id).await?.ok_or(DbError::NotFound),
    }
}

/// Whether the mirror already has a queued or running sync job.
pub async fn mirror_has_active_job(db: &Db, mirror_id: i64) -> Result<bool, DbError> {
    Ok(active_job(db, mirror_id).await?.is_some())
}

/// Retry the latest failed sync, keeping its approved revision pins, if any.
/// A stale form must not retry a later job or replace a running job.
pub async fn retry_mirror_job(hub: &Hub, mirror_id: i64, failed_id: i64) -> Result<(), HfError> {
    let at = now();
    let result = sqlx::query(
        "INSERT INTO jobs (kind, payload, state, max_attempts, created_at, run_after, mirror_id)
         SELECT job.kind, job.payload, 'queued', job.max_attempts, ?, ?, job.mirror_id
         FROM jobs job JOIN mirrors mirror ON mirror.id = job.mirror_id
         WHERE mirror.id = ? AND mirror.state <> 'paused' AND job.id = ?
           AND job.kind = ? AND job.state = 'failed'
           AND NOT EXISTS (SELECT 1 FROM jobs other WHERE other.mirror_id = mirror.id
                           AND (other.id > job.id OR other.state IN ('queued','running')))",
    )
    .bind(at)
    .bind(at)
    .bind(mirror_id)
    .bind(failed_id)
    .bind(mirror::JOB_KIND)
    .execute(hub.db.write_pool())
    .await
    .map_err(|err| db_error(err.into()))?;
    if result.rows_affected() == 0 {
        return Err(HfError::Conflict(
            "This job is no longer eligible for retry.".into(),
        ));
    }
    Ok(())
}

/// Recent jobs of a mirror, newest first.
async fn jobs_for_mirror(db: &Db, mirror_id: i64, limit: i64) -> Result<Vec<Job>, DbError> {
    // `SELECT *` keeps this in step with the `jobs` table without duplicating
    // the column list the db crate owns.
    let jobs =
        sqlx::query_as::<_, Job>("SELECT * FROM jobs WHERE mirror_id = ? ORDER BY id DESC LIMIT ?")
            .bind(mirror_id)
            .bind(limit.max(1))
            .fetch_all(db.read_pool())
            .await?;
    Ok(jobs)
}

/// Fresh fencing token for a claimed job.
///
/// The token is written by [`Db::claim_job`] and must be presented to every
/// heartbeat/completion/failure, which is what stops a stale worker from
/// touching a job another worker reclaimed.
pub fn new_lease_owner() -> String {
    uuid::Uuid::new_v4().to_string()
}

// ---------------------------------------------------------------------------
// Scheduler
// ---------------------------------------------------------------------------

/// What one scheduler pass did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SchedulerReport {
    /// Mirrors inspected.
    pub checked: usize,
    /// Due mirrors that already had a queued or running job.
    pub busy: usize,
    /// Mirror ids that got a new job.
    pub enqueued: Vec<i64>,
}

/// One scheduler tick: enqueue every due mirror without an active job.
///
/// `paused` and `error` mirrors are skipped: a mirror whose job exhausted its
/// retries stays parked instead of re-queueing once a minute, and
/// `melt mirror sync` is how an operator retries it.
pub async fn scheduler_pass(hub: &Hub) -> Result<SchedulerReport, DbError> {
    // Startup can precede expiry of a lease left by a crashed worker. Reap it
    // on the next tick instead of leaving an exhausted attempt running forever.
    hub.db.requeue_expired_jobs().await?;
    let at = now();
    let mut report = SchedulerReport::default();
    for mirror in hub.db.list_mirrors().await? {
        report.checked += 1;
        if mirror.state == "paused" || mirror.state == "error" {
            continue;
        }
        if !is_due(
            mirror.last_sync_at,
            parse_schedule(mirror.schedule.as_deref()),
            at,
        ) {
            continue;
        }
        if active_job(&hub.db, mirror.id).await?.is_some() {
            report.busy += 1;
            continue;
        }
        // Recheck in the insert. A pinned first job may fail between the
        // scheduler's read and this write, before the worker marks the mirror
        // as `error`. Never let the scheduler replace it with an unpinned job.
        let inserted = sqlx::query(
            "INSERT INTO jobs (kind, payload, state, max_attempts, created_at, run_after, mirror_id)
             SELECT ?, ?, 'queued', ?, ?, ?, mirror.id FROM mirrors mirror
             WHERE mirror.id = ? AND mirror.last_sync_at IS ? AND mirror.state NOT IN ('paused', 'error')
               AND NOT EXISTS (SELECT 1 FROM jobs job WHERE job.mirror_id = mirror.id
                               AND job.state IN ('queued', 'running'))
               AND (SELECT state FROM jobs WHERE mirror_id = mirror.id ORDER BY id DESC LIMIT 1)
                   IS NOT 'failed'",
        )
        .bind(mirror::JOB_KIND)
        .bind(serde_json::json!({ "mirror_id": mirror.id }).to_string())
        .bind(meltingface_db::DEFAULT_MAX_ATTEMPTS)
        .bind(at)
        .bind(at)
        .bind(mirror.id)
        .bind(mirror.last_sync_at)
        .execute(hub.db.write_pool())
        .await?;
        if inserted.rows_affected() != 0 {
            report.enqueued.push(mirror.id);
        }
    }
    Ok(report)
}

// ---------------------------------------------------------------------------
// Job views (CLI)
// ---------------------------------------------------------------------------

/// One job as the CLI displays it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobView {
    /// Job id.
    pub id: i64,
    /// Job kind.
    pub kind: String,
    /// `queued`, `running`, `done` or `failed`.
    pub state: String,
    /// Attempts started so far.
    pub attempts: i64,
    /// Attempt budget.
    pub max_attempts: i64,
    /// Last recorded error.
    pub error: Option<String>,
    /// Files finished, from the progress blob.
    pub files_done: u64,
    /// Files planned, from the progress blob.
    pub files_total: u64,
    /// Bytes finished, from the progress blob.
    pub bytes_done: u64,
    /// Bytes planned, from the progress blob.
    pub bytes_total: u64,
    /// Unix seconds.
    pub created_at: i64,
    /// Unix seconds.
    pub finished_at: Option<i64>,
}

impl JobView {
    fn from_job(job: &Job) -> Self {
        let progress = job
            .progress
            .as_deref()
            .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok());
        let field = |name: &str| {
            progress
                .as_ref()
                .and_then(|value| value.get(name))
                .and_then(|value| value.as_u64())
                .unwrap_or(0)
        };
        Self {
            id: job.id,
            kind: job.kind.clone(),
            state: job.state.clone(),
            attempts: job.attempts,
            max_attempts: job.max_attempts,
            error: job.error.clone(),
            files_done: field("files_done"),
            files_total: field("files_total"),
            bytes_done: field("bytes_done"),
            bytes_total: field("bytes_total"),
            created_at: job.created_at,
            finished_at: job.finished_at,
        }
    }
}

/// Recent jobs of a mirror, newest first.
pub async fn job_views_for_mirror(
    hub: &Hub,
    mirror_id: i64,
    limit: i64,
) -> Result<Vec<JobView>, HfError> {
    let jobs = jobs_for_mirror(&hub.db, mirror_id, limit)
        .await
        .map_err(db_error)?;
    Ok(jobs.iter().map(JobView::from_job).collect())
}

// ---------------------------------------------------------------------------
// Running a claimed job
// ---------------------------------------------------------------------------

/// Run a claimed `mirror_sync` job and record the outcome under its lease.
///
/// Shared by the worker pool and `melt mirror sync --wait`, so both paths have
/// identical fencing: a stale worker can neither complete nor fail the job.
pub async fn run_claimed_job(
    hub: &Hub,
    job: &Job,
    options: &MirrorSyncOptions,
    lease_owner: &str,
) -> Result<SyncOutcome, HfError> {
    let result = mirror::run_mirror_sync(hub, job, options, lease_owner).await;
    match &result {
        Ok(outcome) => match hub.db.complete_job_if_leased(job.id, lease_owner).await {
            Ok(Some(_)) => tracing::info!(
                job = job.id,
                mirror = outcome.mirror_id,
                skipped = outcome.skipped,
                downloaded = outcome.objects_downloaded,
                bytes = outcome.bytes_downloaded,
                "mirror sync finished"
            ),
            Ok(None) => tracing::warn!(
                job = job.id,
                "lease lost before the job could be marked done"
            ),
            Err(err) => tracing::warn!(job = job.id, error = %err, "could not mark the job done"),
        },
        Err(err) => {
            let message = err.to_string();
            tracing::warn!(job = job.id, error = %message, "mirror sync failed");
            match hub
                .db
                .fail_job_if_leased(job.id, lease_owner, &message)
                .await
            {
                Ok(Some(retried)) => {
                    tracing::info!(
                        job = retried.id,
                        state = %retried.state,
                        attempts = retried.attempts,
                        "job failure recorded"
                    );
                    // Only a terminal failure parks the mirror; a queued retry
                    // keeps it in the scheduler's rotation.
                    if retried.state == "failed" {
                        if let Some(mirror_id) = job.mirror_id {
                            // A manual retry can win the race after the job row
                            // fails. Never park that newer job's mirror.
                            let update = sqlx::query(
                                "UPDATE mirrors SET state = 'error' WHERE id = ? AND state <> 'paused'
                                 AND NOT EXISTS (SELECT 1 FROM jobs WHERE mirror_id = mirrors.id AND id > ?)",
                            )
                            .bind(mirror_id)
                            .bind(retried.id)
                            .execute(hub.db.write_pool())
                            .await;
                            if let Err(err) = update {
                                tracing::warn!(
                                    mirror = mirror_id,
                                    error = %err,
                                    "could not flag the mirror as failed"
                                );
                            }
                        }
                    }
                }
                Ok(None) => {
                    tracing::warn!(job = job.id, "lease lost before the failure was recorded")
                }
                Err(err) => tracing::warn!(
                    job = job.id,
                    error = %err,
                    "could not record the job failure"
                ),
            }
        }
    }
    result
}

// ---------------------------------------------------------------------------
// Workers
// ---------------------------------------------------------------------------

/// Background tasks started by `melt serve`.
pub struct BackgroundTasks {
    cancel: CancellationToken,
    handles: Vec<JoinHandle<()>>,
}

impl BackgroundTasks {
    /// Recover expired leases once, then start `workers` job workers plus the
    /// scheduler.
    pub async fn spawn(hub: Arc<Hub>, workers: usize, options: MirrorSyncOptions) -> Self {
        // Startup recovery belongs to the process, not to each worker: running
        // it N times only multiplies the same UPDATE.
        if let Err(err) = hub.db.requeue_expired_jobs().await {
            tracing::warn!(error = %err, "could not re-queue expired jobs");
        }
        let cancel = CancellationToken::new();
        let options = Arc::new(options);
        let mut handles = Vec::with_capacity(workers.max(1) + 1);
        for index in 0..workers.max(1) {
            handles.push(tokio::spawn(worker_loop(
                Arc::clone(&hub),
                Arc::clone(&options),
                cancel.clone(),
                index,
            )));
        }
        handles.push(tokio::spawn(scheduler_loop(hub, cancel.clone())));
        Self { cancel, handles }
    }

    /// Stop everything and wait briefly for the tasks to finish.
    ///
    /// A worker that is mid-sync cannot be interrupted safely inside a
    /// download, so shutdown does not block on it: the process may exit and the
    /// lease expires, letting the next start resume from the blob store.
    pub async fn shutdown(self) {
        self.cancel.cancel();
        for handle in self.handles {
            let _ = tokio::time::timeout(SHUTDOWN_GRACE, handle).await;
        }
    }
}

async fn worker_loop(
    hub: Arc<Hub>,
    options: Arc<MirrorSyncOptions>,
    cancel: CancellationToken,
    index: usize,
) {
    loop {
        if cancel.is_cancelled() {
            return;
        }
        let owner = new_lease_owner();
        match hub
            .db
            .claim_job(Some(mirror::JOB_KIND), None, &owner, LEASE_SECS)
            .await
        {
            Ok(Some(job)) => {
                tracing::info!(
                    worker = index,
                    job = job.id,
                    kind = %job.kind,
                    mirror = ?job.mirror_id,
                    "job claimed"
                );
                let _ = run_claimed_job(&hub, &job, &options, &owner).await;
            }
            Ok(None) => {
                tokio::select! {
                    _ = cancel.cancelled() => return,
                    _ = tokio::time::sleep(IDLE_POLL) => {}
                }
            }
            Err(err) => {
                tracing::warn!(worker = index, error = %err, "could not claim a job");
                tokio::select! {
                    _ = cancel.cancelled() => return,
                    _ = tokio::time::sleep(IDLE_POLL) => {}
                }
            }
        }
    }
}

async fn scheduler_loop(hub: Arc<Hub>, cancel: CancellationToken) {
    loop {
        match scheduler_pass(&hub).await {
            Ok(report) if !report.enqueued.is_empty() => {
                tracing::info!(mirrors = ?report.enqueued, "scheduled mirror syncs");
            }
            Ok(_) => {}
            Err(err) => tracing::warn!(error = %err, "mirror scheduler pass failed"),
        }
        tokio::select! {
            _ = cancel.cancelled() => return,
            _ = tokio::time::sleep(SCHEDULER_TICK) => {}
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_schedule_units() {
        assert_eq!(parse_schedule(None), mirror::DEFAULT_SCHEDULE_SECS);
        assert_eq!(parse_schedule(Some("6h")), 21_600);
        assert_eq!(parse_schedule(Some("30m")), 1_800);
        assert_eq!(parse_schedule(Some("45s")), 45);
        assert_eq!(parse_schedule(Some("1d")), 86_400);
        assert_eq!(parse_schedule(Some("3600")), 3_600);
        assert_eq!(parse_schedule(Some(" 2H ")), 7_200);
    }

    #[test]
    fn malformed_schedules_fall_back_to_six_hours() {
        for raw in ["", "   ", "h", "0h", "-5h", "garbage", "6hh"] {
            assert_eq!(
                parse_schedule(Some(raw)),
                mirror::DEFAULT_SCHEDULE_SECS,
                "{raw:?}"
            );
        }
    }

    #[test]
    fn a_mirror_never_synced_is_due() {
        assert!(is_due(None, 21_600, 0));
    }

    #[test]
    fn due_once_the_schedule_elapsed() {
        assert!(is_due(Some(100), 60, 160));
        assert!(!is_due(Some(100), 60, 159));
        assert!(!is_due(Some(100), 60, 100));
    }

    #[test]
    fn zero_schedule_is_not_a_busy_loop() {
        assert!(!is_due(Some(100), 0, 100));
        assert!(is_due(Some(100), 0, 101));
    }
}
