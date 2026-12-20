//! Measured repository activity.
//!
//! A count is one successful full-file HTTP GET response attributed to a
//! repository. Totals are all-time measured counts while the per-day rows are
//! UTC day buckets with bounded retention. All writes use atomic SQLite
//! `ON CONFLICT ... DO UPDATE` upserts inside one immediate transaction.

use std::collections::BTreeMap;

use crate::time::now;
use crate::{Db, Result};

/// Seconds in one UTC day.
pub const SECONDS_PER_DAY: i64 = 86_400;
/// Days of per-day rows kept for the trend view.
pub const ACTIVITY_RETENTION_DAYS: i64 = 90;
/// Days returned by the bounded activity read path (today inclusive).
pub const ACTIVITY_WINDOW_DAYS: i64 = 30;

const PRUNE_BATCH_SIZE: u64 = 256;
// The index on day finds expired rows without scanning live buckets. Bound
// each DELETE so cleanup cannot hold the SQLite write lock for the backlog.
const PRUNE_DAILY: &str = r#"DELETE FROM repo_activity_daily WHERE rowid IN (
    SELECT rowid FROM repo_activity_daily WHERE day < ? ORDER BY day LIMIT ?
)"#;

/// One UTC day with its measured full-file response count.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepoActivityDay {
    /// UTC day number (`unix_seconds / 86400`).
    pub day: i64,
    /// Measured full-file responses on that day.
    pub file_responses: i64,
}

/// Bounded activity summary for one repository.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RepoActivity {
    /// All-time measured full-file responses (independent of daily retention).
    pub total: i64,
    /// Unix seconds of the first measured response, when any exist.
    pub first_recorded_at: Option<i64>,
    /// At most [`ACTIVITY_WINDOW_DAYS`] UTC days, ascending, ending today.
    /// Starts no earlier than the first recorded day; gaps within that span
    /// have zero recorded responses.
    pub days: Vec<RepoActivityDay>,
}

/// UTC day number for a unix timestamp.
pub fn utc_day(at: i64) -> i64 {
    at.div_euclid(SECONDS_PER_DAY)
}

impl Db {
    /// Record one measured full-file response for `repo_id` at unix time `at`.
    ///
    /// The all-time total and the UTC daily bucket are updated atomically in
    /// one immediate transaction. Daily rows older than
    /// [`ACTIVITY_RETENTION_DAYS`] relative to the current wall clock are
    /// pruned in bounded batches; delayed older events still update the total
    /// and first timestamp. Events for deleted repositories are ignored.
    pub async fn record_repo_file_response(&self, repo_id: &str, at: i64) -> Result<()> {
        let day = utc_day(at);
        let pool = self.activity.as_ref().unwrap_or_else(|| self.write_pool());
        let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
        let cutoff = retention_cutoff();

        let updated = sqlx::query(
            r#"INSERT INTO repo_activity_totals (repo_id, file_responses, first_recorded_at)
               SELECT id, 1, ? FROM repos WHERE id = ?
               ON CONFLICT (repo_id) DO UPDATE SET
                 file_responses = repo_activity_totals.file_responses + 1,
                 first_recorded_at = MIN(repo_activity_totals.first_recorded_at, excluded.first_recorded_at)"#,
        )
        .bind(at)
        .bind(repo_id)
        .execute(&mut *tx)
        .await?
        .rows_affected();

        if updated != 0 && day >= cutoff {
            sqlx::query(
                r#"INSERT INTO repo_activity_daily (repo_id, day, file_responses)
                   VALUES (?, ?, 1)
                   ON CONFLICT (repo_id, day) DO UPDATE SET
                     file_responses = repo_activity_daily.file_responses + 1"#,
            )
            .bind(repo_id)
            .bind(day)
            .execute(&mut *tx)
            .await?;
        }

        sqlx::query(PRUNE_DAILY)
            .bind(cutoff)
            .bind(PRUNE_BATCH_SIZE as i64)
            .execute(&mut *tx)
            .await?;

        tx.commit().await?;
        Ok(())
    }

    /// Prune expired daily rows even when the hub is not recording responses.
    pub async fn prune_repo_activity(&self) -> Result<()> {
        let pool = self.activity.as_ref().unwrap_or_else(|| self.write_pool());
        let cutoff = retention_cutoff();
        loop {
            let removed = sqlx::query(PRUNE_DAILY)
                .bind(cutoff)
                .bind(PRUNE_BATCH_SIZE as i64)
                .execute(pool)
                .await?
                .rows_affected();
            if removed < PRUNE_BATCH_SIZE {
                return Ok(());
            }
        }
    }

    /// Read a bounded activity summary for `repo_id` at unix time `at`.
    ///
    /// Returns an empty summary when no response has ever been measured. The
    /// daily read is capped to the last [`ACTIVITY_WINDOW_DAYS`] UTC days and
    /// never starts before the recorded measurement start day.
    pub async fn repo_activity(&self, repo_id: &str, at: i64) -> Result<RepoActivity> {
        let today = utc_day(at);
        let window_start = today.saturating_sub(ACTIVITY_WINDOW_DAYS - 1);
        // One statement gives the totals and buckets from the same snapshot.
        let rows: Vec<(i64, i64, Option<i64>, Option<i64>)> = sqlx::query_as(
            r#"SELECT t.file_responses, t.first_recorded_at, d.day, d.file_responses
               FROM repo_activity_totals AS t
               LEFT JOIN repo_activity_daily AS d
                 ON d.repo_id = t.repo_id AND d.day BETWEEN ? AND ?
               WHERE t.repo_id = ?"#,
        )
        .bind(window_start)
        .bind(today)
        .bind(repo_id)
        .fetch_all(self.read_pool())
        .await?;
        let Some(&(total, first_recorded_at, _, _)) = rows.first() else {
            return Ok(RepoActivity::default());
        };

        let counts: BTreeMap<i64, i64> = rows
            .into_iter()
            .filter_map(|(_, _, day, count)| day.zip(count))
            .collect();
        let start = utc_day(first_recorded_at).max(window_start);
        let days = (start..=today)
            .map(|day| RepoActivityDay {
                day,
                file_responses: counts.get(&day).copied().unwrap_or(0),
            })
            .collect();
        Ok(RepoActivity {
            total,
            first_recorded_at: Some(first_recorded_at),
            days,
        })
    }
}

fn retention_cutoff() -> i64 {
    utc_day(now()).saturating_sub(ACTIVITY_RETENTION_DAYS - 1)
}
