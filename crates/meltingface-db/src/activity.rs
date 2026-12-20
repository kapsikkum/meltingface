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
    /// Days before measurement started or without activity are zero-filled so
    /// only measured days are represented and the day range never precedes
    /// measurement start.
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
    /// pruned by the same transaction; the totals row is kept until the
    /// repository is deleted.
    pub async fn record_repo_file_response(&self, repo_id: &str, at: i64) -> Result<()> {
        let day = utc_day(at);
        let cutoff = utc_day(now()).saturating_sub(ACTIVITY_RETENTION_DAYS - 1);
        let mut tx = self.write_pool().begin_with("BEGIN IMMEDIATE").await?;

        sqlx::query(
            r#"INSERT INTO repo_activity_totals (repo_id, file_responses, first_recorded_at)
               VALUES (?, 1, ?)
               ON CONFLICT (repo_id) DO UPDATE SET
                 file_responses = repo_activity_totals.file_responses + 1"#,
        )
        .bind(repo_id)
        .bind(at)
        .execute(&mut *tx)
        .await?;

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

        sqlx::query("DELETE FROM repo_activity_daily WHERE day < ?")
            .bind(cutoff)
            .execute(&mut *tx)
            .await?;

        tx.commit().await?;
        Ok(())
    }

    /// Read a bounded activity summary for `repo_id` at unix time `at`.
    ///
    /// Returns an empty summary when no response has ever been measured. The
    /// daily read is capped to the last [`ACTIVITY_WINDOW_DAYS`] UTC days and
    /// never starts before the recorded measurement start day.
    pub async fn repo_activity(&self, repo_id: &str, at: i64) -> Result<RepoActivity> {
        let today = utc_day(at);
        let totals: Option<(i64, i64)> = sqlx::query_as(
            "SELECT file_responses, first_recorded_at FROM repo_activity_totals WHERE repo_id = ?",
        )
        .bind(repo_id)
        .fetch_optional(self.read_pool())
        .await?;
        let Some((total, first_recorded_at)) = totals else {
            return Ok(RepoActivity::default());
        };

        let first_day = utc_day(first_recorded_at);
        let window_start = today.saturating_sub(ACTIVITY_WINDOW_DAYS - 1);
        let start = first_day.max(window_start);
        if start > today {
            return Ok(RepoActivity {
                total,
                first_recorded_at: Some(first_recorded_at),
                days: Vec::new(),
            });
        }

        let rows: Vec<(i64, i64)> = sqlx::query_as(
            r#"SELECT day, file_responses FROM repo_activity_daily
               WHERE repo_id = ? AND day >= ? AND day <= ?
               ORDER BY day ASC"#,
        )
        .bind(repo_id)
        .bind(start)
        .bind(today)
        .fetch_all(self.read_pool())
        .await?;
        let counts: BTreeMap<i64, i64> = rows
            .into_iter()
            .filter(|(day, _)| *day >= start && *day <= today)
            .collect();

        let mut days = Vec::with_capacity((today - start + 1).min(ACTIVITY_WINDOW_DAYS) as usize);
        let mut day = start;
        while day <= today && days.len() < ACTIVITY_WINDOW_DAYS as usize {
            days.push(RepoActivityDay {
                day,
                file_responses: counts.get(&day).copied().unwrap_or(0),
            });
            day += 1;
        }
        Ok(RepoActivity {
            total,
            first_recorded_at: Some(first_recorded_at),
            days,
        })
    }
}
