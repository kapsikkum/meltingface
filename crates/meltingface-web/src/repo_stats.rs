//! Repository activity sidebar view.
//!
//! Only measured full-file response counts are shown. The read is bounded to
//! the all-time total plus at most 30 UTC daily buckets; no historical usage is
//! synthesized and no unrelated repository or hub metrics are queried.

use meltingface_db::{now, RepoActivity, ACTIVITY_WINDOW_DAYS, SECONDS_PER_DAY};
use meltingface_service::db_error;

use crate::views::{date, WebError};
use crate::WebState;

pub(crate) struct View {
    pub(crate) has_data: bool,
    pub(crate) total: i64,
    pub(crate) window_total: i64,
    pub(crate) since: String,
    pub(crate) chart_caption: String,
    pub(crate) chart_description: String,
    pub(crate) bars: Vec<Bar>,
    pub(crate) rows: Vec<DayRow>,
}

pub(crate) struct Bar {
    pub(crate) x: String,
    pub(crate) y: String,
    pub(crate) width: String,
    pub(crate) height: String,
    pub(crate) label: String,
}

pub(crate) struct DayRow {
    pub(crate) day: String,
    pub(crate) count: i64,
}

pub(crate) async fn load(state: &WebState, repo_id: &str) -> Result<View, WebError> {
    let activity = state
        .app
        .hub
        .db
        .repo_activity(repo_id, now())
        .await
        .map_err(db_error)?;
    Ok(View::new(activity))
}

impl View {
    fn new(activity: RepoActivity) -> Self {
        let Some(first) = activity.first_recorded_at else {
            return Self {
                has_data: false,
                total: 0,
                window_total: 0,
                since: String::new(),
                chart_caption: String::new(),
                chart_description: String::new(),
                bars: Vec::new(),
                rows: Vec::new(),
            };
        };
        let days = &activity.days;
        let window_total: i64 = days.iter().map(|day| day.file_responses).sum();
        let peak = days.iter().map(|day| day.file_responses).max().unwrap_or(0);
        let rows: Vec<DayRow> = days
            .iter()
            .map(|day| DayRow {
                day: date(day.day.saturating_mul(SECONDS_PER_DAY)),
                count: day.file_responses,
            })
            .collect();
        let bars = bars(&rows, peak);
        let first_day = rows.first().map(|row| row.day.as_str()).unwrap_or("");
        let last_day = rows.last().map(|row| row.day.as_str()).unwrap_or("");
        let chart_caption = match days.len() {
            0 => String::new(),
            1 => format!("UTC daily counts for {last_day}"),
            _ => format!(
                "UTC daily counts, {first_day} to {last_day} (up to {ACTIVITY_WINDOW_DAYS} days)"
            ),
        };
        let chart_description = format!(
            "{window_total} recorded full-file responses over {} UTC days; peak {peak} in one day.",
            days.len()
        );
        Self {
            has_data: true,
            total: activity.total,
            window_total,
            since: date(first),
            chart_caption,
            chart_description,
            bars,
            rows,
        }
    }
}

fn bars(rows: &[DayRow], peak: i64) -> Vec<Bar> {
    let count = rows.len();
    if count == 0 {
        return Vec::new();
    }
    let slot = 300.0 / count as f64;
    let width = (slot * 0.72).clamp(1.0, 16.0);
    let baseline = 70.0;
    let usable = 64.0;
    rows.iter()
        .enumerate()
        .map(|(index, row)| {
            let height = if peak > 0 {
                row.count as f64 / peak as f64 * usable
            } else {
                0.0
            };
            let x = index as f64 * slot + (slot - width) / 2.0;
            let y = baseline - height;
            Bar {
                x: format!("{x:.2}"),
                y: y.to_string(),
                width: format!("{width:.2}"),
                height: height.to_string(),
                label: format!("{} UTC: {} full-file responses", row.day, row.count),
            }
        })
        .collect()
}
