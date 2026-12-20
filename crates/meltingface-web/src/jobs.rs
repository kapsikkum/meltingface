//! Admin jobs: a read-only, filtered, paginated view of the durable queue.

use askama::Template;
use axum::extract::Request;
use axum::http::StatusCode;
use axum::response::Response;
use meltingface_core::RepoType;
use meltingface_db::AdminJobRow;
use meltingface_service::db_error;
use serde::Deserialize;
use time::OffsetDateTime;

use crate::browse::Pager;
use crate::routes::{repo_url_parts, segment};
use crate::views::{query, render, size, Context, WebError};
use crate::WebState;

const PER_PAGE: usize = 25;
const MAX_PAGE: u32 = 10_000;

#[derive(Default, Deserialize)]
struct JobsQuery {
    #[serde(default)]
    state: String,
    #[serde(default)]
    kind: String,
    #[serde(default)]
    page: u32,
}

#[derive(Template)]
#[template(path = "admin-jobs.html")]
struct JobsPage {
    ctx: Context,
    filters: JobsQuery,
    kinds: Vec<String>,
    jobs: Vec<JobRow>,
    pager: Pager,
    total: i64,
    filtered: bool,
    shown_from: u64,
    shown_to: u64,
    first_url: String,
}

struct JobRow {
    id: i64,
    kind: String,
    state: String,
    state_class: &'static str,
    attempts: i64,
    max_attempts: i64,
    has_progress: bool,
    bytes_done: u64,
    bytes_total: u64,
    bytes_done_label: String,
    bytes_total_label: String,
    files_done: u64,
    files_total: u64,
    created: String,
    started: String,
    finished: String,
    error: Option<&'static str>,
    repo_url: Option<String>,
    repo_label: String,
    mirror_exists: bool,
}

#[derive(Default, Deserialize)]
struct Progress {
    #[serde(default)]
    bytes_done: u64,
    #[serde(default)]
    bytes_total: u64,
    #[serde(default)]
    files_done: u64,
    #[serde(default)]
    files_total: u64,
}

impl JobRow {
    fn from_row(row: AdminJobRow) -> Self {
        let progress = row
            .progress
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Progress>(raw).ok())
            .unwrap_or_default();
        let has_progress = progress.files_total > 0
            || progress.files_done > 0
            || progress.bytes_total > 0
            || progress.bytes_done > 0;

        let repo_url = match (
            row.local_repo_id.as_deref(),
            row.local_type.as_deref(),
            row.local_name.as_deref(),
        ) {
            (Some(_), Some(kind), Some(name)) => RepoType::parse(kind)
                .map(|kind| repo_url_parts(kind, row.local_namespace.as_deref(), name)),
            _ => None,
        };
        let repo_label = match (row.local_namespace.as_deref(), row.local_name.as_deref()) {
            (Some(namespace), Some(name)) if !namespace.is_empty() => {
                format!("{namespace}/{name}")
            }
            (_, Some(name)) => name.to_owned(),
            _ => String::new(),
        };

        Self {
            id: row.id,
            kind: row.kind,
            state_class: match row.state.as_str() {
                "failed" => "pill pill-warn",
                "running" => "pill pill-lfs",
                _ => "pill",
            },
            state: row.state,
            attempts: row.attempts,
            max_attempts: row.max_attempts,
            has_progress,
            bytes_done: progress.bytes_done,
            bytes_total: progress.bytes_total,
            bytes_done_label: size(progress.bytes_done),
            bytes_total_label: size(progress.bytes_total),
            files_done: progress.files_done,
            files_total: progress.files_total,
            created: stamp(Some(row.created_at)),
            started: stamp(row.started_at),
            finished: stamp(row.finished_at),
            error: safe_error(row.error.as_deref()),
            repo_url,
            repo_label,
            mirror_exists: row.mirror_exists.is_some(),
        }
    }
}

/// Map a stored error to a fixed, non-sensitive description.
///
/// Job errors can contain upstream URLs, credentials, response bodies or local
/// storage paths. Never render the raw string.
fn safe_error(error: Option<&str>) -> Option<&'static str> {
    let error = error.map(str::trim).filter(|error| !error.is_empty())?;
    let lower = error.to_ascii_lowercase();
    let message = if lower.contains("not enough free space")
        || lower.contains("insufficient space")
    {
        "Not enough disk space to start this job."
    } else if lower.contains("approved")
        || lower.contains("pinned")
        || lower.contains("selection changed")
        || lower.contains("selection or local storage changed")
    {
        "Approved refs or selection changed before publication."
    } else if lower.contains("rate limit") || lower.contains("429") {
        "Upstream is rate limiting requests."
    } else if lower.contains("rejected our credentials") || lower.contains("unauthorized") {
        "Upstream rejected the configured credentials."
    } else if lower.contains("gated") {
        "Upstream repository is gated and the token lacks access."
    } else if lower.contains("does not exist")
        || lower.contains("not found")
        || lower.contains("404")
    {
        "Upstream repository or file was not found."
    } else if lower.contains("hash mismatch") {
        "Downloaded content did not match its expected checksum."
    } else if lower.contains("lease") {
        "The worker lease expired before the job finished."
    } else if lower.contains("timed out") || lower.contains("timeout") {
        "The job timed out."
    } else if lower.contains("git ") {
        "Git sync failed. See server logs for details."
    } else if lower.contains("transport") || lower.contains("http") || lower.contains("connect") {
        "Upstream request failed."
    } else if lower.contains("superseded duplicate") {
        "Superseded by a newer job for the same mirror."
    } else {
        "Job failed. See server logs for details."
    };
    Some(message)
}

fn stamp(seconds: Option<i64>) -> String {
    let Some(seconds) = seconds else {
        return "—".into();
    };
    let Ok(at) = OffsetDateTime::from_unix_timestamp(seconds) else {
        return "—".into();
    };
    format!(
        "{:04}-{:02}-{:02} {:02}:{:02}:{:02} UTC",
        at.year(),
        at.month() as u8,
        at.day(),
        at.hour(),
        at.minute(),
        at.second()
    )
}

fn list_url(state: &str, kind: &str) -> String {
    let mut url = String::from("/admin/jobs");
    let mut sep = '?';
    if !state.is_empty() {
        url.push(sep);
        sep = '&';
        url.push_str("state=");
        url.push_str(&segment(state));
    }
    if !kind.is_empty() {
        url.push(sep);
        url.push_str("kind=");
        url.push_str(&segment(kind));
    }
    url
}

pub(crate) async fn page(state: &WebState, ctx: Context, request: Request) -> Result<Response, WebError> {
    ctx.require_admin()?;
    let mut filters = query::<JobsQuery>(&request)?;
    filters.state = filters.state.trim().to_ascii_lowercase();
    if !filters.state.is_empty()
        && !matches!(
            filters.state.as_str(),
            "queued" | "running" | "done" | "failed"
        )
    {
        return Err(WebError(
            StatusCode::BAD_REQUEST,
            "Choose queued, running, done or failed as the job state.".into(),
        ));
    }
    filters.kind = filters.kind.trim().chars().take(64).collect();
    let page = filters.page.clamp(1, MAX_PAGE);
    let state_filter = (!filters.state.is_empty()).then_some(filters.state.as_str());
    let kind_filter = (!filters.kind.is_empty()).then_some(filters.kind.as_str());
    let offset = (i64::from(page) - 1) * PER_PAGE as i64;
    let hub = &state.app.hub;
    let (rows, total, mut kinds) = tokio::try_join!(
        hub.db.admin_jobs(
            state_filter,
            kind_filter,
            PER_PAGE as i64 + 1,
            offset,
        ),
        hub.db.admin_job_count(state_filter, kind_filter),
        hub.db.admin_job_kinds(50),
    )
    .map_err(db_error)?;
    if let Some(kind) = kind_filter {
        if !kinds.iter().any(|known| known == kind) {
            kinds.insert(0, kind.to_owned());
        }
    }
    let filtered = state_filter.is_some() || kind_filter.is_some();
    let first_url = list_url(&filters.state, &filters.kind);
    let pager = Pager::new(&first_url, page, rows.len() > PER_PAGE && page < MAX_PAGE);
    let jobs: Vec<_> = rows.into_iter().take(PER_PAGE).map(JobRow::from_row).collect();
    let total_u64 = total.max(0) as u64;
    let shown_from = if jobs.is_empty() { 0 } else { offset.max(0) as u64 + 1 };
    let shown_to = if jobs.is_empty() {
        0
    } else {
        shown_from + jobs.len() as u64 - 1
    };
    render(JobsPage {
        ctx: ctx.titled("Admin: Jobs"),
        filters,
        kinds,
        jobs,
        pager,
        total: total_u64 as i64,
        filtered,
        shown_from,
        shown_to,
        first_url,
    })
}
