//! Admin jobs: a read-only, filtered, paginated view of the durable queue.

use askama::Template;
use axum::extract::Request;
use axum::http::StatusCode;
use axum::response::Response;
use meltingface_core::{RepoId, RepoType};
use meltingface_db::{AdminJobRow, ADMIN_JOB_KIND_MAX_BYTES};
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
    shown_from: i64,
    shown_to: i64,
    page_limit: i64,
    first_url: String,
}

struct JobRow {
    id: i64,
    kind: Option<String>,
    state: String,
    state_class: &'static str,
    attempts: i64,
    max_attempts: i64,
    bytes: Option<ByteProgress>,
    files: Option<String>,
    created: String,
    started: String,
    finished: String,
    has_error: bool,
    repo_url: Option<String>,
    repo_label: String,
    mirror_exists: bool,
}

struct ByteProgress {
    done: u64,
    total: u64,
    label: String,
}

#[derive(Deserialize)]
struct Progress {
    bytes_done: Option<u64>,
    bytes_total: Option<u64>,
    files_done: Option<u64>,
    files_total: Option<u64>,
}

impl JobRow {
    fn from_row(row: AdminJobRow) -> Self {
        let progress = row
            .progress
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Progress>(raw).ok());
        let bytes = progress.as_ref().and_then(|p| {
            let (done, total) = p.bytes_done.zip(p.bytes_total)?;
            Some(ByteProgress {
                done,
                total,
                label: format!("{} / {}", size(done), size(total)),
            })
        });
        let files = progress
            .and_then(|p| p.files_done.zip(p.files_total))
            .map(|(done, total)| format!("{done}/{total} objects"));

        let repo = row.local_name.and_then(|name| {
            let kind = RepoType::parse(row.local_type.as_deref()?)?;
            let id = RepoId::new(row.local_namespace, name).ok()?;
            Some((kind, id))
        });
        let repo_url = repo
            .as_ref()
            .map(|(kind, id)| repo_url_parts(*kind, id.namespace(), id.name()));
        let repo_label = repo.map(|(_, id)| id.to_string()).unwrap_or_default();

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
            bytes,
            files,
            created: stamp(Some(row.created_at)),
            started: stamp(row.started_at),
            finished: stamp(row.finished_at),
            has_error: row.has_error,
            repo_url,
            repo_label,
            mirror_exists: row.mirror_exists,
        }
    }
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

pub(crate) async fn page(
    state: &WebState,
    ctx: Context,
    request: Request,
) -> Result<Response, WebError> {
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
    if filters.kind.len() > ADMIN_JOB_KIND_MAX_BYTES {
        return Err(WebError(
            StatusCode::BAD_REQUEST,
            "Job kind is too long.".into(),
        ));
    }
    let page = filters.page.clamp(1, MAX_PAGE);
    let state_filter = (!filters.state.is_empty()).then_some(filters.state.as_str());
    let kind_filter = (!filters.kind.is_empty()).then_some(filters.kind.as_str());
    let offset = (i64::from(page) - 1) * PER_PAGE as i64;
    let hub = &state.app.hub;
    let ((rows, total), mut kinds) = tokio::try_join!(
        hub.db
            .admin_jobs(state_filter, kind_filter, PER_PAGE as i64 + 1, offset),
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
    let jobs: Vec<_> = rows
        .into_iter()
        .take(PER_PAGE)
        .map(JobRow::from_row)
        .collect();
    let shown_from = offset + 1;
    let shown_to = offset + jobs.len() as i64;
    render(JobsPage {
        ctx: ctx.titled("Admin: Jobs"),
        filters,
        kinds,
        jobs,
        pager,
        total,
        filtered,
        shown_from,
        shown_to,
        page_limit: i64::from(MAX_PAGE) * PER_PAGE as i64,
        first_url,
    })
}
