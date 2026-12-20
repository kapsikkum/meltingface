use askama::Template;
use axum::extract::Request;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Redirect, Response};
use meltingface_auth::generate_token;
use meltingface_core::{HfError, RepoId, RepoType};
use meltingface_service::db_error;
use meltingface_service::jobs::{self, JobView};
use meltingface_service::mirror::{self, MirrorPreview, PlannerRequest};
use serde::{Deserialize, Serialize};
use tokio::sync::SemaphorePermit;
use tower_sessions::Session;

use crate::routes::segment;
use crate::views::{date, form, query, render, render_with_status, size, Context, WebError};
use crate::WebState;

const DRAFT_KEY: &str = "mirror_preview";

#[derive(Default, Deserialize)]
#[serde(default)]
struct PlannerFields {
    repo: String,
    #[serde(rename = "type")]
    kind: Option<String>,
    endpoint: Option<String>,
    local: String,
    revisions: String,
    include: String,
    exclude: String,
}

impl PlannerFields {
    fn request(&self, state: &WebState) -> Result<PlannerRequest, &'static str> {
        let endpoint = mirror::configured_endpoint(
            &state.app.hub,
            self.endpoint.as_deref().unwrap_or_default(),
        )
        .map_err(|_| "Choose a configured upstream endpoint.")?;
        let repo = RepoId::parse(self.repo.trim())
            .map_err(|_| "Enter a valid upstream repository ID (owner/name or name).")?;
        let kind = self.kind()?;
        let local = self.local.trim();
        let local = (!local.is_empty())
            .then(|| RepoId::parse(local))
            .transpose()
            .map_err(|_| "Enter a valid local repository ID (owner/name or name).")?;
        Ok(PlannerRequest {
            endpoint: endpoint.to_owned(),
            repo,
            kind,
            local,
            revisions: lines(&self.revisions),
            include: lines(&self.include),
            exclude: lines(&self.exclude),
            omitted_paths: Default::default(),
        })
    }

    fn kind(&self) -> Result<RepoType, &'static str> {
        match self.kind.as_deref() {
            None => Ok(RepoType::Model),
            Some(kind) => RepoType::parse(kind).ok_or("Choose a model or dataset."),
        }
    }

    fn from_plan(plan: &PlannerRequest) -> Self {
        Self {
            repo: plan.repo.to_string(),
            kind: Some(plan.kind.to_string()),
            endpoint: Some(plan.endpoint.clone()),
            local: plan
                .local
                .as_ref()
                .map(ToString::to_string)
                .unwrap_or_default(),
            revisions: plan.revisions.join("\n"),
            include: plan.include.join("\n"),
            exclude: plan.exclude.join("\n"),
        }
    }
}

#[derive(Deserialize)]
struct PreviewForm {
    #[serde(default)]
    csrf: String,
    #[serde(flatten)]
    fields: PlannerFields,
}

#[derive(Serialize, Deserialize)]
struct Draft {
    token: String,
    plan: PlannerRequest,
    fingerprint: String,
    #[serde(default)]
    snapshot: String,
}

#[derive(Deserialize)]
struct DraftForm {
    csrf: String,
    draft: String,
    path: Option<String>,
}

#[derive(Template)]
#[template(path = "admin-mirror-new.html")]
struct NewMirror {
    ctx: Context,
    fields: PlannerFields,
    kind: &'static str,
    endpoint: String,
    endpoints: Vec<String>,
    preview: Option<PreviewView>,
    error: Option<&'static str>,
}

struct PreviewView {
    token: String,
    plan: MirrorPreview,
    local: String,
    files: Vec<PreviewFile>,
}

struct PreviewFile {
    path: String,
    code: String,
    reference: String,
    size: String,
    status: &'static str,
    toggle: Option<&'static str>,
}

fn planner_page(
    state: &WebState,
    ctx: Context,
    fields: PlannerFields,
    preview: Option<PreviewView>,
    failure: Option<(StatusCode, &'static str)>,
) -> Result<Response, WebError> {
    let hub = &state.app.hub;
    let endpoint = fields
        .endpoint
        .as_deref()
        .map(|s| mirror::configured_endpoint(hub, s))
        .transpose();
    let kind = fields.kind().map(RepoType::as_str);
    let (kind, endpoint) = if failure.is_some() {
        (kind.unwrap_or_default(), endpoint.unwrap_or(None))
    } else {
        (
            kind.map_err(|message| HfError::BadRequest(message.into()))?,
            endpoint?.or_else(|| mirror::planner_endpoints(hub).next()),
        )
    };
    let endpoint = endpoint.unwrap_or_default().to_owned();
    let (status, error) = failure.map_or((StatusCode::OK, None), |(status, message)| {
        (status, Some(message))
    });
    render_with_status(
        NewMirror {
            ctx: ctx.titled("Plan a mirror"),
            fields,
            kind,
            endpoint,
            endpoints: mirror::planner_endpoints(hub).map(str::to_owned).collect(),
            preview,
            error,
        },
        status,
    )
}

pub(crate) fn new_form(
    state: &WebState,
    ctx: Context,
    request: &Request,
) -> Result<Response, WebError> {
    ctx.require_admin()?;
    planner_page(state, ctx, query(request)?, None, None)
}

fn planner_slot(state: &WebState) -> Result<SemaphorePermit<'_>, WebError> {
    state.mirror_plans.try_acquire().map_err(|_| {
        WebError(
            StatusCode::TOO_MANY_REQUESTS,
            "Mirror planning is busy. Try again in a moment.".into(),
        )
    })
}

fn lines(text: &str) -> Vec<String> {
    text.lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_owned)
        .collect()
}

pub(crate) async fn preview(
    state: &WebState,
    ctx: Context,
    session: &Session,
    request: Request,
) -> Result<Response, WebError> {
    ctx.require_admin()?;
    let input = form::<PreviewForm>(request).await?;
    ctx.check_csrf(&input.csrf)?;
    let fields = input.fields;
    let plan = match fields.request(state) {
        Ok(plan) => plan,
        Err(message) => {
            return planner_page(
                state,
                ctx,
                fields,
                None,
                Some((StatusCode::BAD_REQUEST, message)),
            );
        }
    };
    let _slot = planner_slot(state)?;
    match mirror::preview(&state.app.hub, &plan).await {
        Ok(preview) => save_preview(state, ctx, session, plan, preview).await,
        Err(err) => {
            let (status, message) = preview_failure(err);
            if matches!(status, StatusCode::BAD_REQUEST | StatusCode::CONFLICT) {
                planner_page(state, ctx, fields, None, Some((status, message)))
            } else {
                Err(WebError(status, message.into()))
            }
        }
    }
}

fn preview_failure(err: HfError) -> (StatusCode, &'static str) {
    let status = err.status();
    // Service error strings can contain upstream diagnostics, URLs or responses.
    let message = match err {
        HfError::BadRequest(_) => {
            "Unable to plan this mirror. Check the selected upstream, revisions and LFS patterns."
        }
        HfError::Conflict(_) => "The upstream or local state changed. Preview again.",
        HfError::Disabled => "The upstream repository is disabled.",
        _ => {
            tracing::warn!(%status, "mirror preview failed");
            "The hub could not complete this mirror preview."
        }
    };
    (status, message)
}

async fn save_preview(
    state: &WebState,
    ctx: Context,
    session: &Session,
    plan: PlannerRequest,
    preview: MirrorPreview,
) -> Result<Response, WebError> {
    let fields = PlannerFields::from_plan(&plan);
    let local = plan.local.as_ref().unwrap_or(&plan.repo).to_string();
    let files = preview
        .files
        .iter()
        .map(|file| PreviewFile {
            path: file.path.clone(),
            code: segment(&file.path),
            reference: file.reference.clone(),
            size: size(file.bytes),
            status: match (file.lfs, file.omitted, file.local_hit) {
                (false, _, _) => "In Git",
                (_, true, _) => "Not fetched",
                (_, _, true) => "On disk",
                _ => "Download",
            },
            toggle: if !file.matches_globs {
                None
            } else if file.omitted {
                Some("Include")
            } else {
                Some("Exclude")
            },
        })
        .collect();
    let token = generate_token();
    session
        .insert(
            DRAFT_KEY,
            Draft {
                token: token.clone(),
                plan,
                fingerprint: preview.fingerprint.clone(),
                snapshot: preview.snapshot.clone(),
            },
        )
        .await
        .map_err(WebError::internal)?;
    planner_page(
        state,
        ctx,
        fields,
        Some(PreviewView {
            token,
            plan: preview,
            local,
            files,
        }),
        None,
    )
}

async fn load_draft(
    ctx: &Context,
    session: &Session,
    input: &DraftForm,
) -> Result<Draft, WebError> {
    ctx.check_csrf(&input.csrf)?;
    session
        .get::<Draft>(DRAFT_KEY)
        .await
        .map_err(WebError::internal)?
        .filter(|draft| draft.token == input.draft)
        .ok_or_else(|| {
            HfError::Conflict("This mirror preview is no longer current. Preview again.".into())
                .into()
        })
}

pub(crate) async fn select(
    state: &WebState,
    ctx: Context,
    session: &Session,
    request: Request,
) -> Result<Response, WebError> {
    ctx.require_admin()?;
    let input = form::<DraftForm>(request).await?;
    let mut draft = load_draft(&ctx, session, &input).await?;
    let path = input
        .path
        .as_deref()
        .filter(|p| !p.is_empty())
        .map(meltingface_api::util::percent_decode)
        .ok_or_else(|| HfError::BadRequest("Choose an LFS path.".into()))?;
    draft.plan.toggle_path(path);
    let _slot = planner_slot(state)?;
    let preview = mirror::preview(&state.app.hub, &draft.plan)
        .await
        .map_err(|err| {
            let (status, message) = preview_failure(err);
            WebError(status, message.into())
        })?;
    if draft.snapshot != preview.snapshot {
        return Err(HfError::Conflict(
            "Upstream refs or visibility changed. Preview again.".into(),
        )
        .into());
    }
    save_preview(state, ctx, session, draft.plan, preview).await
}

pub(crate) async fn enqueue(
    state: &WebState,
    ctx: Context,
    session: &Session,
    request: Request,
) -> Result<Response, WebError> {
    ctx.require_admin()?;
    let input = form::<DraftForm>(request).await?;
    let draft = load_draft(&ctx, session, &input).await?;
    let _slot = planner_slot(state)?;
    mirror::enqueue_preview(&state.app.hub, &draft.plan, &draft.fingerprint).await?;
    session
        .remove::<Draft>(DRAFT_KEY)
        .await
        .map_err(WebError::internal)?;
    Ok(Redirect::to("/admin/mirrors").into_response())
}

#[derive(Deserialize)]
struct RetryForm {
    csrf: String,
    mirror: i64,
    job: i64,
}

pub(crate) async fn retry(
    state: &WebState,
    ctx: Context,
    request: Request,
) -> Result<Response, WebError> {
    ctx.require_admin()?;
    let input = form::<RetryForm>(request).await?;
    ctx.check_csrf(&input.csrf)?;
    jobs::retry_mirror_job(&state.app.hub, input.mirror, input.job).await?;
    Ok(Redirect::to("/admin/mirrors").into_response())
}

#[derive(Template)]
#[template(path = "admin-mirrors.html")]
struct Dashboard {
    ctx: Context,
    status: MirrorStatus,
}

#[derive(Template)]
#[template(path = "admin-mirror-status.html")]
struct MirrorStatus {
    mirrors: Vec<MirrorRow>,
    queued: i64,
    csrf: String,
    polling: bool,
}

struct MirrorRow {
    id: i64,
    local: String,
    local_url: Option<String>,
    upstream: String,
    endpoint: String,
    kind: String,
    state: String,
    synced: String,
    sha: Option<String>,
    job: Option<JobRow>,
}

struct JobRow {
    job: JobView,
    done: String,
    total: String,
    can_retry: bool,
    message: Option<&'static str>,
}

pub(crate) async fn dashboard(
    state: &WebState,
    ctx: Context,
    fragment: bool,
) -> Result<Response, WebError> {
    ctx.require_admin()?;
    let hub = &state.app.hub;
    let views = mirror::list_mirror_views(hub).await?;
    let queued = hub
        .db
        .queued_job_count(Some(mirror::JOB_KIND))
        .await
        .map_err(db_error)?;
    let mut mirrors = Vec::with_capacity(views.len());
    let mut polling = false;
    for view in views {
        let latest = jobs::job_views_for_mirror(hub, view.id, 1).await?.pop();
        let job = latest.map(|job| {
            polling |= matches!(job.state.as_str(), "queued" | "running");
            let message = job.error.as_deref().map(|error| {
                if error.starts_with("The upstream refs, selection") {
                    "The approved refs or selection changed. This job will not publish a different revision."
                } else if error.contains("not enough free space") {
                    "Not enough disk space. Free space before retrying."
                } else {
                    "Sync attempt failed. See server logs or CLI mirror status for details."
                }
            });
            JobRow {
                done: size(job.bytes_done), total: size(job.bytes_total),
                can_retry: job.state == "failed" && view.state != "paused", message, job,
            }
        });
        mirrors.push(MirrorRow {
            id: view.id,
            local: view.local_repo,
            local_url: hub
                .db
                .repo_by_id(&view.repo_id)
                .await
                .map_err(db_error)?
                .as_ref()
                .map(crate::routes::repo_url),
            upstream: view.upstream_repo,
            endpoint: if mirror::browser_endpoint(&view.upstream_endpoint) {
                view.upstream_endpoint
            } else {
                "Configured upstream".into()
            },
            kind: view.upstream_type,
            state: view.state,
            synced: view
                .last_sync_at
                .map(date)
                .unwrap_or_else(|| "Never".into()),
            sha: view.last_upstream_sha,
            job,
        });
    }
    let status = MirrorStatus {
        mirrors,
        queued,
        csrf: ctx.csrf.clone(),
        polling,
    };
    if fragment {
        render(status)
    } else {
        render(Dashboard {
            ctx: ctx.titled("Admin: Mirrors"),
            status,
        })
    }
}
