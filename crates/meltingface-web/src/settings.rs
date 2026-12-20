//! Repository settings: visibility, storage accounting, Xet capability,
//! rename/transfer and the separate deletion danger zone.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use askama::Template;
use axum::extract::Request;
use axum::http::{Method, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use meltingface_core::{HfError, RepoId};
use meltingface_db::{LfsObject, Repo};
use meltingface_service::{db_error, ensure_writable};
use serde::Deserialize;

use crate::browse::{PageQuery, Pager};
use crate::repos::{shell_word, Header};
use crate::routes::{repo_url, transport_url};
use crate::views::{date, form, query, render, render_with_status, size, Context, WebError};
use crate::WebState;

const LARGE_FILES_PER_PAGE: usize = 50;
const MAX_PAGE: u32 = 10_000;
const GIT_MEASURE_ENTRIES: usize = 100_000;
const GIT_MEASURE_DEPTH: usize = 64;
const GIT_MEASURE_TIME: Duration = Duration::from_millis(750);
const GIT_MEASURE_TIMEOUT: Duration = Duration::from_secs(1);

enum GitMeasurement {
    Measured(u64),
    Unavailable,
}

struct StorageView {
    lfs_bytes: String,
    lfs_bytes_exact: u64,
    lfs_objects: i64,
    lfs_backend: &'static str,
    git_bytes: Option<String>,
    git_bytes_exact: Option<u64>,
}

struct XetView {
    upload_state: &'static str,
    upload_detail: &'static str,
    upload_enabled: bool,
    download_state: &'static str,
    download_detail: &'static str,
    download_enabled: bool,
}

#[derive(Template)]
#[template(path = "repo-settings.html")]
struct SettingsPage {
    ctx: Context,
    repo: Header,
    expected_id: String,
    mirrored: bool,
    visibility_policy: String,
    visibility_error: Option<String>,
    move_error: Option<String>,
    delete_error: Option<String>,
    move_owner: String,
    move_name: String,
    storage: StorageView,
    xet: XetView,
}

#[derive(Default, Deserialize)]
struct SettingsForm {
    #[serde(default)]
    csrf: String,
    #[serde(default)]
    action: String,
    #[serde(default)]
    expected_id: String,
    #[serde(default)]
    visibility: String,
    #[serde(default)]
    owner: String,
    #[serde(default)]
    name: String,
    #[serde(default)]
    confirm: String,
}

#[derive(Template)]
#[template(path = "repo-settings-files.html")]
struct FilesPage {
    ctx: Context,
    repo: Header,
    files: Vec<FileRow>,
    total: i64,
    total_bytes: String,
    total_bytes_exact: u64,
    pager: Pager,
}

struct FileRow {
    oid: String,
    bytes: String,
    bytes_exact: i64,
    verified: bool,
    indexed: String,
}

impl From<LfsObject> for FileRow {
    fn from(object: LfsObject) -> Self {
        Self {
            oid: object.oid,
            bytes: size(object.size.max(0) as u64),
            bytes_exact: object.size,
            verified: object.verified_at.is_some(),
            indexed: date(object.created_at),
        }
    }
}

#[derive(Template)]
#[template(path = "repo-settings-moved.html")]
struct MovedPage {
    ctx: Context,
    old_id: String,
    new_id: String,
    canonical_url: String,
    clone_url: String,
    clone_command: String,
    remote_command: String,
}

#[derive(Template)]
#[template(path = "repo-settings-deleted.html")]
struct DeletedPage {
    ctx: Context,
    repo_id: String,
}

pub(crate) async fn page(
    state: &WebState,
    ctx: Context,
    repo: Header,
    row: &Repo,
    request: Request,
) -> Result<Response, WebError> {
    if request.method() != Method::POST {
        return settings_response(
            state,
            ctx,
            repo,
            row,
            None,
            None,
            None,
            None,
            None,
            StatusCode::OK,
        )
        .await;
    }
    let input = form::<SettingsForm>(request).await?;
    ctx.check_csrf(&input.csrf)?;
    ensure_writable(row)?;
    let action = if input.action.is_empty() {
        if input.visibility.is_empty() {
            ""
        } else {
            "visibility"
        }
    } else {
        input.action.as_str()
    };
    match action {
        "visibility" => visibility_post(state, ctx, repo, row, input).await,
        "move" => move_post(state, ctx, repo, row, input).await,
        "delete" => delete_post(state, ctx, repo, row, input).await,
        _ => Err(HfError::BadRequest("Choose a valid settings action.".into()).into()),
    }
}

async fn visibility_post(
    state: &WebState,
    ctx: Context,
    repo: Header,
    row: &Repo,
    input: SettingsForm,
) -> Result<Response, WebError> {
    let Some(private) = parse_visibility(&input.visibility) else {
        return settings_response(
            state,
            ctx,
            repo,
            row,
            Some("Choose public or private visibility.".into()),
            None,
            None,
            None,
            None,
            StatusCode::BAD_REQUEST,
        )
        .await;
    };
    let id = row.repo_id().map_err(WebError::internal)?;
    let expected = (!input.expected_id.is_empty()).then_some(input.expected_id.as_str());
    match state
        .app
        .hub
        .set_visibility_for_checked(&ctx.actor, row.kind(), &id, expected, private)
        .await
    {
        Ok(updated) => {
            Ok(Redirect::to(&format!("{}/settings", repo_url(&updated))).into_response())
        }
        Err(HfError::Conflict(_)) => {
            settings_response(
                state,
                ctx,
                repo,
                row,
                Some("The repository changed or this form is stale. Reload settings and try again.".into()),
                None,
                None,
                None,
                None,
                StatusCode::CONFLICT,
            )
            .await
        }
        Err(err) => Err(err.into()),
    }
}

async fn move_post(
    state: &WebState,
    ctx: Context,
    repo: Header,
    row: &Repo,
    input: SettingsForm,
) -> Result<Response, WebError> {
    let owner = input.owner.trim().to_owned();
    let name = input.name.trim().to_owned();
    let keep_owner = Some(input.owner.clone());
    let keep_name = Some(input.name.clone());
    if owner.is_empty() || name.is_empty() {
        return settings_response(
            state,
            ctx,
            repo,
            row,
            None,
            Some("Enter an owner namespace and repository name.".into()),
            None,
            keep_owner,
            keep_name,
            StatusCode::BAD_REQUEST,
        )
        .await;
    }
    let to = match RepoId::new(Some(owner), name) {
        Ok(to) => to,
        Err(_) => {
            return settings_response(
                state,
                ctx,
                repo,
                row,
                None,
                Some(
                    "Use 1–96 letters, digits, dots, underscores or hyphens for the owner and name; the name cannot end with .git."
                        .into(),
                ),
                None,
                keep_owner,
                keep_name,
                StatusCode::BAD_REQUEST,
            )
            .await;
        }
    };
    let from = row.repo_id().map_err(WebError::internal)?;
    if to.to_string().eq_ignore_ascii_case(&from.to_string()) {
        return settings_response(
            state,
            ctx,
            repo,
            row,
            None,
            Some("Choose a different owner or repository name.".into()),
            None,
            keep_owner,
            keep_name,
            StatusCode::BAD_REQUEST,
        )
        .await;
    }
    match state
        .app
        .hub
        .move_repo_for_checked(&ctx.actor, row.kind(), &from, &to, &input.expected_id)
        .await
    {
        Ok(moved) => moved_response(state, ctx, row, &moved),
        Err(HfError::BadRequest(message)) => {
            settings_response(
                state,
                ctx,
                repo,
                row,
                None,
                Some(message),
                None,
                keep_owner,
                keep_name,
                StatusCode::BAD_REQUEST,
            )
            .await
        }
        Err(HfError::Forbidden) => {
            settings_response(
                state,
                ctx,
                repo,
                row,
                None,
                Some(
                    "You do not have permission to move this repository to that destination namespace."
                        .into(),
                ),
                None,
                keep_owner,
                keep_name,
                StatusCode::FORBIDDEN,
            )
            .await
        }
        Err(HfError::Conflict(message)) => {
            let message = if message.contains("Repository changed") {
                "The repository changed or this form is stale. Reload settings and try again."
            } else {
                "A repository already exists at that owner and name, or the destination is unavailable."
            };
            settings_response(
                state,
                ctx,
                repo,
                row,
                None,
                Some(message.into()),
                None,
                keep_owner,
                keep_name,
                StatusCode::CONFLICT,
            )
            .await
        }
        Err(HfError::QuotaExceeded) => {
            settings_response(
                state,
                ctx,
                repo,
                row,
                None,
                Some(
                    "The destination namespace does not have enough storage quota for this repository's large files."
                        .into(),
                ),
                None,
                keep_owner,
                keep_name,
                StatusCode::INSUFFICIENT_STORAGE,
            )
            .await
        }
        Err(err) => Err(err.into()),
    }
}

async fn delete_post(
    state: &WebState,
    ctx: Context,
    repo: Header,
    row: &Repo,
    input: SettingsForm,
) -> Result<Response, WebError> {
    let full_id = row.full_id();
    if input.confirm != full_id {
        return settings_response(
            state,
            ctx,
            repo,
            row,
            None,
            None,
            Some(format!(
                "Type the full repository ID “{full_id}” exactly to confirm deletion."
            )),
            None,
            None,
            StatusCode::BAD_REQUEST,
        )
        .await;
    }
    let id = row.repo_id().map_err(WebError::internal)?;
    match state
        .app
        .hub
        .delete_repo_for_checked(&ctx.actor, row.kind(), &id, &input.expected_id)
        .await
    {
        Ok(_) => render(DeletedPage {
            ctx,
            repo_id: full_id,
        }),
        Err(HfError::Conflict(_)) => {
            settings_response(
                state,
                ctx,
                repo,
                row,
                None,
                None,
                Some("The repository changed or this form is stale. Reload settings and try again.".into()),
                None,
                None,
                StatusCode::CONFLICT,
            )
            .await
        }
        Err(err) => Err(err.into()),
    }
}

#[allow(clippy::too_many_arguments)]
async fn settings_response(
    state: &WebState,
    ctx: Context,
    repo: Header,
    row: &Repo,
    visibility_error: Option<String>,
    move_error: Option<String>,
    delete_error: Option<String>,
    move_owner: Option<String>,
    move_name: Option<String>,
    status: StatusCode,
) -> Result<Response, WebError> {
    let storage = load_storage(state, row).await?;
    let xet = xet_view(state, row);
    let page = SettingsPage {
        ctx,
        expected_id: row.id.clone(),
        mirrored: row.mirror_id.is_some(),
        visibility_policy: visibility_policy(row),
        visibility_error,
        move_error,
        delete_error,
        move_owner: move_owner.unwrap_or_else(|| row.namespace.clone().unwrap_or_default()),
        move_name: move_name.unwrap_or_else(|| row.name.clone()),
        storage,
        xet,
        repo,
    };
    render_with_status(page, status)
}

pub(crate) async fn files(
    state: &WebState,
    ctx: Context,
    repo: Header,
    row: &Repo,
    request: Request,
) -> Result<Response, WebError> {
    let page = query::<PageQuery>(&request)?.page.clamp(1, MAX_PAGE);
    let offset = (page as usize - 1) * LARGE_FILES_PER_PAGE;
    let hub = &state.app.hub;
    let usage = hub.db.repo_lfs_usage(&row.id).await.map_err(db_error)?;
    let (objects, total) = hub
        .db
        .repo_lfs_inventory(
            &row.id,
            LARGE_FILES_PER_PAGE as i64,
            offset as i64,
        )
        .await
        .map_err(db_error)?;
    let has_more = offset.saturating_add(objects.len())
        < usize::try_from(total.max(0)).unwrap_or(usize::MAX);
    let pager = Pager::new(&format!("{}/settings/files", repo.base), page, has_more);
    let total_bytes_exact = usage.total_bytes.max(0) as u64;
    render(FilesPage {
        ctx,
        repo,
        files: objects.into_iter().map(FileRow::from).collect(),
        total: usage.object_count.max(0),
        total_bytes: size(total_bytes_exact),
        total_bytes_exact,
        pager,
    })
}

fn parse_visibility(value: &str) -> Option<bool> {
    match value {
        "public" => Some(false),
        "private" => Some(true),
        _ => None,
    }
}

fn visibility_policy(row: &Repo) -> String {
    let mut text = if row.mirror_id.is_some() {
        let mut text = String::from(
            "Mirrors are read-only. Sync can make a mirror private when its upstream becomes private or gated, but does not make a private mirror public.",
        );
        if row.private {
            text.push_str(
                " While private, this mirror is visible only to namespace owners, organization members with access, granted collaborators, and site administrators.",
            );
        } else if row.gated {
            text.push_str(
                " Anyone can find this gated mirror, but reading its files requires an explicit access grant.",
            );
        } else {
            text.push_str(" While public, anyone can read it.");
        }
        text.push_str(" Rename, transfer and deletion are unavailable because mirrors are read-only.");
        text
    } else if row.private {
        String::from(
            "Private repositories are visible to their namespace owners, organization members with access, granted collaborators, and site administrators. Reads and writes follow the repository permission policy: write and admin actions require the matching role, and site administrators can administer every repository.",
        )
    } else if row.gated {
        String::from(
            "Anyone can find this gated repository, but reading its files requires an explicit access grant. Namespace owners, organization members with access, granted collaborators, and site administrators have access under the repository permission policy.",
        )
    } else {
        String::from(
            "Anyone can read this public repository. Pushing and changing settings require write or admin permission: namespace owners, organization members with the matching role, granted collaborators, and site administrators.",
        )
    };
    if row.disabled {
        text.push_str(
            " This repository is disabled by the site operator; only site administrators can read or administer it.",
        );
    }
    text
}

fn xet_view(state: &WebState, row: &Repo) -> XetView {
    let xet = state.app.hub.xet.as_ref();
    let reads_enabled = xet.and_then(|service| service.read_tokens()).is_some();
    if row.mirror_id.is_some() {
        return XetView {
            upload_state: "Not available for mirrors",
            upload_detail: "Mirrors are read-only, so Xet and LFS uploads are rejected for this repository. Xet upload capability is an instance setting, not a per-repository switch.",
            upload_enabled: false,
            download_state: "Plain HTTP/LFS only",
            download_detail: "Native Xet download advertisement is not enabled for mirrored repositories. Files download through the hub's resolve and LFS endpoints.",
            download_enabled: false,
        };
    }
    let (upload_state, upload_detail, upload_enabled) = if xet.is_some() {
        (
            "Enabled on this instance",
            "This server accepts Xet uploads for repositories. huggingface_hub clients with hf_xet use the Xet path automatically; Git LFS uploads still use the LFS endpoint.",
            true,
        )
    } else {
        (
            "Disabled on this instance",
            "Xet upload ingest is turned off on this server (MELT_XET_ENABLED=0). LFS uploads still work; clients that use Xet must disable it (HF_HUB_DISABLE_XET=1) or upload through LFS.",
            false,
        )
    };
    let (download_state, download_detail, download_enabled) = if reads_enabled {
        (
            "Enabled for verified files",
            "Clients that negotiate Xet can download files that have a verified local Xet manifest; files without one fall back to plain HTTP/LFS.",
            true,
        )
    } else {
        (
            "Plain HTTP/LFS only",
            "Native Xet downloads are not active on this instance (Xet ingest or xet_reads_enabled is off). Clients download files through the hub's resolve and LFS endpoints.",
            false,
        )
    };
    XetView {
        upload_state,
        upload_detail,
        upload_enabled,
        download_state,
        download_detail,
        download_enabled,
    }
}

async fn load_storage(state: &WebState, row: &Repo) -> Result<StorageView, WebError> {
    let hub = &state.app.hub;
    let usage = hub.db.repo_lfs_usage(&row.id);
    let git = measure_git_storage(hub.repo_path(row));
    let (usage, git) = tokio::join!(usage, git);
    let usage = usage.map_err(db_error)?;
    let lfs_bytes_exact = usage.total_bytes.max(0) as u64;
    let (git_bytes, git_bytes_exact) = match git {
        GitMeasurement::Measured(bytes) => (Some(size(bytes)), Some(bytes)),
        GitMeasurement::Unavailable => (None, None),
    };
    Ok(StorageView {
        lfs_bytes: size(lfs_bytes_exact),
        lfs_bytes_exact,
        lfs_objects: usage.object_count.max(0),
        lfs_backend: if hub.cfg.lfs_s3.is_some() {
            "S3-compatible shared store"
        } else {
            "local filesystem shared store"
        },
        git_bytes,
        git_bytes_exact,
    })
}

async fn measure_git_storage(path: PathBuf) -> GitMeasurement {
    let task = tokio::task::spawn_blocking(move || measure_git_dir(&path));
    match tokio::time::timeout(GIT_MEASURE_TIMEOUT, task).await {
        Ok(Ok(Some(bytes))) => GitMeasurement::Measured(bytes),
        _ => GitMeasurement::Unavailable,
    }
}

fn measure_git_dir(root: &Path) -> Option<u64> {
    let started = Instant::now();
    let root_meta = std::fs::symlink_metadata(root).ok()?;
    if !root_meta.file_type().is_dir() || root_meta.file_type().is_symlink() {
        return None;
    }
    let mut stack = vec![(root.to_path_buf(), 0usize)];
    let mut entries = 0usize;
    let mut total = 0u64;
    while let Some((dir, depth)) = stack.pop() {
        if depth > GIT_MEASURE_DEPTH || started.elapsed() > GIT_MEASURE_TIME {
            return None;
        }
        let listing = std::fs::read_dir(&dir).ok()?;
        for item in listing {
            if started.elapsed() > GIT_MEASURE_TIME {
                return None;
            }
            entries = entries.checked_add(1)?;
            if entries > GIT_MEASURE_ENTRIES {
                return None;
            }
            let item = item.ok()?;
            let meta = std::fs::symlink_metadata(item.path()).ok()?;
            let file_type = meta.file_type();
            if file_type.is_symlink() {
                return None;
            }
            if file_type.is_dir() {
                if depth >= GIT_MEASURE_DEPTH {
                    return None;
                }
                stack.push((item.path(), depth + 1));
            } else if file_type.is_file() {
                total = total.checked_add(meta.len())?;
            } else {
                return None;
            }
        }
    }
    Some(total)
}

fn moved_response(
    state: &WebState,
    ctx: Context,
    old: &Repo,
    moved: &Repo,
) -> Result<Response, WebError> {
    let endpoint = state.app.public_url.trim_end_matches('/');
    let canonical_url = format!("{endpoint}{}", repo_url(moved));
    let clone_url = format!("{endpoint}{}", transport_url(moved));
    render(MovedPage {
        ctx,
        old_id: old.full_id(),
        new_id: moved.full_id(),
        canonical_url,
        clone_url: clone_url.clone(),
        clone_command: format!("git clone {}", shell_word(&clone_url)),
        remote_command: format!("git remote set-url origin {}", shell_word(&clone_url)),
    })
}
