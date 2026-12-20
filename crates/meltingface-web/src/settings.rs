//! Repository settings: visibility, storage accounting, Xet capability,
//! rename/transfer and the separate deletion danger zone.

use askama::Template;
use axum::extract::Request;
use axum::http::{Method, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use meltingface_core::{HfError, RepoId};
use meltingface_db::{LfsObject, Repo};
use meltingface_service::{db_error, ensure_writable};
use serde::Deserialize;

use crate::browse::{PageQuery, Pager};
use crate::git_storage;
use crate::repos::{shell_word, Header};
use crate::routes::{repo_url, transport_url};
use crate::views::{date, form, query, render, render_with_status, size, Context, WebError};
use crate::WebState;

const LARGE_FILES_PER_PAGE: usize = 50;
const MAX_PAGE: u32 = 10_000;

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
    storage: Option<StorageView>,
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
        let storage = if request.method() == Method::GET {
            Some(load_storage(state, row).await?)
        } else {
            None
        };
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
            storage,
            StatusCode::OK,
        );
    }
    let input = form::<SettingsForm>(request).await?;
    ctx.check_csrf(&input.csrf)?;
    ensure_writable(row)?;
    if input.expected_id != row.id {
        return Err(HfError::Conflict(
            "The repository changed or this form is stale. Reload settings and try again.".into(),
        )
        .into());
    }
    match input.action.as_str() {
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
            None,
            StatusCode::BAD_REQUEST,
        );
    };
    let id = row.repo_id().map_err(WebError::internal)?;
    match state
        .app
        .hub
        .set_visibility_for_checked(&ctx.actor, row.kind(), &id, &input.expected_id, private)
        .await
    {
        Ok(updated) => {
            Ok(Redirect::to(&format!("{}/settings", repo_url(&updated))).into_response())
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
            None,
            StatusCode::BAD_REQUEST,
        );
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
                    "Use 1–96 letters, digits, dots, underscores or hyphens for each field. Start with a letter or digit, and do not end with .git."
                        .into(),
                ),
                None,
                keep_owner,
                keep_name,
                None,
                StatusCode::BAD_REQUEST,
            );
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
            None,
            StatusCode::BAD_REQUEST,
        );
    }
    match state
        .app
        .hub
        .move_repo_for_checked(&ctx.actor, row.kind(), &from, &to, &input.expected_id)
        .await
    {
        Ok(moved) => moved_response(state, ctx, row, &moved),
        Err(HfError::BadRequest(message)) => settings_response(
                state,
                ctx,
                repo,
                row,
                None,
                Some(message),
                None,
                keep_owner,
                keep_name,
                None,
                StatusCode::BAD_REQUEST,
        ),
        Err(HfError::QuotaExceeded) => settings_response(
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
                None,
                StatusCode::INSUFFICIENT_STORAGE,
        ),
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
            None,
            StatusCode::BAD_REQUEST,
        );
    }
    let id = row.repo_id().map_err(WebError::internal)?;
    match state
        .app
        .hub
        .delete_repo_for_checked(
            &ctx.actor,
            row.kind(),
            &id,
            &input.expected_id,
            &input.confirm,
        )
        .await
    {
        Ok(_) => render(DeletedPage {
            ctx,
            repo_id: full_id,
        }),
        Err(err) => Err(err.into()),
    }
}

#[allow(clippy::too_many_arguments)]
fn settings_response(
    state: &WebState,
    ctx: Context,
    repo: Header,
    row: &Repo,
    visibility_error: Option<String>,
    move_error: Option<String>,
    delete_error: Option<String>,
    move_owner: Option<String>,
    move_name: Option<String>,
    storage: Option<StorageView>,
    status: StatusCode,
) -> Result<Response, WebError> {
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
    let (objects, usage) = hub
        .db
        .repo_lfs_inventory(&row.id, LARGE_FILES_PER_PAGE as i64, offset as i64)
        .await
        .map_err(db_error)?;
    let has_more = page < MAX_PAGE
        && offset.saturating_add(objects.len())
            < usize::try_from(usage.object_count).unwrap_or(usize::MAX);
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
        text.push_str(
            " Rename, transfer and deletion are unavailable because mirrors are read-only.",
        );
        text
    } else if row.private {
        String::from(
            "Private repositories are visible to their namespace owners, organization members with access, granted collaborators, and site administrators. Pushing requires write permission; changing settings requires repository admin permission.",
        )
    } else if row.gated {
        String::from(
            "Anyone can find this gated repository, but reading its files requires an explicit access grant. Namespace owners, organization members with access, granted collaborators, and site administrators have access under the repository permission policy.",
        )
    } else {
        String::from(
            "Anyone can read this public repository. Pushing requires write permission; changing settings requires repository admin permission. Site administrators can administer every repository, subject to mirror restrictions.",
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
            "This server issues Xet upload tokens for authorized writers and supported revisions. Compatible clients can use Xet; Git LFS uploads still use the LFS endpoint.",
            true,
        )
    } else {
        (
            "Disabled on this instance",
            "Xet upload ingest is turned off on this server (MELT_XET_ENABLED=0). Use a client or transport that supports Git LFS uploads instead.",
            false,
        )
    };
    let (download_state, download_detail, download_enabled) = if reads_enabled {
        (
            "Available for eligible files",
            "The resolve endpoint advertises native Xet only for eligible local LFS files with a verified Xet manifest, on a negotiated HEAD request without Range. Public anonymous access or a Hub bearer token can use it; browser sessions and Basic auth use HTTP/LFS.",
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
    let usage = hub.db.repo_lfs_usage(&row.id).await.map_err(db_error)?;
    let git_bytes_exact = if meltingface_service::xet::valid_repo_id(&row.id) {
        git_storage::measure(hub.repo_path(row), &state.git_measurements).await
    } else {
        None
    };
    let lfs_bytes_exact = usage.total_bytes.max(0) as u64;
    Ok(StorageView {
        lfs_bytes: size(lfs_bytes_exact),
        lfs_bytes_exact,
        lfs_objects: usage.object_count.max(0),
        lfs_backend: if hub.cfg.lfs_s3.is_some() {
            "S3-compatible shared store"
        } else {
            "local filesystem shared store"
        },
        git_bytes: git_bytes_exact.map(size),
        git_bytes_exact,
    })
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
