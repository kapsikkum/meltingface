//! Mirror sync engine: create mirrors, run one sync, publish complete refs.
//!
//! The upstream half of mirroring lives in `meltingface-mirror` (Hub HTTP
//! client, LFS downloader, include/exclude filters, planner, disk guard, git
//! plumbing). This module is the sync engine:
//!
//! 1. cheap pre-check against the upstream default-branch sha,
//! 2. fetch into an **isolated staging repository** outside the served one,
//! 3. LFS pointers at the selected staging tips,
//! 4. `plan_sync` with the mirror's filter and the blob store as the cache,
//! 5. `check_free_space` before downloading,
//! 6. bounded-concurrency downloads (LFS batch action first, resolve fallback),
//! 7. import the selected objects and publish only complete selected tips,
//! 8. card reindex, visibility sync from upstream, `record_mirror_sync`.
//!
//! Publication and access-control rules:
//!
//! * The served repository never receives `refs/mirror-staging/*` or any other
//!   intermediate ref. A commit becomes reachable only through a selected
//!   branch/tag and symbolic HEAD in one prepared reference transaction.
//! * Visibility is raised *before* publication. Immediately before any
//!   public ref moves every mirror (CLI and browser)
//!   rechecks the upstream visibility pinned to the exact commit being
//!   published. Unknown or disabled upstream visibility fails closed; a newly
//!   private or gated upstream makes the local repo private/gated first.
//! * Only selected revisions are published, and only after every selected LFS
//!   object is in the blob store. Older published refs are deleted when the
//!   revision selection shrinks.
//! * The upstream's real `HEAD` branch is discovered with `git ls-remote
//!   --symref`, so upstreams whose default branch is not `main` work.
//! * The pre-check runs only for single-branch mirrors and only while the local
//!   visibility flags are at least as restrictive as upstream, so a visibility
//!   change or a multi-ref mirror can never be skipped.
//!
//! CLI mirrors may name a token environment variable. Browser-created mirrors
//! instead resolve credentials only through the server's endpoint config.

mod planner;

pub use planner::{
    enqueue_preview, preview, MirrorPreview, PlannerFile, PlannerRef, PlannerRequest,
};

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::stream::{self, StreamExt};
use meltingface_core::{HfError, RepoId, RepoType, Revision};
use meltingface_db::{Db, Job, Mirror, NewMirror, Repo};
use meltingface_git::GitRepo;
use meltingface_mirror::{
    check_free_space, git_mirror_fetch_with, import_selected_objects, plan_sync, upstream_head,
    DownloadSource, Downloader, GitFetchOptions, MirrorError, MirrorFilter, RepoInfo, RetryPolicy,
    SyncPlan, UpstreamClient, UpstreamConfig, STAGING_HEADS, STAGING_PREFIX, STAGING_TAGS,
};
use meltingface_store::{LfsPointer, Oid, StoreError};
use secrecy::SecretString;
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::error::{db_error, store_error};
use crate::hub::Hub;
use crate::quota::quota_objects;

/// Job kind of a mirror sync.
pub const JOB_KIND: &str = "mirror_sync";

/// Schedule used when a mirror has no schedule hint.
pub const DEFAULT_SCHEDULE: &str = "6h";

/// Default schedule in seconds (6 hours).
pub const DEFAULT_SCHEDULE_SECS: i64 = 6 * 60 * 60;

/// How often the job's progress blob (and lease) is rewritten while downloading.
pub const DEFAULT_PROGRESS_INTERVAL: Duration = Duration::from_secs(2);

/// Objects requested per LFS batch call.
pub const DEFAULT_LFS_BATCH: usize = 128;

/// Revision list entry meaning "every fetched branch".
pub const ALL_REVISIONS: &str = "*";

/// Fallback default branch when the upstream HEAD cannot be discovered.
pub const DEFAULT_BRANCH: &str = "main";

const CONFIGURED_TOKEN: &str = "@configured-endpoint";

// ---------------------------------------------------------------------------
// Creating a mirror
// ---------------------------------------------------------------------------

/// What `mirror add` was asked for.
#[derive(Debug, Clone)]
pub struct MirrorAddRequest {
    /// Upstream repo id as the upstream spells it.
    pub upstream_repo: RepoId,
    /// Upstream repo type.
    pub upstream_type: RepoType,
    /// Local repo id; defaults to the upstream id.
    pub local_id: Option<RepoId>,
    /// Include globs over repo-relative paths.
    pub include: Vec<String>,
    /// Exclude globs; these win over includes.
    pub exclude: Vec<String>,
    /// Revisions to mirror; empty means the upstream default branch.
    pub revisions: Vec<String>,
    /// Name of the environment variable holding the upstream token. Only the
    /// name is stored in the database.
    pub token_env: Option<String>,
    /// Schedule hint such as `6h`.
    pub schedule: Option<String>,
    /// Upstream endpoint; defaults to `https://huggingface.co`.
    pub endpoint: Option<String>,
}

impl MirrorAddRequest {
    /// Minimal request for `upstream_repo` with defaults everywhere else.
    pub fn new(upstream_repo: RepoId, upstream_type: RepoType) -> Self {
        Self {
            upstream_repo,
            upstream_type,
            local_id: None,
            include: Vec::new(),
            exclude: Vec::new(),
            revisions: Vec::new(),
            token_env: None,
            schedule: None,
            endpoint: None,
        }
    }
}

/// Result of [`mirror_add`].
#[derive(Debug, Clone)]
pub struct MirrorCreated {
    /// Local repository row (its bare repo exists but is still empty).
    pub repo: Repo,
    /// Mirror row.
    pub mirror: Mirror,
    /// Queued `mirror_sync` job.
    pub job_id: i64,
}

/// Register an upstream mirror and queue its first sync.
///
/// The local repo is private when the upstream is private or gated;
/// otherwise it is created public. A gated upstream also marks the local repo
/// gated, so access is explicit from the start and nothing can be exposed while
/// the first sync runs.
pub async fn mirror_add(hub: &Hub, request: &MirrorAddRequest) -> Result<MirrorCreated, HfError> {
    let endpoint = request
        .endpoint
        .clone()
        .unwrap_or_else(|| meltingface_mirror::upstream::DEFAULT_ENDPOINT.to_owned());
    let config = upstream_config(hub, &endpoint, request.token_env.as_deref())?;
    let token = config.token.clone();
    let client = UpstreamClient::new(config).map_err(mirror_error)?;

    // The upstream HEAD branch is authoritative; `RepoInfo` does not carry it.
    let default_branch = match client.git_url(request.upstream_type, &request.upstream_repo) {
        Ok(git_url) => {
            let options = GitFetchOptions::new().with_token(token);
            match upstream_head(&git_url, &options).await {
                Ok((branch, _sha)) => branch,
                Err(err) => {
                    tracing::warn!(
                        repo = %request.upstream_repo,
                        error = %err,
                        "could not read the upstream HEAD branch; assuming the default"
                    );
                    DEFAULT_BRANCH.to_owned()
                }
            }
        }
        Err(err) => {
            tracing::warn!(repo = %request.upstream_repo, error = %err, "could not build the upstream git URL");
            DEFAULT_BRANCH.to_owned()
        }
    };

    let revision = Revision::new(default_branch.clone())
        .map_err(|err| HfError::BadRequest(format!("invalid default branch: {err}")))?;
    // A failure here is not fatal: the mirror is still created (public, and the
    // sync job reports the real problem). Blocking on it would make mirror
    // creation fail whenever the upstream is merely rate limited.
    let (private, gated) = match client
        .repo_info(request.upstream_type, &request.upstream_repo, &revision)
        .await
    {
        Ok(info) if info.disabled => return Err(HfError::Disabled),
        Ok(info) => {
            let gated = info.gated.is_gated();
            (info.private || gated, gated)
        }
        Err(err) => {
            tracing::warn!(
                repo = %request.upstream_repo,
                error = %err,
                "could not read upstream repo info; creating the mirror public for now"
            );
            (false, false)
        }
    };

    let local_id = request
        .local_id
        .clone()
        .unwrap_or_else(|| request.upstream_repo.clone());
    let mut repo = hub
        .create_repo(
            None,
            request.upstream_type,
            &local_id,
            private,
            &default_branch,
        )
        .await?;
    if gated {
        repo = hub
            .db
            .update_repo_settings(&repo.id, None, Some(true), None)
            .await
            .map_err(db_error)?;
    }

    let mut new = NewMirror::new(
        repo.id.clone(),
        endpoint,
        request.upstream_repo.to_string(),
        request.upstream_type,
    );
    new.include_globs = request.include.clone();
    new.exclude_globs = request.exclude.clone();
    new.revisions = if request.revisions.is_empty() {
        vec![default_branch]
    } else {
        request.revisions.clone()
    };
    new.token_ref = request.token_env.clone();
    new.schedule = Some(
        request
            .schedule
            .clone()
            .unwrap_or_else(|| DEFAULT_SCHEDULE.to_owned()),
    );

    let mirror = match hub.db.create_mirror(&new).await {
        Ok(mirror) => mirror,
        Err(err) => {
            hub.rollback(&repo).await;
            return Err(db_error(err));
        }
    };
    if let Err(err) = link_repo_mirror(hub, &repo.id, mirror.id).await {
        hub.rollback(&repo).await;
        let _ = hub.db.delete_mirror(mirror.id).await;
        return Err(err);
    }
    repo.mirror_id = Some(mirror.id);

    let job = crate::jobs::enqueue_sync(&hub.db, mirror.id)
        .await
        .map_err(db_error)?;
    Ok(MirrorCreated {
        repo,
        mirror,
        job_id: job.id,
    })
}

/// Set `repos.mirror_id`; the db crate has no query for the column yet, so the
/// one-line update lives here rather than in a second migration.
async fn link_repo_mirror(hub: &Hub, repo_id: &str, mirror_id: i64) -> Result<(), HfError> {
    sqlx::query("UPDATE repos SET mirror_id = ? WHERE id = ?")
        .bind(mirror_id)
        .bind(repo_id)
        .execute(hub.db.write_pool())
        .await
        .map_err(|err| HfError::Internal(anyhow::anyhow!("linking mirror to repo: {err}")))?;
    Ok(())
}

/// Track a changed upstream default branch so `reindex_card`, `HEAD` and the
/// repo page all agree. `default_branch` is validated by the git layer.
async fn set_default_branch(hub: &Hub, repo_id: &str, branch: &str) -> Result<(), HfError> {
    sqlx::query("UPDATE repos SET default_branch = ?, updated_at = ? WHERE id = ?")
        .bind(branch)
        .bind(meltingface_db::now())
        .bind(repo_id)
        .execute(hub.db.write_pool())
        .await
        .map_err(|err| HfError::Internal(anyhow::anyhow!("updating the default branch: {err}")))?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Inspecting and removing mirrors (CLI views)
// ---------------------------------------------------------------------------

/// A mirror as the CLI displays it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MirrorView {
    /// Mirror id.
    pub id: i64,
    /// Local repo UUID.
    pub repo_id: String,
    /// Local repo id (`ns/name`).
    pub local_repo: String,
    /// Upstream repo id.
    pub upstream_repo: String,
    /// `model` or `dataset`.
    pub upstream_type: String,
    /// Upstream endpoint URL.
    pub upstream_endpoint: String,
    /// `pending`, `syncing`, `ready`, `error` or `paused`.
    pub state: String,
    /// Schedule hint, if any.
    pub schedule: String,
    /// Include globs.
    pub include: Vec<String>,
    /// Exclude globs.
    pub exclude: Vec<String>,
    /// Configured revisions.
    pub revisions: Vec<String>,
    /// Environment variable holding the upstream token.
    pub token_env: Option<String>,
    /// Unix seconds of the last successful sync.
    pub last_sync_at: Option<i64>,
    /// Upstream sha recorded by the last sync.
    pub last_upstream_sha: Option<String>,
}

impl MirrorView {
    fn build(mirror: &Mirror, local_repo: String) -> Self {
        Self {
            id: mirror.id,
            repo_id: mirror.repo_id.clone(),
            local_repo,
            upstream_repo: mirror.upstream_repo.clone(),
            upstream_type: mirror.upstream_type.clone(),
            upstream_endpoint: mirror.upstream_endpoint.clone(),
            state: mirror.state.clone(),
            schedule: mirror.schedule.clone().unwrap_or_default(),
            include: mirror.include(),
            exclude: mirror.exclude(),
            revisions: mirror.revision_list(),
            token_env: mirror.token_ref.clone(),
            last_sync_at: mirror.last_sync_at,
            last_upstream_sha: mirror.last_upstream_sha.clone(),
        }
    }
}

/// Every configured mirror, oldest first.
pub async fn list_mirror_views(hub: &Hub) -> Result<Vec<MirrorView>, HfError> {
    let mirrors = hub.db.list_mirrors().await.map_err(db_error)?;
    let mut views = Vec::with_capacity(mirrors.len());
    for mirror in &mirrors {
        let local = local_repo_name(hub, &mirror.repo_id).await;
        views.push(MirrorView::build(mirror, local));
    }
    Ok(views)
}

/// One mirror, addressed by numeric id or by local repo id (`ns/name`).
pub async fn find_mirror(
    hub: &Hub,
    reference: &str,
    repo_type: RepoType,
) -> Result<MirrorView, HfError> {
    let mirror = load_mirror(hub, reference, repo_type).await?;
    let local = local_repo_name(hub, &mirror.repo_id).await;
    Ok(MirrorView::build(&mirror, local))
}

/// Delete the mirror row; the local repository and its blobs stay in place.
pub async fn remove_mirror(
    hub: &Hub,
    reference: &str,
    repo_type: RepoType,
) -> Result<bool, HfError> {
    let mirror = load_mirror(hub, reference, repo_type).await?;
    hub.db.delete_mirror(mirror.id).await.map_err(db_error)
}

/// Resolve `reference` (mirror id, or local repo id) to a mirror row.
pub async fn load_mirror(
    hub: &Hub,
    reference: &str,
    repo_type: RepoType,
) -> Result<Mirror, HfError> {
    if let Ok(id) = reference.parse::<i64>() {
        return hub
            .db
            .mirror_by_id(id)
            .await
            .map_err(db_error)?
            .ok_or_else(|| HfError::BadRequest(format!("no mirror with id {id}")));
    }
    let repo_id = RepoId::parse(reference).map_err(|err| {
        HfError::BadRequest(format!("invalid mirror reference {reference:?}: {err}"))
    })?;
    let repo = hub
        .db
        .repo_by_full_id(repo_type, &repo_id)
        .await
        .map_err(db_error)?
        .ok_or(HfError::RepoNotFound)?;
    hub.db
        .mirror_by_repo(&repo.id)
        .await
        .map_err(db_error)?
        .ok_or_else(|| HfError::BadRequest(format!("repository {reference} is not a mirror")))
}

async fn local_repo_name(hub: &Hub, repo_id: &str) -> String {
    match hub.db.repo_by_id(repo_id).await {
        Ok(Some(repo)) => repo.full_id(),
        _ => repo_id.to_owned(),
    }
}

// ---------------------------------------------------------------------------
// Running a sync
// ---------------------------------------------------------------------------

/// Tuning for one sync.
#[derive(Debug, Clone)]
pub struct MirrorSyncOptions {
    /// Git plumbing knobs (token, refspecs, `file://` for tests).
    pub git: GitFetchOptions,
    /// Concurrent object downloads.
    pub concurrency: usize,
    /// Free space kept on the data filesystem in bytes.
    pub reserve_bytes: u64,
    /// Per-object retry schedule.
    pub retry: RetryPolicy,
    /// Progress write interval.
    pub progress_interval: Duration,
    /// Objects per LFS batch request.
    pub batch_size: usize,
    /// Override the git remote. Only tests set this (a `file://` bare repo).
    pub remote_override: Option<Url>,
    /// Root for isolated staging repositories (defaults to `<data_dir>/tmp`).
    pub staging_root: Option<PathBuf>,
}

impl Default for MirrorSyncOptions {
    fn default() -> Self {
        Self {
            git: GitFetchOptions::default(),
            concurrency: 4,
            reserve_bytes: 0,
            retry: RetryPolicy::default(),
            progress_interval: DEFAULT_PROGRESS_INTERVAL,
            batch_size: DEFAULT_LFS_BATCH,
            remote_override: None,
            staging_root: None,
        }
    }
}

impl MirrorSyncOptions {
    /// Defaults from a hub, taking concurrency and the reserve from config.
    pub fn from_hub(hub: &Hub) -> Self {
        Self {
            concurrency: hub.cfg.mirror_concurrency.max(1),
            reserve_bytes: hub.cfg.storage_reserve_bytes,
            ..Self::default()
        }
    }
}

/// One selected tip: a public ref, the staging ref it came from, and its sha.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MirrorRef {
    /// Public ref name (`refs/heads/main`, `refs/tags/v1`).
    pub name: String,
    /// Ref name inside the staging repository.
    pub staging: String,
    /// Commit sha both refs point at.
    pub sha: String,
}

/// One mirrored revision tip.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MirroredRevision {
    /// Branch or tag name.
    pub name: String,
    /// Commit sha it points at.
    pub sha: String,
}

/// What one sync did.
#[derive(Debug, Clone)]
pub struct SyncOutcome {
    /// Mirror id.
    pub mirror_id: i64,
    /// Local repo UUID.
    pub repo_id: String,
    /// `true` when the cheap pre-check short-circuited the sync.
    pub skipped: bool,
    /// Upstream sha of the default branch, when known.
    pub upstream_sha: Option<String>,
    /// Tips that were published, one per selected revision.
    pub revisions: Vec<MirroredRevision>,
    /// Objects downloaded in this run.
    pub objects_downloaded: usize,
    /// Bytes downloaded in this run.
    pub bytes_downloaded: u64,
    /// Objects that were already in the blob store.
    pub objects_present: usize,
    /// Paths rejected by include/exclude.
    pub paths_filtered: usize,
}

/// Run the `mirror_sync` job named by `job`, reporting progress to its row.
///
/// Completion and failure are the worker's business (`crate::jobs`): this
/// function only reports progress, so a `--wait` CLI run and a worker run share
/// the exact same code path.
pub async fn run_mirror_sync(
    hub: &Hub,
    job: &Job,
    options: &MirrorSyncOptions,
    lease_owner: &str,
) -> Result<SyncOutcome, HfError> {
    let mirror_id = job
        .mirror_id
        .or_else(|| payload_mirror_id(&job.payload))
        .ok_or_else(|| HfError::BadRequest("mirror_sync job without a mirror id".to_owned()))?;
    let mirror = hub
        .db
        .mirror_by_id(mirror_id)
        .await
        .map_err(db_error)?
        .ok_or_else(|| HfError::BadRequest(format!("mirror {mirror_id} no longer exists")))?;

    let progress = JobProgress::start(hub, job.id, lease_owner, options.progress_interval);
    let outcome = async {
        let payload: serde_json::Value = serde_json::from_str(&job.payload)?;
        let approved = payload
            .get("approved")
            .map(|value| serde_json::from_value::<planner::ApprovedPlan>(value.clone()))
            .transpose()?;
        sync_mirror(hub, &mirror, Some(&progress), options, approved.as_ref()).await
    }
    .await;
    progress.shutdown().await;
    outcome
}

/// Sync `mirror_id` inline, without a job row. An approved first sync must
/// go through its queued job so this cannot bypass publication pins.
pub async fn sync_mirror_now(
    hub: &Hub,
    mirror_id: i64,
    options: &MirrorSyncOptions,
) -> Result<SyncOutcome, HfError> {
    let mirror = hub
        .db
        .mirror_by_id(mirror_id)
        .await
        .map_err(db_error)?
        .ok_or_else(|| HfError::BadRequest(format!("no mirror with id {mirror_id}")))?;
    if mirror.token_ref.as_deref() == Some(CONFIGURED_TOKEN) && mirror.last_sync_at.is_none() {
        return Err(HfError::Conflict(
            "The approved first sync must run through its queued job.".into(),
        ));
    }
    sync_mirror(hub, &mirror, None, options, None).await
}

fn payload_mirror_id(payload: &str) -> Option<i64> {
    serde_json::from_str::<serde_json::Value>(payload)
        .ok()?
        .get("mirror_id")?
        .as_i64()
}

/// Sync one mirror.
async fn sync_mirror(
    hub: &Hub,
    mirror: &Mirror,
    progress: Option<&JobProgress>,
    options: &MirrorSyncOptions,
    approved: Option<&planner::ApprovedPlan>,
) -> Result<SyncOutcome, HfError> {
    let mut repo = hub
        .db
        .repo_by_id(&mirror.repo_id)
        .await
        .map_err(db_error)?
        .ok_or(HfError::RepoNotFound)?;
    let kind = mirror.kind();
    let upstream_id = RepoId::parse(&mirror.upstream_repo).map_err(|err| {
        HfError::BadRequest(format!(
            "invalid upstream repo id {:?}: {err}",
            mirror.upstream_repo
        ))
    })?;
    let configured = mirror.token_ref.as_deref() == Some(CONFIGURED_TOKEN);
    if configured && mirror.last_sync_at.is_none() && approved.is_none() {
        return Err(HfError::Conflict(
            "The first sync is missing its approved ref pins.".into(),
        ));
    }
    let config = stored_upstream(hub, &mirror.upstream_endpoint, mirror.token_ref.as_deref())?;
    let token = config.token.clone();
    let client = Arc::new(UpstreamClient::new(config).map_err(mirror_error)?);

    let repo_path = hub.repo_path(&repo);
    let mut git_options = options.git.clone();
    if configured || git_options.token.is_none() {
        git_options.token = token;
    }
    let remote = match (configured, &options.remote_override) {
        (false, Some(url)) => url.clone(),
        _ => client.git_url(kind, &upstream_id).map_err(mirror_error)?,
    };

    // (a) The upstream HEAD branch is authoritative; the local row may be stale
    // (for example a mirror created before this version read the HEAD symref).
    let (default_branch, upstream_head_sha) = match upstream_head(&remote, &git_options).await {
        Ok((branch, sha)) => (branch, Some(sha)),
        Err(err) if configured => return Err(mirror_error(err)),
        Err(err) => {
            tracing::warn!(mirror = mirror.id, error = %err, "could not read the upstream HEAD; using the stored branch");
            (repo.default_branch.clone(), None)
        }
    };

    let info = match upstream_head_sha.as_deref() {
        Some(sha) => Some(planner::pinned_repo_info(&client, kind, &upstream_id, sha).await?),
        None => None,
    };

    // (b) Cheap pre-check. Only single-branch mirrors may skip, and only while
    // the local visibility flags are at least as restrictive as upstream.
    if approved.is_none() && precheck_covers(&mirror.revision_list(), &default_branch) {
        if let Some(upstream_sha) = upstream_head_sha.clone() {
            let flags_ok = info.as_ref().is_some_and(|info| {
                (!(info.private || info.gated.is_gated()) || repo.private)
                    && (!info.gated.is_gated() || repo.gated)
            });
            if flags_ok
                && mirror.last_upstream_sha.as_deref() == Some(upstream_sha.as_str())
                && repo.default_branch == default_branch
                && single_branch_matches(&repo_path, &default_branch, &upstream_sha).await?
                && local_tree_complete(hub, &repo, &repo_path, &upstream_sha).await?
            {
                hub.db
                    .record_mirror_sync(mirror.id, Some(upstream_sha.as_str()), None)
                    .await
                    .map_err(db_error)?;
                return Ok(SyncOutcome {
                    mirror_id: mirror.id,
                    repo_id: repo.id.clone(),
                    skipped: true,
                    upstream_sha: Some(upstream_sha),
                    revisions: Vec::new(),
                    objects_downloaded: 0,
                    bytes_downloaded: 0,
                    objects_present: 0,
                    paths_filtered: 0,
                });
            }
        }
    }

    // (c) Visibility first: nothing may become reachable while the repo is less
    // restrictive than the upstream. Flags are only ever raised, never lowered.
    if let Some(info) = &info {
        repo = protect_visibility(hub, repo, info, approved).await?;
    }
    hub.db
        .set_mirror_state(mirror.id, "syncing")
        .await
        .map_err(db_error)?;

    // (d) Fetch into an isolated staging repository. The served repo is not
    // touched, so an interrupted sync cannot expose a half-fetched tip.
    let staging = StagingRepo::create(hub, mirror.id, options, &remote, &git_options).await?;
    let include = mirror.include();
    let exclude = mirror.exclude();
    let selected = stage_selection(
        &staging,
        &git_options,
        &mirror.revision_list(),
        &default_branch,
    )
    .await
    .map_err(|err| match (approved, err) {
        (Some(_), HfError::BadRequest(_)) => planner::drift(),
        (_, err) => err,
    })?;
    if configured || approved.is_some() {
        let fetched_head = selected
            .iter()
            .find(|r| r.name == format!("refs/heads/{default_branch}"));
        let head_matches = upstream_head_sha
            .as_ref()
            .zip(fetched_head)
            .is_some_and(|(advertised, fetched)| *advertised == fetched.sha);
        if !head_matches
            || approved
                .is_some_and(|plan| !plan.matches(&default_branch, &selected, &include, &exclude))
        {
            return Err(planner::drift());
        }
    }

    // (e) LFS pointers at every selected tip.
    let staging_git = GitRepo::open_mirror_staging(staging.path())?;
    let filter = MirrorFilter::new(&include, &exclude).map_err(mirror_error)?;
    let pointers = staged_pointers(&staging_git, &selected).await?;
    let plan = staged_download_plan(hub, Some(&repo.id), &pointers, &filter).await?;
    let objects = quota_objects(
        pointers
            .iter()
            .filter(|(_, path, _)| filter.accepts(path))
            .map(|(_, _, pointer)| (pointer.oid(), pointer.size())),
    )?;
    let mut reservation = hub.reserve_lfs(&repo.id, objects, false).await?;
    let result = async {
        // Index by OID, not path: a path can hold different objects on two refs.
        let mut source_by_oid = HashMap::new();
        for (sha, path, pointer) in &pointers {
            if filter.accepts(path) {
                source_by_oid.entry(pointer.oid()).or_insert((sha, path));
            }
        }

        // (f) Disk guard, then progress totals.
        let reserve = options.reserve_bytes.max(hub.cfg.storage_reserve_bytes);
        let required = plan
            .total_bytes
            .saturating_add(temporary_copy_bytes(&plan, options.concurrency));
        check_free_space(&hub.cfg.data_dir, required, reserve).map_err(mirror_error)?;
        if let Some(progress) = progress {
            progress.set_totals(plan.total_bytes, plan.wanted.len());
            progress.set_current(format!(
                "{} revision(s) fetched into staging",
                selected.len()
            ));
        }

        let mut objects_downloaded = 0usize;
        let mut bytes_downloaded = 0u64;

        if !plan.is_empty() {
            // LFS batch pre-resolution: one request per chunk, per-object errors
            // fall through to the resolve URL.
            let mut batch_sources: HashMap<String, DownloadSource> = HashMap::new();
            for chunk in plan.wanted.chunks(options.batch_size.max(1)) {
                let objects: Vec<(Oid, u64)> = chunk
                    .iter()
                    .map(|object| (object.oid.clone(), object.size))
                    .collect();
                match client
                    .lfs_batch_download(kind, &upstream_id, &objects)
                    .await
                {
                    Ok(response) => {
                        for item in &response.objects {
                            if let Ok(source) = client.batch_item_source(item, None) {
                                batch_sources.insert(item.oid.clone(), source);
                            }
                        }
                    }
                    Err(err) => tracing::warn!(
                        mirror = mirror.id,
                        error = %err,
                        "LFS batch request failed; falling back to resolve URLs"
                    ),
                }
            }

            // Resolve every download source up front: building URLs is cheap and it
            // keeps the download tasks free of shared mutable state.
            let mut failures: Vec<String> = Vec::new();
            let mut pending: Vec<(Oid, u64, Vec<DownloadSource>)> =
                Vec::with_capacity(plan.wanted.len());
            for object in &plan.wanted {
                let mut sources: Vec<DownloadSource> = Vec::new();
                if let Some(source) = batch_sources.get(object.oid.as_str()) {
                    sources.push(source.clone());
                }
                match source_by_oid.get(&object.oid) {
                    Some((sha, path)) => match client.resolve_url(kind, &upstream_id, sha, path) {
                        Ok(url) => {
                            sources.push(DownloadSource::new(url, "resolve").with_authorized(true))
                        }
                        Err(err) => failures.push(format!("{}: {err}", object.oid)),
                    },
                    None => failures.push(format!(
                        "{}: no mirrored revision references this object",
                        object.oid
                    )),
                }
                if sources.is_empty() {
                    failures.push(format!("{}: no download source", object.oid));
                    continue;
                }
                pending.push((object.oid.clone(), object.size, sources));
            }

            let downloader = Arc::new(
                Downloader::new(Arc::clone(&client), hub.cfg.data_dir.clone())
                    .with_retry(options.retry.clone()),
            );
            let repo_id = repo.id.as_str();
            let mut results = stream::iter(pending)
                .map(|(oid, size, sources)| {
                    let downloader = Arc::clone(&downloader);
                    async move {
                        match downloader
                            .download_for_repo(&*hub.store, (oid.clone(), size), &sources, repo_id)
                            .await
                        {
                            Ok(report) => (oid, report.size, Ok(())),
                            Err(err) => (oid, size, Err(err.to_string())),
                        }
                    }
                })
                .buffer_unordered(options.concurrency.max(1));

            while let Some((oid, size, result)) = results.next().await {
                match result {
                    Ok(()) => {
                        objects_downloaded += 1;
                        bytes_downloaded = bytes_downloaded.saturating_add(size);
                        if let Some(progress) = progress {
                            progress.file_done(oid.as_str(), size);
                        }
                    }
                    Err(message) => failures.push(format!("{oid}: {message}")),
                }
            }
            if !failures.is_empty() {
                // Verified blobs stay in the store for retries. No repository LFS
                // grants or refs have been published for this attempt yet.
                failures.sort();
                return Err(HfError::Internal(anyhow::anyhow!(
                    "{} LFS object(s) could not be downloaded: {}",
                    failures.len(),
                    failures.join("; ")
                )));
            }
        }

        // (g) Every wanted object must be present before any selected tip is
        // published. This is the completeness gate, not a best-effort check.
        let mut missing_objects = Vec::new();
        for object in &plan.wanted {
            match hub.store.size(&object.oid).await {
                Ok(size) if size == object.size => {}
                Ok(_) | Err(StoreError::NotFound(_)) => {
                    missing_objects.push(object.oid.to_string())
                }
                Err(err) => return Err(store_error(err)),
            }
        }
        if !missing_objects.is_empty() {
            missing_objects.sort();
            return Err(HfError::Internal(anyhow::anyhow!(
                "refusing to publish mirror {}: {} LFS object(s) missing or wrong-sized: {}",
                mirror.id,
                missing_objects.len(),
                missing_objects.join(", ")
            )));
        }

        let default_ref = format!("refs/heads/{default_branch}");
        let default_commit = selected
            .iter()
            .find(|item| item.name == default_ref)
            .map(|item| item.sha.clone())
            .ok_or_else(|| {
                HfError::Internal(anyhow::anyhow!(
                    "mirror {}: the default branch did not resolve to a selected ref",
                    mirror.id
                ))
            })?;

        // (h) Import the selected histories into the served repo without writing
        // any public ref, then publish in one transaction.
        let _publication_lock = hub.lock_push(&repo.id).await;
        hub.recover_quota_publications(Some(&repo.id)).await?;
        if let Some(progress) = progress {
            progress.check_lease(hub).await?;
        }
        let imports: Vec<String> = selected.iter().map(|item| item.staging.clone()).collect();
        import_selected_objects(&repo_path, staging.path(), &imports, &git_options)
            .await
            .map_err(mirror_error)?;

        let live = GitRepo::open(&repo_path)?;
        let previous = live.snapshot_refs().await?;
        let updates: BTreeMap<String, String> = selected
            .iter()
            .map(|item| (item.name.clone(), item.sha.clone()))
            .collect();
        // Ref-free import may take time. Check upstream visibility after it,
        // pinned to the exact fetched commit, before opening any refs to readers.
        let final_info =
            planner::pinned_repo_info(&client, kind, &upstream_id, &default_commit).await?;
        repo = protect_visibility(hub, repo, &final_info, approved).await?;
        if let Some(progress) = progress {
            progress.check_lease(hub).await?;
        }
        reservation
            .publish(hub, "mirror", &previous, async {
                live.publish_mirror_refs(updates, previous.clone(), default_ref)
                    .await
            })
            .await?;
        if repo.default_branch != default_branch {
            set_default_branch(hub, &repo.id, &default_branch).await?;
            repo.default_branch = default_branch;
        }

        // (i) Card + counters. The refs are public now, so this must not fail the
        // job: a stale card is a smaller problem than a failed sync.
        let repo = match hub.reindex_card(&repo).await {
            Ok(repo) => repo,
            Err(err) => {
                tracing::warn!(repo = %repo.id, error = %err, "card indexing failed");
                repo
            }
        };
        let recorded_sha = Some(default_commit);
        hub.db
            .record_mirror_sync(mirror.id, recorded_sha.as_deref(), None)
            .await
            .map_err(db_error)?;

        Ok(SyncOutcome {
            mirror_id: mirror.id,
            repo_id: repo.id.clone(),
            skipped: false,
            upstream_sha: recorded_sha,
            revisions: selected
                .into_iter()
                .map(|item| MirroredRevision {
                    name: item.name,
                    sha: item.sha,
                })
                .collect(),
            objects_downloaded,
            bytes_downloaded,
            objects_present: plan.already_have_count(),
            paths_filtered: plan.skipped_by_filter.len(),
        })
    }
    .await;
    if result.is_err() {
        reservation.release().await;
    }
    result
}

/// Skipping must not preserve stale branches/tags after a selection was
/// narrowed or leave legacy internal refs from a previously interrupted sync.
async fn single_branch_matches(path: &Path, branch: &str, sha: &str) -> Result<bool, HfError> {
    let git = GitRepo::open(path)?;
    let refs = git.snapshot_refs().await?;
    let default_ref = format!("refs/heads/{branch}");
    Ok(refs.get(&default_ref).is_some_and(|target| target == sha)
        && !refs.keys().any(|name| {
            name != &default_ref
                && (name.starts_with("refs/heads/")
                    || name.starts_with("refs/tags/")
                    || name.starts_with(STAGING_PREFIX)
                    || name.starts_with("refs/mirror-import/"))
        })
        && git.default_branch().await.is_ok_and(|name| name == branch))
}

async fn protect_visibility(
    hub: &Hub,
    mut repo: Repo,
    info: &RepoInfo,
    approved: Option<&planner::ApprovedPlan>,
) -> Result<Repo, HfError> {
    let gated = repo.gated || info.gated.is_gated();
    let private = repo.private || info.private || gated;
    if private != repo.private || gated != repo.gated {
        repo = hub
            .db
            .update_repo_settings(&repo.id, Some(private), Some(gated), None)
            .await
            .map_err(db_error)?;
    }
    if approved.is_some_and(|plan| !plan.matches_visibility(info)) {
        return Err(planner::drift());
    }
    Ok(repo)
}

type StagedPointer = (String, String, LfsPointer); // commit sha, repo-relative path, pointer

async fn staged_pointers(git: &GitRepo, refs: &[MirrorRef]) -> Result<Vec<StagedPointer>, HfError> {
    let mut pointers = Vec::new();
    for item in refs {
        let commit = git.resolve_rev(&item.staging).await?.commit;
        for (path, pointer) in git.lfs_pointers_at_commit(&commit).await? {
            pointers.push((commit.clone(), path, pointer));
        }
    }
    Ok(pointers)
}

async fn staged_download_plan(
    hub: &Hub,
    repo: Option<&str>,
    pointers: &[StagedPointer],
    filter: &MirrorFilter,
) -> Result<SyncPlan, HfError> {
    let mut seen = HashMap::new();
    let mut present = HashSet::new();
    for (_, path, pointer) in pointers {
        if !filter.accepts(path) {
            continue;
        }
        let size = pointer.size();
        if let Some(previous) = seen.insert(pointer.oid(), size) {
            if previous != size {
                return Err(HfError::BadRequest(
                    "Selected LFS pointers report different sizes for the same object.".into(),
                ));
            }
            continue;
        }
        let claimed = match repo {
            Some(repo) => hub
                .db
                .repo_references_lfs_oid(repo, pointer.oid().as_str())
                .await
                .map_err(db_error)?,
            None => false,
        };
        if claimed {
            match hub.store.size(pointer.oid()).await {
                Ok(stored) if stored == size => {
                    present.insert(pointer.oid().clone());
                }
                Ok(_) => {
                    return Err(HfError::Conflict(
                        "A stored LFS object has a different size than the selected pointer."
                            .into(),
                    ));
                }
                Err(StoreError::NotFound(_)) => {}
                Err(err) => return Err(store_error(err)),
            }
        }
    }
    let pointers = pointers
        .iter()
        .map(|(_, path, pointer)| (path.clone(), pointer.clone()))
        .collect();
    Ok(plan_sync(pointers, filter, |oid| present.contains(oid)))
}

/// The downloader verifies each part file, then copies it into the store before
/// removing the part. Budget for the largest copies that can overlap.
fn temporary_copy_bytes(plan: &SyncPlan, concurrency: usize) -> u64 {
    let mut sizes: Vec<u64> = plan.wanted.iter().map(|object| object.size).collect();
    sizes.sort_unstable_by(|a, b| b.cmp(a));
    sizes
        .into_iter()
        .take(concurrency.max(1))
        .fold(0, u64::saturating_add)
}

/// Whether every LFS pointer at `rev` already has its blob in the store.
async fn local_tree_complete(
    hub: &Hub,
    repo: &Repo,
    repo_path: &Path,
    rev: &str,
) -> Result<bool, HfError> {
    let git = match GitRepo::open(repo_path) {
        Ok(git) => git,
        Err(_) => return Ok(false),
    };
    match git.lfs_pointers_at(rev).await {
        Ok(pointers) => {
            for (_, pointer) in pointers {
                if !hub
                    .db
                    .repo_references_lfs_oid(&repo.id, pointer.oid().as_str())
                    .await
                    .map_err(db_error)?
                {
                    return Ok(false);
                }
                match hub.store.size(pointer.oid()).await {
                    Ok(stored) if stored == pointer.size() => {}
                    Ok(_) | Err(StoreError::NotFound(_)) => return Ok(false),
                    Err(err) => return Err(store_error(err)),
                }
            }
            Ok(true)
        }
        Err(_) => Ok(false),
    }
}

// ---------------------------------------------------------------------------
// Reference selection
// ---------------------------------------------------------------------------

/// Revisions to mirror for `configured`, given the default branch.
///
/// Empty means "the default branch only". `*` or `all` means every
/// branch that was fetched into staging. Duplicates are dropped, order is kept
/// otherwise so the result is deterministic.
pub fn wanted_revisions(configured: &[String], default_branch: &str) -> Vec<String> {
    if configured.is_empty() {
        return vec![default_branch.to_owned()];
    }
    let mut out: Vec<String> = Vec::with_capacity(configured.len());
    for revision in configured {
        let revision = revision.trim();
        if revision.is_empty() {
            continue;
        }
        if revision == ALL_REVISIONS || revision.eq_ignore_ascii_case("all") {
            return vec![ALL_REVISIONS.to_owned()];
        }
        if !out.iter().any(|seen| seen == revision) {
            out.push(revision.to_owned());
        }
    }
    if out.is_empty() {
        vec![default_branch.to_owned()]
    } else {
        out
    }
}

/// Whether the cheap pre-check is allowed to skip this mirror.
///
/// Multi-ref mirrors and `*` must always resync: a new tag or branch upstream
/// would otherwise never be noticed. A single branch is only skippable when it
/// is the default branch.
pub fn precheck_covers(configured: &[String], default_branch: &str) -> bool {
    let wanted = wanted_revisions(configured, default_branch);
    if wanted.len() != 1 || wanted[0] == ALL_REVISIONS {
        return false;
    }
    let name = wanted[0].as_str();
    name == default_branch || name == format!("refs/heads/{default_branch}")
}

/// Public ref name for a staging ref name, if it is publishable.
fn public_ref(staging: &str) -> Option<String> {
    let rest = staging.strip_prefix(STAGING_PREFIX)?;
    Some(format!("refs/{rest}"))
}

/// Expand the configured revision list against the refs that were fetched.
///
/// Returns the selected refs (deduplicated, sorted by public name) and the
/// configured names that do not exist upstream. The upstream default branch is
/// always included when it was fetched, because `HEAD` must point at a complete
/// tip.
pub fn select_refs(
    configured: &[String],
    default_branch: &str,
    staging: &BTreeMap<String, String>,
) -> (Vec<MirrorRef>, Vec<String>) {
    let wanted = wanted_revisions(configured, default_branch);
    let all = wanted.len() == 1 && wanted[0] == ALL_REVISIONS;

    let mut selected: BTreeMap<String, MirrorRef> = BTreeMap::new();
    let mut missing = Vec::new();

    if all {
        for staging_ref in staging.keys() {
            if staging_ref.starts_with(STAGING_HEADS) {
                insert_ref(&mut selected, staging, staging_ref);
            }
        }
    } else {
        for name in &wanted {
            let candidates = if name.starts_with(STAGING_PREFIX) {
                vec![name.clone()]
            } else if let Some(short) = name.strip_prefix("refs/heads/") {
                vec![format!("{STAGING_HEADS}{short}")]
            } else if let Some(short) = name.strip_prefix("refs/tags/") {
                vec![format!("{STAGING_TAGS}{short}")]
            } else {
                vec![
                    format!("{STAGING_HEADS}{name}"),
                    format!("{STAGING_TAGS}{name}"),
                ]
            };
            let found = candidates
                .iter()
                .find(|candidate| staging.contains_key(candidate.as_str()));
            match found {
                Some(staging_ref) => insert_ref(&mut selected, staging, staging_ref),
                None => missing.push(name.clone()),
            }
        }
    }

    // HEAD must resolve. A configured revision list that excludes the default
    // branch still publishes it so the repository stays cloneable.
    insert_ref(
        &mut selected,
        staging,
        &format!("{STAGING_HEADS}{default_branch}"),
    );

    (selected.into_values().collect(), missing)
}

/// Record one publishable staging ref, ignoring names outside heads/tags.
fn insert_ref(
    selected: &mut BTreeMap<String, MirrorRef>,
    staging: &BTreeMap<String, String>,
    staging_ref: &str,
) {
    let Some(name) = public_ref(staging_ref) else {
        return;
    };
    if !(name.starts_with("refs/heads/") || name.starts_with("refs/tags/")) {
        return;
    }
    let Some(sha) = staging.get(staging_ref) else {
        return;
    };
    selected.entry(name.clone()).or_insert(MirrorRef {
        name,
        staging: staging_ref.to_owned(),
        sha: sha.clone(),
    });
}

async fn stage_selection(
    staging: &StagingRepo,
    git: &GitFetchOptions,
    configured: &[String],
    default_branch: &str,
) -> Result<Vec<MirrorRef>, HfError> {
    let refs = staging.refs(git).await?;
    let default_ref = format!("refs/heads/{default_branch}");
    // An implicit default branch named `all` is not a wildcard.
    let default_selection = [default_ref.clone()];
    let configured = if configured.is_empty() {
        &default_selection
    } else {
        configured
    };
    let (selected, missing) = select_refs(configured, default_branch, &refs);
    if !missing.is_empty() {
        return Err(HfError::BadRequest(format!(
            "Revision(s) not found upstream: {}",
            missing.join(", ")
        )));
    }
    if !selected.iter().any(|item| item.name == default_ref) {
        return Err(HfError::BadRequest(
            "The upstream HEAD branch was not fetched.".into(),
        ));
    }
    Ok(selected)
}

// ---------------------------------------------------------------------------
// Staging repository
// ---------------------------------------------------------------------------

/// A bare repository fetched from upstream that is never served.
///
/// Dropping it removes the directory: a crash leaves at most a stale directory
/// under `tmp/`, which is safe to delete and is pruned on the next sync.
struct StagingRepo {
    path: PathBuf,
}

impl StagingRepo {
    async fn create(
        hub: &Hub,
        mirror_id: i64,
        options: &MirrorSyncOptions,
        remote: &Url,
        git_options: &GitFetchOptions,
    ) -> Result<Self, HfError> {
        let root = options
            .staging_root
            .clone()
            .unwrap_or_else(|| hub.cfg.data_dir.join("tmp").join("mirror-staging"));
        tokio::fs::create_dir_all(&root).await.map_err(|err| {
            HfError::Internal(anyhow::anyhow!(
                "creating the mirror staging root {}: {err}",
                root.display()
            ))
        })?;
        let path = root.join(format!("{mirror_id}-{}", uuid::Uuid::new_v4()));
        let staging = Self { path };
        git_mirror_fetch_with(staging.path(), remote, git_options)
            .await
            .map_err(mirror_error)?;
        Ok(staging)
    }

    fn path(&self) -> &Path {
        &self.path
    }

    /// Every ref the fetch produced, as `(ref name, sha)`.
    async fn refs(&self, options: &GitFetchOptions) -> Result<BTreeMap<String, String>, HfError> {
        let git_dir = self.path.display().to_string();
        let output = git_output(
            options,
            &[
                "--git-dir",
                &git_dir,
                "for-each-ref",
                "--format=%(refname) %(objectname)",
                STAGING_PREFIX,
            ],
        )
        .await?;
        let mut refs = BTreeMap::new();
        for line in output.lines() {
            let mut parts = line.split_whitespace();
            let (Some(name), Some(sha)) = (parts.next(), parts.next()) else {
                continue;
            };
            if !sha.is_ascii() || sha.len() != 40 {
                continue;
            }
            refs.insert(name.to_owned(), sha.to_owned());
        }
        Ok(refs)
    }
}

impl Drop for StagingRepo {
    fn drop(&mut self) {
        if let Err(err) = std::fs::remove_dir_all(&self.path) {
            if err.kind() != std::io::ErrorKind::NotFound {
                tracing::warn!(
                    path = %self.path.display(),
                    error = %err,
                    "could not remove the mirror staging repository"
                );
            }
        }
    }
}

/// Run the configured `git` with a scrubbed environment and capture stdout.
async fn git_output(options: &GitFetchOptions, args: &[&str]) -> Result<String, HfError> {
    let output = tokio::process::Command::new(&options.git_bin)
        .args(args)
        .env_clear()
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("LC_ALL", "C")
        .env(
            "PATH",
            std::env::var_os("PATH").unwrap_or_else(|| "/usr/bin:/bin".into()),
        )
        .output()
        .await
        .map_err(|err| HfError::Internal(anyhow::anyhow!("running git: {err}")))?;
    if !output.status.success() {
        return Err(HfError::Internal(anyhow::anyhow!(
            "git {} failed: {}",
            args.first().copied().unwrap_or("git"),
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

// ---------------------------------------------------------------------------
// Upstream configuration and error mapping
// ---------------------------------------------------------------------------

/// Build an upstream config for `endpoint`, gated by the configured allowlist.
///
/// `token_env` is the *name* of an environment variable; the value is resolved
/// here and never stored in the database.
pub fn upstream_config(
    hub: &Hub,
    endpoint: &str,
    token_env: Option<&str>,
) -> Result<UpstreamConfig, HfError> {
    let allowlist: Vec<&str> = hub
        .cfg
        .upstream_allowlist
        .iter()
        .map(String::as_str)
        .collect();
    let mut config = UpstreamConfig::with_allowlist(endpoint, &allowlist).map_err(mirror_error)?;
    if let Some(name) = token_env {
        match std::env::var(name) {
            Ok(value) if !value.trim().is_empty() => {
                config = config.with_token(Some(SecretString::from(value.trim().to_owned())));
            }
            Ok(_) => tracing::warn!(env = name, "upstream token variable is empty"),
            Err(_) => {
                tracing::warn!(env = name, "upstream token variable is unavailable")
            }
        }
    }
    Ok(config)
}

/// Resolve a browser endpoint to a configured URL, not merely a matching origin.
pub fn configured_endpoint<'a>(hub: &'a Hub, endpoint: &str) -> Result<&'a str, HfError> {
    planner_endpoints(hub)
        .find(|entry| *entry == endpoint)
        .ok_or_else(|| HfError::BadRequest("Choose a configured upstream endpoint.".into()))
}

/// Endpoint URLs may be shown in the admin UI only if they cannot contain
/// credentials in URL userinfo or a query string.
pub fn browser_endpoint(raw: &str) -> bool {
    Url::parse(raw).is_ok_and(|url| {
        matches!(url.scheme(), "http" | "https")
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
    })
}

pub fn planner_endpoints(hub: &Hub) -> impl Iterator<Item = &str> {
    hub.cfg
        .upstream_allowlist
        .iter()
        .map(String::as_str)
        .filter(|url| browser_endpoint(url))
}

/// Use only the credential configured for this endpoint; never accept a token
/// or an environment variable name from a browser request.
pub fn configured_upstream(hub: &Hub, endpoint: &str) -> Result<UpstreamConfig, HfError> {
    let endpoint = configured_endpoint(hub, endpoint)?;
    let token_env = hub.cfg.upstream_token_env.get(endpoint).map(String::as_str);
    let config = upstream_config(hub, endpoint, token_env)?;
    if token_env.is_some() && config.token.is_none() {
        return Err(HfError::BadRequest(
            "The configured upstream credential is unavailable.".into(),
        ));
    }
    Ok(config)
}

/// Resolve an existing mirror's credential using the same rules for syncs and watches.
pub(crate) fn stored_upstream(
    hub: &Hub,
    endpoint: &str,
    token_ref: Option<&str>,
) -> Result<UpstreamConfig, HfError> {
    if token_ref == Some(CONFIGURED_TOKEN) {
        configured_upstream(hub, endpoint)
    } else {
        upstream_config(hub, endpoint, token_ref)
    }
}

/// Map an upstream failure onto the shared hub error type.
pub fn mirror_error(err: MirrorError) -> HfError {
    match err {
        MirrorError::EndpointNotAllowed { endpoint } => HfError::BadRequest(format!(
            "upstream endpoint {endpoint} is not in the allowlist"
        )),
        MirrorError::Config(message) => HfError::BadRequest(message),
        other => HfError::Internal(anyhow::anyhow!("mirror: {other}")),
    }
}

// ---------------------------------------------------------------------------
// Throttled job progress
// ---------------------------------------------------------------------------

/// Counters the download tasks bump; a task writes them to the job row.
#[derive(Debug, Default)]
struct ProgressCounters {
    bytes_done: AtomicU64,
    bytes_total: AtomicU64,
    files_done: AtomicUsize,
    files_total: AtomicUsize,
    current: Mutex<String>,
}

impl ProgressCounters {
    fn set_totals(&self, bytes: u64, files: usize) {
        self.bytes_total.store(bytes, Ordering::Relaxed);
        self.files_total.store(files, Ordering::Relaxed);
    }

    fn set_current(&self, label: impl Into<String>) {
        if let Ok(mut current) = self.current.lock() {
            *current = label.into();
        }
    }

    fn file_done(&self, path: &str, bytes: u64) {
        // Count verified objects once, including resumed prefixes. Raw network
        // bytes can be downloaded more than once when a source is restarted.
        self.bytes_done.fetch_add(bytes, Ordering::Relaxed);
        self.files_done.fetch_add(1, Ordering::Relaxed);
        self.set_current(path);
    }

    fn snapshot(&self) -> String {
        serde_json::json!({
            "bytes_done": self.bytes_done.load(Ordering::Relaxed),
            "bytes_total": self.bytes_total.load(Ordering::Relaxed),
            "files_done": self.files_done.load(Ordering::Relaxed),
            "files_total": self.files_total.load(Ordering::Relaxed),
            "current": self
                .current
                .lock()
                .map(|current| current.clone())
                .unwrap_or_default(),
        })
        .to_string()
    }
}

/// Progress writer for a running `mirror_sync` job.
///
/// Every tick renews the job lease *and* writes progress in one fenced
/// statement (see `Db::heartbeat_job`). If the lease was lost, the writer stops:
/// another worker owns the job and its progress must not be overwritten.
struct JobProgress {
    job_id: i64,
    lease_owner: String,
    counters: Arc<ProgressCounters>,
    task: tokio::task::JoinHandle<()>,
    cancel: CancellationToken,
}

impl JobProgress {
    fn start(hub: &Hub, job_id: i64, lease_owner: &str, interval: Duration) -> Self {
        let counters = Arc::new(ProgressCounters::default());
        let cancel = CancellationToken::new();
        let interval = interval.max(Duration::from_millis(200));
        let task = tokio::spawn(report_progress(
            hub.db.clone(),
            job_id,
            lease_owner.to_owned(),
            Arc::clone(&counters),
            interval,
            cancel.clone(),
        ));
        Self {
            job_id,
            lease_owner: lease_owner.to_owned(),
            counters,
            task,
            cancel,
        }
    }

    fn set_totals(&self, bytes: u64, files: usize) {
        self.counters.set_totals(bytes, files);
    }

    fn set_current(&self, label: impl Into<String>) {
        self.counters.set_current(label);
    }

    fn file_done(&self, path: &str, bytes: u64) {
        self.counters.file_done(path, bytes);
    }

    async fn check_lease(&self, hub: &Hub) -> Result<(), HfError> {
        let owner = hub
            .db
            .heartbeat_job(
                self.job_id,
                &self.lease_owner,
                crate::jobs::LEASE_SECS,
                &self.counters.snapshot(),
            )
            .await
            .map_err(db_error)?;
        if !owner {
            return Err(HfError::Conflict(
                "The sync job no longer owns its lease.".into(),
            ));
        }
        Ok(())
    }

    /// Stop the writer (it flushes one last snapshot) and wait for it.
    async fn shutdown(mut self) {
        self.cancel.cancel();
        let _ = (&mut self.task).await;
    }
}

impl Drop for JobProgress {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

async fn report_progress(
    db: Db,
    job_id: i64,
    lease_owner: String,
    counters: Arc<ProgressCounters>,
    interval: Duration,
    cancel: CancellationToken,
) {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        let heartbeat = async {
            match db
                .heartbeat_job(
                    job_id,
                    &lease_owner,
                    crate::jobs::LEASE_SECS,
                    &counters.snapshot(),
                )
                .await
            {
                Ok(true) => true,
                Ok(false) => {
                    tracing::warn!(job = job_id, "lease lost; stopping the progress writer");
                    false
                }
                Err(err) => {
                    tracing::warn!(job = job_id, error = %err, "could not write job progress");
                    true
                }
            }
        };
        tokio::select! {
            _ = cancel.cancelled() => {
                if let Err(err) = db
                    .heartbeat_job(
                        job_id,
                        &lease_owner,
                        crate::jobs::LEASE_SECS,
                        &counters.snapshot(),
                    )
                    .await
                {
                    tracing::warn!(job = job_id, error = %err, "could not flush job progress");
                }
                return;
            }
            _ = ticker.tick() => {
                if !heartbeat.await {
                    return;
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use std::process::Command as StdCommand;
    use std::sync::atomic::AtomicU8;
    use std::sync::Mutex;

    use axum::body::{to_bytes, Body};
    use axum::extract::{Request, State};
    use axum::response::Response;
    use axum::Router;
    use meltingface_core::Config;
    use sha2::{Digest, Sha256};

    use super::*;

    // ------------------------------------------------------------- pure bits

    fn strings(items: &[&str]) -> Vec<String> {
        items.iter().map(|item| (*item).to_owned()).collect()
    }

    fn sha(byte: char) -> String {
        byte.to_string().repeat(40)
    }

    fn staging(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
        entries
            .iter()
            .map(|(name, target)| ((*name).to_owned(), (*target).to_owned()))
            .collect()
    }

    #[test]
    fn empty_revision_list_means_the_default_branch() {
        assert_eq!(wanted_revisions(&[], "main"), strings(&["main"]));
    }

    #[test]
    fn explicit_revisions_keep_their_order_and_drop_duplicates() {
        assert_eq!(
            wanted_revisions(&strings(&["dev", "main", "dev"]), "main"),
            strings(&["dev", "main"])
        );
    }

    #[test]
    fn star_and_all_mean_every_branch() {
        assert_eq!(
            wanted_revisions(&strings(&["*"]), "main"),
            strings(&[ALL_REVISIONS])
        );
        assert_eq!(
            wanted_revisions(&strings(&["main", "ALL"]), "main"),
            strings(&[ALL_REVISIONS])
        );
    }

    #[test]
    fn blank_revisions_fall_back_to_the_default_branch() {
        assert_eq!(
            wanted_revisions(&strings(&["", "  "]), "trunk"),
            strings(&["trunk"])
        );
    }

    #[test]
    fn precheck_only_covers_a_single_default_branch() {
        assert!(precheck_covers(&[], "main"));
        assert!(precheck_covers(&strings(&["main"]), "main"));
        assert!(precheck_covers(&strings(&["refs/heads/main"]), "main"));
        assert!(!precheck_covers(&strings(&["dev"]), "main"));
        assert!(!precheck_covers(&strings(&["main", "dev"]), "main"));
        assert!(!precheck_covers(&strings(&["*"]), "main"));
    }

    #[test]
    fn select_refs_resolves_branches_tags_and_full_names() {
        let refs = staging(&[
            ("refs/mirror-staging/heads/main", &sha('a')),
            ("refs/mirror-staging/heads/dev", &sha('b')),
            ("refs/mirror-staging/tags/v1", &sha('c')),
        ]);
        let (selected, missing) = select_refs(&strings(&["dev", "v1"]), "main", &refs);
        assert!(missing.is_empty(), "{missing:?}");
        let names: Vec<&str> = selected.iter().map(|item| item.name.as_str()).collect();
        assert_eq!(
            names,
            vec!["refs/heads/dev", "refs/heads/main", "refs/tags/v1"]
        );
        assert_eq!(selected[0].staging, "refs/mirror-staging/heads/dev");
        assert_eq!(selected[1].sha, sha('a'));

        let (selected, missing) = select_refs(&strings(&["refs/tags/v1"]), "main", &refs);
        assert!(missing.is_empty());
        assert_eq!(selected.len(), 2, "HEAD branch is always included");
    }

    #[test]
    fn select_refs_reports_missing_and_expands_all() {
        let refs = staging(&[
            ("refs/mirror-staging/heads/main", &sha('a')),
            ("refs/mirror-staging/heads/dev", &sha('b')),
            ("refs/mirror-staging/tags/v1", &sha('c')),
        ]);
        let (selected, missing) = select_refs(&strings(&["nope"]), "main", &refs);
        assert_eq!(missing, strings(&["nope"]));
        assert_eq!(selected.len(), 1, "only HEAD survives");

        let (selected, _) = select_refs(&strings(&["*"]), "main", &refs);
        let names: Vec<&str> = selected.iter().map(|item| item.name.as_str()).collect();
        assert_eq!(names, vec!["refs/heads/dev", "refs/heads/main"]);
    }

    // --------------------------------------------------------- integration

    /// Run `git` in `dir`, panicking with its stderr on failure.
    fn git(dir: &Path, args: &[&str]) -> String {
        let output = StdCommand::new("git")
            .args(args)
            .current_dir(dir)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("GIT_AUTHOR_NAME", "test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .expect("git runs");
        assert!(
            output.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
        String::from_utf8_lossy(&output.stdout).trim().to_owned()
    }

    /// Work tree with one LFS pointer file, cloned bare, plus its content oid.
    fn build_upstream(root: &Path, content: &[u8]) -> (PathBuf, String, Oid) {
        let oid = Oid::from_hex(hex::encode(Sha256::digest(content))).expect("content oid");
        let work = root.join("work");
        std::fs::create_dir_all(&work).expect("work tree");
        git(&work, &["init", "--quiet"]);
        git(&work, &["symbolic-ref", "HEAD", "refs/heads/main"]);
        let pointer = format!(
            "version https://git-lfs.github.com/spec/v1\noid sha256:{}\nsize {}\n",
            oid.as_str(),
            content.len()
        );
        std::fs::write(work.join("weights.bin"), pointer).expect("pointer file");
        std::fs::write(work.join("config.json"), "{\"model_type\":\"tiny\"}\n").expect("config");
        git(&work, &["add", "-A"]);
        git(&work, &["commit", "--quiet", "-m", "initial"]);
        let tip = git(&work, &["rev-parse", "HEAD"]);

        let bare = root.join("upstream.git");
        git(
            root,
            &[
                "clone",
                "--bare",
                "--quiet",
                work.to_str().expect("work path"),
                bare.to_str().expect("bare path"),
            ],
        );
        (bare, tip, oid)
    }

    /// Tiny Hub mock: repo info, LFS batch (one object), blob bytes.
    struct MockHub {
        sha: Mutex<String>,
        oid: Oid,
        blob: Vec<u8>,
        base: Mutex<String>,
        /// 0 = normal, 1 = pinned visibility disabled, 2 = pinned private,
        /// 3 = pinned metadata failure, 4 = pinned metadata missing fields,
        /// 5 = pinned metadata for a different commit, 6 = pinned gated.
        mode: AtomicU8,
        blob_served: std::sync::atomic::AtomicBool,
    }

    impl MockHub {
        fn base(&self) -> String {
            self.base.lock().expect("base lock").clone()
        }
    }

    async fn serve_mock(state: Arc<MockHub>) -> std::net::SocketAddr {
        let app = Router::new().fallback(dispatch).with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock");
        let addr = listener.local_addr().expect("mock address");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        addr
    }

    async fn dispatch(State(state): State<Arc<MockHub>>, request: Request) -> Response {
        let path = request.uri().path().to_owned();
        let method = request.method().clone();
        if method == axum::http::Method::POST && path.ends_with("/info/lfs/objects/batch") {
            let _ = to_bytes(request.into_body(), 1 << 20).await;
            let body = serde_json::json!({
                "transfer": "basic",
                "objects": [{
                    "oid": state.oid.as_str(),
                    "size": state.blob.len(),
                    "authenticated": false,
                    "actions": {
                        "download": {
                            "href": format!("{}/blob/{}", state.base(), state.oid.as_str()),
                            "header": {},
                        }
                    },
                }],
            })
            .to_string();
            return reply(200, body.into_bytes());
        }
        if path.starts_with("/api/models/") {
            let sha = state.sha.lock().expect("sha lock").clone();
            if path.ends_with(&sha) && state.blob_served.load(Ordering::Relaxed) {
                match state.mode.load(Ordering::Relaxed) {
                    1 => {
                        let body = serde_json::json!({
                            "id": "acme/tiny",
                            "sha": sha,
                            "private": false,
                            "gated": false,
                            "disabled": true,
                        })
                        .to_string();
                        return reply(200, body.into_bytes());
                    }
                    2 => {
                        let body = serde_json::json!({
                            "id": "acme/tiny",
                            "sha": sha,
                            "private": true,
                            "gated": false,
                            "disabled": false,
                        })
                        .to_string();
                        return reply(200, body.into_bytes());
                    }
                    3 => return reply(502, b"bad gateway".to_vec()),
                    4 => {
                        let body = serde_json::json!({"id": "acme/tiny", "sha": sha}).to_string();
                        return reply(200, body.into_bytes());
                    }
                    5 => {
                        let body = serde_json::json!({"sha": "0".repeat(40), "private": false, "gated": false}).to_string();
                        return reply(200, body.into_bytes());
                    }
                    6 => {
                        let body =
                            serde_json::json!({"sha": sha, "private": false, "gated": "manual"})
                                .to_string();
                        return reply(200, body.into_bytes());
                    }
                    _ => {}
                }
            }
            let body = serde_json::json!({
                "id": "acme/tiny",
                "sha": sha,
                "private": false,
                "gated": false,
                "siblings": [],
            })
            .to_string();
            return reply(200, body.into_bytes());
        }
        if path.starts_with("/blob/") {
            state.blob_served.store(true, Ordering::Relaxed);
            return reply(200, state.blob.clone());
        }
        reply(404, Vec::new())
    }

    fn reply(status: u16, body: Vec<u8>) -> Response {
        Response::builder()
            .status(status)
            .body(Body::from(body))
            .expect("mock response")
    }

    #[tokio::test]
    async fn syncs_a_file_remote_and_publishes_staging() {
        exercise_mirror_quota(None).await;
    }

    #[tokio::test]
    #[ignore = "requires a disposable loopback S3-compatible service; see docs/storage.md"]
    async fn s3_mirror_rejects_quota_then_publishes_on_retry() {
        let addr: std::net::SocketAddr = std::env::var("MELTFACE_TEST_S3_ADDR")
            .unwrap()
            .parse()
            .unwrap();
        assert!(addr.ip().is_loopback());
        assert_eq!(
            std::env::var("AWS_ACCESS_KEY_ID").as_deref(),
            Ok("melt-test-key")
        );
        assert_eq!(
            std::env::var("AWS_SECRET_ACCESS_KEY").as_deref(),
            Ok("melt-test-secret")
        );
        assert!(std::env::var_os("AWS_SESSION_TOKEN").is_none());
        exercise_mirror_quota(Some(addr)).await;
    }

    async fn exercise_mirror_quota(s3_addr: Option<std::net::SocketAddr>) {
        let temp = tempfile::tempdir().expect("tempdir");
        let content = b"meltingface mirrored lfs object\n".to_vec();
        let (bare, tip, oid) = build_upstream(temp.path(), &content);

        let state = Arc::new(MockHub {
            sha: Mutex::new(tip.clone()),
            oid: oid.clone(),
            blob: content.clone(),
            base: Mutex::new(String::new()),
            mode: AtomicU8::new(0),
            blob_served: false.into(),
        });
        let addr = serve_mock(Arc::clone(&state)).await;
        let endpoint = format!("http://{addr}");
        *state.base.lock().expect("base lock") = endpoint.clone();

        let config = Config {
            data_dir: temp.path().join("data"),
            upstream_allowlist: vec![endpoint.clone()],
            lfs_s3: s3_addr.map(|addr| meltingface_core::S3Config {
                bucket: "melt-test".into(),
                region: "us-east-1".into(),
                prefix: format!("mirror/{}", uuid::Uuid::new_v4()),
                endpoint: Some(format!("http://{addr}")),
                allow_http: true,
                virtual_hosted_style: false,
            }),
            ..Config::default()
        };
        let hub = Hub::open(&config).await.expect("hub");

        let repo_id = RepoId::parse("acme/tiny").expect("repo id");
        let repo = hub
            .create_repo(None, RepoType::Model, &repo_id, false, DEFAULT_BRANCH)
            .await
            .expect("create repo");
        let mirror = hub
            .db
            .create_mirror(&NewMirror {
                repo_id: repo.id.clone(),
                upstream_endpoint: endpoint.clone(),
                upstream_repo: "acme/tiny".to_owned(),
                upstream_type: RepoType::Model,
                include_globs: Vec::new(),
                exclude_globs: Vec::new(),
                revisions: vec![DEFAULT_BRANCH.to_owned()],
                token_ref: None,
                schedule: None,
            })
            .await
            .expect("create mirror");

        let options = MirrorSyncOptions {
            git: GitFetchOptions::new().with_file_transport(true),
            remote_override: Some(
                Url::parse(&format!("file://{}", bare.display())).expect("file url"),
            ),
            progress_interval: Duration::from_millis(100),
            ..MirrorSyncOptions::from_hub(&hub)
        };

        let limit = content.len() as i64;
        hub.db
            .set_quota_limit(Some("acme"), Some(limit - 1))
            .await
            .unwrap();
        assert!(matches!(
            sync_mirror_now(&hub, mirror.id, &options).await,
            Err(HfError::QuotaExceeded)
        ));
        assert!(!hub.blob_exists(&oid).await.unwrap());
        assert_eq!(
            hub.db
                .quota_usage(Some("acme"))
                .await
                .unwrap()
                .reserved_bytes,
            0
        );
        assert!(hub
            .open_git(&repo)
            .unwrap()
            .snapshot_refs()
            .await
            .unwrap()
            .is_empty());
        hub.db
            .set_quota_limit(Some("acme"), Some(limit))
            .await
            .unwrap();
        let outcome = sync_mirror_now(&hub, mirror.id, &options)
            .await
            .expect("sync");
        assert!(!outcome.skipped, "first run must sync");
        assert_eq!(outcome.revisions.len(), 1);
        assert_eq!(outcome.revisions[0].sha, tip);
        assert_eq!(outcome.objects_downloaded, 1, "weights.bin");
        let usage = hub.db.quota_usage(Some("acme")).await.unwrap();
        assert_eq!((usage.used_bytes, usage.reserved_bytes), (limit, 0));

        let local = hub.repo_path(&repo);
        assert_eq!(
            git(
                temp.path(),
                &[
                    "--git-dir",
                    local.to_str().expect("repo path"),
                    "rev-parse",
                    "refs/heads/main"
                ]
            ),
            tip,
            "local tip equals upstream tip"
        );
        let refs = git(
            temp.path(),
            &[
                "--git-dir",
                local.to_str().expect("repo path"),
                "for-each-ref",
                "--format=%(refname)",
            ],
        );
        assert!(
            !refs.contains("mirror-staging"),
            "staging refs must never reach the served repo: {refs}"
        );
        assert!(
            !refs.contains("mirror-import"),
            "temporary import refs must never reach the served repo: {refs}"
        );
        assert!(
            !local.join("FETCH_HEAD").exists(),
            "served repo must not get a FETCH_HEAD from mirror import"
        );
        assert!(hub.blob_exists(&oid).await.expect("blob check"));
        assert!(hub
            .db
            .lfs_object_exists(oid.as_str(), Some(content.len() as i64))
            .await
            .expect("lfs row"));
        assert_eq!(
            hub.db
                .list_repo_lfs_oids(&repo.id)
                .await
                .expect("repo refs"),
            vec![oid.as_str().to_owned()]
        );
        let stored = hub
            .db
            .mirror_by_id(mirror.id)
            .await
            .expect("mirror row")
            .expect("mirror exists");
        assert_eq!(stored.state, "ready");
        assert_eq!(stored.last_upstream_sha.as_deref(), Some(tip.as_str()));

        hub.db
            .record_mirror_sync(mirror.id, Some(&tip), Some(0))
            .await
            .expect("make the mirror due");
        let scheduled = crate::jobs::scheduler_pass(&hub).await.expect("scheduler");
        assert_eq!(scheduled.enqueued, vec![mirror.id]);
        let owner = crate::jobs::new_lease_owner();
        let job = hub
            .db
            .claim_job(Some(JOB_KIND), None, &owner, crate::jobs::LEASE_SECS)
            .await
            .expect("claim scheduled job")
            .expect("scheduled job exists");
        let again = crate::jobs::run_claimed_job(&hub, &job, &options, &owner)
            .await
            .expect("scheduled resync");
        assert!(
            again.skipped,
            "unchanged scheduled sync takes the cheap path"
        );
        assert_eq!(again.objects_downloaded, 0);
        assert!(
            again.revisions.is_empty(),
            "unchanged refs were not republished"
        );
        let next_pass = crate::jobs::scheduler_pass(&hub).await.expect("scheduler");
        assert!(
            next_pass.enqueued.is_empty(),
            "the sync advanced the schedule"
        );

        // Simulate a previous broader selection and a legacy import. Even
        // with the same default tip, the next narrow sync must prune both.
        for stale in ["refs/tags/stale", "refs/mirror-import/legacy"] {
            git(&local, &["update-ref", stale, &tip]);
        }
        let repair = sync_mirror_now(&hub, mirror.id, &options).await.unwrap();
        assert!(!repair.skipped);
        assert_eq!(
            hub.open_git(&repo).unwrap().snapshot_refs().await.unwrap(),
            BTreeMap::from([("refs/heads/main".into(), tip)]),
        );
    }

    #[tokio::test]
    async fn failed_sync_keeps_the_previous_refs() {
        let temp = tempfile::tempdir().expect("tempdir");
        let content = b"meltingface mirrored lfs object\n".to_vec();
        let (bare, tip, oid) = build_upstream(temp.path(), &content);

        let state = Arc::new(MockHub {
            sha: Mutex::new(tip.clone()),
            oid: oid.clone(),
            blob: content.clone(),
            base: Mutex::new(String::new()),
            mode: AtomicU8::new(0),
            blob_served: false.into(),
        });
        let addr = serve_mock(Arc::clone(&state)).await;
        let endpoint = format!("http://{addr}");
        *state.base.lock().expect("base lock") = endpoint.clone();

        let config = Config {
            data_dir: temp.path().join("data"),
            upstream_allowlist: vec![endpoint.clone()],
            ..Config::default()
        };
        let hub = Hub::open(&config).await.expect("hub");
        let repo_id = RepoId::parse("acme/tiny").expect("repo id");
        let repo = hub
            .create_repo(None, RepoType::Model, &repo_id, false, DEFAULT_BRANCH)
            .await
            .expect("create repo");
        let mirror = hub
            .db
            .create_mirror(&NewMirror {
                repo_id: repo.id.clone(),
                upstream_endpoint: endpoint.clone(),
                upstream_repo: "acme/tiny".to_owned(),
                upstream_type: RepoType::Model,
                include_globs: Vec::new(),
                exclude_globs: Vec::new(),
                revisions: vec![DEFAULT_BRANCH.to_owned()],
                token_ref: None,
                schedule: None,
            })
            .await
            .expect("create mirror");
        let options = MirrorSyncOptions {
            git: GitFetchOptions::new().with_file_transport(true),
            remote_override: Some(
                Url::parse(&format!("file://{}", bare.display())).expect("file url"),
            ),
            progress_interval: Duration::from_millis(100),
            ..MirrorSyncOptions::from_hub(&hub)
        };
        sync_mirror_now(&hub, mirror.id, &options)
            .await
            .expect("initial sync");

        // Upstream advances with a new LFS pointer that the mock cannot serve
        // (it returns the old bytes, so the download fails on a hash mismatch):
        // the old tip must stay published.
        let work = temp.path().join("work");
        let second_content = b"second mirrored lfs object\n".to_vec();
        let second_oid = Oid::from_hex(hex::encode(Sha256::digest(&second_content)))
            .expect("second content oid");
        let pointer = format!(
            "version https://git-lfs.github.com/spec/v1\noid sha256:{}\nsize {}\n",
            second_oid.as_str(),
            second_content.len()
        );
        std::fs::write(work.join("extra.bin"), pointer).expect("pointer file");
        git(&work, &["add", "-A"]);
        git(&work, &["commit", "--quiet", "-m", "second"]);
        let second = git(&work, &["rev-parse", "HEAD"]);
        git(
            &work,
            &["push", "--quiet", bare.to_str().expect("bare"), "main"],
        );
        *state.sha.lock().expect("sha lock") = second.clone();

        assert!(
            sync_mirror_now(&hub, mirror.id, &options).await.is_err(),
            "the failed sync must report an error"
        );
        let local = hub.repo_path(&repo);
        assert_eq!(
            git(
                temp.path(),
                &[
                    "--git-dir",
                    local.to_str().expect("repo path"),
                    "rev-parse",
                    "refs/heads/main"
                ]
            ),
            tip,
            "old ref must survive a failed sync"
        );
        assert!(
            !hub.blob_exists(&second_oid).await.expect("blob check"),
            "the unservable object must not be recorded as mirrored"
        );
        let usage = hub.db.quota_usage(Some("acme")).await.unwrap();
        assert_eq!(usage.used_bytes, content.len() as i64);
        assert_eq!(
            usage.reserved_bytes, 0,
            "failed sync must release its holds"
        );
        let stored = hub
            .db
            .mirror_by_id(mirror.id)
            .await
            .expect("mirror row")
            .expect("mirror exists");
        assert_eq!(stored.last_upstream_sha.as_deref(), Some(tip.as_str()));
    }

    #[tokio::test]
    async fn final_pinned_visibility_gate_covers_cli_mirrors_and_private_transition() {
        for (mode, private, succeeds) in [
            (1u8, false, false),
            (3, false, false),
            (4, false, false),
            (5, false, false),
            (2, true, true),
            (6, true, true),
        ] {
            let temp = tempfile::tempdir().expect("tempdir");
            let content = b"meltingface visibility gate object\n".to_vec();
            let (bare, tip, oid) = build_upstream(temp.path(), &content);

            let state = Arc::new(MockHub {
                sha: Mutex::new(tip.clone()),
                oid,
                blob: content,
                base: Mutex::new(String::new()),
                mode: AtomicU8::new(mode),
                blob_served: false.into(),
            });
            let addr = serve_mock(Arc::clone(&state)).await;
            let endpoint = format!("http://{addr}");
            *state.base.lock().expect("base lock") = endpoint.clone();

            let config = Config {
                data_dir: temp.path().join("data"),
                upstream_allowlist: vec![endpoint.clone()],
                ..Config::default()
            };
            let hub = Hub::open(&config).await.expect("hub");
            let repo_id = RepoId::parse("acme/tiny").expect("repo id");
            let repo = hub
                .create_repo(None, RepoType::Model, &repo_id, false, DEFAULT_BRANCH)
                .await
                .expect("create repo");
            let mirror = hub
                .db
                .create_mirror(&NewMirror {
                    repo_id: repo.id.clone(),
                    upstream_endpoint: endpoint.clone(),
                    upstream_repo: "acme/tiny".to_owned(),
                    upstream_type: RepoType::Model,
                    include_globs: Vec::new(),
                    exclude_globs: Vec::new(),
                    revisions: vec![DEFAULT_BRANCH.to_owned()],
                    token_ref: None,
                    schedule: None,
                })
                .await
                .expect("create mirror");
            let options = MirrorSyncOptions {
                git: GitFetchOptions::new().with_file_transport(true),
                remote_override: Some(
                    Url::parse(&format!("file://{}", bare.display())).expect("file url"),
                ),
                progress_interval: Duration::from_millis(100),
                ..MirrorSyncOptions::from_hub(&hub)
            };

            let result = sync_mirror_now(&hub, mirror.id, &options).await;
            assert!(
                state.blob_served.load(Ordering::Relaxed),
                "final gate must run after the transfer"
            );
            let stored = hub
                .db
                .repo_by_id(&repo.id)
                .await
                .expect("repo lookup")
                .expect("repo exists");
            let live = hub.open_git(&stored).unwrap();
            let refs = live.snapshot_refs().await.unwrap();
            if succeeds {
                result.expect("private final visibility should publish");
                assert!(
                    stored.private,
                    "mode {mode}: local repo must become private"
                );
                assert_eq!(refs.get("refs/heads/main"), Some(&tip));
                assert!(!refs
                    .keys()
                    .any(|name| name.contains("mirror-import") || name.contains("mirror-staging")));
                assert!(
                    !hub.repo_path(&stored).join("FETCH_HEAD").exists(),
                    "mode {mode}: served repo must not get FETCH_HEAD"
                );
            } else {
                assert!(
                    result.is_err(),
                    "mode {mode}: final pinned check must fail closed"
                );
                assert!(
                    refs.is_empty(),
                    "mode {mode}: nothing may publish on failed final check: {refs:?}"
                );
                live.lfs_pointers_at_commit(&tip)
                    .await
                    .expect("ref-free import precedes final visibility revalidation");
                assert!(matches!(
                    live.resolve_rev(&tip).await,
                    Err(HfError::RevisionNotFound)
                ));
                assert!(
                    !hub.repo_path(&stored).join("FETCH_HEAD").exists(),
                    "mode {mode}: failed sync must not leave FETCH_HEAD"
                );
            }
            assert_eq!(stored.private, private, "mode {mode}");
            assert_eq!(stored.gated, mode == 6, "mode {mode}");
        }
    }
}
