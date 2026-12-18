//! Mirror sync engine: create mirrors, run one sync, promote staging refs.
//!
//! The upstream half of mirroring lives in `meltingface-mirror` (Hub HTTP
//! client, LFS downloader, include/exclude filters, planner, disk guard, git
//! plumbing). This module is the engine plan §5.1 describes:
//!
//! 1. cheap pre-check against the upstream default-branch sha,
//! 2. `git_mirror_fetch_with` into `refs/mirror-staging/*`,
//! 3. LFS pointers at every wanted staging tip,
//! 4. `plan_sync` with the mirror's filter and the blob store as the cache,
//! 5. `check_free_space` before downloading,
//! 6. bounded-concurrency downloads (LFS batch action first, resolve fallback),
//! 7. `promote_staging_with` only when every wanted object is present,
//! 8. card reindex, visibility sync from upstream, `record_mirror_sync`.
//!
//! Ordering guarantee (§5.1): refs are fetched into staging and only promoted
//! once the blobs they reference exist, so clients never observe a commit whose
//! files 404. Pre-existing tips keep serving during a sync.
//!
//! Upstream tokens are **not** encrypted yet: `mirrors.token_ref` stores the
//! *name* of an environment variable, resolved when the job runs (plan §5.3
//! wants encryption at rest; see the M2 report for the trade-off).

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::stream::{self, StreamExt};
use meltingface_core::{HfError, RepoId, RepoType, Revision};
use meltingface_db::{Db, Job, Mirror, NewMirror, Repo};
use meltingface_git::GitRepo;
use meltingface_mirror::{
    check_free_space, git_mirror_fetch_with, plan_sync, promote_staging_with, rev_parse,
    DownloadSource, Downloader, GitFetchOptions, MirrorError, MirrorFilter, ProgressFn,
    RetryPolicy, UpstreamClient, UpstreamConfig,
};
use meltingface_store::Oid;
use secrecy::SecretString;
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::error::db_error;
use crate::hub::Hub;

/// Job kind of a mirror sync.
pub const JOB_KIND: &str = "mirror_sync";

/// Schedule used when a mirror has no schedule hint.
pub const DEFAULT_SCHEDULE: &str = "6h";

/// Default schedule in seconds (6 hours).
pub const DEFAULT_SCHEDULE_SECS: i64 = 6 * 60 * 60;

/// How often the job's progress blob is rewritten while downloading.
pub const DEFAULT_PROGRESS_INTERVAL: Duration = Duration::from_secs(2);

/// Objects requested per LFS batch call.
pub const DEFAULT_LFS_BATCH: usize = 128;

/// Revision list entry meaning "every fetched branch".
pub const ALL_REVISIONS: &str = "*";

/// Default branch assumed when creating a repo row for a mirror.
pub const DEFAULT_BRANCH: &str = "main";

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
    /// Revisions to mirror; empty means the default branch.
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
/// The local repo is private when the upstream is private or gated (§5.3);
/// otherwise it is created public. A gated upstream also marks the local repo
/// gated, so access is explicit from the start.
pub async fn mirror_add(hub: &Hub, request: &MirrorAddRequest) -> Result<MirrorCreated, HfError> {
    let endpoint = request
        .endpoint
        .clone()
        .unwrap_or_else(|| meltingface_mirror::upstream::DEFAULT_ENDPOINT.to_owned());
    let config = upstream_config(hub, &endpoint, request.token_env.as_deref())?;
    let client = UpstreamClient::new(config).map_err(mirror_error)?;

    let revision = Revision::new(DEFAULT_BRANCH)
        .map_err(|err| HfError::BadRequest(format!("invalid default branch: {err}")))?;
    // A failure here is not fatal: the mirror is still created (public, and the
    // sync job reports the real problem). Blocking on it would make mirror
    // creation fail whenever the upstream is merely rate limited.
    let (private, gated) = match client
        .repo_info(request.upstream_type, &request.upstream_repo, &revision)
        .await
    {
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
        .create_repo(None, request.upstream_type, &local_id, private, DEFAULT_BRANCH)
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
        vec![repo.default_branch.clone()]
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
pub async fn remove_mirror(hub: &Hub, reference: &str, repo_type: RepoType) -> Result<bool, HfError> {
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
    let repo_id = RepoId::parse(reference)
        .map_err(|err| HfError::BadRequest(format!("invalid mirror reference {reference:?}: {err}")))?;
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
    /// Tips that were (or already are) promoted, one per wanted revision.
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

    let progress = JobProgress::start(hub.db.clone(), job.id, options.progress_interval);
    let outcome = sync_mirror(hub, &mirror, Some(&progress), options).await;
    progress.shutdown().await;
    outcome
}

/// Sync `mirror_id` inline, without a job row (CLI `melt mirror sync --wait`).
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
    sync_mirror(hub, &mirror, None, options).await
}

fn payload_mirror_id(payload: &str) -> Option<i64> {
    serde_json::from_str::<serde_json::Value>(payload)
        .ok()?
        .get("mirror_id")?
        .as_i64()
}

/// The whole §5.1 algorithm for one mirror.
async fn sync_mirror(
    hub: &Hub,
    mirror: &Mirror,
    progress: Option<&JobProgress>,
    options: &MirrorSyncOptions,
) -> Result<SyncOutcome, HfError> {
    let repo = hub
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
    let config = upstream_config(hub, &mirror.upstream_endpoint, mirror.token_ref.as_deref())?;
    let token = config.token.clone();
    let client = Arc::new(UpstreamClient::new(config).map_err(mirror_error)?);

    let default_branch = repo.default_branch.clone();
    let revision = Revision::new(default_branch.clone())
        .map_err(|err| HfError::BadRequest(format!("invalid default branch: {err}")))?;
    let repo_path = hub.repo_path(&repo);

    // (a) Cheap pre-check. A fatal error (missing, private, gated) is a real
    // failure; a transient one lets the git fetch decide.
    let info = match client.repo_info(kind, &upstream_id, &revision).await {
        Ok(info) => Some(info),
        Err(err) if err.is_source_fatal() => return Err(mirror_error(err)),
        Err(err) => {
            tracing::warn!(mirror = mirror.id, error = %err, "upstream repo info failed");
            None
        }
    };
    let upstream_sha = info
        .as_ref()
        .and_then(|info| info.commit_sha().map(str::to_owned));

    if let Some(sha) = upstream_sha.clone() {
        if mirror.last_upstream_sha.as_deref() == Some(sha.as_str()) {
            let local = rev_parse(
                &repo_path,
                &format!("refs/heads/{default_branch}"),
                &options.git,
            )
            .await
            .ok();
            if local.as_deref() == Some(sha.as_str())
                && local_tree_complete(hub, &repo_path, &sha).await?
            {
                hub.db
                    .record_mirror_sync(mirror.id, Some(sha.as_str()), None)
                    .await
                    .map_err(db_error)?;
                return Ok(SyncOutcome {
                    mirror_id: mirror.id,
                    repo_id: repo.id.clone(),
                    skipped: true,
                    upstream_sha: Some(sha),
                    revisions: Vec::new(),
                    objects_downloaded: 0,
                    bytes_downloaded: 0,
                    objects_present: 0,
                    paths_filtered: 0,
                });
            }
        }
    }

    hub.db
        .set_mirror_state(mirror.id, "syncing")
        .await
        .map_err(db_error)?;

    // (b) Every ref into refs/mirror-staging/*.
    let remote = match &options.remote_override {
        Some(url) => url.clone(),
        None => client.git_url(kind, &upstream_id).map_err(mirror_error)?,
    };
    let mut git_options = options.git.clone();
    if git_options.token.is_none() {
        git_options.token = token;
    }
    git_mirror_fetch_with(&repo_path, &remote, &git_options)
        .await
        .map_err(mirror_error)?;

    // (c) Staging tips of the wanted revisions.
    let wanted = wanted_revisions(&mirror.revision_list(), &default_branch);
    let names = if wanted.len() == 1 && wanted[0] == ALL_REVISIONS {
        staging_branches(&repo_path, &git_options).await?
    } else {
        wanted
    };
    if names.is_empty() {
        return Err(HfError::Internal(anyhow::anyhow!(
            "no branches were fetched into the staging namespace"
        )));
    }
    let mut tips: Vec<MirroredRevision> = Vec::with_capacity(names.len());
    for name in &names {
        let sha = staging_tip(&repo_path, name, &git_options).await?;
        if tips.iter().any(|tip| tip.sha == sha) {
            continue;
        }
        tips.push(MirroredRevision {
            name: name.clone(),
            sha,
        });
    }

    // (d) LFS pointers at every wanted tip.
    let git = GitRepo::open(&repo_path)?;
    let mut pointers: Vec<(String, meltingface_store::LfsPointer)> = Vec::new();
    let mut path_revision: HashMap<String, String> = HashMap::new();
    for tip in &tips {
        for (path, pointer) in git.lfs_pointers_at(&tip.sha).await? {
            path_revision
                .entry(path.clone())
                .or_insert_with(|| tip.sha.clone());
            pointers.push((path, pointer));
        }
    }
    let filter = MirrorFilter::new(&mirror.include(), &mirror.exclude()).map_err(mirror_error)?;
    let mut present: HashSet<Oid> = HashSet::new();
    for (_, pointer) in &pointers {
        if present.contains(pointer.oid()) {
            continue;
        }
        if hub.blob_exists(pointer.oid()).await? {
            present.insert(pointer.oid().clone());
        }
    }
    let plan = plan_sync(pointers, &filter, |oid| present.contains(oid));

    // (e) Disk guard, then progress totals.
    let reserve = options.reserve_bytes.max(hub.cfg.storage_reserve_bytes);
    check_free_space(&hub.cfg.data_dir, plan.total_bytes, reserve).map_err(mirror_error)?;
    if let Some(progress) = progress {
        progress.set_totals(plan.total_bytes, plan.wanted.len());
        progress.set_current(format!("{} revision(s) fetched into staging", tips.len()));
    }

    // Objects already in the store still belong to this repo.
    for oid in &plan.already_have {
        let size = hub.blob_size(oid).await?;
        record_object(hub, &repo.id, oid, size).await?;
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
            match object
                .paths
                .iter()
                .find_map(|path| path_revision.get(path).map(|sha| (sha, path)))
            {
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
        let counter = progress.map(|progress| Arc::clone(&progress.counters));

        let results: Vec<(Oid, u64, Result<(), String>)> = stream::iter(pending)
            .map(|(oid, size, sources)| {
                let downloader = Arc::clone(&downloader);
                let counter = counter.clone();
                async move {
                    let callback: Option<Box<dyn Fn(u64) + Send + Sync>> =
                        counter.map(|counter| {
                            let counter = Arc::clone(&counter);
                            let callback: Box<dyn Fn(u64) + Send + Sync> =
                                Box::new(move |bytes| counter.add_bytes(bytes));
                            callback
                        });
                    let callback_ref: Option<&ProgressFn> = callback.as_deref();
                    match downloader
                        .download(
                            &*hub.store,
                            (oid.clone(), size),
                            &sources,
                            callback_ref,
                        )
                        .await
                    {
                        Ok(report) => (oid, report.size, Ok(())),
                        Err(err) => (oid, size, Err(err.to_string())),
                    }
                }
            })
            .buffer_unordered(options.concurrency.max(1))
            .collect()
            .await;

        for (oid, size, result) in results {
            match result {
                Ok(()) => {
                    objects_downloaded += 1;
                    bytes_downloaded = bytes_downloaded.saturating_add(size);
                    record_object(hub, &repo.id, &oid, size).await?;
                    if let Some(progress) = progress {
                        progress.file_done(oid.as_str());
                    }
                }
                Err(message) => failures.push(format!("{oid}: {message}")),
            }
        }
        if !failures.is_empty() {
            // Partial progress stays: every completed blob is already indexed
            // and the job retry resumes from the blob store.
            failures.sort();
            return Err(HfError::Internal(anyhow::anyhow!(
                "{} LFS object(s) could not be downloaded: {}",
                failures.len(),
                failures.join("; ")
            )));
        }
    }

    // Every wanted object must be present before clients see the new tip.
    let mut missing = Vec::new();
    for object in &plan.wanted {
        if !hub.blob_exists(&object.oid).await? {
            missing.push(object.oid.to_string());
        }
    }
    if !missing.is_empty() {
        missing.sort();
        return Err(HfError::Internal(anyhow::anyhow!(
            "refusing to promote staging refs: {} LFS object(s) still missing: {}",
            missing.len(),
            missing.join(", ")
        )));
    }

    // (f) Promote and re-index.
    promote_staging_with(&repo_path, &default_branch, &git_options)
        .await
        .map_err(mirror_error)?;

    let mut repo = hub.reindex_card(&repo).await?;
    if let Some(info) = &info {
        // Never un-private a mirror an operator hid: only raise the flags.
        let gated = repo.gated || info.gated.is_gated();
        let private = repo.private || info.private || info.gated.is_gated();
        if private != repo.private || gated != repo.gated {
            repo = hub
                .db
                .update_repo_settings(&repo.id, Some(private), Some(gated), None)
                .await
                .map_err(db_error)?;
        }
    }

    let recorded_sha = tips
        .iter()
        .find(|tip| tip.name == default_branch)
        .map(|tip| tip.sha.clone())
        .or_else(|| upstream_sha.clone());
    hub.db
        .record_mirror_sync(mirror.id, recorded_sha.as_deref(), None)
        .await
        .map_err(db_error)?;

    Ok(SyncOutcome {
        mirror_id: mirror.id,
        repo_id: repo.id.clone(),
        skipped: false,
        upstream_sha,
        revisions: tips,
        objects_downloaded,
        bytes_downloaded,
        objects_present: plan.already_have_count(),
        paths_filtered: plan.skipped_by_filter.len(),
    })
}

/// Whether every LFS pointer at `rev` already has its blob in the store.
async fn local_tree_complete(hub: &Hub, repo_path: &Path, rev: &str) -> Result<bool, HfError> {
    let git = match GitRepo::open(repo_path) {
        Ok(git) => git,
        Err(_) => return Ok(false),
    };
    match git.lfs_pointers_at(rev).await {
        Ok(pointers) => {
            for (_, pointer) in pointers {
                if !hub.blob_exists(pointer.oid()).await? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        Err(_) => Ok(false),
    }
}

async fn record_object(hub: &Hub, repo_id: &str, oid: &Oid, size: u64) -> Result<(), HfError> {
    let size = i64::try_from(size).map_err(|_| {
        HfError::Internal(anyhow::anyhow!("LFS object {oid} is too large to record"))
    })?;
    hub.db
        .upsert_lfs_object(oid.as_str(), size)
        .await
        .map_err(db_error)?;
    hub.db
        .mark_lfs_ref(repo_id, oid.as_str())
        .await
        .map_err(db_error)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Revisions and staging helpers
// ---------------------------------------------------------------------------

/// Revisions to mirror for `configured`, given the default branch.
///
/// Empty means "the default branch only" (plan §13.2). `*` or `all` means every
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

/// Branch names present under `refs/mirror-staging/heads/`, sorted.
async fn staging_branches(
    repo_path: &Path,
    options: &GitFetchOptions,
) -> Result<Vec<String>, HfError> {
    let prefix = meltingface_mirror::git::STAGING_HEADS;
    let output = tokio::process::Command::new(&options.git_bin)
        .arg("--git-dir")
        .arg(repo_path)
        .arg("for-each-ref")
        .arg("--format=%(refname)")
        .arg(prefix)
        .env_clear()
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("LC_ALL", "C")
        .output()
        .await
        .map_err(|err| {
            HfError::Internal(anyhow::anyhow!("running git for-each-ref: {err}"))
        })?;
    if !output.status.success() {
        return Err(HfError::Internal(anyhow::anyhow!(
            "git for-each-ref failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    let mut names: Vec<String> = String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| line.trim().strip_prefix(prefix).map(str::to_owned))
        .filter(|name| !name.is_empty())
        .collect();
    names.sort();
    names.dedup();
    Ok(names)
}

/// Sha of the staging ref for `name` (a branch first, then a tag).
async fn staging_tip(
    repo_path: &Path,
    name: &str,
    options: &GitFetchOptions,
) -> Result<String, HfError> {
    for prefix in [
        meltingface_mirror::git::STAGING_HEADS,
        meltingface_mirror::git::STAGING_TAGS,
    ] {
        let reference = format!("{prefix}{name}");
        if let Ok(sha) = rev_parse(repo_path, &reference, options).await {
            return Ok(sha);
        }
    }
    Err(HfError::BadRequest(format!(
        "revision {name:?} was not fetched into the staging namespace"
    )))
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
            Err(err) => tracing::warn!(env = name, error = %err, "upstream token variable is unset"),
        }
    }
    Ok(config)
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
    fn add_bytes(&self, bytes: u64) {
        self.bytes_done.fetch_add(bytes, Ordering::Relaxed);
    }

    fn set_totals(&self, bytes: u64, files: usize) {
        self.bytes_total.store(bytes, Ordering::Relaxed);
        self.files_total.store(files, Ordering::Relaxed);
    }

    fn set_current(&self, label: impl Into<String>) {
        if let Ok(mut current) = self.current.lock() {
            *current = label.into();
        }
    }

    fn file_done(&self, path: &str) {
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
struct JobProgress {
    counters: Arc<ProgressCounters>,
    task: tokio::task::JoinHandle<()>,
    cancel: CancellationToken,
}

impl JobProgress {
    fn start(db: Db, job_id: i64, interval: Duration) -> Self {
        let counters = Arc::new(ProgressCounters::default());
        let cancel = CancellationToken::new();
        let interval = interval.max(Duration::from_millis(200));
        let task = tokio::spawn(report_progress(
            db,
            job_id,
            Arc::clone(&counters),
            interval,
            cancel.clone(),
        ));
        Self {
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

    fn file_done(&self, path: &str) {
        self.counters.file_done(path);
    }

    /// Stop the writer (it flushes one last snapshot) and wait for it.
    async fn shutdown(self) {
        self.cancel.cancel();
        let _ = self.task.await;
    }
}

async fn report_progress(
    db: Db,
    job_id: i64,
    counters: Arc<ProgressCounters>,
    interval: Duration,
    cancel: CancellationToken,
) {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = cancel.cancelled() => {
                if let Err(err) = db.update_job_progress(job_id, &counters.snapshot()).await {
                    tracing::warn!(job = job_id, error = %err, "could not flush job progress");
                }
                return;
            }
            _ = ticker.tick() => {
                if let Err(err) = db.update_job_progress(job_id, &counters.snapshot()).await {
                    tracing::warn!(job = job_id, error = %err, "could not write job progress");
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
    use std::path::PathBuf;
    use std::process::Command as StdCommand;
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

    // --------------------------------------------------------- integration

    /// Run `git` in `dir`, panicking with its stderr on failure.
    fn git(dir: &Path, args: &[&str]) -> String {
        let output = StdCommand::new("git")
            .args(args)
            .current_dir(dir)
            .env("GIT_CONFIG_NOSYSTEM", "1")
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
        sha: String,
        oid: Oid,
        blob: Vec<u8>,
        base: Mutex<String>,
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
            let body = serde_json::json!({
                "id": "acme/tiny",
                "sha": state.sha.clone(),
                "private": false,
                "gated": false,
                "siblings": [],
            })
            .to_string();
            return reply(200, body.into_bytes());
        }
        if path.starts_with("/blob/") {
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
    async fn syncs_a_file_remote_and_promotes_staging() {
        let temp = tempfile::tempdir().expect("tempdir");
        let content = b"meltingface mirrored lfs object\n".to_vec();
        let (bare, tip, oid) = build_upstream(temp.path(), &content);

        let state = Arc::new(MockHub {
            sha: tip.clone(),
            oid: oid.clone(),
            blob: content.clone(),
            base: Mutex::new(String::new()),
        });
        let addr = serve_mock(Arc::clone(&state)).await;
        let endpoint = format!("http://{addr}");
        *state.base.lock().expect("base lock") = endpoint.clone();

        let mut config = Config::default();
        config.data_dir = temp.path().join("data");
        config.upstream_allowlist = vec![endpoint.clone()];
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

        let outcome = sync_mirror_now(&hub, mirror.id, &options)
            .await
            .expect("sync");
        assert!(!outcome.skipped, "first run must sync");
        assert_eq!(outcome.revisions.len(), 1);
        assert_eq!(outcome.revisions[0].sha, tip);
        assert_eq!(outcome.objects_downloaded, 1, "weights.bin");

        let local = hub.repo_path(&repo);
        assert_eq!(
            git(
                temp.path(),
                &["--git-dir", local.to_str().expect("repo path"), "rev-parse", "refs/heads/main"]
            ),
            tip,
            "local tip equals upstream tip"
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

        let again = sync_mirror_now(&hub, mirror.id, &options)
            .await
            .expect("resync");
        assert!(again.skipped, "unchanged upstream takes the cheap path");
    }
}
