//! Browser mirror planning. Reuse the worker's Git staging and LFS plan;
//! never infer publication from repository names or the HTTP sibling list.

use std::collections::BTreeSet;

use meltingface_git::EntryKind;
use meltingface_mirror::free_space;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::*;

/// Browser-editable settings. No token or token reference may come from here.
#[derive(Clone, Serialize, Deserialize)]
pub struct PlannerRequest {
    pub endpoint: String,
    pub repo: RepoId,
    pub kind: RepoType,
    pub local: Option<RepoId>,
    pub revisions: Vec<String>,
    pub include: Vec<String>,
    pub exclude: Vec<String>,
    pub omitted_paths: BTreeSet<String>,
}

impl PlannerRequest {
    /// Toggle the path under the worker's path normalization rules.
    pub fn toggle_path(&mut self, path: String) {
        let literal = MirrorFilter::literal_path(&path);
        let len = self.omitted_paths.len();
        self.omitted_paths
            .retain(|other| MirrorFilter::literal_path(other) != literal);
        if self.omitted_paths.len() == len {
            self.omitted_paths.insert(path);
        }
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct ApprovedPlan {
    default_branch: String,
    refs: BTreeMap<String, String>,
    include: Vec<String>,
    exclude: Vec<String>,
    // Older approved jobs still get live, fail-closed visibility checks.
    #[serde(default)]
    visibility: Option<(bool, bool)>,
}

impl ApprovedPlan {
    pub(super) fn matches_visibility(&self, info: &meltingface_mirror::RepoInfo) -> bool {
        self.visibility
            .is_none_or(|flags| flags == visibility(info))
    }

    pub(super) fn matches(
        &self,
        default_branch: &str,
        selected: &[MirrorRef],
        include: &[String],
        exclude: &[String],
    ) -> bool {
        self.default_branch == default_branch
            && self.include == include
            && self.exclude == exclude
            && self.refs.len() == selected.len()
            && selected
                .iter()
                .all(|r| self.refs.get(&r.name) == Some(&r.sha))
    }
}

/// A public ref's actual target and the commit whose tree was inspected. An
/// annotated tag has two distinct object IDs; the worker publishes the tag.
pub struct PlannerRef {
    pub name: String,
    pub target: String,
    pub commit: String,
}

pub struct PlannerFile {
    pub reference: String,
    pub path: String,
    pub bytes: u64,
    pub lfs: bool,
    pub matches_globs: bool,
    pub omitted: bool,
    pub local_hit: bool,
}

pub struct MirrorPreview {
    approved: ApprovedPlan,
    pub fingerprint: String,
    pub snapshot: String,
    pub refs: Vec<PlannerRef>,
    pub files: Vec<PlannerFile>,
    pub total_bytes: u64,
    pub missing_bytes: u64,
    pub temporary_bytes: u64,
    pub local_objects: usize,
    pub missing_objects: usize,
    pub free_bytes: u64,
    pub reserve_bytes: u64,
    pub private: bool,
    pub gated: bool,
}

impl MirrorPreview {
    pub fn fits(&self) -> bool {
        self.free_bytes
            >= self
                .missing_bytes
                .saturating_add(self.temporary_bytes)
                .saturating_add(self.reserve_bytes)
    }
}

pub(super) fn drift() -> HfError {
    HfError::Conflict(
        "The upstream refs, selection or local storage changed. Preview again before queuing."
            .into(),
    )
}

fn visibility(info: &meltingface_mirror::RepoInfo) -> (bool, bool) {
    let gated = info.gated.is_gated();
    (info.private || gated, gated)
}

pub(super) async fn pinned_repo_info(
    client: &UpstreamClient,
    kind: RepoType,
    repo: &RepoId,
    sha: &str,
) -> Result<meltingface_mirror::RepoInfo, HfError> {
    let revision = Revision::new(sha).map_err(|err| HfError::BadRequest(err.to_string()))?;
    let info = client
        .repo_visibility(kind, repo, &revision)
        .await
        .map_err(mirror_error)?;
    if info.disabled {
        return Err(HfError::Disabled);
    }
    if info.commit_sha() != Some(sha) {
        return Err(drift());
    }
    Ok(info)
}

#[derive(Clone, Copy)]
enum PreviewMode {
    Inventory,
    Confirm,
}

/// Fetch an isolated Git snapshot and compute the LFS work without enqueuing.
pub async fn preview(hub: &Hub, request: &PlannerRequest) -> Result<MirrorPreview, HfError> {
    inspect(hub, request, PreviewMode::Inventory).await
}

async fn inspect(
    hub: &Hub,
    request: &PlannerRequest,
    mode: PreviewMode,
) -> Result<MirrorPreview, HfError> {
    let base_filter =
        MirrorFilter::new(&request.include, &request.exclude).map_err(mirror_error)?;
    let mut exclude = request.exclude.clone();
    exclude.extend(
        request
            .omitted_paths
            .iter()
            .map(|path| MirrorFilter::literal_path(path)),
    );
    let filter = MirrorFilter::new(&request.include, &exclude).map_err(mirror_error)?;
    let config = configured_upstream(hub, &request.endpoint)?;
    let options = MirrorSyncOptions {
        git: GitFetchOptions::new()
            .with_token(config.token.clone())
            .with_timeout(Duration::from_secs(90)),
        ..MirrorSyncOptions::from_hub(hub)
    };
    let client = UpstreamClient::new(config).map_err(mirror_error)?;
    let remote = client
        .git_url(request.kind, &request.repo)
        .map_err(mirror_error)?;
    let (default_branch, head_sha) = upstream_head(&remote, &options.git)
        .await
        .map_err(mirror_error)?;
    let staging = StagingRepo::create(hub, 0, &options, &remote, &options.git).await?;
    let default_ref = format!("refs/heads/{default_branch}");
    let selected = stage_selection(&staging, &options.git, &request.revisions, &default_branch)
        .await
        .map_err(|err| match (mode, err) {
            (PreviewMode::Confirm, HfError::BadRequest(_)) => drift(),
            (_, err) => err,
        })?;
    if !selected
        .iter()
        .any(|r| r.name == default_ref && r.sha == head_sha)
    {
        return Err(drift());
    }

    let info = pinned_repo_info(&client, request.kind, &request.repo, &head_sha).await?;
    let (private, gated) = visibility(&info);
    let git = GitRepo::open_mirror_staging(staging.path())?;
    let pointers = staged_pointers(&git, &selected).await?;
    let plan = staged_download_plan(hub, None, &pointers, &filter).await?;
    let temporary_bytes = temporary_copy_bytes(&plan, options.concurrency);
    let local: HashSet<&Oid> = plan.already_have.iter().collect();
    let selected_paths: HashSet<&str> = pointers.iter().map(|(_, path, _)| path.as_str()).collect();
    if request
        .omitted_paths
        .iter()
        .any(|path| !selected_paths.contains(path.as_str()))
    {
        return Err(drift());
    }

    let mut counted = HashSet::new();
    let mut total_bytes = 0u64;
    for (_, path, pointer) in &pointers {
        if filter.accepts(path) && counted.insert(pointer.oid()) {
            total_bytes = total_bytes.saturating_add(pointer.size());
        }
    }
    let mut refs = Vec::new();
    let mut files = Vec::new();
    if matches!(mode, PreviewMode::Inventory) {
        for tip in &selected {
            let resolved = git.resolve_rev(&tip.staging).await?;
            refs.push(PlannerRef {
                name: tip.name.clone(),
                target: tip.sha.clone(),
                commit: resolved.commit.clone(),
            });
            for entry in git.list_tree_at_commit(&resolved.commit, "", true).await? {
                if entry.kind != EntryKind::File {
                    continue;
                }
                let path = entry.path;
                let lfs = entry.lfs.as_ref();
                files.push(PlannerFile {
                    reference: tip.name.clone(),
                    bytes: lfs.map_or(entry.size, LfsPointer::size),
                    lfs: lfs.is_some(),
                    matches_globs: lfs.is_some() && base_filter.accepts(&path),
                    omitted: lfs.is_some() && !filter.accepts(&path),
                    local_hit: lfs.is_some_and(|p| local.contains(p.oid())),
                    path,
                });
            }
        }
    }
    let free_bytes = free_space(&hub.cfg.data_dir).map_err(mirror_error)?;
    let approved = ApprovedPlan {
        default_branch,
        refs: selected.into_iter().map(|r| (r.name, r.sha)).collect(),
        include: request.include.clone(),
        exclude,
        visibility: Some((private, gated)),
    };
    let snapshot = hex::encode(Sha256::digest(serde_json::to_vec(&(
        &approved.default_branch,
        &approved.refs,
        approved.visibility,
    ))?));
    // Free space fluctuates even with unchanged inputs; check the threshold
    // again, but reject changes to refs, visibility, selection, cache or reserve.
    let fingerprint = hex::encode(Sha256::digest(serde_json::to_vec(&(
        request,
        &approved,
        private,
        gated,
        options.reserve_bytes,
        total_bytes,
        temporary_bytes,
        &plan.already_have,
    ))?));
    Ok(MirrorPreview {
        approved,
        fingerprint,
        snapshot,
        refs,
        files,
        total_bytes,
        missing_bytes: plan.total_bytes,
        temporary_bytes,
        local_objects: plan.already_have_count(),
        missing_objects: plan.wanted_count(),
        free_bytes,
        reserve_bytes: options.reserve_bytes,
        private,
        gated,
    })
}

/// Refetch and validate a server-held preview before registering and enqueuing.
pub async fn enqueue_preview(
    hub: &Hub,
    request: &PlannerRequest,
    fingerprint: &str,
) -> Result<MirrorCreated, HfError> {
    let preview = inspect(hub, request, PreviewMode::Confirm).await?;
    if !preview.fits() {
        return Err(HfError::Conflict(format!(
            "Not enough disk space: {} bytes free, {} bytes missing, {} bytes for temporary copies, {} bytes reserved.",
            preview.free_bytes, preview.missing_bytes, preview.temporary_bytes, preview.reserve_bytes
        )));
    }
    if preview.fingerprint != fingerprint {
        return Err(drift());
    }
    let endpoint = configured_endpoint(hub, &request.endpoint)?;
    let payload = serde_json::to_string(&preview.approved)?;
    let mut repo = hub
        .create_repo(
            None,
            request.kind,
            request.local.as_ref().unwrap_or(&request.repo),
            preview.private,
            &preview.approved.default_branch,
        )
        .await?;
    let mut new = NewMirror::new(
        repo.id.clone(),
        endpoint,
        request.repo.to_string(),
        request.kind,
    );
    new.include_globs = preview.approved.include;
    new.exclude_globs = preview.approved.exclude;
    new.revisions = request.revisions.clone();
    new.token_ref = Some(CONFIGURED_TOKEN.to_owned());
    new.schedule = Some(DEFAULT_SCHEDULE.to_owned());
    match hub
        .db
        .create_planned_mirror(&new, preview.gated, JOB_KIND, &payload)
        .await
    {
        Ok((mirror, job_id)) => {
            repo.gated = preview.gated;
            repo.mirror_id = Some(mirror.id);
            Ok(MirrorCreated {
                repo,
                mirror,
                job_id,
            })
        }
        Err(err) => {
            hub.rollback(&repo).await;
            Err(db_error(err))
        }
    }
}
