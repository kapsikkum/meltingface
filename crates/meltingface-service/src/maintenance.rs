//! Read-only storage maintenance: `melt fsck` and `melt gc`.
//!
//! Both entry points open the database **read-only** ([`Db::connect_read_only`])
//! and wrap the blob tree with [`FsBlobStore::existing`], so running them
//! against a live or half-restored data directory cannot create, migrate,
//! rewrite, or delete anything. They produce reports; the CLI prints them and
//! `gc` is dry-run by design (there is no delete path here at all).
//!
//! `fsck` answers "is the stored data internally consistent?":
//!
//! * every referenced LFS object is present, with the declared size and hash;
//! * every LFS pointer reachable from **all history** of every ref either has
//!   its bytes, is excluded by that mirror's include/exclude filter, or belongs
//!   to a mirror that has not finished its first sync;
//! * database rows and on-disk blobs agree in both directions.
//!
//! `gc` answers "which orphan bytes are unambiguously safe to delete?" without
//! deleting them. A candidate must be unreachable from every database
//! reference **and** every git history, have no unexpired upload grant, be
//! older than the retention window, and the whole data directory must be
//! unambiguous: no queued/running job, no untracked git repository, no broken
//! or non-public reference, and no truncated history scan. When any of those
//! conditions fails, candidates are reported as `deferred`, never as safe.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::io;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use meltingface_core::{Config, HfError};
use meltingface_db::{Db, Job, LfsObject, Mirror, Repo};
use meltingface_git::GitRepo;
use meltingface_mirror::MirrorFilter;
use meltingface_store::{BlobStore, FsBlobStore, Oid};
use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;

/// Default retention for an unreferenced LFS blob (24 h).
pub const DEFAULT_GRACE_SECS: i64 = 24 * 60 * 60;

/// Default number of blobs hashed by `fsck` when `--verify sample` is used.
pub const DEFAULT_SAMPLE: usize = 16;

/// How much of the blob store `fsck` hashes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HashVerify {
    /// Never read blob contents; size checks still run for every file.
    None,
    /// Hash a deterministic sample of at most `n` blobs.
    Sample(usize),
    /// Hash every blob.
    All,
}

impl Default for HashVerify {
    fn default() -> Self {
        Self::Sample(DEFAULT_SAMPLE)
    }
}

/// Options for [`fsck`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FsckOptions {
    /// Blob content verification level.
    pub verify: HashVerify,
}

/// Options for [`gc_report`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GcOptions {
    /// Age below which an unreferenced blob is never a candidate.
    pub grace_secs: i64,
}

impl Default for GcOptions {
    fn default() -> Self {
        Self {
            grace_secs: DEFAULT_GRACE_SECS,
        }
    }
}

/// Issue severity, ordered from most to least urgent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Severity {
    /// Data is missing or corrupt.
    Error,
    /// Suspicious, but not proven data loss (and often expected).
    Warning,
    /// Informational counts that need no action.
    Info,
}

/// One fsck finding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FsckIssue {
    /// Severity.
    pub severity: Severity,
    /// Stable code, e.g. `missing-lfs-object`.
    pub code: String,
    /// Repository full id when the finding is repository-scoped.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
    /// Repo-relative path when the finding came from a pointer.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    /// LFS oid when the finding is object-scoped.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub oid: Option<String>,
    /// Human-readable detail.
    pub detail: String,
}

/// Repository and git directory counts.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct RepoStats {
    /// Rows in `repos`.
    pub in_database: usize,
    /// `{data}/repos/*.git` directories that exist.
    pub git_directories: usize,
    /// Database rows whose directory is missing.
    pub missing_git_directories: usize,
    /// Directories with no database row.
    pub orphan_git_directories: usize,
}

/// Reference scan counts.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct RefStats {
    /// References inspected.
    pub scanned: usize,
    /// References outside `refs/heads/`, `refs/tags/`, `refs/pr/`.
    pub uncertain: usize,
    /// References whose target is missing or not a commit.
    pub unreadable: usize,
    /// Commits visited across every repository.
    pub commits: usize,
    /// A repository hit [`meltingface_git::MAX_HISTORY_COMMITS`].
    pub truncated: usize,
}

/// LFS pointer classification across all reachable history.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct PointerStats {
    /// Distinct oids referenced by at least one pointer.
    pub unique: usize,
    /// Pointers whose blob is in the store.
    pub present: usize,
    /// Unexpectedly missing blobs.
    pub missing: usize,
    /// Missing because the mirror filter excludes every path.
    pub filtered: usize,
    /// Missing but expected: historical object in a mirror, or an unfinished
    /// mirror sync.
    pub not_mirrored: usize,
    /// Present blobs with no `repo_lfs_refs` row (authorization gap).
    pub unrecorded: usize,
}

/// Blob store counts.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct BlobStats {
    /// Regular files under `blobs/sha256`.
    pub files: usize,
    /// Bytes in those files.
    pub bytes: u64,
    /// Rows in `lfs_objects`.
    pub database_rows: usize,
    /// Sum of `lfs_objects.size`.
    pub database_bytes: u64,
    /// Blobs whose content was hashed.
    pub hash_checked: usize,
    /// Files whose size differs from `lfs_objects.size` or a pointer.
    pub size_mismatches: usize,
    /// Files whose sha256 differs from their path.
    pub hash_mismatches: usize,
    /// Files that could not be read.
    pub unreadable: usize,
    /// Files with no `lfs_objects` row.
    pub unrecorded_files: usize,
    /// `repo_lfs_refs` rows whose file is absent.
    pub missing_files: usize,
}

/// Result of a read-only `melt fsck`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FsckReport {
    /// Unix seconds.
    pub generated_at: i64,
    /// Data directory that was inspected.
    pub data_dir: String,
    /// Repository counts.
    pub repositories: RepoStats,
    /// Reference counts.
    pub refs: RefStats,
    /// Pointer classification.
    pub pointers: PointerStats,
    /// Blob stores counts.
    pub blobs: BlobStats,
    /// Findings, most urgent first.
    pub issues: Vec<FsckIssue>,
    /// Number of `Error` findings.
    pub errors: usize,
    /// Number of `Warning` findings.
    pub warnings: usize,
}

impl FsckReport {
    /// `true` when nothing looks like data loss or corruption.
    pub fn is_ok(&self) -> bool {
        self.errors == 0
    }
}

/// Why GC did not declare a report safe.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct GcBlocker {
    /// Stable code.
    pub code: String,
    /// Repository full id, when scoped.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
    /// Explanation.
    pub detail: String,
}

/// A queued or running job that makes deletion decisions unsafe.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ActiveJob {
    /// Job id.
    pub id: i64,
    /// Job kind.
    pub kind: String,
    /// `queued` or `running`.
    pub state: String,
    /// Related mirror.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mirror_id: Option<i64>,
}

/// An orphan LFS object, safe or deferred.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LfsCandidate {
    /// sha256 oid.
    pub oid: String,
    /// Known or on-disk size.
    pub size: u64,
    /// `disk-without-database-row` or `database-row-without-references`.
    pub reason: String,
    /// Age in seconds; the smaller of row age and file mtime age.
    pub age_secs: i64,
}

/// A stale staging file under a Xet `tmp` directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct XetCandidate {
    /// Path relative to the data directory, `/`-separated.
    pub path: String,
    /// File size.
    pub bytes: u64,
    /// Age in seconds.
    pub age_secs: i64,
}

/// What GC deliberately kept.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct GcSkipped {
    /// Referenced by `repo_lfs_refs`.
    pub referenced_database: usize,
    /// Referenced by a git pointer in reachable history.
    pub referenced_git: usize,
    /// Protected by an unexpired upload grant.
    pub upload_grants: usize,
    /// Younger than the retention window.
    pub young: usize,
    /// Age could not be determined conservatively.
    pub unknown_age: usize,
}

/// Dry-run report from `melt gc`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct GcReport {
    /// Unix seconds.
    pub generated_at: i64,
    /// Data directory that was inspected.
    pub data_dir: String,
    /// Always `true`; this command never deletes.
    pub dry_run: bool,
    /// Retention window in seconds.
    pub grace_secs: i64,
    /// `true` when `blockers` is empty.
    pub safe: bool,
    /// Conditions that make any candidate unsafe.
    pub blockers: Vec<GcBlocker>,
    /// Queued or running jobs.
    pub active_jobs: Vec<ActiveJob>,
    /// Orphan LFS objects that are safe candidates.
    pub lfs_candidates: Vec<LfsCandidate>,
    /// Bytes in `lfs_candidates`.
    pub lfs_candidate_bytes: u64,
    /// Orphans that would be candidates but are blocked.
    pub deferred_lfs: Vec<LfsCandidate>,
    /// Bytes in `deferred_lfs`.
    pub deferred_lfs_bytes: u64,
    /// Stale Xet staging files that are safe candidates.
    pub xet_staging: Vec<XetCandidate>,
    /// Bytes in `xet_staging`.
    pub xet_staging_bytes: u64,
    /// Deferred Xet staging files (blocked).
    pub deferred_xet_staging: Vec<XetCandidate>,
    /// Bytes in `deferred_xet_staging`.
    pub deferred_xet_staging_bytes: u64,
    /// Objects kept by each rule.
    pub skipped: GcSkipped,
    /// Non-blocking inconsistencies worth knowing about.
    pub notes: Vec<String>,
}

/// A loaded view of the pieces fsck and GC both need.
struct Inventory {
    db: Db,
    store: FsBlobStore,
    data_dir: PathBuf,
    repos: Vec<Repo>,
    mirrors: BTreeMap<String, Mirror>,
    objects: BTreeMap<String, LfsObject>,
    refs_by_oid: BTreeMap<String, BTreeSet<String>>,
    refs_by_repo: BTreeMap<String, BTreeSet<String>>,
}

impl Inventory {
    async fn open(cfg: &Config) -> Result<Self, HfError> {
        let db = Db::connect_read_only(&cfg.database_url())
            .await
            .map_err(|err| {
                HfError::Internal(anyhow::anyhow!(
                    "opening {} read-only: {err}",
                    cfg.database_url()
                ))
            })?;
        let repos = db
            .list_all_repos()
            .await
            .map_err(|err| HfError::Internal(anyhow::anyhow!("listing repositories: {err}")))?;
        let mirrors = db
            .list_mirrors()
            .await
            .map_err(|err| HfError::Internal(anyhow::anyhow!("listing mirrors: {err}")))?
            .into_iter()
            .map(|mirror| (mirror.repo_id.clone(), mirror))
            .collect();
        let objects = db
            .list_lfs_objects()
            .await
            .map_err(|err| HfError::Internal(anyhow::anyhow!("listing LFS objects: {err}")))?
            .into_iter()
            .map(|object| (object.oid.clone(), object))
            .collect();
        let edges = db
            .all_lfs_refs()
            .await
            .map_err(|err| HfError::Internal(anyhow::anyhow!("listing LFS references: {err}")))?;
        let mut refs_by_oid: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut refs_by_repo: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for (repo_id, oid) in edges {
            refs_by_oid
                .entry(oid.clone())
                .or_default()
                .insert(repo_id.clone());
            refs_by_repo.entry(repo_id).or_default().insert(oid);
        }
        Ok(Self {
            db,
            store: FsBlobStore::existing(cfg.data_dir.clone()),
            data_dir: cfg.data_dir.clone(),
            repos,
            mirrors,
            objects,
            refs_by_oid,
            refs_by_repo,
        })
    }

    fn repo_path(&self, repo: &Repo) -> PathBuf {
        self.data_dir.join("repos").join(format!("{}.git", repo.id))
    }
}

/// Inspect the data directory without writing to it.
pub async fn fsck(cfg: &Config, options: &FsckOptions) -> Result<FsckReport, HfError> {
    let inventory = Inventory::open(cfg).await?;
    let mut report = FsckReport {
        generated_at: meltingface_db::now(),
        data_dir: cfg.data_dir.display().to_string(),
        repositories: RepoStats {
            in_database: inventory.repos.len(),
            ..RepoStats::default()
        },
        refs: RefStats::default(),
        pointers: PointerStats::default(),
        blobs: BlobStats::default(),
        issues: Vec::new(),
        errors: 0,
        warnings: 0,
    };
    let mut issues: Vec<FsckIssue> = Vec::new();
    let mut issue = |severity: Severity,
                     code: &str,
                     repo: Option<&str>,
                     path: Option<&str>,
                     oid: Option<&str>,
                     detail: String| {
        issues.push(FsckIssue {
            severity,
            code: code.to_owned(),
            repo: repo.map(str::to_owned),
            path: path.map(str::to_owned),
            oid: oid.map(str::to_owned),
            detail,
        });
    };

    // Git directories present but not owned by any row.
    let repo_ids: HashSet<&str> = inventory
        .repos
        .iter()
        .map(|repo| repo.id.as_str())
        .collect();
    let mut disk_repo_ids: HashSet<String> = HashSet::new();
    match tokio::fs::read_dir(inventory.data_dir.join("repos")).await {
        Ok(mut entries) => {
            while let Some(entry) = entries.next_entry().await.map_err(io_error)? {
                if !entry.file_type().await.map_err(io_error)?.is_dir() {
                    continue;
                }
                let name = entry.file_name().to_string_lossy().to_string();
                if let Some(id) = name.strip_suffix(".git") {
                    disk_repo_ids.insert(id.to_owned());
                }
            }
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(io_error(err)),
    }

    let mut pointer_sizes: BTreeMap<String, (u64, String, String)> = BTreeMap::new();
    let mut seen_pointer_oids: BTreeSet<String> = BTreeSet::new();

    for repo in &inventory.repos {
        let full_id = repo.full_id();
        let path = inventory.repo_path(repo);
        if !path.is_dir() {
            report.repositories.missing_git_directories += 1;
            issue(
                Severity::Error,
                "missing-git-directory",
                Some(full_id.as_str()),
                None,
                None,
                format!("{} does not exist", path.display()),
            );
            continue;
        }
        report.repositories.git_directories += 1;
        let git = match GitRepo::open(&path) {
            Ok(git) => git,
            Err(err) => {
                issue(
                    Severity::Error,
                    "unreadable-git-repository",
                    Some(full_id.as_str()),
                    None,
                    None,
                    err.to_string(),
                );
                continue;
            }
        };
        let scan = match git.lfs_pointers_in_history().await {
            Ok(scan) => scan,
            Err(err) => {
                issue(
                    Severity::Error,
                    "history-scan-failed",
                    Some(full_id.as_str()),
                    None,
                    None,
                    err.to_string(),
                );
                continue;
            }
        };
        report.refs.scanned += scan.refs;
        report.refs.commits += scan.commits;
        if scan.truncated {
            report.refs.truncated += 1;
            issue(
                Severity::Error,
                "history-truncated",
                Some(full_id.as_str()),
                None,
                None,
                format!(
                    "history walk stopped at {} commits; pointer reachability is incomplete",
                    meltingface_git::MAX_HISTORY_COMMITS
                ),
            );
        }
        for name in &scan.uncertain_refs {
            report.refs.uncertain += 1;
            issue(
                Severity::Warning,
                "uncertain-ref",
                Some(full_id.as_str()),
                None,
                None,
                format!("reference {name} is outside refs/heads, refs/tags and refs/pr"),
            );
        }
        for error in &scan.errors {
            report.refs.unreadable += 1;
            issue(
                Severity::Warning,
                "unreadable-ref-or-object",
                Some(full_id.as_str()),
                None,
                None,
                error.clone(),
            );
        }

        let filter = inventory.mirrors.get(&repo.id).and_then(|mirror| {
            match MirrorFilter::new(&mirror.include(), &mirror.exclude()) {
                Ok(filter) => Some(filter),
                Err(err) => {
                    issue(
                        Severity::Error,
                        "invalid-mirror-filter",
                        Some(full_id.as_str()),
                        None,
                        None,
                        err.to_string(),
                    );
                    None
                }
            }
        });
        let mirror_ready = inventory
            .mirrors
            .get(&repo.id)
            .is_none_or(|mirror| mirror.state == "ready");
        let is_mirror = inventory.mirrors.contains_key(&repo.id);
        let tip_oids: BTreeSet<&str> = scan.tip_oids.iter().map(String::as_str).collect();
        let repo_refs = inventory.refs_by_repo.get(&repo.id);
        let mut history_oids: BTreeSet<&str> = BTreeSet::new();

        for pointer in &scan.pointers {
            let oid = pointer.oid.as_str();
            history_oids.insert(oid);
            if seen_pointer_oids.insert(oid.to_owned()) {
                report.pointers.unique += 1;
            }
            pointer_sizes
                .entry(oid.to_owned())
                .or_insert_with(|| (pointer.size, full_id.clone(), pointer.paths[0].clone()));

            let referenced = repo_refs.is_some_and(|oids| oids.contains(oid));
            let filter_accepts_anything = filter
                .as_ref()
                .is_none_or(|filter| pointer.paths.iter().any(|path| filter.accepts(path)));
            match Oid::from_hex(oid) {
                Ok(parsed) => match inventory.store.exists(&parsed).await {
                    Ok(true) => {
                        report.pointers.present += 1;
                        if !referenced && filter_accepts_anything {
                            report.pointers.unrecorded += 1;
                            issue(
                                Severity::Warning,
                                "pointer-without-database-ref",
                                Some(full_id.as_str()),
                                pointer.paths.first().map(String::as_str),
                                Some(oid),
                                "git references this object but repo_lfs_refs does not; LFS download authorization may 404"
                                    .to_owned(),
                            );
                        }
                    }
                    Ok(false) if referenced => {
                        report.pointers.missing += 1;
                        issue(
                            Severity::Error,
                            "missing-lfs-object",
                            Some(full_id.as_str()),
                            pointer.paths.first().map(String::as_str),
                            Some(oid),
                            "repo_lfs_refs says this repository has the object, but the blob is absent"
                                .to_owned(),
                        );
                    }
                    Ok(false) if !filter_accepts_anything => {
                        report.pointers.filtered += 1;
                    }
                    Ok(false) if is_mirror && !tip_oids.contains(oid) => {
                        // Mirrors download only the objects at their published
                        // tips; older history keeps the pointers but not the
                        // bytes (see docs/deploy.md, mirror policy).
                        report.pointers.not_mirrored += 1;
                    }
                    Ok(false) if !mirror_ready => {
                        report.pointers.not_mirrored += 1;
                        issue(
                            Severity::Warning,
                            "not-mirrored",
                            Some(full_id.as_str()),
                            pointer.paths.first().map(String::as_str),
                            Some(oid),
                            "mirror has not reached ready state, so the object may not have been fetched yet"
                                .to_owned(),
                        );
                    }
                    Ok(false) => {
                        report.pointers.missing += 1;
                        issue(
                            Severity::Error,
                            "missing-lfs-object",
                            Some(full_id.as_str()),
                            pointer.paths.first().map(String::as_str),
                            Some(oid),
                            "LFS pointer is reachable from git history but its blob is absent"
                                .to_owned(),
                        );
                    }
                    Err(err) => {
                        report.pointers.missing += 1;
                        issue(
                            Severity::Error,
                            "blob-store-error",
                            Some(full_id.as_str()),
                            None,
                            Some(oid),
                            err.to_string(),
                        );
                    }
                },
                Err(err) => issue(
                    Severity::Error,
                    "invalid-pointer-oid",
                    Some(full_id.as_str()),
                    pointer.paths.first().map(String::as_str),
                    Some(oid),
                    err.to_string(),
                ),
            }
        }

        if !scan.truncated {
            if let Some(oids) = repo_refs {
                for oid in oids {
                    if !history_oids.contains(oid.as_str()) {
                        issue(
                            Severity::Warning,
                            "stale-repo-ref",
                            Some(full_id.as_str()),
                            None,
                            Some(oid.as_str()),
                            "repo_lfs_refs records this object but no pointer in reachable history uses it"
                                .to_owned(),
                        );
                    }
                }
            }
        }
    }

    report.repositories.orphan_git_directories = disk_repo_ids
        .iter()
        .filter(|id| !repo_ids.contains(id.as_str()))
        .count();
    for id in &disk_repo_ids {
        if !repo_ids.contains(id.as_str()) {
            issue(
                Severity::Warning,
                "orphan-git-directory",
                None,
                None,
                None,
                format!("repos/{id}.git has no repositories row"),
            );
        }
    }

    // Blob store pass. `list` is sorted, so the deterministic sample is stable.
    let disk_oids = inventory
        .store
        .list()
        .await
        .map_err(|err| HfError::Internal(anyhow::anyhow!("listing the blob store: {err}")))?;
    let disk_set: HashSet<Oid> = disk_oids.iter().cloned().collect();
    let verify_set: HashSet<Oid> = match options.verify {
        HashVerify::None => HashSet::new(),
        HashVerify::All => disk_set.clone(),
        HashVerify::Sample(limit) => {
            let limit = limit.max(1);
            if disk_oids.len() <= limit {
                disk_set.clone()
            } else {
                let stride = disk_oids.len().div_ceil(limit);
                disk_oids.iter().step_by(stride).cloned().collect()
            }
        }
    };

    for oid in &disk_oids {
        let path = inventory.store.path(oid);
        let meta = match tokio::fs::metadata(&path).await {
            Ok(meta) => meta,
            Err(err) => {
                report.blobs.unreadable += 1;
                issue(
                    Severity::Error,
                    "unreadable-blob",
                    None,
                    None,
                    Some(oid.as_str()),
                    format!("{}: {err}", path.display()),
                );
                continue;
            }
        };
        report.blobs.files += 1;
        report.blobs.bytes = report.blobs.bytes.saturating_add(meta.len());

        match inventory.objects.get(oid.as_str()) {
            Some(row) => {
                let recorded = u64::try_from(row.size).unwrap_or(u64::MAX);
                if recorded != meta.len() {
                    report.blobs.size_mismatches += 1;
                    issue(
                        Severity::Error,
                        "blob-size-mismatch",
                        None,
                        None,
                        Some(oid.as_str()),
                        format!(
                            "file is {} bytes, lfs_objects.size is {}",
                            meta.len(),
                            row.size
                        ),
                    );
                }
            }
            None => {
                report.blobs.unrecorded_files += 1;
                issue(
                    Severity::Warning,
                    "blob-without-database-row",
                    None,
                    None,
                    Some(oid.as_str()),
                    "blob exists on disk but lfs_objects has no row".to_owned(),
                );
            }
        }

        if let Some((declared, repo, pointer_path)) = pointer_sizes.get(oid.as_str()) {
            if *declared != meta.len() {
                report.blobs.size_mismatches += 1;
                issue(
                    Severity::Error,
                    "pointer-size-mismatch",
                    Some(repo.as_str()),
                    Some(pointer_path.as_str()),
                    Some(oid.as_str()),
                    format!(
                        "LFS pointer declares {declared} bytes, stored blob is {} bytes",
                        meta.len()
                    ),
                );
            }
        }

        if verify_set.contains(oid) {
            match sha256_file(&path).await {
                Ok(digest) => {
                    report.blobs.hash_checked += 1;
                    if digest != oid.as_str() {
                        report.blobs.hash_mismatches += 1;
                        issue(
                            Severity::Error,
                            "blob-hash-mismatch",
                            None,
                            None,
                            Some(oid.as_str()),
                            format!("content hashes to {digest}"),
                        );
                    }
                }
                Err(err) => {
                    report.blobs.unreadable += 1;
                    issue(
                        Severity::Error,
                        "unreadable-blob",
                        None,
                        None,
                        Some(oid.as_str()),
                        err.to_string(),
                    );
                }
            }
        }
    }

    for (oid, row) in &inventory.objects {
        report.blobs.database_rows += 1;
        report.blobs.database_bytes = report
            .blobs
            .database_bytes
            .saturating_add(u64::try_from(row.size).unwrap_or(0));
        let parsed = match Oid::from_hex(oid.as_str()) {
            Ok(parsed) => parsed,
            Err(err) => {
                issue(
                    Severity::Error,
                    "invalid-database-oid",
                    None,
                    None,
                    Some(oid.as_str()),
                    err.to_string(),
                );
                continue;
            }
        };
        if !disk_set.contains(&parsed) {
            let referenced = inventory.refs_by_oid.contains_key(oid);
            if referenced {
                report.blobs.missing_files += 1;
                issue(
                    Severity::Error,
                    "missing-blob-file",
                    None,
                    None,
                    Some(oid.as_str()),
                    "lfs_objects row is referenced by a repository but the file is absent"
                        .to_owned(),
                );
            } else {
                issue(
                    Severity::Warning,
                    "orphan-database-row",
                    None,
                    None,
                    Some(oid.as_str()),
                    "lfs_objects row has no repository reference and no file".to_owned(),
                );
            }
        }
    }

    drop(issue);
    report.issues = issues;
    report.issues.sort_by(|a, b| {
        (a.severity, &a.code, &a.repo, &a.oid).cmp(&(b.severity, &b.code, &b.repo, &b.oid))
    });
    report.errors = report
        .issues
        .iter()
        .filter(|issue| issue.severity == Severity::Error)
        .count();
    report.warnings = report
        .issues
        .iter()
        .filter(|issue| issue.severity == Severity::Warning)
        .count();
    Ok(report)
}

/// Compute the dry-run GC report. Never deletes anything.
pub async fn gc_report(cfg: &Config, options: &GcOptions) -> Result<GcReport, HfError> {
    let inventory = Inventory::open(cfg).await?;
    let now = meltingface_db::now();
    let grace = options.grace_secs.max(0);
    let mut report = GcReport {
        generated_at: now,
        data_dir: cfg.data_dir.display().to_string(),
        dry_run: true,
        grace_secs: grace,
        safe: false,
        blockers: Vec::new(),
        active_jobs: Vec::new(),
        lfs_candidates: Vec::new(),
        lfs_candidate_bytes: 0,
        deferred_lfs: Vec::new(),
        deferred_lfs_bytes: 0,
        xet_staging: Vec::new(),
        xet_staging_bytes: 0,
        deferred_xet_staging: Vec::new(),
        deferred_xet_staging_bytes: 0,
        skipped: GcSkipped::default(),
        notes: Vec::new(),
    };
    let mut blockers: Vec<GcBlocker> = Vec::new();
    let mut blocker = |code: &str, repo: Option<&str>, detail: String| {
        blockers.push(GcBlocker {
            code: code.to_owned(),
            repo: repo.map(str::to_owned),
            detail,
        });
    };

    // Jobs write refs and rows as they finish; a queued or running job means the
    // mark set may be incomplete. This is a global blocker on purpose.
    let jobs = inventory
        .db
        .active_jobs()
        .await
        .map_err(|err| HfError::Internal(anyhow::anyhow!("listing active jobs: {err}")))?;
    for job in &jobs {
        report.active_jobs.push(ActiveJob {
            id: job.id,
            kind: job.kind.clone(),
            state: job.state.clone(),
            mirror_id: job.mirror_id,
        });
        blocker(
            "active-job",
            None,
            format!(
                "job {} ({}, {}) is active; the reachable set may still change",
                job.id, job.kind, job.state
            ),
        );
    }

    let repo_ids: HashSet<&str> = inventory
        .repos
        .iter()
        .map(|repo| repo.id.as_str())
        .collect();
    let mut disk_repo_ids: HashSet<String> = HashSet::new();
    match tokio::fs::read_dir(inventory.data_dir.join("repos")).await {
        Ok(mut entries) => {
            while let Some(entry) = entries.next_entry().await.map_err(io_error)? {
                if !entry.file_type().await.map_err(io_error)?.is_dir() {
                    continue;
                }
                let name = entry.file_name().to_string_lossy().to_string();
                if let Some(id) = name.strip_suffix(".git") {
                    disk_repo_ids.insert(id.to_owned());
                }
            }
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(io_error(err)),
    }
    for id in &disk_repo_ids {
        if !repo_ids.contains(id.as_str()) {
            blocker(
                "untracked-git-repository",
                None,
                format!("repos/{id}.git has no repositories row"),
            );
        }
    }

    // Mark: every oid named by a git pointer in reachable history.
    let mut git_referenced: BTreeSet<String> = BTreeSet::new();
    for repo in &inventory.repos {
        let full_id = repo.full_id();
        let path = inventory.repo_path(repo);
        if !path.is_dir() {
            blocker(
                "missing-git-directory",
                Some(full_id.as_str()),
                format!("{} does not exist", path.display()),
            );
            continue;
        }
        let git = match GitRepo::open(&path) {
            Ok(git) => git,
            Err(err) => {
                blocker(
                    "unreadable-git-repository",
                    Some(full_id.as_str()),
                    err.to_string(),
                );
                continue;
            }
        };
        let refs = match git.ref_inventory().await {
            Ok(refs) => refs,
            Err(err) => {
                blocker(
                    "ref-inventory-failed",
                    Some(full_id.as_str()),
                    err.to_string(),
                );
                continue;
            }
        };
        for name in &refs.uncertain {
            blocker(
                "uncertain-ref",
                Some(full_id.as_str()),
                format!("reference {name} is outside the public namespaces"),
            );
        }
        for name in &refs.broken {
            blocker(
                "broken-ref",
                Some(full_id.as_str()),
                format!("reference {name} does not point at a readable commit"),
            );
        }
        match git.lfs_pointers_in_history().await {
            Ok(scan) => {
                if scan.truncated {
                    blocker(
                        "history-truncated",
                        Some(full_id.as_str()),
                        "history walk hit the commit cap; reachability is incomplete".to_owned(),
                    );
                }
                for error in &scan.errors {
                    blocker("history-scan-error", Some(full_id.as_str()), error.clone());
                }
                for pointer in scan.pointers {
                    git_referenced.insert(pointer.oid);
                }
            }
            Err(err) => blocker(
                "history-scan-failed",
                Some(full_id.as_str()),
                err.to_string(),
            ),
        }
    }
    drop(blocker);

    let disk_oids = inventory
        .store
        .list()
        .await
        .map_err(|err| HfError::Internal(anyhow::anyhow!("listing the blob store: {err}")))?;
    let mut disk_sizes: BTreeMap<String, u64> = BTreeMap::new();
    for oid in &disk_oids {
        match tokio::fs::metadata(inventory.store.path(oid)).await {
            Ok(meta) => {
                disk_sizes.insert(oid.as_str().to_owned(), meta.len());
            }
            Err(err) => {
                report.skipped.unknown_age += 1;
                report.notes.push(format!(
                    "could not stat {}: {err}",
                    inventory.store.path(oid).display()
                ));
            }
        }
    }

    let grants: HashSet<String> = inventory
        .db
        .unexpired_upload_grant_oids(now)
        .await
        .map_err(|err| HfError::Internal(anyhow::anyhow!("listing upload grants: {err}")))?
        .into_iter()
        .collect();

    let all_oids: BTreeSet<String> = disk_sizes
        .keys()
        .cloned()
        .chain(inventory.objects.keys().cloned())
        .collect();
    for oid in all_oids {
        if inventory.refs_by_oid.contains_key(&oid) {
            report.skipped.referenced_database += 1;
            continue;
        }
        if git_referenced.contains(&oid) {
            report.skipped.referenced_git += 1;
            continue;
        }
        if grants.contains(&oid) {
            report.skipped.upload_grants += 1;
            continue;
        }
        let row = inventory.objects.get(&oid);
        let size = disk_sizes.get(&oid).copied().unwrap_or_else(|| {
            row.and_then(|row| u64::try_from(row.size).ok())
                .unwrap_or(0)
        });
        let reason = if disk_sizes.contains_key(&oid) && row.is_none() {
            "disk-without-database-row"
        } else {
            "database-row-without-references"
        };
        let parsed = Oid::from_hex(&oid).map_err(|err| {
            HfError::Internal(anyhow::anyhow!(
                "database contains invalid oid {oid}: {err}"
            ))
        })?;
        let blob_path = inventory.store.path(&parsed);
        let age = match object_age(&blob_path, row, now).await {
            Ok(Some(age)) => age,
            Ok(None) | Err(_) => {
                report.skipped.unknown_age += 1;
                continue;
            }
        };
        if age < grace {
            report.skipped.young += 1;
            continue;
        }
        let candidate = LfsCandidate {
            oid,
            size,
            reason: reason.to_owned(),
            age_secs: age,
        };
        if blockers.is_empty() {
            report.lfs_candidate_bytes = report.lfs_candidate_bytes.saturating_add(size);
            report.lfs_candidates.push(candidate);
        } else {
            report.deferred_lfs_bytes = report.deferred_lfs_bytes.saturating_add(size);
            report.deferred_lfs.push(candidate);
        }
    }

    // Xet staging: everything under `xet/tmp` and `xet/repos/*/tmp`.
    for root in xet_staging_roots(&inventory.data_dir).await? {
        for (path, bytes, age) in staging_files(&root).await? {
            let candidate = XetCandidate {
                path: relative_path(&inventory.data_dir, &path),
                bytes,
                age_secs: age,
            };
            if age < grace {
                report.skipped.young += 1;
                continue;
            }
            if blockers.is_empty() {
                report.xet_staging_bytes = report.xet_staging_bytes.saturating_add(bytes);
                report.xet_staging.push(candidate);
            } else {
                report.deferred_xet_staging_bytes =
                    report.deferred_xet_staging_bytes.saturating_add(bytes);
                report.deferred_xet_staging.push(candidate);
            }
        }
    }

    report.blockers = blockers;
    report
        .blockers
        .sort_by(|a, b| (&a.code, &a.repo, &a.detail).cmp(&(&b.code, &b.repo, &b.detail)));
    report.active_jobs.sort_by_key(|job| job.id);
    report.lfs_candidates.sort_by(|a, b| a.oid.cmp(&b.oid));
    report.deferred_lfs.sort_by(|a, b| a.oid.cmp(&b.oid));
    report.xet_staging.sort_by(|a, b| a.path.cmp(&b.path));
    report
        .deferred_xet_staging
        .sort_by(|a, b| a.path.cmp(&b.path));
    report.safe = report.blockers.is_empty();
    Ok(report)
}

fn io_error(err: io::Error) -> HfError {
    HfError::Internal(anyhow::anyhow!(err))
}

async fn sha256_file(path: &Path) -> io::Result<String> {
    let mut file = tokio::fs::File::open(path).await?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; 1024 * 1024];
    loop {
        let read = file.read(&mut buffer).await?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(hex::encode(hasher.finalize()))
}

/// Conservative age of an object: the smaller of its row age and file age.
async fn object_age(path: &Path, row: Option<&LfsObject>, now: i64) -> io::Result<Option<i64>> {
    let mut ages: Vec<i64> = Vec::new();
    if let Some(row) = row {
        ages.push(now.saturating_sub(row.created_at).max(0));
    }
    match tokio::fs::metadata(path).await {
        Ok(meta) => match meta.modified() {
            Ok(modified) => {
                if let Ok(duration) = modified.duration_since(UNIX_EPOCH) {
                    let at = i64::try_from(duration.as_secs()).unwrap_or(i64::MAX);
                    ages.push(now.saturating_sub(at).max(0));
                }
            }
            Err(err) => {
                if ages.is_empty() {
                    return Err(err);
                }
            }
        },
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            if ages.is_empty() {
                return Ok(None);
            }
        }
        Err(err) => return Err(err),
    }
    Ok(ages.into_iter().min())
}

async fn xet_staging_roots(data_dir: &Path) -> Result<Vec<PathBuf>, HfError> {
    let mut roots = vec![data_dir.join("xet").join("tmp")];
    let repos = data_dir.join("xet").join("repos");
    let mut entries = match tokio::fs::read_dir(&repos).await {
        Ok(entries) => entries,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(roots),
        Err(err) => return Err(io_error(err)),
    };
    while let Some(entry) = entries.next_entry().await.map_err(io_error)? {
        if entry.file_type().await.map_err(io_error)?.is_dir() {
            roots.push(entry.path().join("tmp"));
        }
    }
    Ok(roots)
}

async fn staging_files(root: &Path) -> Result<Vec<(PathBuf, u64, i64)>, HfError> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let mut entries = match tokio::fs::read_dir(&dir).await {
            Ok(entries) => entries,
            Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
            Err(err) => return Err(io_error(err)),
        };
        while let Some(entry) = entries.next_entry().await.map_err(io_error)? {
            let file_type = entry.file_type().await.map_err(io_error)?;
            if file_type.is_dir() {
                stack.push(entry.path());
                continue;
            }
            if !file_type.is_file() {
                continue;
            }
            let meta = entry.metadata().await.map_err(io_error)?;
            let age = meta
                .modified()
                .ok()
                .and_then(|modified| modified.duration_since(UNIX_EPOCH).ok())
                .and_then(|duration| i64::try_from(duration.as_secs()).ok())
                .map(|at| meltingface_db::now().saturating_sub(at).max(0))
                .unwrap_or(0);
            out.push((entry.path(), meta.len(), age));
        }
    }
    Ok(out)
}

fn relative_path(base: &Path, path: &Path) -> String {
    path.strip_prefix(base)
        .unwrap_or(path)
        .components()
        .map(|component| component.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/")
}

/// Read-only helper used by tests and callers that want the job view.
pub fn job_is_active(job: &Job) -> bool {
    matches!(job.state.as_str(), "queued" | "running")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Hub;
    use meltingface_core::{RepoId, RepoType};
    use meltingface_git::{RefExpect, Signature};
    use meltingface_store::LfsPointer;

    fn config(dir: &Path) -> Config {
        Config {
            data_dir: dir.to_path_buf(),
            ..Config::default()
        }
    }

    async fn store_bytes(hub: &Hub, bytes: &[u8]) -> Oid {
        let oid = Oid::from_bytes(&Sha256::digest(bytes)).expect("oid");
        let chunk = bytes.to_vec();
        let stream: meltingface_store::ByteStream = Box::pin(futures::stream::once(async move {
            Ok(bytes::Bytes::from(chunk))
        }));
        let expected = (oid.clone(), bytes.len() as u64);
        let (stored, _) = hub
            .store
            .put_stream(Some(expected), stream)
            .await
            .expect("put");
        assert_eq!(stored, oid);
        oid
    }

    #[tokio::test]
    async fn fsck_reports_present_and_missing_objects() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = config(dir.path());
        let hub = Hub::open(&cfg).await.expect("hub");
        let id = RepoId::parse("acme/demo").expect("repo id");
        let repo = hub
            .create_repo(None, RepoType::Model, &id, false, "main")
            .await
            .expect("repo");
        let present = store_bytes(&hub, b"present bytes").await;
        hub.db
            .upsert_lfs_object(present.as_str(), 13)
            .await
            .expect("row");
        hub.db
            .mark_lfs_ref(&repo.id, present.as_str())
            .await
            .expect("ref");

        let missing = Oid::from_bytes(&Sha256::digest(b"gone bytes")).expect("oid");
        hub.db
            .upsert_lfs_object(missing.as_str(), 10)
            .await
            .expect("row");
        hub.db
            .mark_lfs_ref(&repo.id, missing.as_str())
            .await
            .expect("ref");

        let git = hub.open_git(&repo).expect("git");
        let signature = Signature::now("Test", "test@example.com");
        let mut builder = git.commit_builder(None);
        builder
            .put_lfs("present.bin", &LfsPointer::new(present.clone(), 13))
            .expect("put present");
        builder
            .put_lfs("missing.bin", &LfsPointer::new(missing.clone(), 10))
            .expect("put missing");
        builder
            .commit(
                signature.clone(),
                signature,
                "lfs files",
                "main",
                RefExpect::CurrentTip,
            )
            .await
            .expect("commit");
        hub.db.close().await;
        drop(hub);

        let report = fsck(
            &cfg,
            &FsckOptions {
                verify: HashVerify::All,
            },
        )
        .await
        .expect("fsck");
        assert!(!report.is_ok(), "{report:?}");
        assert_eq!(report.pointers.present, 1);
        assert_eq!(report.pointers.missing, 1);
        assert!(report
            .issues
            .iter()
            .any(|issue| issue.code == "missing-lfs-object"));
        assert_eq!(report.blobs.hash_mismatches, 0);
    }

    #[tokio::test]
    async fn gc_is_safe_without_references_after_grace() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = config(dir.path());
        let hub = Hub::open(&cfg).await.expect("hub");
        let orphan = store_bytes(&hub, b"orphan").await;
        let staging = dir
            .path()
            .join("xet/repos/11111111-2222-3333-4444-555555555555/tmp");
        tokio::fs::create_dir_all(&staging).await.expect("staging");
        tokio::fs::write(staging.join("shard-1"), b"partial")
            .await
            .expect("write");
        hub.db.close().await;
        drop(hub);

        let report = gc_report(&cfg, &GcOptions { grace_secs: 0 })
            .await
            .expect("gc");
        assert!(report.safe, "{report:?}");
        assert!(report
            .lfs_candidates
            .iter()
            .any(|c| c.oid == orphan.as_str()));
        assert_eq!(report.xet_staging.len(), 1);
        assert_eq!(report.lfs_candidate_bytes, 6);
    }

    #[tokio::test]
    async fn gc_respects_grants_jobs_and_references() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = config(dir.path());
        let hub = Hub::open(&cfg).await.expect("hub");
        let id = RepoId::parse("acme/demo").expect("repo id");
        let repo = hub
            .create_repo(None, RepoType::Model, &id, false, "main")
            .await
            .expect("repo");
        let referenced = store_bytes(&hub, b"referenced").await;
        hub.db
            .upsert_lfs_object(referenced.as_str(), 10)
            .await
            .expect("row");
        hub.db
            .mark_lfs_ref(&repo.id, referenced.as_str())
            .await
            .expect("ref");
        let granted = store_bytes(&hub, b"granted").await;
        hub.db
            .upsert_lfs_object(granted.as_str(), 7)
            .await
            .expect("row");
        hub.db
            .record_upload_grant(&repo.id, granted.as_str(), 7, now() + 3600)
            .await
            .expect("grant");
        hub.db.close().await;
        drop(hub);

        let report = gc_report(&cfg, &GcOptions { grace_secs: 0 })
            .await
            .expect("gc");
        assert!(report.safe, "{report:?}");
        assert!(report.lfs_candidates.is_empty(), "{report:?}");
        assert_eq!(report.skipped.referenced_database, 1);
        assert_eq!(report.skipped.upload_grants, 1);

        let hub = Hub::open(&cfg).await.expect("hub");
        hub.db
            .enqueue_job("mirror_sync", "{}", None, None)
            .await
            .expect("job");
        hub.db.close().await;
        drop(hub);
        let report = gc_report(&cfg, &GcOptions { grace_secs: 0 })
            .await
            .expect("gc");
        assert!(!report.safe);
        assert!(!report.active_jobs.is_empty());
        assert!(report.lfs_candidates.is_empty());
    }

    fn now() -> i64 {
        meltingface_db::now()
    }
}
