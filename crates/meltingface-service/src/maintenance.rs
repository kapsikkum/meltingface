//! Read-only storage maintenance: `melt fsck` and `melt gc`.
//!
//! Inspect a stopped data directory. SQLite is opened immutable after checking
//! for sidecars. GC reports candidates only; it never updates persistent state.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::io;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::UNIX_EPOCH;

use meltingface_core::{Config, HfError};
use meltingface_db::{Db, LfsObject, Mirror, Repo};
use meltingface_git::GitRepo;
use meltingface_mirror::MirrorFilter;
use meltingface_store::{FsBlobStore, Oid};
use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;

use crate::storage_path as paths;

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
    /// Historical-only oid missing under the mirror tip-download policy.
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
    /// Age in seconds since the newest recorded verification, creation or file mtime.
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
    /// Protected by an unexpired upload grant or quota reservation.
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
        crate::storage_backend::require_local(&cfg.data_dir, Some(cfg))?;
        if !paths::directory(&cfg.data_dir).map_err(io_error)? {
            return Err(io_error(paths::invalid(
                "the data directory does not exist",
            )));
        }
        let db_path = match &cfg.db_url {
            Some(url) => sqlx::sqlite::SqliteConnectOptions::from_str(url)
                .map_err(|err| HfError::Internal(anyhow::anyhow!("invalid SQLite URL: {err}")))?
                .get_filename()
                .to_path_buf(),
            None => cfg.data_dir.join(crate::backup::DB_FILE),
        };
        paths::offline_database(&db_path).map_err(io_error)?;
        let db = Db::connect_read_only(&db_path).await.map_err(|err| {
            HfError::Internal(anyhow::anyhow!(
                "opening {} read-only: {err}",
                db_path.display()
            ))
        })?;
        let integrity: String = sqlx::query_scalar("PRAGMA quick_check")
            .fetch_one(db.read_pool())
            .await
            .map_err(anyhow::Error::from)?;
        if integrity != "ok"
            || sqlx::query("PRAGMA foreign_key_check")
                .fetch_optional(db.read_pool())
                .await
                .map_err(anyhow::Error::from)?
                .is_some()
        {
            return Err(HfError::Internal(anyhow::anyhow!(
                "SQLite integrity or foreign key check failed: {integrity}"
            )));
        }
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

    fn open_git(&self, repo: &Repo) -> Result<Option<GitRepo>, HfError> {
        if !crate::xet::valid_repo_id(&repo.id) {
            return Err(io_error(paths::invalid(format!(
                "invalid repo directory id {:?}",
                repo.id
            ))));
        }
        let path = self.data_dir.join("repos").join(format!("{}.git", repo.id));
        if !paths::directory(&path).map_err(io_error)? {
            return Ok(None);
        }
        paths::check_git_layout(&path).map_err(io_error)?;
        GitRepo::open(path).map(Some)
    }

    fn disk_repo_ids(&self) -> io::Result<BTreeSet<String>> {
        let root = self.data_dir.join("repos");
        if !paths::directory(&root)? {
            return Err(paths::invalid("the repos directory is missing"));
        }
        std::fs::read_dir(&root)?
            .map(|entry| {
                let entry = entry?;
                let name = entry.file_name();
                match name.to_str().and_then(|name| name.strip_suffix(".git")) {
                    Some(id) if crate::xet::valid_repo_id(id) && entry.file_type()?.is_dir() => {
                        Ok(id.to_owned())
                    }
                    _ => Err(paths::invalid(format!(
                        "unexpected entry in repos: {}",
                        entry.path().display()
                    ))),
                }
            })
            .collect()
    }

    fn disk_blobs(&self) -> io::Result<BTreeMap<Oid, std::fs::Metadata>> {
        let root = self.data_dir.join("blobs/sha256");
        let mut blobs = BTreeMap::new();
        if !paths::directory(&root)? {
            return Ok(blobs);
        }
        for ab in std::fs::read_dir(&root)? {
            let ab = ab?;
            check_fanout(&ab)?;
            for cd in std::fs::read_dir(ab.path())? {
                let cd = cd?;
                check_fanout(&cd)?;
                for file in std::fs::read_dir(cd.path())? {
                    let file = file?;
                    let name = file.file_name();
                    let oid = Oid::from_hex(name.to_str().unwrap_or("")).map_err(|_| {
                        paths::invalid(format!("invalid blob path {}", file.path().display()))
                    })?;
                    if !file.file_type()?.is_file() || self.store.path(&oid) != file.path() {
                        return Err(paths::invalid(format!(
                            "nonregular or misfiled blob {}",
                            file.path().display()
                        )));
                    }
                    blobs.insert(oid, file.metadata()?);
                }
            }
        }
        Ok(blobs)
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
    let disk_repo_ids = inventory.disk_repo_ids().map_err(io_error)?;
    let disk_blobs = inventory.disk_blobs().map_err(io_error)?;
    let grants = inventory
        .db
        .unexpired_upload_grant_oids(report.generated_at)
        .await
        .map_err(|err| HfError::Internal(anyhow::anyhow!("listing upload grants: {err}")))?
        .into_iter()
        .collect::<HashSet<_>>();
    let mut seen_pointer_oids: BTreeSet<String> = BTreeSet::new();

    for repo in &inventory.repos {
        let full_id = repo.full_id();
        let git = match inventory.open_git(repo) {
            Ok(Some(git)) => {
                report.repositories.git_directories += 1;
                git
            }
            Ok(None) => {
                report.repositories.missing_git_directories += 1;
                issue(
                    Severity::Error,
                    "missing-git-directory",
                    Some(full_id.as_str()),
                    None,
                    None,
                    format!("repos/{}.git does not exist", repo.id),
                );
                continue;
            }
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
                Severity::Error,
                "unreadable-ref-or-object",
                Some(full_id.as_str()),
                None,
                None,
                error.clone(),
            );
        }

        let mirror = inventory.mirrors.get(&repo.id);
        let filter = mirror.and_then(|mirror| match strict_filter(mirror) {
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
        });
        if mirror.map(|mirror| mirror.id) != repo.mirror_id {
            issue(
                Severity::Error,
                "inconsistent-mirror-link",
                Some(full_id.as_str()),
                None,
                None,
                "repository and mirror disagree".into(),
            );
        }
        let repo_refs = inventory.refs_by_repo.get(&repo.id);
        let mut history_oids: BTreeSet<&str> = BTreeSet::new();
        let mut declared_sizes = BTreeMap::new();

        for pointer in &scan.pointers {
            let oid = pointer.oid.as_str();
            history_oids.insert(oid);
            if seen_pointer_oids.insert(oid.to_owned()) {
                report.pointers.unique += 1;
            }
            let parsed = Oid::from_hex(oid).map_err(anyhow::Error::from)?;
            let referenced = repo_refs.is_some_and(|oids| oids.contains(oid));
            let tip_paths = scan.tip_paths.get(&parsed);
            let filtered = filter
                .as_ref()
                .zip(tip_paths)
                .is_some_and(|(filter, paths)| paths.iter().all(|path| !filter.accepts(path)));
            let historical_mirror = mirror.is_some()
                && tip_paths.is_none()
                && scan.errors.is_empty()
                && !scan.truncated;
            let first_path = pointer.paths.first().map(String::as_str);
            if declared_sizes
                .insert(oid, pointer.size)
                .is_some_and(|size| size != pointer.size)
            {
                issue(
                    Severity::Error,
                    "conflicting-pointer-size",
                    Some(full_id.as_str()),
                    first_path,
                    Some(oid),
                    "reachable pointers disagree on size".into(),
                );
            }
            if let Some(meta) = disk_blobs.get(&parsed) {
                report.pointers.present += 1;
                if !referenced && !filtered && !historical_mirror {
                    report.pointers.unrecorded += 1;
                    issue(
                        Severity::Warning,
                        "pointer-without-database-ref",
                        Some(full_id.as_str()),
                        first_path,
                        Some(oid),
                        "repo_lfs_refs does not authorize this LFS download".into(),
                    );
                }
                if pointer.size != meta.len() {
                    report.blobs.size_mismatches += 1;
                    issue(
                        Severity::Error,
                        "pointer-size-mismatch",
                        Some(full_id.as_str()),
                        first_path,
                        Some(oid),
                        format!(
                            "pointer declares {} bytes, stored blob is {} bytes",
                            pointer.size,
                            meta.len()
                        ),
                    );
                }
            } else if referenced || (!filtered && !historical_mirror) {
                report.pointers.missing += 1;
                issue(
                    Severity::Error,
                    "missing-lfs-object",
                    Some(full_id.as_str()),
                    first_path,
                    Some(oid),
                    "reachable LFS object is absent".into(),
                );
            } else if filtered {
                report.pointers.filtered += 1;
                issue(
                    Severity::Info,
                    "filtered",
                    Some(full_id.as_str()),
                    first_path,
                    Some(oid),
                    "all published tip paths are excluded by the mirror filter".into(),
                );
            } else {
                report.pointers.not_mirrored += 1;
                issue(
                    Severity::Info,
                    "not-mirrored",
                    Some(full_id.as_str()),
                    first_path,
                    Some(oid),
                    "historical-only LFS object; mirrors download from tips only".into(),
                );
            }
        }

        if !scan.truncated && scan.errors.is_empty() {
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

    let stride = match options.verify {
        HashVerify::None => None,
        HashVerify::All => Some(1),
        HashVerify::Sample(limit) => Some(disk_blobs.len().div_ceil(limit.max(1)).max(1)),
    };
    for (index, (oid, meta)) in disk_blobs.iter().enumerate() {
        let path = inventory.store.path(oid);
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

        if stride.is_some_and(|stride| index % stride == 0) {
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
        if !disk_blobs.contains_key(&parsed) {
            let referenced = inventory.refs_by_oid.contains_key(oid) || grants.contains(oid);
            if referenced {
                report.blobs.missing_files += 1;
                issue(
                    Severity::Error,
                    "missing-blob-file",
                    None,
                    None,
                    Some(oid.as_str()),
                    "blob is missing despite a repository reference or active upload grant"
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
    let grace = options.grace_secs.max(DEFAULT_GRACE_SECS);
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
    let disk_repo_ids = inventory.disk_repo_ids().map_err(io_error)?;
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
        if inventory.mirrors.get(&repo.id).map(|mirror| mirror.id) != repo.mirror_id {
            blocker(
                "inconsistent-mirror-link",
                Some(full_id.as_str()),
                "repository and mirror disagree".into(),
            );
        }
        let git = match inventory.open_git(repo) {
            Ok(Some(git)) => git,
            Ok(None) => {
                blocker(
                    "missing-git-directory",
                    Some(full_id.as_str()),
                    format!("repos/{}.git does not exist", repo.id),
                );
                continue;
            }
            Err(err) => {
                blocker(
                    "unreadable-git-repository",
                    Some(full_id.as_str()),
                    err.to_string(),
                );
                continue;
            }
        };
        match git.lfs_pointers_in_history().await {
            Ok(scan) => {
                if scan.truncated {
                    blocker(
                        "history-truncated",
                        Some(full_id.as_str()),
                        "history walk hit the commit cap; reachability is incomplete".to_owned(),
                    );
                }
                for name in &scan.uncertain_refs {
                    blocker(
                        "uncertain-ref",
                        Some(full_id.as_str()),
                        format!("non-public or detached ref {name:?}"),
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
        match git.stored_pointer_oids().await {
            Ok(oids) => git_referenced.extend(oids.into_iter().map(|oid| oid.as_str().to_owned())),
            Err(err) => blocker(
                "stored-object-scan-error",
                Some(full_id.as_str()),
                err.to_string(),
            ),
        }
    }
    for mirror in inventory
        .mirrors
        .values()
        .filter(|mirror| mirror.state == "syncing")
    {
        blocker(
            "mirror-syncing",
            None,
            format!("mirror {} is marked syncing", mirror.id),
        );
    }
    let disk_blobs = inventory.disk_blobs().map_err(io_error)?;

    let grants: HashSet<String> = inventory
        .db
        .unexpired_upload_grant_oids(now)
        .await
        .map_err(|err| HfError::Internal(anyhow::anyhow!("listing upload grants: {err}")))?
        .into_iter()
        .collect();

    let reservations: HashSet<String> = inventory
        .db
        .quota_reserved_oids(now)
        .await
        .map_err(|err| HfError::Internal(anyhow::anyhow!("listing quota reservations: {err}")))?
        .into_iter()
        .collect();

    for (parsed, meta) in &disk_blobs {
        let oid = parsed.as_str();
        if inventory.refs_by_oid.contains_key(oid) {
            report.skipped.referenced_database += 1;
            continue;
        }
        if git_referenced.contains(oid) {
            report.skipped.referenced_git += 1;
            continue;
        }
        if grants.contains(oid) || reservations.contains(oid) {
            report.skipped.upload_grants += 1;
            continue;
        }
        let row = inventory.objects.get(oid);
        let size = meta.len();
        let reason = if row.is_none() {
            "disk-without-database-row"
        } else {
            "database-row-without-references"
        };
        let Some(mut age) = file_age(meta, now) else {
            report.skipped.unknown_age += 1;
            continue;
        };
        if let Some(row) = row {
            let last_seen = row
                .verified_at
                .unwrap_or(row.created_at)
                .max(row.created_at);
            let Some(row_age) = age_at(last_seen, now) else {
                report.skipped.unknown_age += 1;
                continue;
            };
            age = age.min(row_age);
        }
        if age < grace {
            report.skipped.young += 1;
            continue;
        }
        let candidate = LfsCandidate {
            oid: oid.to_owned(),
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

    for root in xet_staging_roots(&inventory.data_dir).map_err(io_error)? {
        for entry in std::fs::read_dir(root).map_err(io_error)? {
            let entry = entry.map_err(io_error)?;
            if !entry.file_type().map_err(io_error)?.is_file()
                || !is_xet_stage_name(&entry.file_name())
            {
                report.notes.push(format!(
                    "retaining unrecognized Xet staging entry {:?}",
                    entry.path()
                ));
                continue;
            }
            let meta = entry.metadata().map_err(io_error)?;
            let Some(age) = file_age(&meta, now) else {
                report.skipped.unknown_age += 1;
                continue;
            };
            if age < grace {
                report.skipped.young += 1;
                continue;
            }
            let candidate = XetCandidate {
                path: relative_path(&inventory.data_dir, &entry.path()),
                bytes: meta.len(),
                age_secs: age,
            };
            if blockers.is_empty() {
                report.xet_staging_bytes = report.xet_staging_bytes.saturating_add(candidate.bytes);
                report.xet_staging.push(candidate);
            } else {
                report.deferred_xet_staging_bytes = report
                    .deferred_xet_staging_bytes
                    .saturating_add(candidate.bytes);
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

fn check_fanout(entry: &std::fs::DirEntry) -> io::Result<()> {
    let name = entry.file_name();
    let name = name.as_encoded_bytes();
    if !entry.file_type()?.is_dir()
        || name.len() != 2
        || !name
            .iter()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(b))
    {
        return Err(paths::invalid(format!(
            "invalid blob fanout {}",
            entry.path().display()
        )));
    }
    Ok(())
}

fn strict_filter(mirror: &Mirror) -> anyhow::Result<MirrorFilter> {
    let include: Vec<String> = serde_json::from_str(&mirror.include_globs)?;
    let exclude: Vec<String> = serde_json::from_str(&mirror.exclude_globs)?;
    Ok(MirrorFilter::new(&include, &exclude)?)
}

fn age_at(at: i64, now: i64) -> Option<i64> {
    (0..=now).contains(&at).then(|| now - at)
}

fn file_age(meta: &std::fs::Metadata, now: i64) -> Option<i64> {
    let timestamp = i64::try_from(
        meta.modified()
            .ok()?
            .duration_since(UNIX_EPOCH)
            .ok()?
            .as_secs(),
    )
    .ok()?;
    age_at(timestamp, now)
}

fn is_xet_stage_name(name: &std::ffi::OsStr) -> bool {
    let Some((label, suffix)) = name.to_str().and_then(|name| name.split_once('-')) else {
        return false;
    };
    matches!(label, "xorb" | "shard" | "manifest")
        && uuid::Uuid::parse_str(suffix)
            .is_ok_and(|id| id.get_version_num() == 4 && id.to_string() == suffix)
}

fn xet_staging_roots(data_dir: &Path) -> io::Result<Vec<PathBuf>> {
    let xet = crate::xet::xet_root(data_dir);
    let mut roots = Vec::new();
    let legacy = xet.join("tmp");
    if paths::directory(&legacy)? {
        roots.push(legacy);
    }
    let repos = xet.join(crate::xet::REPO_DIR);
    if !paths::directory(&repos)? {
        return Ok(roots);
    }
    for entry in std::fs::read_dir(repos)? {
        let entry = entry?;
        if !entry
            .file_name()
            .to_str()
            .is_some_and(crate::xet::valid_repo_id)
        {
            continue;
        }
        let tmp = entry.path().join("tmp");
        if paths::directory(&tmp)? {
            roots.push(tmp);
        }
    }
    Ok(roots)
}

fn relative_path(base: &Path, path: &Path) -> String {
    path.strip_prefix(base)
        .unwrap_or(path)
        .components()
        .map(|component| component.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/")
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
        let staging = staging.join(format!("shard-{}", uuid::Uuid::new_v4()));
        std::fs::write(&staging, b"partial").expect("write");
        age_file(&staging);
        age_file(&FsBlobStore::blob_path(hub.data_dir(), &orphan));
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
        let orphan = store_bytes(&hub, b"deferred").await;
        age_file(&FsBlobStore::blob_path(hub.data_dir(), &orphan));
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
        assert_eq!(report.deferred_lfs[0].oid, orphan.as_str());
    }

    #[tokio::test]
    async fn history_respects_mirror_tip_paths_and_gc_marks_unreachable_objects() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config(dir.path());
        let hub = Hub::open(&cfg).await.unwrap();
        let id = RepoId::parse("mirrored").unwrap();
        let repo = hub
            .create_repo(None, RepoType::Model, &id, true, "main")
            .await
            .unwrap();
        let mut mirror = meltingface_db::NewMirror::new(
            &repo.id,
            "https://huggingface.co",
            "m/m",
            RepoType::Model,
        );
        mirror.include_globs = vec!["*.keep".into()];
        let mirror = hub.db.create_mirror(&mirror).await.unwrap();
        sqlx::query("UPDATE repos SET mirror_id = ? WHERE id = ?")
            .bind(mirror.id)
            .bind(&repo.id)
            .execute(hub.db.write_pool())
            .await
            .unwrap();
        hub.db.set_mirror_state(mirror.id, "error").await.unwrap();

        let git = hub.open_git(&repo).unwrap();
        let mut old = git.commit_builder(None);
        let filtered = LfsPointer::new(Oid::from_bytes(&[1; 32]).unwrap(), 1);
        let history = LfsPointer::new(Oid::from_bytes(&[2; 32]).unwrap(), 1);
        let missing = LfsPointer::new(Oid::from_bytes(&[3; 32]).unwrap(), 1);
        old.put_lfs("old.keep", &filtered).unwrap();
        old.put_lfs("history.keep", &history).unwrap();
        commit(old, "main").await;
        let mut tip = git.commit_builder(None);
        tip.delete_file("old.keep").unwrap();
        tip.delete_file("history.keep").unwrap();
        tip.put_lfs("excluded.bin", &filtered).unwrap();
        tip.put_lfs("wanted.keep", &missing).unwrap();
        let tip = commit(tip, "main").await;

        let retained = store_bytes(&hub, b"unreachable").await;
        age_file(&FsBlobStore::blob_path(hub.data_dir(), &retained));
        let mut off_branch = git.commit_builder(None);
        off_branch
            .put_lfs(
                "still-served-by-sha",
                &LfsPointer::new(retained.clone(), 11),
            )
            .unwrap();
        commit(off_branch, "discarded").await;
        git.delete_branch("discarded").await.unwrap();
        let orphan = store_bytes(&hub, b"orphan").await;
        age_file(&FsBlobStore::blob_path(hub.data_dir(), &orphan));
        let young = store_bytes(&hub, b"young").await;
        hub.db.close().await;
        drop(hub);

        let report = fsck(
            &cfg,
            &FsckOptions {
                verify: HashVerify::All,
            },
        )
        .await
        .unwrap();
        assert_eq!(report.pointers.filtered, 1, "{report:?}");
        assert_eq!(report.pointers.not_mirrored, 1, "{report:?}");
        assert_eq!(report.pointers.missing, 1, "{report:?}");
        let report = gc_report(&cfg, &GcOptions::default()).await.unwrap();
        assert!(report.safe, "{report:?}");
        assert_eq!(report.skipped.referenced_git, 1);
        assert_eq!(report.skipped.young, 1);
        assert_eq!(report.lfs_candidates[0].oid, orphan.as_str());
        assert_ne!(report.lfs_candidates[0].oid, young.as_str());

        let internal = git.path().join("refs/mirror-import");
        std::fs::create_dir(&internal).unwrap();
        std::fs::write(internal.join("0"), format!("{tip}\n")).unwrap();
        // An uncertain staging ref and a broken public ref both block reporting.
        std::fs::write(
            git.path().join("refs/heads/broken"),
            format!("{}\n", "f".repeat(40)),
        )
        .unwrap();
        let report = gc_report(&cfg, &GcOptions::default()).await.unwrap();
        assert!(!report.safe);
        assert!(report.lfs_candidates.is_empty());
        assert!(report.blockers.iter().any(|b| b.code == "uncertain-ref"));
        assert!(report
            .blockers
            .iter()
            .any(|b| b.code == "history-scan-error"));
        assert_eq!(report.deferred_lfs[0].oid, orphan.as_str());
    }

    async fn commit(builder: meltingface_git::CommitBuilder, branch: &str) -> String {
        let signature = Signature::now("Fixture", "fixture@example.com");
        builder
            .commit(
                signature.clone(),
                signature,
                "fixture",
                branch,
                RefExpect::CurrentTip,
            )
            .await
            .unwrap()
            .commit
    }

    #[tokio::test]
    async fn offline_inspection_does_not_create_state_and_rejects_wal_and_links() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let cfg = config(&data);
        assert!(fsck(&cfg, &FsckOptions::default()).await.is_err());
        assert!(gc_report(&cfg, &GcOptions::default()).await.is_err());
        assert!(!data.exists());
        let hub = Hub::open(&cfg).await.unwrap();
        assert!(fsck(&cfg, &FsckOptions::default())
            .await
            .unwrap_err()
            .to_string()
            .contains("sidecar"));
        hub.db.close().await;
        drop(hub);

        let db = data.join("meltingface.db");
        let before = std::fs::read(&db).unwrap();
        std::fs::remove_file(data.join("secret.key")).unwrap();
        std::fs::remove_dir(data.join("tmp")).unwrap();
        assert!(fsck(&cfg, &FsckOptions::default()).await.unwrap().is_ok());
        assert!(gc_report(&cfg, &GcOptions::default()).await.unwrap().safe);
        assert_eq!(std::fs::read(db).unwrap(), before);
        for name in [
            "secret.key",
            "tmp",
            "meltingface.db-wal",
            "meltingface.db-shm",
            "meltingface.db-journal",
        ] {
            assert!(!data.join(name).exists(), "{name} created by inspection");
        }

        #[cfg(unix)]
        {
            let outside = dir.path().join("outside");
            std::fs::create_dir(&outside).unwrap();
            std::os::unix::fs::symlink(outside, data.join("blobs/sha256/aa")).unwrap();
            assert!(fsck(&cfg, &FsckOptions::default()).await.is_err());
            assert!(gc_report(&cfg, &GcOptions::default()).await.is_err());
            let link = dir.path().join("link");
            std::os::unix::fs::symlink(&data, &link).unwrap();
            assert!(fsck(&config(&link), &FsckOptions::default())
                .await
                .unwrap_err()
                .to_string()
                .contains("symlink"));
        }
    }

    fn age_file(path: &Path) {
        let file = std::fs::File::open(path).expect("file");
        file.set_times(
            std::fs::FileTimes::new().set_modified(UNIX_EPOCH + std::time::Duration::from_secs(1)),
        )
        .expect("set mtime");
    }

    fn now() -> i64 {
        meltingface_db::now()
    }
}
