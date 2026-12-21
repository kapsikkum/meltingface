//! Repository handle and the read-side operations the Hub API needs.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use gix::hash::ObjectId;
use gix::objs::tree::EntryKind as GitEntryKind;
use meltingface_core::HfError;
use meltingface_store::{LfsPointer, MAX_POINTER_LEN};

use crate::error::{gix_error, internal, join_error};
use crate::refs;
use crate::SERVER_EMAIL;
use crate::SERVER_NAME;

/// Kind of an entry inside a git tree.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntryKind {
    /// Regular file (executable or not).
    File,
    /// Directory.
    Directory,
    /// Symbolic link.
    Symlink,
    /// Submodule reference (a commit id, not a blob).
    Submodule,
}

/// One entry returned by [`GitRepo::list_tree`] or [`GitRepo::get_entry`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TreeEntry {
    /// Full path from the repository root, `/`-separated.
    pub path: String,
    /// What the entry is.
    pub kind: EntryKind,
    /// Git object id (hex): blob for files and symlinks, tree for directories,
    /// commit for submodules.
    pub blob_oid: String,
    /// Blob size in bytes; `0` for directories and submodules.
    pub size: u64,
    /// Parsed LFS pointer when the blob is small enough and parses as one.
    pub lfs: Option<LfsPointer>,
}

/// A revision resolved to a commit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedRev {
    /// Hex commit id.
    pub commit: String,
    /// Full reference name the revision resolved through, if any.
    pub ref_name: Option<String>,
}

/// Branch, tag and pull-request references of a repository.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Refs {
    /// `(short branch name, commit hex)`, sorted by name.
    pub branches: Vec<(String, String)>,
    /// `(short tag name, peeled commit hex)`, sorted by name.
    pub tags: Vec<(String, String)>,
    /// `(full ref name like refs/pr/1, commit hex)`, sorted by name.
    pub pulls: Vec<(String, String)>,
}

/// One commit in [`GitRepo::log`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitInfo {
    /// Hex commit id.
    pub sha: String,
    /// Parent commit ids, newest first.
    pub parents: Vec<String>,
    /// Author name.
    pub author_name: String,
    /// Author email.
    pub author_email: String,
    /// Author time, seconds since the UNIX epoch.
    pub time: i64,
    /// First line of the commit message.
    pub title: String,
    /// Full commit message.
    pub message: String,
}

/// File-level difference between a commit and its first parent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileChange {
    Added(String),
    Modified(String),
    Deleted(String),
}

/// A bare or non-bare git repository.
///
/// Cloning the handle is cheap; every operation opens the repository in a
/// blocking task.
#[derive(Clone, Debug)]
pub struct GitRepo {
    path: Arc<PathBuf>,
    /// Only isolated mirror staging repositories may resolve commits reachable
    /// from the internal `refs/mirror-staging/*` namespace.
    allow_mirror_staging: bool,
}

impl GitRepo {
    /// Open an existing repository at `path`.
    ///
    /// Accepts a bare repository directory or a work tree directory containing
    /// `.git`. Parent directories are not searched. Does blocking I/O, but only
    /// reads the repository configuration.
    pub fn open(path: impl Into<PathBuf>) -> Result<Self, HfError> {
        let path = path.into();
        open_repo(path.as_path())?;
        Ok(Self {
            path: Arc::new(path),
            allow_mirror_staging: false,
        })
    }

    /// Open an isolated mirror staging repository.
    ///
    /// Identical to [`GitRepo::open`] except that commits reachable from
    /// `refs/mirror-staging/*` may be addressed while the staging refs still
    /// exist. Never use this for a served repository.
    pub fn open_mirror_staging(path: impl Into<PathBuf>) -> Result<Self, HfError> {
        let mut repo = Self::open(path)?;
        repo.allow_mirror_staging = true;
        Ok(repo)
    }

    /// Create a new bare repository with `default_branch` as `HEAD`.
    ///
    /// Configures the repository for server use:
    /// `receive.fsckObjects=true`, `uploadpack.allowFilter=true` and
    /// `http.receivepack=true`.
    pub async fn init_bare(
        path: impl Into<PathBuf>,
        default_branch: &str,
    ) -> Result<Self, HfError> {
        let path = path.into();
        let branch = default_branch.to_owned();
        tokio::task::spawn_blocking(move || init_bare_sync(path, branch))
            .await
            .map_err(join_error)?
    }

    /// Filesystem path of the repository.
    pub fn path(&self) -> &Path {
        self.path.as_path()
    }

    /// Run `f` against a freshly opened repository in a blocking task.
    pub(crate) async fn with_repo<T, F>(&self, f: F) -> Result<T, HfError>
    where
        F: FnOnce(&gix::Repository) -> Result<T, HfError> + Send + 'static,
        T: Send + 'static,
    {
        let path = Arc::clone(&self.path);
        tokio::task::spawn_blocking(move || {
            let repo = open_repo(path.as_path())?;
            f(&repo)
        })
        .await
        .map_err(join_error)?
    }

    /// Resolve `rev` to a commit.
    ///
    /// Accepted forms, in resolution order: a full 40 character commit id, a
    /// branch (`refs/heads/<rev>`, `/` allowed), a tag (`refs/tags/<rev>`,
    /// annotated tags are peeled), or an exact full reference name starting
    /// with `refs/`.
    ///
    /// A full object id is only accepted when the commit is reachable from a
    /// published reference (`refs/heads/*`, `refs/tags/*`, or `refs/pr/*`).
    /// Historical ancestors of published refs remain addressable; unreachable
    /// objects (for example a crashed import's leftovers) do not.
    ///
    /// Revisions that contain control characters, `..`, `@{`, `~`, `^`, start
    /// with `-`, or are otherwise malformed are rejected with
    /// [`HfError::RevisionNotFound`].
    pub async fn resolve_rev(&self, rev: &str) -> Result<ResolvedRev, HfError> {
        let rev = rev.to_owned();
        let allow_staging = self.allow_mirror_staging;
        self.with_repo(move |repo| resolve_rev_sync_with(repo, &rev, allow_staging))
            .await
    }

    /// Check an exact, repo-local commit pin against the published refs.
    ///
    /// The object must be a commit reachable from `refs/heads/*`,
    /// `refs/tags/*`, or `refs/pr/*`; no ref names, tag peeling, or arbitrary
    /// unreachable object lookups are accepted.
    pub async fn verify_commit_pin(&self, sha: &str) -> Result<(), HfError> {
        if !is_sha1_hex(sha) {
            return Err(HfError::RevisionNotFound);
        }
        let oid = ObjectId::from_hex(sha.as_bytes()).map_err(|_| HfError::RevisionNotFound)?;
        self.with_repo(move |repo| {
            let Some(header) = repo.try_find_header(oid).map_err(gix_error)? else {
                return Err(HfError::RevisionNotFound);
            };
            if header.kind() != gix::objs::Kind::Commit
                || !commit_is_reachable(repo, oid, false).unwrap_or(false)
            {
                return Err(HfError::RevisionNotFound);
            }
            Ok(())
        })
        .await
    }

    /// Resolve only the named branch, without revision syntax or tag fallback.
    /// Does blocking I/O, including opening the repo.
    pub fn read_branch_commit(path: &Path, name: &str) -> Result<Option<String>, HfError> {
        validate_short_name(name)?;
        let repo = open_repo(path)?;
        let full_name = format!("refs/heads/{name}");
        Ok(refs::ref_commit(&repo, &full_name)?.map(|oid| oid.to_string()))
    }

    /// List the tree of `rev` at `path`.
    ///
    /// `path` is `""` for the repository root. With `recursive` the whole
    /// subtree is walked depth-first in git tree order; otherwise only the
    /// direct children are returned. A `path` pointing at a file yields a
    /// single entry.
    pub async fn list_tree(
        &self,
        rev: &str,
        path: &str,
        recursive: bool,
    ) -> Result<Vec<TreeEntry>, HfError> {
        let rev = rev.to_owned();
        let path = path.to_owned();
        self.with_repo(move |repo| list_tree_sync(repo, &rev, &path, recursive))
            .await
    }

    /// List the tree at an already-resolved commit id.
    ///
    /// Callers must have obtained `commit` from [`GitRepo::resolve_rev`] or
    /// [`GitRepo::verify_commit_pin`] in this repository; this avoids a second
    /// reachability walk for the request path.
    pub async fn list_tree_at_commit(
        &self,
        commit: &str,
        path: &str,
        recursive: bool,
    ) -> Result<Vec<TreeEntry>, HfError> {
        let commit = commit.to_owned();
        let path = path.to_owned();
        self.with_repo(move |repo| list_tree_at_commit_sync(repo, &commit, &path, recursive))
            .await
    }

    /// Read regular file paths and blob IDs directly from an exact commit's trees.
    /// Does not resolve refs or open blobs. Returns an error, not a partial
    /// inventory, when paths are not UTF-8 or the tree exceeds the budget.
    ///
    /// The commit must be reachable from the published refs.
    pub async fn file_oids_at_commit(
        &self,
        sha: &str,
        max_entries: usize,
        max_path_bytes: usize,
    ) -> Result<BTreeMap<String, String>, HfError> {
        if !is_sha1_hex(sha) {
            return Err(HfError::RevisionNotFound);
        }
        let oid = ObjectId::from_hex(sha.as_bytes()).map_err(|_| HfError::RevisionNotFound)?;
        let allow_staging = self.allow_mirror_staging;
        self.with_repo(move |repo| {
            if !commit_is_reachable(repo, oid, allow_staging)? {
                return Err(HfError::RevisionNotFound);
            }
            file_oids_at_oid(repo, oid, max_entries, max_path_bytes)
        })
        .await
    }

    /// Like [`GitRepo::file_oids_at_commit`] for a commit already checked by
    /// [`GitRepo::verify_commit_pin`] or resolved from a published reference.
    pub async fn file_oids_at_verified_commit(
        &self,
        sha: &str,
        max_entries: usize,
        max_path_bytes: usize,
    ) -> Result<BTreeMap<String, String>, HfError> {
        if !is_sha1_hex(sha) {
            return Err(HfError::RevisionNotFound);
        }
        let oid = ObjectId::from_hex(sha.as_bytes()).map_err(|_| HfError::RevisionNotFound)?;
        self.with_repo(move |repo| file_oids_at_oid(repo, oid, max_entries, max_path_bytes))
            .await
    }

    /// Look up a single path in `rev`.
    pub async fn get_entry(&self, rev: &str, path: &str) -> Result<TreeEntry, HfError> {
        let rev = rev.to_owned();
        let path = path.to_owned();
        self.with_repo(move |repo| get_entry_sync(repo, &rev, &path))
            .await
    }

    /// Look up a single path at an already-resolved commit id.
    ///
    /// Callers must have verified `commit` through [`GitRepo::resolve_rev`] or
    /// [`GitRepo::verify_commit_pin`].
    pub async fn get_entry_at_commit(
        &self,
        commit: &str,
        path: &str,
    ) -> Result<TreeEntry, HfError> {
        let commit = commit.to_owned();
        let path = path.to_owned();
        self.with_repo(move |repo| get_entry_at_commit_sync(repo, &commit, &path))
            .await
    }

    /// Read a blob by its git object id.
    ///
    /// `max_bytes` rejects blobs that are larger than the given limit with
    /// [`HfError::BadRequest`]; `None` reads whatever is there.
    pub async fn read_blob(&self, oid: &str, max_bytes: Option<usize>) -> Result<Vec<u8>, HfError> {
        let oid = oid.to_owned();
        self.with_repo(move |repo| read_blob_sync(repo, &oid, max_bytes))
            .await
    }

    /// Branches, tags and pull-request refs.
    pub async fn list_refs(&self) -> Result<Refs, HfError> {
        self.with_repo(list_refs_sync).await
    }

    /// The branch `HEAD` points to, without the `refs/heads/` prefix.
    pub async fn default_branch(&self) -> Result<String, HfError> {
        self.with_repo(default_branch_sync).await
    }

    /// Create `refs/heads/<name>` at `start_sha`.
    ///
    /// Fails with [`HfError::Conflict`] when the branch already exists and
    /// with [`HfError::RevisionNotFound`] when `start_sha` is not a commit.
    pub async fn create_branch(&self, name: &str, start_sha: &str) -> Result<(), HfError> {
        self.create_branch_checked(name, start_sha, || Ok(())).await
    }

    /// Recheck write policy immediately before creating a branch.
    pub async fn create_branch_checked(
        &self,
        name: &str,
        start_sha: &str,
        before_publish: impl FnOnce() -> Result<(), HfError> + Send + 'static,
    ) -> Result<(), HfError> {
        let name = name.to_owned();
        let start = start_sha.to_owned();
        self.with_repo(move |repo| {
            validate_short_name(&name)?;
            let oid = lookup_commit(repo, &start)?;
            let full = format!("refs/heads/{name}");
            // gix treats "must not exist" as satisfied when the reference already
            // has the new value, so check first to report that as a conflict.
            if refs::ref_target(repo, &full)?.is_some() {
                return Err(HfError::Conflict(format!("branch {name} already exists")));
            }
            let signature = crate::Signature::now(SERVER_NAME, SERVER_EMAIL);
            before_publish()?;
            refs::update_ref(
                repo,
                &full,
                oid,
                refs::Expect::Create,
                &signature,
                "branch create",
            )
            .map_err(|err| exists_as_conflict(err, "branch", &name))
        })
        .await
    }

    /// Delete `refs/heads/<name>`.
    pub async fn delete_branch(&self, name: &str) -> Result<(), HfError> {
        self.delete_branch_checked(name, || Ok(())).await
    }

    /// Recheck write policy immediately before deleting a branch.
    pub async fn delete_branch_checked(
        &self,
        name: &str,
        before_publish: impl FnOnce() -> Result<(), HfError> + Send + 'static,
    ) -> Result<(), HfError> {
        let name = name.to_owned();
        self.with_repo(move |repo| {
            validate_short_name(&name).map_err(|_| HfError::EntryNotFound)?;
            let full = format!("refs/heads/{name}");
            let signature = crate::Signature::now(SERVER_NAME, SERVER_EMAIL);
            before_publish()?;
            refs::delete_ref(repo, &full, &signature)
        })
        .await
    }

    /// Create a lightweight tag `refs/tags/<name>` at `sha`.
    pub async fn create_tag(&self, name: &str, sha: &str) -> Result<(), HfError> {
        self.create_tag_checked(name, sha, || Ok(())).await
    }

    /// Recheck write policy immediately before creating a tag.
    pub async fn create_tag_checked(
        &self,
        name: &str,
        sha: &str,
        before_publish: impl FnOnce() -> Result<(), HfError> + Send + 'static,
    ) -> Result<(), HfError> {
        let name = name.to_owned();
        let sha = sha.to_owned();
        self.with_repo(move |repo| {
            validate_short_name(&name)?;
            let oid = lookup_commit(repo, &sha)?;
            let full = format!("refs/tags/{name}");
            // gix treats "must not exist" as satisfied when the reference already
            // has the new value, so check first to report that as a conflict.
            if refs::ref_target(repo, &full)?.is_some() {
                return Err(HfError::Conflict(format!("tag {name} already exists")));
            }
            let signature = crate::Signature::now(SERVER_NAME, SERVER_EMAIL);
            before_publish()?;
            refs::update_ref(
                repo,
                &full,
                oid,
                refs::Expect::Create,
                &signature,
                "tag create",
            )
            .map_err(|err| exists_as_conflict(err, "tag", &name))
        })
        .await
    }

    /// Delete `refs/tags/<name>`.
    pub async fn delete_tag(&self, name: &str) -> Result<(), HfError> {
        self.delete_tag_checked(name, || Ok(())).await
    }

    /// Recheck write policy immediately before deleting a tag.
    pub async fn delete_tag_checked(
        &self,
        name: &str,
        before_publish: impl FnOnce() -> Result<(), HfError> + Send + 'static,
    ) -> Result<(), HfError> {
        let name = name.to_owned();
        self.with_repo(move |repo| {
            validate_short_name(&name).map_err(|_| HfError::EntryNotFound)?;
            let full = format!("refs/tags/{name}");
            let signature = crate::Signature::now(SERVER_NAME, SERVER_EMAIL);
            before_publish()?;
            refs::delete_ref(repo, &full, &signature)
        })
        .await
    }

    /// First-parent commit log starting at `start_sha`.
    ///
    /// Skips the first `skip` commits and returns at most `limit` entries,
    /// newest first.
    pub async fn log(
        &self,
        start_sha: &str,
        skip: usize,
        limit: usize,
    ) -> Result<Vec<CommitInfo>, HfError> {
        let start = start_sha.to_owned();
        self.with_repo(move |repo| log_sync(repo, &start, skip, limit))
            .await
    }

    /// First-parent commit log starting at an already-resolved commit id.
    pub async fn log_from_commit(
        &self,
        commit: &str,
        skip: usize,
        limit: usize,
    ) -> Result<Vec<CommitInfo>, HfError> {
        let commit = commit.to_owned();
        self.with_repo(move |repo| {
            let oid = exact_commit_oid(repo, &commit)?;
            log_from_oid_sync(repo, oid, skip, limit)
        })
        .await
    }

    /// List up to `limit` changes without reading file contents. An initial
    /// commit is compared to the empty tree. Renames appear as add + delete.
    pub async fn changed_files(&self, sha: &str, limit: usize) -> Result<Vec<FileChange>, HfError> {
        let sha = sha.to_owned();
        self.with_repo(move |repo| {
            let oid = lookup_commit(repo, &sha)?;
            changed_files_at_oid_sync(repo, oid, limit)
        })
        .await
    }

    /// List changes for an already-resolved commit id.
    pub async fn changed_files_at_commit(
        &self,
        sha: &str,
        limit: usize,
    ) -> Result<Vec<FileChange>, HfError> {
        let sha = sha.to_owned();
        self.with_repo(move |repo| {
            let oid = exact_commit_oid(repo, &sha)?;
            changed_files_at_oid_sync(repo, oid, limit)
        })
        .await
    }

    /// Snapshot of every reference name and its raw target id.
    ///
    /// Used to diff the ref state before and after a `receive-pack` run.
    pub async fn snapshot_refs(&self) -> Result<BTreeMap<String, String>, HfError> {
        self.with_repo(|repo| {
            let mut out = BTreeMap::new();
            for (name, target) in refs::all_ref_targets(repo)? {
                if let Some(target) = target {
                    out.insert(name, target.to_string());
                }
            }
            Ok(out)
        })
        .await
    }

    /// The server-owned HEAD, including a detached HEAD from a local import.
    /// This is for recovery, not for resolving a caller-supplied revision.
    pub async fn trusted_head_commit(&self) -> Result<String, HfError> {
        self.with_repo(|repo| Ok(repo.head_commit().map_err(gix_error)?.id.to_string()))
            .await
    }

    /// Publish verified mirror tips under the repository's push lock and quota
    /// journal. Prepare the branch, tag, and symbolic HEAD edits together so a
    /// ref lock failure does not strand HEAD on an unpublished branch.
    pub async fn publish_mirror_refs(
        &self,
        updates: BTreeMap<String, String>,
        previous: BTreeMap<String, String>,
        default_ref: String,
    ) -> Result<(), HfError> {
        self.with_repo(move |repo| {
            use gix::refs::transaction::{PreviousValue, RefEdit};
            use gix::refs::{FullName, Target};

            let public =
                |name: &str| name.starts_with("refs/heads/") || name.starts_with("refs/tags/");
            let legacy = |name: &str| {
                name.starts_with("refs/mirror-staging/") || name.starts_with("refs/mirror-import/")
            };
            let expected = |sha: &str| {
                ObjectId::from_hex(sha.as_bytes())
                    .map(|id| PreviousValue::MustExistAndMatch(Target::Object(id)))
                    .map_err(gix_error)
            };
            let name = |name: &str| FullName::try_from(name.to_owned()).map_err(gix_error);
            if !default_ref.starts_with("refs/heads/") || !updates.contains_key(&default_ref) {
                return Err(internal("publish mirror refs", "missing default branch"));
            }
            let mut edits = Vec::new();
            for (reference, sha) in &updates {
                if !public(reference) || !is_sha1_hex(sha) {
                    return Err(internal("publish mirror refs", "invalid target"));
                }
                let oid = ObjectId::from_hex(sha.as_bytes()).map_err(gix_error)?;
                let header = repo.find_header(oid).map_err(gix_error)?;
                if reference.starts_with("refs/heads/") && header.kind() != gix::objs::Kind::Commit
                {
                    return Err(internal(
                        "publish mirror refs",
                        "branch target is not a commit",
                    ));
                }
                let old = match previous.get(reference) {
                    Some(old) => expected(old)?,
                    None => PreviousValue::MustNotExist,
                };
                edits.push(RefEdit::update(
                    name(reference)?,
                    oid,
                    old,
                    "publish mirror",
                ));
            }
            for (reference, target) in refs::all_ref_targets(repo)? {
                if legacy(&reference) {
                    edits.push(RefEdit::delete(name(&reference)?, PreviousValue::MustExist));
                } else if public(&reference) && !updates.contains_key(&reference) {
                    let old = match previous.get(&reference) {
                        Some(old) => expected(old)?,
                        None if target.is_none() => PreviousValue::MustExist,
                        None => {
                            return Err(internal("publish mirror refs", "ref snapshot changed"))
                        }
                    };
                    edits.push(RefEdit::delete(name(&reference)?, old));
                }
            }
            let head = name("HEAD")?;
            let default = Target::Symbolic(name(&default_ref)?);
            let current = repo.find_reference("HEAD").map_err(gix_error)?;
            if current.target() != default.to_ref() {
                edits.push(RefEdit::update(
                    head,
                    default,
                    PreviousValue::MustExistAndMatch(current.target().into_owned()),
                    "switch mirror default branch",
                ));
            }
            refs::with_signature(
                repo,
                edits,
                &crate::Signature::now(SERVER_NAME, SERVER_EMAIL),
            )
        })
        .await
    }

    /// Every LFS pointer in `rev`, as `(path, pointer)` in tree order.
    pub async fn lfs_pointers_at(&self, rev: &str) -> Result<Vec<(String, LfsPointer)>, HfError> {
        let rev = rev.to_owned();
        self.with_repo(move |repo| crate::lfs::pointers_at(repo, &rev))
            .await
    }

    /// Every LFS pointer at an already-resolved commit id.
    pub async fn lfs_pointers_at_commit(
        &self,
        commit: &str,
    ) -> Result<Vec<(String, LfsPointer)>, HfError> {
        let commit = commit.to_owned();
        self.with_repo(move |repo| crate::lfs::pointers_at_commit(repo, &commit))
            .await
    }

    /// LFS pointers that `new` adds or changes relative to `old`.
    ///
    /// `old` is `None` for an initial import, in which case every pointer in
    /// `new` is returned.
    pub async fn lfs_pointers_between(
        &self,
        old: Option<&str>,
        new: &str,
    ) -> Result<Vec<(String, LfsPointer)>, HfError> {
        let old = old.map(str::to_owned);
        let new = new.to_owned();
        self.with_repo(move |repo| crate::lfs::pointers_between(repo, old.as_deref(), &new))
            .await
    }

    /// Every LFS pointer reachable from every reference, including history.
    ///
    /// Mirrors only fetch the LFS objects referenced by their published tips,
    /// so this walks the whole commit graph reachable from the refs that are
    /// actually present. The result deduplicates by oid and carries every path
    /// that mentioned it; `truncated`/`errors` mean the scan is incomplete and
    /// callers must not draw safety conclusions from it.
    pub async fn lfs_pointers_in_history(&self) -> Result<crate::lfs::HistoryScan, HfError> {
        self.with_repo(crate::lfs::pointers_in_history).await
    }

    /// LFS oids in any locally stored Git blob, including unreachable objects.
    pub async fn stored_pointer_oids(
        &self,
    ) -> Result<std::collections::HashSet<meltingface_store::Oid>, HfError> {
        self.with_repo(crate::lfs::stored_pointer_oids).await
    }

    /// Create a commit builder on top of `parent` (`None` for an initial
    /// commit).
    pub fn commit_builder(&self, parent: Option<&str>) -> crate::CommitBuilder {
        crate::CommitBuilder::new(self.clone(), parent.map(str::to_owned))
    }
}

// ---------------------------------------------------------------------------
// Revision handling
// ---------------------------------------------------------------------------

/// Reject revision strings that cannot be a plain reference or commit id.
pub(crate) fn validate_rev(rev: &str) -> Result<(), HfError> {
    if rev.is_empty() || rev.len() > 1024 {
        return Err(HfError::RevisionNotFound);
    }
    if rev.starts_with('-') || rev.starts_with('/') || rev.ends_with('/') || rev.starts_with('.') {
        return Err(HfError::RevisionNotFound);
    }
    if rev.contains("..") || rev.contains("@{") || rev.contains('~') || rev.contains('^') {
        return Err(HfError::RevisionNotFound);
    }
    if rev
        .bytes()
        .any(|b| b < 0x20 || b == 0x7f || matches!(b, b' ' | b':' | b'?' | b'[' | b'\\' | b'*'))
    {
        return Err(HfError::RevisionNotFound);
    }
    Ok(())
}

/// Validate a branch or tag name that is about to be created or deleted.
///
/// Stricter than git: names must also be acceptable to [`resolve_rev`], so a
/// created ref can always be addressed again.
fn validate_short_name(name: &str) -> Result<(), HfError> {
    if name == "HEAD" {
        return Err(HfError::BadRequest("invalid ref name \"HEAD\"".into()));
    }
    validate_rev(name).map_err(|_| HfError::BadRequest(format!("invalid ref name {name:?}")))?;
    gix::refs::FullName::try_from(format!("refs/heads/{name}"))
        .map_err(|_| HfError::BadRequest(format!("invalid ref name {name:?}")))?;
    Ok(())
}

fn exists_as_conflict(err: HfError, what: &str, name: &str) -> HfError {
    match err {
        HfError::PreconditionFailed(_) => {
            HfError::Conflict(format!("{what} {name} already exists"))
        }
        other => other,
    }
}

/// Open a repository without consulting the environment or user and system
/// configuration, and wait for contended reference locks long enough for
/// concurrent writers to queue up instead of failing.
pub(crate) fn open_repo(path: &Path) -> Result<gix::Repository, HfError> {
    let options = gix::open::Options::isolated().config_overrides([
        "core.filesRefLockTimeout=10000",
        "core.packedRefsTimeout=10000",
    ]);
    gix::open_opts(path, options).map_err(gix_error)
}

fn is_sha1_hex(rev: &str) -> bool {
    rev.len() == 40 && rev.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Upper bound on commits visited while proving a raw revision is reachable.
pub const MAX_REACHABILITY_COMMITS: usize = 200_000;
/// Upper bound on all refs inspected for one reachability check, including hidden refs.
pub const MAX_REACHABILITY_REFS: usize = 100_000;
/// Wall-clock bound for one reachability check; exceeding either bound fails
/// closed instead of turning a metadata request into unbounded work.
const REACHABILITY_BUDGET: Duration = Duration::from_secs(10);
const MAX_TAG_DEPTH: usize = 64;
const MAX_REVISION_OBJECT_BYTES: u64 = 4 * 1024 * 1024;

fn public_ref_name(name: &str, allow_mirror_staging: bool) -> bool {
    name.starts_with("refs/heads/")
        || name.starts_with("refs/tags/")
        || name.starts_with("refs/pr/")
        || (allow_mirror_staging && name.starts_with("refs/mirror-staging/"))
}

/// Peel a ref target to a commit, rejecting a missing object rather than
/// silently treating the graph as smaller than it is.
fn ref_target_commit(
    repo: &gix::Repository,
    mut target: ObjectId,
    started: Instant,
) -> Result<Option<ObjectId>, HfError> {
    for _ in 0..=MAX_TAG_DEPTH {
        if started.elapsed() >= REACHABILITY_BUDGET {
            return Err(HfError::RevisionNotFound);
        }
        let Some(header) = repo.try_find_header(target).map_err(gix_error)? else {
            return Ok(None);
        };
        match header.kind() {
            gix::objs::Kind::Commit => return Ok(Some(target)),
            gix::objs::Kind::Tag if header.size() <= MAX_REVISION_OBJECT_BYTES => {
                let tag = repo.find_tag(target).map_err(gix_error)?;
                target = tag.target_id().map_err(gix_error)?.detach();
            }
            _ => return Ok(None),
        }
    }
    Ok(None)
}

/// Whether an allowed reference points directly at `oid` (without peeling).
fn raw_ref_target_exists(
    repo: &gix::Repository,
    oid: ObjectId,
    allow_mirror_staging: bool,
    started: Instant,
) -> Result<bool, HfError> {
    let platform = repo.references().map_err(gix_error)?;
    let iter = platform.all().map_err(gix_error)?;
    for (index, item) in iter.enumerate() {
        if index >= MAX_REACHABILITY_REFS || started.elapsed() >= REACHABILITY_BUDGET {
            return Err(HfError::RevisionNotFound);
        }
        let reference = item.map_err(gix_error)?;
        let name = reference.name().to_string();
        if !public_ref_name(&name, allow_mirror_staging) {
            continue;
        }
        if reference.target().try_id() == Some(&oid) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn commit_is_reachable(
    repo: &gix::Repository,
    target: ObjectId,
    allow_mirror_staging: bool,
) -> Result<bool, HfError> {
    let started = Instant::now();
    let mut queue: VecDeque<ObjectId> = VecDeque::new();
    let mut seen: HashSet<ObjectId> = HashSet::new();
    let platform = repo.references().map_err(gix_error)?;
    let iter = platform.all().map_err(gix_error)?;
    for (index, item) in iter.enumerate() {
        if index >= MAX_REACHABILITY_REFS || started.elapsed() >= REACHABILITY_BUDGET {
            return Err(HfError::RevisionNotFound);
        }
        let reference = item.map_err(gix_error)?;
        let name = reference.name().to_string();
        if !public_ref_name(&name, allow_mirror_staging) {
            continue;
        }
        // Published branches/tags/PRs are direct. Do not follow aliases into
        // an internal namespace or use pseudo-refs such as a detached HEAD.
        let Some(target_oid) = reference.target().try_id().map(ToOwned::to_owned) else {
            continue;
        };
        let Some(commit) = ref_target_commit(repo, target_oid, started)? else {
            continue;
        };
        if commit == target {
            return Ok(true);
        }
        if seen.insert(commit) {
            queue.push_back(commit);
        }
    }

    while let Some(oid) = queue.pop_front() {
        if started.elapsed() >= REACHABILITY_BUDGET {
            return Err(HfError::RevisionNotFound);
        }
        let Some(header) = repo.try_find_header(oid).map_err(gix_error)? else {
            continue;
        };
        if header.size() > MAX_REVISION_OBJECT_BYTES {
            return Err(HfError::RevisionNotFound);
        }
        let commit = repo.find_commit(oid).map_err(gix_error)?;
        for parent in commit.parent_ids().map(|id| id.detach()) {
            if started.elapsed() >= REACHABILITY_BUDGET {
                return Err(HfError::RevisionNotFound);
            }
            if parent == target {
                return Ok(true);
            }
            if seen.insert(parent) {
                if seen.len() > MAX_REACHABILITY_COMMITS {
                    return Err(HfError::RevisionNotFound);
                }
                queue.push_back(parent);
            }
        }
    }
    Ok(false)
}

fn reachable_object(
    repo: &gix::Repository,
    oid: ObjectId,
    allow_mirror_staging: bool,
) -> Result<Option<ObjectId>, HfError> {
    let started = Instant::now();
    let Some(header) = repo.try_find_header(oid).map_err(gix_error)? else {
        return Ok(None);
    };
    match header.kind() {
        gix::objs::Kind::Commit => {
            Ok(commit_is_reachable(repo, oid, allow_mirror_staging)?.then_some(oid))
        }
        gix::objs::Kind::Tag
            if raw_ref_target_exists(repo, oid, allow_mirror_staging, started)? =>
        {
            ref_target_commit(repo, oid, started)
        }
        _ => Ok(None),
    }
}

fn published_ref_commit(repo: &gix::Repository, name: &str) -> Result<Option<ObjectId>, HfError> {
    match refs::ref_target(repo, name)? {
        Some(oid) => ref_target_commit(repo, oid, Instant::now()),
        None => Ok(None),
    }
}

pub(crate) fn resolve_rev_sync(repo: &gix::Repository, rev: &str) -> Result<ResolvedRev, HfError> {
    resolve_rev_sync_with(repo, rev, false)
}

fn resolve_rev_sync_with(
    repo: &gix::Repository,
    rev: &str,
    allow_mirror_staging: bool,
) -> Result<ResolvedRev, HfError> {
    validate_rev(rev)?;

    if is_sha1_hex(rev) {
        if let Ok(oid) = ObjectId::from_hex(rev.as_bytes()) {
            if let Ok(Some(commit)) = reachable_object(repo, oid, allow_mirror_staging) {
                return Ok(ResolvedRev {
                    commit: commit.to_string(),
                    ref_name: None,
                });
            }
        }
    }

    for candidate in [format!("refs/heads/{rev}"), format!("refs/tags/{rev}")] {
        if let Some(commit) = published_ref_commit(repo, &candidate)? {
            return Ok(ResolvedRev {
                commit: commit.to_string(),
                ref_name: Some(candidate),
            });
        }
    }

    if rev.starts_with("refs/") {
        // Only namespaces a client can legitimately ask for. Internal refs
        // (`refs/mirror-staging/*`, `refs/mirror-import/*`) stay invisible even
        // if a crashed import left them behind.
        let allowed = public_ref_name(rev, allow_mirror_staging);
        if allowed {
            if let Some(commit) = published_ref_commit(repo, rev)? {
                return Ok(ResolvedRev {
                    commit: commit.to_string(),
                    ref_name: Some(rev.to_owned()),
                });
            }
        }
    }

    Err(HfError::RevisionNotFound)
}

/// Resolve a revision to a commit object id.
pub(crate) fn lookup_commit(repo: &gix::Repository, rev: &str) -> Result<ObjectId, HfError> {
    let resolved = resolve_rev_sync(repo, rev)?;
    ObjectId::from_hex(resolved.commit.as_bytes()).map_err(|_| HfError::RevisionNotFound)
}

/// Parse an exact full commit id without ref or tag resolution.
pub(crate) fn exact_commit_oid(repo: &gix::Repository, sha: &str) -> Result<ObjectId, HfError> {
    if !is_sha1_hex(sha) {
        return Err(HfError::RevisionNotFound);
    }
    let oid = ObjectId::from_hex(sha.as_bytes()).map_err(|_| HfError::RevisionNotFound)?;
    let Some(header) = repo.try_find_header(oid).map_err(gix_error)? else {
        return Err(HfError::RevisionNotFound);
    };
    if header.kind() != gix::objs::Kind::Commit {
        return Err(HfError::RevisionNotFound);
    }
    Ok(oid)
}

// ---------------------------------------------------------------------------
// Paths
// ---------------------------------------------------------------------------

/// Split and validate a repository-relative path.
///
/// The empty string is the root. `..`, `.`, empty segments, a leading or
/// trailing `/`, and NUL are rejected with [`HfError::EntryNotFound`]. Other
/// control characters are legal in git trees and therefore accepted here; the
/// commit builder applies stricter rules to paths it writes.
pub(crate) fn path_components(path: &str) -> Result<Vec<&str>, HfError> {
    if path.is_empty() {
        return Ok(Vec::new());
    }
    if path.starts_with('/') || path.ends_with('/') {
        return Err(HfError::EntryNotFound);
    }
    let mut out = Vec::new();
    for segment in path.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(HfError::EntryNotFound);
        }
        if segment.as_bytes().contains(&0) {
            return Err(HfError::EntryNotFound);
        }
        out.push(segment);
    }
    Ok(out)
}

/// Find the entry at `components` below `tree`, never descending into
/// anything but trees (submodules and files end the walk).
pub(crate) fn lookup_path(
    repo: &gix::Repository,
    tree: &gix::Tree<'_>,
    components: &[&str],
) -> Result<Option<(GitEntryKind, ObjectId)>, HfError> {
    let mut current = tree.clone();
    for (index, name) in components.iter().enumerate() {
        let mut found = None;
        for item in current.iter() {
            let entry = item.map_err(gix_error)?;
            if entry.filename().as_ref() as &[u8] == name.as_bytes() {
                found = Some((entry.mode().kind(), entry.oid().to_owned()));
                break;
            }
        }
        let Some((kind, oid)) = found else {
            return Ok(None);
        };
        if index + 1 == components.len() {
            return Ok(Some((kind, oid)));
        }
        if kind != GitEntryKind::Tree {
            return Ok(None);
        }
        current = repo.find_tree(oid).map_err(gix_error)?;
    }
    Ok(None)
}

pub(crate) fn kind_from_git(kind: GitEntryKind) -> EntryKind {
    match kind {
        GitEntryKind::Tree => EntryKind::Directory,
        GitEntryKind::Blob | GitEntryKind::BlobExecutable => EntryKind::File,
        GitEntryKind::Link => EntryKind::Symlink,
        GitEntryKind::Commit => EntryKind::Submodule,
    }
}

// ---------------------------------------------------------------------------
// Tree listing
// ---------------------------------------------------------------------------

fn blob_info(
    repo: &gix::Repository,
    oid: ObjectId,
    allow_lfs: bool,
) -> Result<(u64, Option<LfsPointer>), HfError> {
    let header = repo.find_header(oid).map_err(gix_error)?;
    let size = header.size();
    let lfs = if allow_lfs && size <= MAX_POINTER_LEN as u64 {
        let blob = repo.find_blob(oid).map_err(gix_error)?;
        LfsPointer::parse(&blob.data).ok()
    } else {
        None
    };
    Ok((size, lfs))
}

fn make_tree_entry(
    repo: &gix::Repository,
    path: String,
    git_kind: GitEntryKind,
    oid: ObjectId,
) -> Result<TreeEntry, HfError> {
    let kind = kind_from_git(git_kind);
    let (size, lfs) = match kind {
        EntryKind::File => blob_info(repo, oid, true)?,
        EntryKind::Symlink => blob_info(repo, oid, false)?,
        _ => (0, None),
    };
    Ok(TreeEntry {
        path,
        kind,
        blob_oid: oid.to_string(),
        size,
        lfs,
    })
}

/// Trees nested deeper than this are not walked, to bound recursion on
/// hostile repositories.
pub(crate) const MAX_WALK_DEPTH: usize = 512;

struct FileOids {
    entries_left: usize,
    path_bytes_left: usize,
    paths: BTreeMap<String, String>,
}

impl FileOids {
    fn walk(
        &mut self,
        repo: &gix::Repository,
        tree: &gix::Tree<'_>,
        prefix: &str,
        depth: usize,
    ) -> Result<(), HfError> {
        let too_large = || HfError::BadRequest("published tree exceeds inventory limits".into());
        if depth > MAX_WALK_DEPTH {
            return Err(too_large());
        }
        for entry in tree.iter() {
            self.entries_left = self.entries_left.checked_sub(1).ok_or_else(too_large)?;
            let entry = entry.map_err(gix_error)?;
            let kind = kind_from_git(entry.mode().kind());
            if !matches!(kind, EntryKind::Directory | EntryKind::File) {
                continue;
            }
            let name = std::str::from_utf8(entry.filename().as_ref())
                .map_err(|_| HfError::BadRequest("published tree path is not UTF-8".into()))?;
            let path_len = prefix.len() + usize::from(!prefix.is_empty()) + name.len();
            self.path_bytes_left = self
                .path_bytes_left
                .checked_sub(path_len)
                .ok_or_else(too_large)?;
            let path = if prefix.is_empty() {
                name.to_owned()
            } else {
                format!("{prefix}/{name}")
            };
            if kind == EntryKind::Directory {
                let subtree = repo.find_tree(entry.oid()).map_err(gix_error)?;
                self.walk(repo, &subtree, &path, depth + 1)?;
            } else if self.paths.insert(path, entry.oid().to_string()).is_some() {
                return Err(HfError::BadRequest("duplicate published tree path".into()));
            }
        }
        Ok(())
    }
}

fn file_oids_at_oid(
    repo: &gix::Repository,
    oid: ObjectId,
    max_entries: usize,
    max_path_bytes: usize,
) -> Result<BTreeMap<String, String>, HfError> {
    let tree = repo
        .find_commit(oid)
        .map_err(gix_error)?
        .tree()
        .map_err(gix_error)?;
    let mut files = FileOids {
        entries_left: max_entries,
        path_bytes_left: max_path_bytes,
        paths: BTreeMap::new(),
    };
    files.walk(repo, &tree, "", 0)?;
    Ok(files.paths)
}

fn walk_tree(
    repo: &gix::Repository,
    tree: &gix::Tree<'_>,
    prefix: &str,
    recursive: bool,
    depth: usize,
    out: &mut Vec<TreeEntry>,
) -> Result<(), HfError> {
    if depth > MAX_WALK_DEPTH {
        return Err(internal("walk tree", "directory nesting too deep"));
    }
    for item in tree.iter() {
        let entry = item.map_err(gix_error)?;
        let git_kind = entry.mode().kind();
        let name = entry.filename().to_string();
        let path = if prefix.is_empty() {
            name
        } else {
            format!("{prefix}/{name}")
        };
        let oid = entry.oid().to_owned();
        out.push(make_tree_entry(repo, path.clone(), git_kind, oid)?);
        if recursive && git_kind == GitEntryKind::Tree {
            let subtree = repo.find_tree(oid).map_err(gix_error)?;
            walk_tree(repo, &subtree, &path, true, depth + 1, out)?;
        }
    }
    Ok(())
}

fn list_tree_sync(
    repo: &gix::Repository,
    rev: &str,
    path: &str,
    recursive: bool,
) -> Result<Vec<TreeEntry>, HfError> {
    let oid = lookup_commit(repo, rev)?;
    list_tree_at_oid_sync(repo, oid, path, recursive)
}

fn list_tree_at_commit_sync(
    repo: &gix::Repository,
    commit: &str,
    path: &str,
    recursive: bool,
) -> Result<Vec<TreeEntry>, HfError> {
    let oid = exact_commit_oid(repo, commit)?;
    list_tree_at_oid_sync(repo, oid, path, recursive)
}

fn list_tree_at_oid_sync(
    repo: &gix::Repository,
    oid: ObjectId,
    path: &str,
    recursive: bool,
) -> Result<Vec<TreeEntry>, HfError> {
    let commit = repo.find_commit(oid).map_err(gix_error)?;
    let mut tree = commit.tree().map_err(gix_error)?;

    let components = path_components(path)?;
    let mut prefix = String::new();
    if !components.is_empty() {
        let (git_kind, oid) =
            lookup_path(repo, &tree, &components)?.ok_or(HfError::EntryNotFound)?;
        prefix = components.join("/");
        if git_kind != GitEntryKind::Tree {
            return Ok(vec![make_tree_entry(repo, prefix, git_kind, oid)?]);
        }
        tree = repo.find_tree(oid).map_err(gix_error)?;
    }

    let mut out = Vec::new();
    walk_tree(repo, &tree, &prefix, recursive, 0, &mut out)?;
    Ok(out)
}

fn get_entry_sync(repo: &gix::Repository, rev: &str, path: &str) -> Result<TreeEntry, HfError> {
    let components = path_components(path)?;
    if components.is_empty() {
        return Err(HfError::EntryNotFound);
    }
    let oid = lookup_commit(repo, rev)?;
    get_entry_at_oid_sync(repo, oid, components)
}

fn get_entry_at_commit_sync(
    repo: &gix::Repository,
    commit: &str,
    path: &str,
) -> Result<TreeEntry, HfError> {
    let components = path_components(path)?;
    if components.is_empty() {
        return Err(HfError::EntryNotFound);
    }
    let oid = exact_commit_oid(repo, commit)?;
    get_entry_at_oid_sync(repo, oid, components)
}

fn get_entry_at_oid_sync(
    repo: &gix::Repository,
    oid: ObjectId,
    components: Vec<&str>,
) -> Result<TreeEntry, HfError> {
    let commit = repo.find_commit(oid).map_err(gix_error)?;
    let tree = commit.tree().map_err(gix_error)?;
    let (kind, oid) = lookup_path(repo, &tree, &components)?.ok_or(HfError::EntryNotFound)?;
    make_tree_entry(repo, components.join("/"), kind, oid)
}

fn read_blob_sync(
    repo: &gix::Repository,
    oid_hex: &str,
    max_bytes: Option<usize>,
) -> Result<Vec<u8>, HfError> {
    let oid = ObjectId::from_hex(oid_hex.as_bytes()).map_err(|_| HfError::EntryNotFound)?;
    let header = repo
        .try_find_header(oid)
        .map_err(gix_error)?
        .ok_or(HfError::EntryNotFound)?;
    if header.kind() != gix::objs::Kind::Blob {
        return Err(HfError::EntryNotFound);
    }
    if let Some(cap) = max_bytes {
        if header.size() > cap as u64 {
            return Err(HfError::BadRequest(format!(
                "blob {oid_hex} is {} bytes, above the {cap} byte limit",
                header.size()
            )));
        }
    }
    let mut object = repo.find_object(oid).map_err(gix_error)?;
    Ok(std::mem::take(&mut object.data))
}

// ---------------------------------------------------------------------------
// References and log
// ---------------------------------------------------------------------------

fn list_refs_sync(repo: &gix::Repository) -> Result<Refs, HfError> {
    let platform = repo.references().map_err(gix_error)?;
    let iter = platform.all().map_err(gix_error)?;
    let mut out = Refs::default();
    for item in iter {
        let reference = item.map_err(gix_error)?;
        let full = reference.name().to_string();
        if !public_ref_name(&full, false) {
            continue;
        }
        let Some(raw) = reference.target().try_id().map(ToOwned::to_owned) else {
            continue;
        };
        let target = ref_target_commit(repo, raw, Instant::now())?.unwrap_or(raw);
        let hex = target.to_string();
        if let Some(name) = full.strip_prefix("refs/heads/") {
            out.branches.push((name.to_owned(), hex));
        } else if let Some(name) = full.strip_prefix("refs/tags/") {
            out.tags.push((name.to_owned(), hex));
        } else if full.starts_with("refs/pr/") {
            out.pulls.push((full.clone(), hex));
        }
    }
    out.branches.sort();
    out.tags.sort();
    out.pulls.sort();
    Ok(out)
}

fn default_branch_sync(repo: &gix::Repository) -> Result<String, HfError> {
    let name = repo.head_name().map_err(gix_error)?;
    match name {
        Some(name) => {
            let full = name.to_string();
            Ok(full
                .strip_prefix("refs/heads/")
                .unwrap_or(full.as_str())
                .to_owned())
        }
        None => Err(HfError::RevisionNotFound),
    }
}

fn changed_files_at_oid_sync(
    repo: &gix::Repository,
    oid: ObjectId,
    limit: usize,
) -> Result<Vec<FileChange>, HfError> {
    use gix::object::tree::diff::Change;
    use std::ops::ControlFlow;

    let commit = repo.find_commit(oid).map_err(gix_error)?;
    let tree = commit.tree().map_err(gix_error)?;
    let base = match commit.parent_ids().next() {
        Some(parent) => parent
            .object()
            .map_err(gix_error)?
            .into_commit()
            .tree()
            .map_err(gix_error)?,
        None => repo.empty_tree(),
    };
    let mut changes = Vec::new();
    base.changes()
        .map_err(gix_error)?
        .options(|options| {
            options.track_path().track_rewrites(None);
        })
        .for_each_to_obtain_tree(&tree, |change| {
            let row = match change {
                Change::Addition {
                    location,
                    entry_mode,
                    ..
                } if !entry_mode.is_tree() => Some(FileChange::Added(location.to_string())),
                Change::Modification {
                    location,
                    entry_mode,
                    ..
                } if !entry_mode.is_tree() => Some(FileChange::Modified(location.to_string())),
                Change::Deletion {
                    location,
                    entry_mode,
                    ..
                } if !entry_mode.is_tree() => Some(FileChange::Deleted(location.to_string())),
                _ => None,
            };
            if changes.len() == limit {
                return Ok(ControlFlow::Break(()));
            }
            changes.extend(row);
            Ok(ControlFlow::Continue(()))
        })
        .map_err(gix_error)?;
    Ok(changes)
}

fn log_sync(
    repo: &gix::Repository,
    start: &str,
    skip: usize,
    limit: usize,
) -> Result<Vec<CommitInfo>, HfError> {
    let oid = lookup_commit(repo, start)?;
    log_from_oid_sync(repo, oid, skip, limit)
}

fn log_from_oid_sync(
    repo: &gix::Repository,
    mut oid: ObjectId,
    skip: usize,
    limit: usize,
) -> Result<Vec<CommitInfo>, HfError> {
    let mut out = Vec::new();
    if limit == 0 {
        return Ok(out);
    }
    let mut index = 0usize;
    loop {
        let commit = repo.find_commit(oid).map_err(gix_error)?;
        let decoded = commit.decode().map_err(gix_error)?;
        let author = commit.author().unwrap_or_default();
        if index >= skip {
            out.push(CommitInfo {
                sha: oid.to_string(),
                parents: commit
                    .parent_ids()
                    .map(|id| id.detach().to_string())
                    .collect(),
                author_name: author.name.to_string(),
                author_email: author.email.to_string(),
                time: author.seconds(),
                title: commit
                    .message()
                    .map(|message| message.title.to_string())
                    .unwrap_or_default(),
                message: decoded.message.to_string(),
            });
            if out.len() >= limit {
                break;
            }
        }
        index += 1;
        let next = commit.parent_ids().next().map(|parent| parent.detach());
        match next {
            Some(parent) => oid = parent,
            None => break,
        }
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Initialization
// ---------------------------------------------------------------------------

fn init_bare_sync(path: PathBuf, default_branch: String) -> Result<GitRepo, HfError> {
    gix::refs::FullName::try_from(format!("refs/heads/{default_branch}")).map_err(|err| {
        HfError::BadRequest(format!("invalid default branch {default_branch:?}: {err}"))
    })?;

    let repo = gix::init_bare(path.as_path()).map_err(gix_error)?;
    let git_dir = repo.git_dir().to_owned();
    drop(repo);

    std::fs::write(
        git_dir.join("HEAD"),
        format!("ref: refs/heads/{default_branch}\n"),
    )
    .map_err(|err| internal("write git HEAD", err))?;

    append_config(
        &git_dir,
        &[
            "[receive]",
            "\tfsckObjects = true",
            "[uploadpack]",
            "\tallowFilter = true",
            "[http]",
            "\treceivepack = true",
        ],
    )?;

    Ok(GitRepo {
        path: Arc::new(path),
        allow_mirror_staging: false,
    })
}

fn append_config(git_dir: &Path, lines: &[&str]) -> Result<(), HfError> {
    let path = git_dir.join("config");
    let mut body = String::new();
    if let Ok(existing) = std::fs::read(&path) {
        if !existing.is_empty() && !existing.ends_with(b"\n") {
            body.push('\n');
        }
    }
    for line in lines {
        body.push_str(line);
        body.push('\n');
    }
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .map_err(|err| internal("open git config", err))?;
    file.write_all(body.as_bytes())
        .map_err(|err| internal("write git config", err))?;
    Ok(())
}
