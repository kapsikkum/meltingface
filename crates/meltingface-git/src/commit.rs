//! Commit construction for the Hub commit API.
//!
//! A [`CommitBuilder`] collects file operations, applies them to an in-memory
//! tree editor derived from the parent commit, writes the resulting trees and
//! commit object, and finally moves the target reference with a
//! compare-and-swap constraint so concurrent writers cannot lose updates.

use gix::hash::ObjectId;
use gix::objs::tree::EntryKind as GitEntryKind;
use meltingface_core::HfError;
use meltingface_store::LfsPointer;

use crate::error::gix_error;
use crate::refs::{ref_target, update_ref, Expect};
use crate::repo::{lookup_commit, lookup_path, path_components, validate_rev, GitRepo};
use crate::tree_edit::TreeEditor;

/// Longest accepted file path, in bytes.
const MAX_PATH_LEN: usize = 4096;
/// Deepest accepted file path, in components.
const MAX_PATH_DEPTH: usize = 256;
/// Attempts for [`RefExpect::CurrentTip`] before giving up on contention.
const MAX_TIP_ATTEMPTS: usize = 32;

/// An author or committer identity plus a timestamp.
///
/// `offset_minutes` is the timezone offset in minutes east of UTC, matching
/// how git stores it (`+0200` is `120`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Signature {
    /// Display name.
    pub name: String,
    /// Email address.
    pub email: String,
    /// Seconds since the UNIX epoch.
    pub time: i64,
    /// Timezone offset in minutes east of UTC.
    pub offset_minutes: i32,
}

impl Signature {
    /// Build a signature from explicit parts.
    pub fn new(
        name: impl Into<String>,
        email: impl Into<String>,
        time: i64,
        offset_minutes: i32,
    ) -> Self {
        Self {
            name: name.into(),
            email: email.into(),
            time,
            offset_minutes,
        }
    }

    /// Build a signature for "now" in UTC.
    pub fn now(name: impl Into<String>, email: impl Into<String>) -> Self {
        let time = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or_default();
        Self::new(name, email, time, 0)
    }

    /// Reject identities that would corrupt the commit object.
    pub(crate) fn validate(&self) -> Result<(), HfError> {
        let bad = |s: &str| {
            s.bytes()
                .any(|b| matches!(b, b'\n' | b'\r' | 0 | b'<' | b'>'))
        };
        if self.name.trim().is_empty() || bad(&self.name) || bad(&self.email) {
            return Err(HfError::BadRequest(
                "invalid author or committer identity".into(),
            ));
        }
        Ok(())
    }

    /// Render the raw git timestamp (`<seconds> <+|-><hh><mm>`).
    pub(crate) fn raw_time(&self) -> String {
        let minutes = self.offset_minutes;
        let sign = if minutes < 0 { '-' } else { '+' };
        let abs = minutes.unsigned_abs();
        format!("{} {}{:02}{:02}", self.time, sign, abs / 60, abs % 60)
    }
}

/// Result of [`CommitBuilder::commit`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitOutcome {
    /// Hex id of the new commit.
    pub commit: String,
    /// `true` when the resulting tree equals the parent tree, that is the
    /// commit only carries a message.
    pub no_change: bool,
}

/// What the target reference must look like for [`CommitBuilder::commit`] to
/// succeed.
///
/// Maps onto the Hub commit API: an absent `parentCommit` is
/// [`CurrentTip`](Self::CurrentTip), a present one is
/// [`MustMatch`](Self::MustMatch), and creating a new branch or `refs/pr/N`
/// is [`MustNotExist`](Self::MustNotExist).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RefExpect {
    /// The reference must not exist. The commit's parent is the builder's
    /// parent (`None` for a root commit).
    MustNotExist,
    /// The reference must currently point at this commit id. The commit's
    /// parent is the builder's parent, defaulting to this commit. A different
    /// current value yields [`HfError::PreconditionFailed`].
    MustMatch(String),
    /// Build on whatever the reference points at right now, or create it as a
    /// root commit when it does not exist. The builder must have no explicit
    /// parent. Losing a race against another writer re-applies the edits on
    /// the new tip, so this never fails because of concurrent commits.
    CurrentTip,
}

/// One file operation queued on a [`CommitBuilder`].
#[derive(Clone, Debug)]
enum Op {
    Put {
        path: String,
        bytes: Vec<u8>,
    },
    Delete {
        path: String,
        folder: bool,
    },
    Copy {
        src_commit: Option<String>,
        src_path: String,
        dst_path: String,
    },
}

/// Everything needed to build one commit, owned so it can move into a blocking
/// task.
struct CommitRequest {
    parent: Option<String>,
    ops: Vec<Op>,
    author: Signature,
    committer: Signature,
    message: String,
    ref_name: String,
    expect: RefExpect,
}

/// Builder for a single commit.
///
/// Paths are relative to the repository root and use `/` as separator.
/// Operations apply in the order they were added. Problems that depend on the
/// repository state (deleting a missing file, writing below a file) surface
/// from [`commit`](Self::commit).
#[derive(Clone, Debug)]
pub struct CommitBuilder {
    repo: GitRepo,
    parent: Option<String>,
    ops: Vec<Op>,
}

impl CommitBuilder {
    /// Start a commit on top of `parent` (a commit id, or any revision that
    /// resolves to a commit). `None` means no explicit parent, see
    /// [`RefExpect`].
    pub fn new(repo: GitRepo, parent: Option<String>) -> Self {
        Self {
            repo,
            parent,
            ops: Vec::new(),
        }
    }

    /// Add or replace a regular file.
    pub fn put_file(
        &mut self,
        path: &str,
        bytes: impl Into<Vec<u8>>,
    ) -> Result<&mut Self, HfError> {
        require_new_path(path)?;
        self.ops.push(Op::Put {
            path: path.to_owned(),
            bytes: bytes.into(),
        });
        Ok(self)
    }

    /// Add or replace a file whose content is an LFS pointer.
    pub fn put_lfs(&mut self, path: &str, pointer: &LfsPointer) -> Result<&mut Self, HfError> {
        self.put_file(path, pointer.to_bytes())
    }

    /// Delete a regular file or symlink.
    pub fn delete_file(&mut self, path: &str) -> Result<&mut Self, HfError> {
        require_existing_path(path)?;
        self.ops.push(Op::Delete {
            path: path.to_owned(),
            folder: false,
        });
        Ok(self)
    }

    /// Delete a directory and everything below it.
    pub fn delete_folder(&mut self, path: &str) -> Result<&mut Self, HfError> {
        require_existing_path(path)?;
        self.ops.push(Op::Delete {
            path: path.to_owned(),
            folder: true,
        });
        Ok(self)
    }

    /// Copy a file from `src_path` in `src_commit` to `dst_path`.
    ///
    /// `src_commit` defaults to the parent commit the edits are applied to.
    pub fn copy_file(
        &mut self,
        src_commit: Option<&str>,
        src_path: &str,
        dst_path: &str,
    ) -> Result<&mut Self, HfError> {
        require_existing_path(src_path)?;
        require_new_path(dst_path)?;
        self.ops.push(Op::Copy {
            src_commit: src_commit.map(str::to_owned),
            src_path: src_path.to_owned(),
            dst_path: dst_path.to_owned(),
        });
        Ok(self)
    }

    /// Write the commit and move `ref_name` to it.
    ///
    /// `ref_name` is a short branch name (`main`), a full `refs/heads/...`
    /// name, or a pull request reference `refs/pr/<number>`; anything else is
    /// rejected. `expect` states what the reference must look like, see
    /// [`RefExpect`]. A violated expectation yields
    /// [`HfError::PreconditionFailed`] and leaves the repository unchanged
    /// apart from unreferenced objects.
    pub async fn commit(
        self,
        author: Signature,
        committer: Signature,
        message: &str,
        ref_name: &str,
        expect: RefExpect,
    ) -> Result<CommitOutcome, HfError> {
        self.commit_checked(author, committer, message, ref_name, expect, || Ok(()))
            .await
    }

    /// Like [`Self::commit`], but recheck policy on the blocking Git worker
    /// after writing the objects and before each attempt to publish a ref.
    pub async fn commit_checked(
        self,
        author: Signature,
        committer: Signature,
        message: &str,
        ref_name: &str,
        expect: RefExpect,
        before_publish: impl Fn() -> Result<(), HfError> + Send + 'static,
    ) -> Result<CommitOutcome, HfError> {
        author.validate()?;
        committer.validate()?;
        if message.as_bytes().contains(&0) {
            return Err(HfError::BadRequest(
                "commit message must not contain NUL".into(),
            ));
        }
        let mut message = message.to_owned();
        if !message.is_empty() && !message.ends_with('\n') {
            message.push('\n');
        }
        let full_name = full_ref_name(ref_name)?;
        let req = CommitRequest {
            parent: self.parent,
            ops: self.ops,
            author,
            committer,
            message,
            ref_name: full_name,
            expect,
        };
        let repo = self.repo;
        repo.with_repo(move |git| commit_sync(git, &req, &before_publish))
            .await
    }
}

fn require_existing_path(path: &str) -> Result<(), HfError> {
    if path.is_empty() {
        return Err(HfError::BadRequest("file path must not be empty".into()));
    }
    if path.len() > MAX_PATH_LEN {
        return Err(HfError::BadRequest("file path too long".into()));
    }
    let components = path_components(path).map_err(|_| bad_path(path))?;
    if components.len() > MAX_PATH_DEPTH {
        return Err(HfError::BadRequest("file path too deep".into()));
    }
    Ok(())
}

/// Stricter rules for paths that will be written into a tree.
fn require_new_path(path: &str) -> Result<(), HfError> {
    require_existing_path(path)?;
    let options = gix::validate::path::component::Options {
        protect_windows: false,
        ..Default::default()
    };
    for segment in path.split('/') {
        if segment.bytes().any(|b| b < 0x20 || b == 0x7f)
            || gix::validate::path::component(segment.as_bytes().into(), None, options).is_err()
        {
            return Err(bad_path(path));
        }
    }
    Ok(())
}

fn bad_path(path: &str) -> HfError {
    HfError::BadRequest(format!("invalid file path {path:?}"))
}

/// Normalize a reference name to a full name, allowing only branches and pull
/// request references.
fn full_ref_name(ref_name: &str) -> Result<String, HfError> {
    let invalid = || HfError::BadRequest(format!("invalid reference {ref_name:?}"));
    if let Some(number) = ref_name.strip_prefix("refs/pr/") {
        let ok = (1..=9).contains(&number.len()) && number.bytes().all(|b| b.is_ascii_digit());
        return if ok {
            Ok(ref_name.to_owned())
        } else {
            Err(invalid())
        };
    }
    let short = ref_name.strip_prefix("refs/heads/").unwrap_or(ref_name);
    if short == "HEAD" || short.starts_with("refs/") || validate_rev(short).is_err() {
        return Err(invalid());
    }
    Ok(format!("refs/heads/{short}"))
}

fn gix_signature(sig: &Signature) -> gix::actor::Signature {
    gix::actor::Signature {
        name: gix::bstr::BString::from(sig.name.clone()),
        email: gix::bstr::BString::from(sig.email.clone()),
        time: gix::date::Time {
            seconds: sig.time,
            offset: sig.offset_minutes.saturating_mul(60),
        },
    }
}

fn commit_sync(
    repo: &gix::Repository,
    req: &CommitRequest,
    before_publish: &dyn Fn() -> Result<(), HfError>,
) -> Result<CommitOutcome, HfError> {
    let full = req.ref_name.as_str();
    match &req.expect {
        RefExpect::MustNotExist => {
            if ref_target(repo, full)?.is_some() {
                return Err(HfError::PreconditionFailed(format!(
                    "reference {full} already exists"
                )));
            }
            let parent = resolve_parent(repo, req.parent.as_deref())?;
            build_and_update(repo, req, parent, Expect::Create, before_publish)
        }
        RefExpect::MustMatch(hex) => {
            let old = ObjectId::from_hex(hex.as_bytes())
                .map_err(|_| HfError::BadRequest(format!("invalid parent commit {hex:?}")))?;
            if ref_target(repo, full)? != Some(old) {
                return Err(HfError::PreconditionFailed(
                    "parent commit does not match the current branch tip".into(),
                ));
            }
            let parent = match req.parent.as_deref() {
                Some(rev) => resolve_parent(repo, Some(rev))?,
                None => Some(old),
            };
            build_and_update(repo, req, parent, Expect::Match(old), before_publish)
        }
        RefExpect::CurrentTip => {
            if req.parent.is_some() {
                return Err(HfError::BadRequest(
                    "an explicit parent cannot be combined with the current tip".into(),
                ));
            }
            for _ in 0..MAX_TIP_ATTEMPTS {
                let (parent, expect) = match ref_target(repo, full)? {
                    Some(tip) => (Some(tip), Expect::Match(tip)),
                    None => (None, Expect::Create),
                };
                match build_and_update(repo, req, parent, expect, before_publish) {
                    Err(HfError::PreconditionFailed(_)) => continue,
                    other => return other,
                }
            }
            Err(HfError::Conflict(format!(
                "reference {full} is changing too fast, try again"
            )))
        }
    }
}

fn resolve_parent(repo: &gix::Repository, rev: Option<&str>) -> Result<Option<ObjectId>, HfError> {
    rev.map(|rev| lookup_commit(repo, rev)).transpose()
}

fn tree_of(repo: &gix::Repository, commit: ObjectId) -> Result<ObjectId, HfError> {
    Ok(repo
        .find_commit(commit)
        .map_err(gix_error)?
        .tree_id()
        .map_err(gix_error)?
        .detach())
}

fn build_and_update(
    repo: &gix::Repository,
    req: &CommitRequest,
    parent: Option<ObjectId>,
    expect: Expect,
    before_publish: &dyn Fn() -> Result<(), HfError>,
) -> Result<CommitOutcome, HfError> {
    let parent_tree = parent.map(|oid| tree_of(repo, oid)).transpose()?;
    let mut editor = TreeEditor::new(parent_tree);

    for op in &req.ops {
        match op {
            Op::Put { path, bytes } => {
                let blob = repo.write_blob(bytes).map_err(gix_error)?.detach();
                editor.put(repo, &split(path)?, GitEntryKind::Blob, blob)?;
            }
            Op::Delete { path, folder } => editor.delete(repo, &split(path)?, *folder)?,
            Op::Copy {
                src_commit,
                src_path,
                dst_path,
            } => {
                let src_commit = match src_commit {
                    Some(rev) => lookup_commit(repo, rev)?,
                    None => parent.ok_or_else(|| {
                        HfError::BadRequest(
                            "copyFile needs srcRevision when there is no parent commit".into(),
                        )
                    })?,
                };
                let src_tree = repo
                    .find_commit(src_commit)
                    .map_err(gix_error)?
                    .tree()
                    .map_err(gix_error)?;
                let (kind, oid) = lookup_path(repo, &src_tree, &split(src_path)?)?
                    .ok_or(HfError::EntryNotFound)?;
                if kind == GitEntryKind::Tree {
                    return Err(HfError::EntryNotFound);
                }
                editor.put(repo, &split(dst_path)?, kind, oid)?;
            }
        }
    }

    let new_tree = editor.write(repo)?;
    let no_change = match parent_tree {
        Some(id) => id == new_tree,
        None => new_tree == ObjectId::empty_tree(repo.object_hash()),
    };

    let commit = gix::objs::Commit {
        tree: new_tree,
        parents: parent.into_iter().collect(),
        author: gix_signature(&req.author),
        committer: gix_signature(&req.committer),
        encoding: None,
        message: gix::bstr::BString::from(req.message.clone()),
        extra_headers: Default::default(),
    };
    let commit_id = repo.write_object(commit).map_err(gix_error)?.detach();
    before_publish()?;
    update_ref(
        repo,
        &req.ref_name,
        commit_id,
        expect,
        &req.committer,
        "commit",
    )?;

    Ok(CommitOutcome {
        commit: commit_id.to_string(),
        no_change,
    })
}

fn split(path: &str) -> Result<Vec<&str>, HfError> {
    path_components(path).map_err(|_| bad_path(path))
}
