//! Commit construction for the Hub commit API.
//!
//! A [`CommitBuilder`] collects file operations, applies them to an in-memory
//! tree editor derived from the parent commit, writes the resulting trees and
//! commit object, and finally moves the target reference with a
//! compare-and-swap constraint so concurrent writers cannot lose updates.

use std::collections::BTreeMap;

use gix::hash::ObjectId;
use gix::objs::tree::EntryKind as GitEntryKind;
use meltingface_core::HfError;
use meltingface_store::LfsPointer;

use crate::error::gix_error;
use crate::refs::{update_ref, Expect};
use crate::repo::{kind_from_git, lookup_commit, path_components, EntryKind, GitRepo};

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
    expected_old: Option<String>,
}

/// Builder for a single commit.
///
/// Paths are relative to the repository root and use `/` as separator.
#[derive(Clone, Debug)]
pub struct CommitBuilder {
    repo: GitRepo,
    parent: Option<String>,
    ops: Vec<Op>,
}

impl CommitBuilder {
    /// Start a commit on top of `parent` (a commit id, or any revision that
    /// resolves to a commit). `None` builds an initial commit.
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
        self.require_file_path(path)?;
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
        self.require_file_path(path)?;
        self.ops.push(Op::Delete {
            path: path.to_owned(),
            folder: false,
        });
        Ok(self)
    }

    /// Delete a directory and everything below it.
    pub fn delete_folder(&mut self, path: &str) -> Result<&mut Self, HfError> {
        self.require_file_path(path)?;
        self.ops.push(Op::Delete {
            path: path.to_owned(),
            folder: true,
        });
        Ok(self)
    }

    /// Copy a file from `src_path` in `src_commit` to `dst_path`.
    ///
    /// `src_commit` defaults to the parent commit of this builder.
    pub fn copy_file(
        &mut self,
        src_commit: Option<&str>,
        src_path: &str,
        dst_path: &str,
    ) -> Result<&mut Self, HfError> {
        self.require_file_path(src_path)?;
        self.require_file_path(dst_path)?;
        self.ops.push(Op::Copy {
            src_commit: src_commit.map(str::to_owned),
            src_path: src_path.to_owned(),
            dst_path: dst_path.to_owned(),
        });
        Ok(self)
    }

    fn require_file_path(&self, path: &str) -> Result<(), HfError> {
        if path.is_empty() {
            return Err(HfError::BadRequest("file path must not be empty".into()));
        }
        path_components(path).map(|_| ())
    }

    /// Write the commit and move `ref_name` to it.
    ///
    /// `ref_name` may be a short branch name (`main`) or a full reference
    /// (`refs/heads/main`, `refs/pr/1`). `expected_old` is the value the
    /// reference must currently have; `None` requires the reference to not
    /// exist yet. A mismatch yields [`HfError::PreconditionFailed`].
    pub async fn commit(
        self,
        author: Signature,
        committer: Signature,
        message: &str,
        ref_name: &str,
        expected_old: Option<&str>,
    ) -> Result<CommitOutcome, HfError> {
        let req = CommitRequest {
            parent: self.parent,
            ops: self.ops,
            author,
            committer,
            message: message.to_owned(),
            ref_name: ref_name.to_owned(),
            expected_old: expected_old.map(str::to_owned),
        };
        let repo = self.repo;
        repo.with_repo(move |git| commit_sync(git, &req)).await
    }
}

/// Normalize a revision-ish reference name to a full git reference name.
fn full_ref_name(ref_name: &str) -> String {
    if ref_name.starts_with("refs/") {
        ref_name.to_owned()
    } else {
        format!("refs/heads/{ref_name}")
    }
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

/// Overlay of this builder's own edits on top of the parent tree.
///
/// `Some(kind)` marks a path as present, `None` marks it (or a whole subtree)
/// as deleted. Anything absent falls through to the parent tree.
type Overlay = BTreeMap<String, Option<EntryKind>>;

fn current_kind(
    overlay: &Overlay,
    parent_tree: Option<&gix::Tree<'_>>,
    path: &str,
) -> Result<Option<EntryKind>, HfError> {
    if let Some(state) = overlay.get(path) {
        return Ok(*state);
    }
    let mut prefix = String::new();
    for segment in path.split('/') {
        if !prefix.is_empty() {
            prefix.push('/');
        }
        prefix.push_str(segment);
        if prefix == path {
            break;
        }
        if overlay.contains_key(&prefix) {
            // Either the ancestor is deleted, or it is a leaf which cannot
            // contain `path`.
            return Ok(None);
        }
    }
    let folder_prefix = format!("{path}/");
    if overlay
        .iter()
        .any(|(existing, state)| existing.starts_with(folder_prefix.as_str()) && state.is_some())
    {
        return Ok(Some(EntryKind::Directory));
    }
    let Some(tree) = parent_tree else {
        return Ok(None);
    };
    let components = path_components(path)?;
    let entry = tree
        .lookup_entry(components.iter().copied())
        .map_err(gix_error)?;
    Ok(entry.map(|entry| kind_from_git(entry.mode().kind())))
}

fn commit_sync(repo: &gix::Repository, req: &CommitRequest) -> Result<CommitOutcome, HfError> {
    let parent_oid = match req.parent.as_deref() {
        Some(rev) => Some(lookup_commit(repo, rev)?),
        None => None,
    };
    let parent_tree = match parent_oid {
        Some(oid) => Some(
            repo.find_commit(oid)
                .map_err(gix_error)?
                .tree()
                .map_err(gix_error)?,
        ),
        None => None,
    };
    let parent_tree_id = parent_tree.as_ref().map(|tree| tree.id);

    let mut editor = match parent_tree_id {
        Some(id) => repo.edit_tree(id).map_err(gix_error)?,
        None => repo.empty_tree().edit().map_err(gix_error)?,
    };

    let mut overlay = Overlay::new();
    for op in &req.ops {
        match op {
            Op::Put { path, bytes } => {
                let blob = repo.write_blob(bytes).map_err(gix_error)?;
                editor
                    .upsert(path.as_str(), GitEntryKind::Blob, blob.detach())
                    .map_err(gix_error)?;
                overlay.insert(path.clone(), Some(EntryKind::File));
            }
            Op::Delete { path, folder } => {
                let Some(kind) = current_kind(&overlay, parent_tree.as_ref(), path)? else {
                    return Err(HfError::EntryNotFound);
                };
                if *folder {
                    if kind != EntryKind::Directory {
                        return Err(HfError::EntryNotFound);
                    }
                    editor.remove(path.as_str()).map_err(gix_error)?;
                    let prefix = format!("{path}/");
                    overlay.retain(|existing, _| !existing.starts_with(prefix.as_str()));
                    overlay.insert(path.clone(), None);
                } else {
                    if kind == EntryKind::Directory {
                        return Err(HfError::EntryNotFound);
                    }
                    editor.remove_leaf(path.as_str()).map_err(gix_error)?;
                    overlay.insert(path.clone(), None);
                }
            }
            Op::Copy {
                src_commit,
                src_path,
                dst_path,
            } => {
                let src_tree = match src_commit {
                    Some(rev) => repo
                        .find_commit(lookup_commit(repo, rev)?)
                        .map_err(gix_error)?
                        .tree()
                        .map_err(gix_error)?,
                    None => parent_tree.clone().ok_or_else(|| {
                        HfError::BadRequest(
                            "copyFile needs srcRevision when there is no parent commit".into(),
                        )
                    })?,
                };
                let components = path_components(src_path)?;
                let entry = src_tree
                    .lookup_entry(components.iter().copied())
                    .map_err(gix_error)?
                    .ok_or(HfError::EntryNotFound)?;
                let kind = kind_from_git(entry.mode().kind());
                if kind == EntryKind::Directory {
                    return Err(HfError::EntryNotFound);
                }
                let oid = entry.oid().to_owned();
                editor
                    .upsert(dst_path.as_str(), git_kind(kind), oid)
                    .map_err(gix_error)?;
                overlay.insert(dst_path.clone(), Some(kind));
            }
        }
    }

    let new_tree = editor.write().map_err(gix_error)?.detach();
    let empty_tree = ObjectId::empty_tree(repo.object_hash());
    let no_change = match parent_tree_id {
        Some(id) => id == new_tree,
        None => new_tree == empty_tree,
    };

    let commit = gix::objs::Commit {
        tree: new_tree,
        parents: parent_oid.into_iter().collect(),
        author: gix_signature(&req.author),
        committer: gix_signature(&req.committer),
        encoding: None,
        message: gix::bstr::BString::from(req.message.clone()),
        extra_headers: Default::default(),
    };
    let commit_id = repo.write_object(commit).map_err(gix_error)?.detach();

    let full_name = full_ref_name(&req.ref_name);
    let expect = match req.expected_old.as_deref() {
        Some(hex) => {
            let old = ObjectId::from_hex(hex.as_bytes())
                .map_err(|_| HfError::BadRequest(format!("invalid parent commit {hex:?}")))?;
            match crate::refs::ref_target(repo, &full_name)? {
                Some(current) if current == old => Expect::Match(old),
                Some(_) => {
                    return Err(HfError::PreconditionFailed(
                        "parent commit does not match the current branch tip".into(),
                    ))
                }
                None => {
                    return Err(HfError::PreconditionFailed(format!(
                        "reference {full_name} does not exist"
                    )))
                }
            }
        }
        None => {
            if crate::refs::ref_target(repo, &full_name)?.is_some() {
                return Err(HfError::PreconditionFailed(format!(
                    "reference {full_name} already exists"
                )));
            }
            Expect::Create
        }
    };
    update_ref(
        repo,
        &full_name,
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

fn git_kind(kind: EntryKind) -> GitEntryKind {
    match kind {
        EntryKind::File => GitEntryKind::Blob,
        EntryKind::Directory => GitEntryKind::Tree,
        EntryKind::Symlink => GitEntryKind::Link,
        EntryKind::Submodule => GitEntryKind::Commit,
    }
}
