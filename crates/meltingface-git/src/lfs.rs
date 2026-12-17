//! LFS pointer discovery over git trees.
//!
//! Only regular file entries whose blob is at most [`MAX_POINTER_LEN`] bytes
//! and parses as a pointer count. Symlinks and submodules never do.

use std::collections::HashMap;

use gix::bstr::BString;
use gix::hash::ObjectId;
use gix::objs::tree::EntryKind as GitEntryKind;
use meltingface_core::HfError;
use meltingface_store::{LfsPointer, MAX_POINTER_LEN};

use crate::error::{gix_error, internal};
use crate::repo::{lookup_commit, MAX_WALK_DEPTH};

/// What the old tree held under one name.
type OldEntries = HashMap<BString, (GitEntryKind, ObjectId)>;

fn old_entries(tree: &gix::Tree<'_>) -> Result<OldEntries, HfError> {
    let mut map = HashMap::new();
    for item in tree.iter() {
        let entry = item.map_err(gix_error)?;
        map.insert(
            BString::from(entry.filename().as_ref() as &[u8]),
            (entry.mode().kind(), entry.oid().to_owned()),
        );
    }
    Ok(map)
}

/// Collect pointers below `tree`, skipping entries identical to `old`.
fn collect(
    repo: &gix::Repository,
    tree: &gix::Tree<'_>,
    old: Option<&gix::Tree<'_>>,
    prefix: &str,
    depth: usize,
    out: &mut Vec<(String, LfsPointer)>,
) -> Result<(), HfError> {
    if depth > MAX_WALK_DEPTH {
        return Err(internal("scan lfs pointers", "directory nesting too deep"));
    }
    let old_map = match old {
        Some(tree) => old_entries(tree)?,
        None => OldEntries::new(),
    };
    for item in tree.iter() {
        let entry = item.map_err(gix_error)?;
        let kind = entry.mode().kind();
        let oid = entry.oid().to_owned();
        let previous = old_map.get(entry.filename().as_ref() as &[u8]);
        // A mode change (executable bit) of an identical blob is not a change.
        let unchanged = previous.is_some_and(|(old_kind, old_oid)| {
            *old_oid == oid && (*old_kind == GitEntryKind::Tree) == (kind == GitEntryKind::Tree)
        });
        if unchanged {
            continue;
        }
        let name = entry.filename().to_string();
        let path = if prefix.is_empty() {
            name
        } else {
            format!("{prefix}/{name}")
        };
        match kind {
            GitEntryKind::Tree => {
                let subtree = repo.find_tree(oid).map_err(gix_error)?;
                let old_sub = match previous {
                    Some((GitEntryKind::Tree, old_oid)) => {
                        Some(repo.find_tree(*old_oid).map_err(gix_error)?)
                    }
                    _ => None,
                };
                collect(repo, &subtree, old_sub.as_ref(), &path, depth + 1, out)?;
            }
            GitEntryKind::Blob | GitEntryKind::BlobExecutable => {
                let header = repo.find_header(oid).map_err(gix_error)?;
                if header.size() > MAX_POINTER_LEN as u64 {
                    continue;
                }
                let blob = repo.find_blob(oid).map_err(gix_error)?;
                if let Ok(pointer) = LfsPointer::parse(&blob.data) {
                    out.push((path, pointer));
                }
            }
            GitEntryKind::Link | GitEntryKind::Commit => {}
        }
    }
    Ok(())
}

fn tree_of<'repo>(repo: &'repo gix::Repository, rev: &str) -> Result<gix::Tree<'repo>, HfError> {
    let oid = lookup_commit(repo, rev)?;
    repo.find_commit(oid)
        .map_err(gix_error)?
        .tree()
        .map_err(gix_error)
}

/// Every LFS pointer reachable from `rev`.
pub(crate) fn pointers_at(
    repo: &gix::Repository,
    rev: &str,
) -> Result<Vec<(String, LfsPointer)>, HfError> {
    let tree = tree_of(repo, rev)?;
    let mut out = Vec::new();
    collect(repo, &tree, None, "", 0, &mut out)?;
    Ok(out)
}

/// LFS pointers that `new` adds or changes relative to `old`.
///
/// Subtrees with the same object id in both revisions are not read.
pub(crate) fn pointers_between(
    repo: &gix::Repository,
    old: Option<&str>,
    new: &str,
) -> Result<Vec<(String, LfsPointer)>, HfError> {
    let old_tree = match old {
        Some(rev) => Some(tree_of(repo, rev)?),
        None => None,
    };
    let new_tree = tree_of(repo, new)?;
    let mut out = Vec::new();
    collect(repo, &new_tree, old_tree.as_ref(), "", 0, &mut out)?;
    Ok(out)
}
