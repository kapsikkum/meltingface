//! LFS pointer discovery over git trees.

use gix::hash::ObjectId;
use gix::objs::tree::EntryKind as GitEntryKind;
use meltingface_core::HfError;
use meltingface_store::{LfsPointer, MAX_POINTER_LEN};

use crate::error::gix_error;
use crate::repo::{lookup_commit, path_components};

struct Found {
    path: String,
    oid: ObjectId,
    pointer: LfsPointer,
}

fn collect(
    repo: &gix::Repository,
    tree: &gix::Tree<'_>,
    prefix: &str,
    out: &mut Vec<Found>,
) -> Result<(), HfError> {
    for item in tree.iter() {
        let entry = item.map_err(gix_error)?;
        let git_kind = entry.mode().kind();
        let name = entry.filename().to_string();
        let path = if prefix.is_empty() {
            name
        } else {
            format!("{prefix}/{name}")
        };
        match git_kind {
            GitEntryKind::Tree => {
                let subtree = repo.find_tree(entry.oid().to_owned()).map_err(gix_error)?;
                collect(repo, &subtree, &path, out)?;
            }
            GitEntryKind::Blob | GitEntryKind::BlobExecutable => {
                let oid = entry.oid().to_owned();
                let header = repo.find_header(oid).map_err(gix_error)?;
                if header.size() > MAX_POINTER_LEN as u64 {
                    continue;
                }
                let blob = repo.find_blob(oid).map_err(gix_error)?;
                if let Ok(pointer) = LfsPointer::parse(&blob.data) {
                    out.push(Found { path, oid, pointer });
                }
            }
            _ => {}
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
    let mut found = Vec::new();
    collect(repo, &tree, "", &mut found)?;
    Ok(found
        .into_iter()
        .map(|found| (found.path, found.pointer))
        .collect())
}

/// LFS pointers that `new` adds or changes relative to `old`.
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
    let mut found = Vec::new();
    collect(repo, &new_tree, "", &mut found)?;

    let mut out = Vec::new();
    for found in found {
        let changed = match &old_tree {
            None => true,
            Some(tree) => {
                let components = path_components(&found.path)?;
                match tree
                    .lookup_entry(components.iter().copied())
                    .map_err(gix_error)?
                {
                    Some(entry) => entry.oid().to_owned() != found.oid,
                    None => true,
                }
            }
        };
        if changed {
            out.push((found.path, found.pointer));
        }
    }
    Ok(out)
}
