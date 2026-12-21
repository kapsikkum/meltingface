//! LFS pointer discovery over git trees.
//!
//! Only regular file entries whose blob is at most [`MAX_POINTER_LEN`] bytes
//! and parses as a pointer count. Symlinks and submodules never do.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

use gix::bstr::BString;
use gix::hash::ObjectId;
use gix::objs::tree::EntryKind as GitEntryKind;
use meltingface_core::HfError;
use meltingface_store::{is_pointer, LfsPointer, Oid, MAX_POINTER_LEN};

use crate::error::{gix_error, internal};
use crate::repo::{exact_commit_oid, lookup_commit, MAX_WALK_DEPTH};

/// Upper bound on commits walked by [`pointers_in_history`].
///
/// The walk is breadth first from every reference, so a truncated scan still
/// covers every ref tip. Callers must treat `truncated` as "incomplete": the
/// fsck report says so and GC refuses to treat missing pointers as safe to
/// delete.
pub const MAX_HISTORY_COMMITS: usize = 200_000;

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
    commit_tree(repo, oid)
}

fn commit_tree<'repo>(
    repo: &'repo gix::Repository,
    oid: ObjectId,
) -> Result<gix::Tree<'repo>, HfError> {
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

/// Every LFS pointer at an exact commit id.
pub(crate) fn pointers_at_commit(
    repo: &gix::Repository,
    commit: &str,
) -> Result<Vec<(String, LfsPointer)>, HfError> {
    let oid = exact_commit_oid(repo, commit)?;
    let tree = commit_tree(repo, oid)?;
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

// ---------------------------------------------------------------------------
// Whole-history discovery
// ---------------------------------------------------------------------------

/// One LFS object reachable from any reference, including historical commits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryPointer {
    /// Lowercase hex sha256.
    pub oid: String,
    /// Declared content size.
    pub size: u64,
    /// Every repo-relative path that referenced this oid, sorted.
    pub paths: Vec<String>,
}

/// Result of walking every commit reachable from every reference.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HistoryScan {
    /// Deduplicated by oid and declared size.
    pub pointers: Vec<HistoryPointer>,
    /// Every path for each LFS oid at a reference tip.
    ///
    /// Mirrors only download the objects at their published tips, so callers
    /// can treat a missing historical-only oid as expected policy rather than
    /// data loss.
    pub tip_paths: BTreeMap<Oid, BTreeSet<String>>,
    /// Commits visited.
    pub commits: usize,
    /// References inspected (symbolic `HEAD` excluded).
    pub refs: usize,
    /// Reference names outside the public namespaces (`heads`, `tags`, `pr`).
    /// Their commits are still walked; callers may treat their presence as a
    /// sign that an import or mirror publish was interrupted.
    pub uncertain_refs: Vec<String>,
    /// Ref/tree/commit problems that did not abort the walk.
    pub errors: Vec<String>,
    /// `true` when [`MAX_HISTORY_COMMITS`] stopped the walk early.
    pub truncated: bool,
}

/// Peel a reference target to a commit, following annotated tags.
fn commit_of(repo: &gix::Repository, target: ObjectId) -> Result<Option<ObjectId>, HfError> {
    let Some(object) = repo.try_find_object(target).map_err(gix_error)? else {
        return Ok(None);
    };
    match object.kind {
        gix::objs::Kind::Commit => Ok(Some(target)),
        gix::objs::Kind::Tag => match object.peel_to_kind(gix::objs::Kind::Commit) {
            Ok(peeled) => Ok(Some(peeled.id)),
            Err(_) => Ok(None),
        },
        _ => Ok(None),
    }
}

fn public_ref(name: &str) -> bool {
    name.starts_with("refs/heads/")
        || name.starts_with("refs/tags/")
        || name.starts_with("refs/pr/")
}

/// Collect pointers below `tree`, caching parsed blobs by object id.
fn collect_cached(
    repo: &gix::Repository,
    tree: &gix::Tree<'_>,
    prefix: &str,
    depth: usize,
    cache: &mut HashMap<ObjectId, Option<LfsPointer>>,
    out: &mut Vec<(String, LfsPointer)>,
) -> Result<(), HfError> {
    if depth > MAX_WALK_DEPTH {
        return Err(internal("scan lfs history", "directory nesting too deep"));
    }
    for item in tree.iter() {
        let entry = item.map_err(gix_error)?;
        let kind = entry.mode().kind();
        let oid = entry.oid().to_owned();
        let name = entry.filename().to_string();
        let path = if prefix.is_empty() {
            name
        } else {
            format!("{prefix}/{name}")
        };
        match kind {
            GitEntryKind::Tree => {
                let subtree = repo.find_tree(oid).map_err(gix_error)?;
                collect_cached(repo, &subtree, &path, depth + 1, cache, out)?;
            }
            GitEntryKind::Blob | GitEntryKind::BlobExecutable => {
                let pointer = match cache.get(&oid) {
                    Some(cached) => cached.clone(),
                    None => {
                        let header = repo.find_header(oid).map_err(gix_error)?;
                        let parsed = if header.size() > MAX_POINTER_LEN as u64 {
                            None
                        } else {
                            let blob = repo.find_blob(oid).map_err(gix_error)?;
                            parse_for_maintenance(&blob.data)?
                        };
                        cache.insert(oid, parsed.clone());
                        parsed
                    }
                };
                if let Some(pointer) = pointer {
                    out.push((path, pointer));
                }
            }
            GitEntryKind::Link | GitEntryKind::Commit => {}
        }
    }
    Ok(())
}

/// Every LFS pointer reachable from every reference, walking full history.
pub(crate) fn pointers_in_history(repo: &gix::Repository) -> Result<HistoryScan, HfError> {
    let mut scan = HistoryScan::default();
    let mut queue: VecDeque<ObjectId> = VecDeque::new();
    let mut seen: HashSet<ObjectId> = HashSet::new();
    let mut tip_commits: HashSet<ObjectId> = HashSet::new();

    let platform = repo.references().map_err(gix_error)?;
    let iter = platform.all().map_err(gix_error)?;
    for item in iter {
        let mut reference = match item {
            Ok(reference) => reference,
            Err(err) => {
                scan.errors.push(format!("reading a reference: {err}"));
                continue;
            }
        };
        let name = reference.name().to_string();
        if name == "HEAD" {
            continue;
        }
        scan.refs += 1;
        if !public_ref(&name) {
            scan.uncertain_refs.push(name.clone());
        }
        let target = match reference.peel_to_id() {
            Ok(id) => Some(id.detach()),
            Err(_) => reference.target().try_id().map(|id| id.to_owned()),
        };
        let Some(target) = target else {
            scan.errors
                .push(format!("reference {name} has no object target"));
            continue;
        };
        match commit_of(repo, target) {
            Ok(Some(commit)) => {
                tip_commits.insert(commit);
                if seen.insert(commit) {
                    queue.push_back(commit);
                }
            }
            Ok(None) => scan
                .errors
                .push(format!("reference {name} does not peel to a commit")),
            Err(err) => scan.errors.push(format!("reference {name}: {err}")),
        }
    }

    match repo.head() {
        Ok(head)
            if head.is_unborn()
                && scan.refs == 0
                && head
                    .referent_name()
                    .is_some_and(|name| name.to_string().starts_with("refs/heads/")) => {}
        Ok(head) if head.is_unborn() => scan.errors.push(
            "HEAD points to an unborn branch in a non-empty or unexpected ref namespace".into(),
        ),
        Ok(head) if head.is_detached() => {
            scan.uncertain_refs.push("HEAD (detached)".into());
            match repo.head_commit() {
                Ok(commit) if seen.insert(commit.id) => queue.push_back(commit.id),
                Ok(_) => {}
                Err(err) => scan.errors.push(format!("detached HEAD: {err}")),
            }
        }
        Ok(_) => {}
        Err(err) => scan.errors.push(format!("HEAD: {err}")),
    }

    let mut merged: BTreeMap<(Oid, u64), BTreeSet<String>> = BTreeMap::new();
    let mut roots_seen = HashSet::new();
    let mut cache: HashMap<ObjectId, Option<LfsPointer>> = HashMap::new();
    while let Some(oid) = queue.pop_front() {
        if scan.commits >= MAX_HISTORY_COMMITS {
            scan.truncated = true;
            break;
        }
        scan.commits += 1;
        let commit = match repo.find_commit(oid) {
            Ok(commit) => commit,
            Err(err) => {
                scan.errors.push(format!("commit {oid}: {err}"));
                continue;
            }
        };
        let parents = match commit.decode() {
            Ok(decoded) => decoded
                .parents
                .iter()
                .map(|id| ObjectId::from_hex(id.as_ref()).map_err(gix_error))
                .collect::<Result<Vec<_>, _>>(),
            Err(err) => Err(gix_error(err)),
        };
        match parents {
            Ok(parents) => {
                for parent in parents {
                    if seen.insert(parent) {
                        queue.push_back(parent);
                    }
                }
            }
            Err(err) => scan.errors.push(format!("commit {oid} decode: {err}")),
        }
        let tree = match commit.tree() {
            Ok(tree) => tree,
            Err(err) => {
                scan.errors.push(format!("commit {oid} tree: {err}"));
                continue;
            }
        };
        if !roots_seen.insert(tree.id) {
            continue;
        }
        let mut found = Vec::new();
        if let Err(err) = collect_cached(repo, &tree, "", 0, &mut cache, &mut found) {
            scan.errors.push(format!("commit {oid} tree walk: {err}"));
        }
        for (path, pointer) in found {
            if tip_commits.contains(&oid) {
                scan.tip_paths
                    .entry(pointer.oid().clone())
                    .or_default()
                    .insert(path.clone());
            }
            merged
                .entry((pointer.oid().clone(), pointer.size()))
                .or_default()
                .insert(path);
        }
    }

    scan.uncertain_refs.sort();
    scan.uncertain_refs.dedup();
    scan.errors.sort();
    scan.errors.dedup();
    scan.pointers = merged
        .into_iter()
        .map(|((oid, size), paths)| HistoryPointer {
            oid: oid.as_str().to_owned(),
            size,
            paths: paths.into_iter().collect(),
        })
        .collect();
    Ok(scan)
}

fn parse_for_maintenance(bytes: &[u8]) -> Result<Option<LfsPointer>, HfError> {
    if is_pointer(bytes) {
        return LfsPointer::parse(bytes)
            .map(Some)
            .map_err(|err| internal("malformed LFS pointer", err));
    }
    Ok(None)
}

/// Protect pointers in all locally stored objects, including Git commits the
/// server can still serve by SHA after their last ref was deleted.
pub(crate) fn stored_pointer_oids(repo: &gix::Repository) -> Result<HashSet<Oid>, HfError> {
    let mut marked = HashSet::new();
    for (index, id) in repo.objects.iter().map_err(gix_error)?.enumerate() {
        if index >= 2_000_000 {
            return Err(internal("scan Git objects", "object cap reached"));
        }
        let id = id.map_err(gix_error)?;
        let header = repo.find_header(id).map_err(gix_error)?;
        if header.kind() == gix::objs::Kind::Blob && header.size() <= MAX_POINTER_LEN as u64 {
            let blob = repo.find_blob(id).map_err(gix_error)?;
            if let Some(pointer) = parse_for_maintenance(&blob.data)? {
                marked.insert(pointer.oid().clone());
            }
        }
    }
    Ok(marked)
}
