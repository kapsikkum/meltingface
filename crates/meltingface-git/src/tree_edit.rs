//! In-memory tree editor used by the commit builder.
//!
//! Only trees along edited paths are loaded; untouched subtrees keep their
//! object id. Directories that become empty disappear when the tree is
//! written, because git has no empty directories.

use std::collections::BTreeMap;

use gix::bstr::{BString, ByteSlice as _};
use gix::hash::ObjectId;
use gix::objs::tree::{Entry, EntryKind};
use meltingface_core::HfError;

use crate::error::gix_error;

enum Node {
    Leaf { kind: EntryKind, oid: ObjectId },
    Tree(TreeNode),
}

struct TreeNode {
    /// Object id of the unmodified tree, when it exists in the repository.
    oid: Option<ObjectId>,
    /// `None` until the tree is loaded or created.
    children: Option<BTreeMap<BString, Node>>,
}

impl TreeNode {
    fn new_empty() -> Self {
        Self {
            oid: None,
            children: Some(BTreeMap::new()),
        }
    }

    fn load(&mut self, repo: &gix::Repository) -> Result<&mut BTreeMap<BString, Node>, HfError> {
        if self.children.is_none() {
            let oid = self.oid.ok_or_else(|| gix_error("tree node without id"))?;
            let tree = repo.find_tree(oid).map_err(gix_error)?;
            let decoded = tree.decode().map_err(gix_error)?;
            let mut map = BTreeMap::new();
            for entry in &decoded.entries {
                let kind = entry.mode.kind();
                let name = BString::from(entry.filename.as_bytes());
                let node = if kind == EntryKind::Tree {
                    Node::Tree(TreeNode {
                        oid: Some(entry.oid.to_owned()),
                        children: None,
                    })
                } else {
                    Node::Leaf {
                        kind,
                        oid: entry.oid.to_owned(),
                    }
                };
                map.insert(name, node);
            }
            self.children = Some(map);
        }
        Ok(self.children.as_mut().expect("loaded above"))
    }
}

/// Mutable view of a tree, rooted at a commit's tree or at nothing.
pub(crate) struct TreeEditor {
    root: TreeNode,
}

impl TreeEditor {
    pub(crate) fn new(root: Option<ObjectId>) -> Self {
        Self {
            root: match root {
                Some(oid) => TreeNode {
                    oid: Some(oid),
                    children: None,
                },
                None => TreeNode::new_empty(),
            },
        }
    }

    /// Insert or replace a non-tree entry, creating parent directories.
    ///
    /// Fails with [`HfError::Conflict`] when a parent is a file or the target
    /// is an existing directory.
    pub(crate) fn put(
        &mut self,
        repo: &gix::Repository,
        path: &[&str],
        kind: EntryKind,
        oid: ObjectId,
    ) -> Result<(), HfError> {
        debug_assert_ne!(kind, EntryKind::Tree);
        let (last, dirs) = path
            .split_last()
            .ok_or_else(|| HfError::BadRequest("empty path".into()))?;
        let mut node = &mut self.root;
        for (depth, dir) in dirs.iter().enumerate() {
            let children = node.load(repo)?;
            let child = children
                .entry(BString::from(dir.as_bytes()))
                .or_insert_with(|| Node::Tree(TreeNode::new_empty()));
            match child {
                Node::Tree(next) => node = next,
                Node::Leaf { .. } => {
                    return Err(HfError::Conflict(format!(
                        "cannot create {}: {} is a file",
                        path.join("/"),
                        path[..=depth].join("/")
                    )))
                }
            }
        }
        let children = node.load(repo)?;
        if matches!(children.get(last.as_bytes().as_bstr()), Some(Node::Tree(_))) {
            return Err(HfError::Conflict(format!(
                "cannot write {}: it is a directory",
                path.join("/")
            )));
        }
        children.insert(BString::from(last.as_bytes()), Node::Leaf { kind, oid });
        Ok(())
    }

    /// Remove a file (`folder == false`) or a directory with everything below
    /// it (`folder == true`). A missing entry or a kind mismatch is
    /// [`HfError::EntryNotFound`].
    pub(crate) fn delete(
        &mut self,
        repo: &gix::Repository,
        path: &[&str],
        folder: bool,
    ) -> Result<(), HfError> {
        let (last, dirs) = path.split_last().ok_or(HfError::EntryNotFound)?;
        let mut node = &mut self.root;
        for dir in dirs {
            match node.load(repo)?.get_mut(dir.as_bytes().as_bstr()) {
                Some(Node::Tree(next)) => node = next,
                _ => return Err(HfError::EntryNotFound),
            }
        }
        let children = node.load(repo)?;
        let key = last.as_bytes().as_bstr();
        match children.get(key) {
            Some(Node::Tree(_)) if folder => {}
            Some(Node::Leaf { .. }) if !folder => {}
            _ => return Err(HfError::EntryNotFound),
        }
        children.remove(key);
        Ok(())
    }

    /// Write every changed tree and return the id of the root tree.
    pub(crate) fn write(mut self, repo: &gix::Repository) -> Result<ObjectId, HfError> {
        match write_node(repo, &mut self.root)? {
            Some(oid) => Ok(oid),
            None => write_entries(repo, Vec::new()),
        }
    }
}

fn write_entries(repo: &gix::Repository, mut entries: Vec<Entry>) -> Result<ObjectId, HfError> {
    entries.sort();
    let tree = gix::objs::Tree { entries };
    Ok(repo.write_object(&tree).map_err(gix_error)?.detach())
}

/// `None` means the tree is empty and must be omitted from its parent.
fn write_node(repo: &gix::Repository, node: &mut TreeNode) -> Result<Option<ObjectId>, HfError> {
    let Some(children) = node.children.as_mut() else {
        return Ok(node.oid);
    };
    let mut entries = Vec::with_capacity(children.len());
    for (name, child) in children.iter_mut() {
        match child {
            Node::Leaf { kind, oid } => entries.push(Entry {
                mode: (*kind).into(),
                filename: name.clone(),
                oid: *oid,
            }),
            Node::Tree(tree) => {
                if let Some(oid) = write_node(repo, tree)? {
                    entries.push(Entry {
                        mode: EntryKind::Tree.into(),
                        filename: name.clone(),
                        oid,
                    });
                }
            }
        }
    }
    if entries.is_empty() {
        return Ok(None);
    }
    write_entries(repo, entries).map(Some)
}
