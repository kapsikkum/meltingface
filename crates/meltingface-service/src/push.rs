//! Post-push indexing: diff refs after `git receive-pack` succeeded.
//!
//! A `post-receive` hook would be a second process without database access, so
//! the API snapshots the refs *before* `receive-pack` runs and this module diffs
//! them afterwards. Pushes never reach this point unless the pre-receive guard in
//! [`crate::push_check`] accepted every LFS pointer they introduce, so missing
//! or foreign LFS objects are rejected by git before any reference moves. Here
//! the guard's accepted pointers are recorded in `repo_lfs_refs`, the model card
//! is re-indexed when the default branch's `README.md` changed, and `updated_at`
//! is bumped.
//!
//! Pushes to one repository are serialized by [`Hub::lock_push`]; the API holds
//! the guard until `receive-pack` exits so two concurrent pushes cannot
//! interleave their ref snapshots.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};

use meltingface_core::HfError;
use meltingface_db::Repo;
use meltingface_git::GitRepo;
use tokio::sync::{Mutex, OwnedMutexGuard};

use crate::error::db_error;
use crate::hub::Hub;

/// Path of the model card inside a repository.
const README: &str = "README.md";

/// Per-repo push locks, keyed by `repos.id`.
///
/// Process-wide rather than a [`Hub`] field: the hub is cloned freely, and a
/// lock must be shared by every clone. Entries are never removed, which is fine
/// for a hub with at most a few thousand repositories.
fn push_locks() -> &'static StdMutex<HashMap<String, Arc<Mutex<()>>>> {
    static LOCKS: OnceLock<StdMutex<HashMap<String, Arc<Mutex<()>>>>> = OnceLock::new();
    LOCKS.get_or_init(|| StdMutex::new(HashMap::new()))
}

/// One reference that moved during a push.
struct RefChange {
    /// Full reference name (`refs/heads/main`).
    name: String,
    /// Previous tip, `None` for a newly created reference.
    old: Option<String>,
    /// New tip.
    new: String,
}

impl Hub {
    /// Lock `repo_id` for a push and return the owned guard.
    ///
    /// The caller keeps the guard alive until `git receive-pack` has exited, so
    /// the before/after ref snapshots of a push cannot interleave with another
    /// push to the same repository.
    pub async fn lock_push(&self, repo_id: &str) -> OwnedMutexGuard<()> {
        let mutex = {
            let mut locks = push_locks()
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            Arc::clone(
                locks
                    .entry(repo_id.to_owned())
                    .or_insert_with(|| Arc::new(Mutex::new(()))),
            )
        };
        mutex.lock_owned().await
    }

    /// Index a repository after a successful `git receive-pack`.
    ///
    /// `before` is the ref snapshot taken before the push. Failures are logged
    /// per step and never fail the push: the objects are already in the
    /// repository, and a follow-up `fsck`/reindex can repair the database.
    pub async fn index_pushed_refs(
        &self,
        repo: &Repo,
        git: &GitRepo,
        before: &BTreeMap<String, String>,
    ) -> Result<(), HfError> {
        let after = git.snapshot_refs().await?;
        let changed = diff_refs(before, &after);
        if changed.is_empty() {
            return Ok(());
        }

        for change in &changed {
            if !is_indexable_ref(&change.name) {
                continue;
            }
            self.index_ref_lfs(repo, git, change).await;
        }

        let head = format!("refs/heads/{}", repo.default_branch);
        if let Some(change) = changed.iter().find(|change| change.name == head) {
            self.reindex_card_if_changed(repo, git, change).await;
        }

        self.db
            .bump_repo_updated_at(&repo.id, None)
            .await
            .map_err(db_error)?;
        Ok(())
    }

    /// Record every LFS object a single updated reference added.
    async fn index_ref_lfs(&self, repo: &Repo, git: &GitRepo, change: &RefChange) {
        let pointers = match git
            .lfs_pointers_between(change.old.as_deref(), &change.new)
            .await
        {
            Ok(pointers) => pointers,
            Err(err) => {
                tracing::warn!(
                    repo = %repo.id,
                    reference = %change.name,
                    error = %err,
                    "could not scan the pushed revision for LFS pointers"
                );
                return;
            }
        };

        for (path, pointer) in pointers {
            let oid = pointer.oid();
            let size = pointer.size();
            match self.blob_exists(oid).await {
                Ok(true) => {
                    // A pointer is only worth indexing when this repository may
                    // claim the blob: it uploaded it (repo-scoped grant) or it
                    // already references it. The blob store is shared, so
                    // existence alone would let a push to repo B claim private
                    // repo A's object by embedding its oid.
                    match self.blob_claimable(&repo.id, oid).await {
                        Ok(true) => {}
                        Ok(false) => {
                            tracing::warn!(
                                repo = %repo.id,
                                oid = %oid,
                                path = %path,
                                "pushed pointer references an LFS object this repository did not upload; not indexing it"
                            );
                            continue;
                        }
                        Err(err) => {
                            tracing::warn!(
                                repo = %repo.id,
                                oid = %oid,
                                error = %err,
                                "could not check whether this repository may claim the LFS object"
                            );
                            continue;
                        }
                    }
                    let Ok(size) = i64::try_from(size) else {
                        tracing::warn!(
                            repo = %repo.id,
                            oid = %oid,
                            path = %path,
                            "LFS object is too large to record"
                        );
                        continue;
                    };
                    if let Err(err) = self.db.upsert_lfs_object(oid.as_str(), size).await {
                        tracing::warn!(repo = %repo.id, oid = %oid, error = %err, "could not record LFS object");
                        continue;
                    }
                    if let Err(err) = self.db.mark_lfs_ref(&repo.id, oid.as_str()).await {
                        tracing::warn!(repo = %repo.id, oid = %oid, error = %err, "could not record LFS reference");
                    }
                }
                Ok(false) => tracing::warn!(
                    repo = %repo.id,
                    oid = %oid,
                    path = %path,
                    "pushed pointer references an LFS object missing from the store"
                ),
                Err(err) => tracing::warn!(
                    repo = %repo.id,
                    oid = %oid,
                    error = %err,
                    "could not check whether an LFS object exists"
                ),
            }
        }
    }

    /// Re-index the model card when the default branch's `README.md` differs.
    async fn reindex_card_if_changed(&self, repo: &Repo, git: &GitRepo, change: &RefChange) {
        let new = readme_blob(git, &change.new).await;
        let old = match change.old.as_deref() {
            Some(old) => readme_blob(git, old).await,
            None => None,
        };
        if new == old {
            return;
        }
        if let Err(err) = self.reindex_card(repo).await {
            tracing::warn!(repo = %repo.id, error = %err, "could not re-index the model card");
        }
    }
}

/// References that carry indexable content (branches and tags).
fn is_indexable_ref(name: &str) -> bool {
    name.starts_with("refs/heads/") || name.starts_with("refs/tags/")
}

/// Blob id of `README.md` at `rev`, `None` when it is absent on that revision.
async fn readme_blob(git: &GitRepo, rev: &str) -> Option<String> {
    match git.get_entry(rev, README).await {
        Ok(entry) => Some(entry.blob_oid),
        Err(_) => None,
    }
}

/// Ref slugs (`refs/heads/main`) whose tip changed between two snapshots.
fn diff_refs(
    before: &BTreeMap<String, String>,
    after: &BTreeMap<String, String>,
) -> Vec<RefChange> {
    let mut changed = Vec::new();
    for (name, new) in after {
        let old = before.get(name.as_str());
        if old == Some(new) {
            continue;
        }
        changed.push(RefChange {
            name: name.clone(),
            old: old.cloned(),
            new: new.clone(),
        });
    }
    changed
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snapshot(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
        entries
            .iter()
            .map(|(name, tip)| ((*name).to_owned(), (*tip).to_owned()))
            .collect()
    }

    #[test]
    fn diffs_created_updated_and_deleted_refs() {
        let before = snapshot(&[
            ("refs/heads/main", "a"),
            ("refs/heads/old", "b"),
            ("refs/heads/same", "c"),
        ]);
        let after = snapshot(&[
            ("refs/heads/main", "d"),
            ("refs/heads/new", "e"),
            ("refs/heads/same", "c"),
        ]);
        let changed = diff_refs(&before, &after);
        let names: Vec<&str> = changed.iter().map(|change| change.name.as_str()).collect();
        assert_eq!(names, vec!["refs/heads/main", "refs/heads/new"]);
        assert_eq!(changed[0].old.as_deref(), Some("a"));
        assert_eq!(changed[0].new, "d");
        // A created reference has no previous tip, so every pointer counts.
        assert_eq!(changed[1].old, None);
        assert_eq!(changed[1].new, "e");
    }

    #[test]
    fn ignores_non_ref_content() {
        assert!(is_indexable_ref("refs/heads/main"));
        assert!(is_indexable_ref("refs/tags/v1"));
        assert!(!is_indexable_ref("HEAD"));
        assert!(!is_indexable_ref("refs/pull/1/head"));
        assert!(!is_indexable_ref("refs/stash"));
    }
}
