//! Post-push indexing: diff refs after `git receive-pack` exits.
//!
//! Pre-receive is the acceptance gate. Afterwards, index pointers from the
//! refs Git actually moved: even after a successful hook, Git can refuse some
//! ref updates independently. Index intermediate commits too, so their LFS
//! objects stay accessible after the upload grant expires.
//!
//! Pushes to one repository are serialized by [`Hub::lock_push`]; the API holds
//! the guard until `receive-pack` exits so two concurrent pushes cannot
//! interleave their ref snapshots.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};

use meltingface_core::HfError;
use meltingface_db::{DbError, QuotaPublication, Repo, ReservationFinish};
use meltingface_git::scan::{introduced_pointers, Baseline, ObjectEnvironment};
use meltingface_git::GitRepo;
use tokio::sync::{Mutex, OwnedMutexGuard};

use crate::error::db_error;
use crate::hub::Hub;
use crate::push_check::SCAN_TIMEOUT;
use crate::quota::{quota_error, quota_objects};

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

    /// Index a repository after `git receive-pack` exits.
    ///
    /// `before` is the ref snapshot taken before the push. Failures are logged
    /// by the caller: refs may already be live, and the intent remains charged
    /// until recovery can finish indexing it.
    pub async fn index_pushed_refs(
        &self,
        repo: &Repo,
        git: &GitRepo,
        before: &BTreeMap<String, String>,
        publication: &str,
    ) -> Result<(), HfError> {
        let after = git.snapshot_refs().await?;
        let changed = diff_refs(before, &after);
        tokio::time::timeout(
            SCAN_TIMEOUT,
            self.index_lfs(repo, git, before, &changed, publication, false),
        )
        .await
        .map_err(|err| HfError::Internal(err.into()))??;
        if changed.is_empty() {
            return Ok(());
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

    async fn index_lfs(
        &self,
        repo: &Repo,
        git: &GitRepo,
        before: &BTreeMap<String, String>,
        changed: &[RefChange],
        publication: &str,
        recover: bool,
    ) -> Result<(), HfError> {
        let tips: Vec<_> = changed.iter().map(|change| change.new.clone()).collect();
        let pointers = introduced_pointers(
            git.path(),
            &tips,
            Baseline::Snapshot(before),
            &ObjectEnvironment::default(),
        )
        .await?;
        let mut objects = quota_objects(
            pointers
                .iter()
                .map(|pointer| (pointer.oid(), pointer.size())),
        )?;
        if recover {
            let pending: HashSet<_> = self
                .db
                .publication_objects(publication)
                .await
                .map_err(db_error)?
                .into_iter()
                .collect();
            objects.retain(|object| pending.contains(object));
        }
        self.db
            .finish_lfs_reservation(
                publication,
                &repo.id,
                &objects,
                ReservationFinish::Reference,
            )
            .await
            .map_err(quota_error)
    }

    /// Recover indeterminate publications before serving requests (or retrying
    /// a write to one repository under its push lock).
    /// A scan failure leaves the charged intent intact (fail closed).
    pub async fn recover_quota_publications(&self, repo_id: Option<&str>) -> Result<(), HfError> {
        for intent in self.db.git_publications(repo_id).await.map_err(db_error)? {
            let Some(repo) = self
                .db
                .repo_by_id(&intent.repo_id)
                .await
                .map_err(db_error)?
            else {
                continue;
            };
            let before = serde_json::from_str(&intent.before_refs).map_err(HfError::from)?;
            if intent.kind == "import" && !self.import_needs_reconciliation(&repo, &intent).await? {
                continue;
            }
            let git = self.open_git(&repo)?;
            let mut after = git.snapshot_refs().await?;
            if intent.kind == "import" {
                if let Ok(head) = git.resolve_rev("HEAD").await {
                    after.insert("HEAD".into(), head.commit);
                }
            }
            let changed = diff_refs(&before, &after);
            tokio::time::timeout(
                SCAN_TIMEOUT,
                self.index_lfs(
                    &repo,
                    &git,
                    &before,
                    &changed,
                    &intent.id,
                    intent.kind != "push",
                ),
            )
            .await
            .map_err(|err| HfError::Internal(err.into()))??;
        }
        Ok(())
    }

    async fn import_needs_reconciliation(
        &self,
        repo: &Repo,
        intent: &QuotaPublication,
    ) -> Result<bool, HfError> {
        // The import CLI can hold the SQLite writer while renaming the staging
        // repo. Recheck the intent and path *after* acquiring the writer so a
        // stale missing-path check cannot delete a successful concurrent import.
        let map_sql = |err| db_error(DbError::from(err));
        let mut tx = self
            .db
            .write_pool()
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(map_sql)?;
        let pending: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM git_quota_publications WHERE id = ? AND repo_id = ?)",
        )
        .bind(&intent.id)
        .bind(&repo.id)
        .fetch_one(&mut *tx)
        .await
        .map_err(map_sql)?;
        if !pending {
            return Ok(false);
        }
        if tokio::fs::try_exists(self.repo_path(repo)).await? {
            return Ok(true);
        }
        sqlx::query("DELETE FROM repos WHERE id = ?")
            .bind(&repo.id)
            .execute(&mut *tx)
            .await
            .map_err(map_sql)?;
        tx.commit().await.map_err(map_sql)?;
        let staging = self.repos_root.join(format!(".import-{}", repo.id));
        if let Err(err) = tokio::fs::remove_dir_all(staging).await {
            if err.kind() != std::io::ErrorKind::NotFound {
                tracing::warn!(repo = %repo.id, error = %err, "could not remove abandoned import staging");
            }
        }
        Ok(false)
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

/// Blob id of `README.md` at `rev`, `None` when it is absent on that revision.
async fn readme_blob(git: &GitRepo, rev: &str) -> Option<String> {
    match git.get_entry_at_commit(rev, README).await {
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
}
