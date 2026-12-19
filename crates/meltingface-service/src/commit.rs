//! The Hub commit API: apply an NDJSON commit onto a branch.
//!
//! `POST /api/{t}/{repo}/commit/{rev}` is the single write path behind
//! `upload_file`, `upload_folder`, `create_commit` and `delete_file`
//! (api-compat §8.9). The wire body is parsed by the API crate into a
//! [`CommitPlan`]; this module owns everything that touches git and the
//! database:
//!
//! * the target revision must be a branch (an empty repository's default branch
//!   counts as an empty tree, so the first upload can be a root commit);
//! * `lfsFile` entries must already be in the blob store — a missing or
//!   size-mismatched oid is a `400`, never a silently broken pointer;
//! * an explicit `parentCommit` is a compare-and-swap ([`RefExpect::MustMatch`])
//!   and a stale value is reported as `409 Conflict`, exactly like the HF Hub
//!   (the client turns that into `HfHubHTTPError`);
//! * without `parentCommit` the commit fast-forwards whatever the branch points
//!   at right now ([`RefExpect::CurrentTip`]), which is what the 2.x
//!   `upload_folder` pipeline relies on when it issues many sequential commits;
//! * `create_pr=1` allocates `refs/pr/N`, which must not exist yet.
//!
//! Afterwards the new LFS pointers are recorded in `repo_lfs_refs`, the model
//! card is re-indexed when `README.md` changed on the default branch, and
//! `updated_at` plus the audit log are updated. The per-repository push lock
//! serialises commits against `git receive-pack`.

use std::collections::BTreeMap;

use meltingface_auth::{Action, Actor};
use meltingface_core::HfError;
use meltingface_db::Repo;
use meltingface_git::{CommitBuilder, GitRepo, RefExpect, Signature, SERVER_EMAIL, SERVER_NAME};
use meltingface_store::{LfsPointer, Oid, StoreError};

use crate::error::store_error;
use crate::hub::Hub;
use crate::quota::quota_objects;

/// Path of the model card inside a repository.
const README: &str = "README.md";

/// How many `refs/pr/N` allocations to try before giving up on contention.
const MAX_PR_ATTEMPTS: usize = 8;

/// The `header` line of a commit payload.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CommitHeader {
    /// First line of the commit message (mandatory in practice).
    pub summary: String,
    /// Body, appended after a blank line when non-empty.
    pub description: String,
    /// Optional compare-and-swap target (the caller's idea of the branch tip).
    pub parent_commit: Option<String>,
}

/// One operation of a commit payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitOp {
    /// A regular file; `content` is already decoded.
    File {
        /// Repository-relative path.
        path: String,
        /// Decoded bytes (the wire format is base64).
        content: Vec<u8>,
    },
    /// A file stored as a git-lfs pointer; the blob must be in the store.
    LfsFile {
        /// Repository-relative path.
        path: String,
        /// Lowercase hex sha256 of the content.
        oid: String,
        /// Declared size; copied files omit it and the store decides.
        size: Option<u64>,
    },
    /// Delete one file.
    DeletedFile {
        /// Repository-relative path.
        path: String,
    },
    /// Delete a directory and everything below it.
    DeletedFolder {
        /// Repository-relative path.
        path: String,
    },
}

/// A fully parsed commit body.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CommitPlan {
    /// Commit message and optional CAS parent.
    pub header: CommitHeader,
    /// Operations, applied in order.
    pub ops: Vec<CommitOp>,
}

impl CommitPlan {
    /// `true` when the plan touches the model card at the repository root.
    pub fn touches_readme(&self) -> bool {
        self.ops.iter().any(|op| match op {
            CommitOp::File { path, .. } | CommitOp::DeletedFile { path } => path == README,
            // Deleting the root folder removes the card as well.
            CommitOp::DeletedFolder { path } => path.is_empty(),
            CommitOp::LfsFile { .. } => false,
        })
    }

    /// The commit message HF would render: summary, blank line, description.
    pub fn message(&self) -> String {
        let summary = self.header.summary.trim_end();
        let description = self.header.description.trim();
        let mut message = summary.to_owned();
        if !description.is_empty() {
            if !message.is_empty() {
                message.push_str("\n\n");
            }
            message.push_str(description);
        }
        message
    }
}

/// What [`Hub::apply_commit`] produced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppliedCommit {
    /// Hex id of the new commit.
    pub commit: String,
    /// Branch the commit landed on (short name).
    pub branch: String,
    /// `Some(N)` when the commit created `refs/pr/N`.
    pub pull_request: Option<u64>,
    /// `(oid, size)` of the LFS objects the commit references.
    pub lfs_objects: Vec<(String, u64)>,
    /// `true` when the tree is identical to the parent's (message-only commit).
    pub no_change: bool,
}

impl Hub {
    /// Apply a commit to `rev` (a branch name) on behalf of `actor`.
    ///
    /// `create_pr` allocates `refs/pr/N` off the branch tip instead of moving the
    /// branch, mirroring `?create_pr=1`.
    pub async fn apply_commit(
        &self,
        repo: &Repo,
        rev: &str,
        plan: &CommitPlan,
        actor: &Actor,
        create_pr: bool,
    ) -> Result<AppliedCommit, HfError> {
        crate::repo_admin::ensure_writable(repo)?;
        if plan.ops.is_empty() {
            return Err(HfError::BadRequest("commit has no operations".into()));
        }

        let git = self.open_git(repo)?;
        // Serialise against `git receive-pack` for this repository.
        let _guard = self.lock_push(&repo.id).await;
        let current = self
            .db
            .repo_by_id(&repo.id)
            .await
            .map_err(crate::db_error)?
            .ok_or(HfError::RepoNotFound)?;
        if current.namespace != repo.namespace || current.name != repo.name {
            return Err(HfError::Conflict("Repository changed; retry".into()));
        }
        crate::repo_admin::ensure_writable(&current)?;
        self.authorize(actor, &current, Action::Write).await?;
        self.recover_quota_publications(Some(&repo.id)).await?;

        let branch = branch_name(rev)?;
        let base = self.base_commit(repo, &git, &branch).await?;
        let lfs_objects = self.check_lfs_objects(repo, plan).await?;
        let published = published_lfs(plan, &lfs_objects);
        let objects = quota_objects(published.values().map(|object| (&object.oid, object.size)))?;
        let mut reservation = self.reserve_lfs(&repo.id, objects, true).await?;

        let author_name = actor.name().ok_or(HfError::Unauthorized)?.to_owned();
        let author = Signature::now(
            author_name.clone(),
            format!("{author_name}@users.noreply.meltingface"),
        );
        let committer = Signature::now(SERVER_NAME, SERVER_EMAIL);
        let message = plan.message();

        let before = if published.is_empty() {
            BTreeMap::new()
        } else {
            git.snapshot_refs().await?
        };
        let (commit, pull_request, no_change) = reservation
            .publish(self, "commit", &before, async {
                if create_pr {
                    self.commit_pull_request(
                        &git,
                        plan,
                        &lfs_objects,
                        base.as_deref(),
                        &author,
                        &committer,
                        &message,
                    )
                    .await
                } else {
                    let expect = match plan.header.parent_commit.as_deref() {
                        Some(parent) => RefExpect::MustMatch(parent.to_owned()),
                        None => RefExpect::CurrentTip,
                    };
                    // `CurrentTip` insists on having no explicit parent; an explicit or
                    // matching commit builds on the branch tip resolved above.
                    let parent = match plan.header.parent_commit {
                        None => None,
                        Some(_) => base.clone(),
                    };
                    let mut builder = git.commit_builder(parent.as_deref());
                    apply_ops(&mut builder, plan, &lfs_objects)?;
                    let outcome = builder
                        .commit(author, committer, &message, &branch, expect)
                        .await
                        .map_err(cas_conflict)?;
                    Ok((outcome.commit, None, outcome.no_change))
                }
            })
            .await?;

        self.after_commit(repo, plan, &commit, actor, pull_request)
            .await?;

        Ok(AppliedCommit {
            commit,
            branch,
            pull_request,
            lfs_objects: published
                .into_values()
                .map(|object| (object.oid.as_str().to_owned(), object.size))
                .collect(),
            no_change,
        })
    }

    /// Resolve the branch tip, treating an empty repository's default branch as
    /// an empty tree.
    async fn base_commit(
        &self,
        repo: &Repo,
        git: &GitRepo,
        branch: &str,
    ) -> Result<Option<String>, HfError> {
        match git.resolve_rev(branch).await {
            Ok(resolved) => match resolved.ref_name.as_deref() {
                Some(name) if name.starts_with("refs/heads/") => Ok(Some(resolved.commit)),
                Some(_) => Err(HfError::BadRequest(format!(
                    "revision {branch:?} is not a branch; commits must target a branch"
                ))),
                None => Err(HfError::BadRequest(format!(
                    "revision {branch:?} is a commit id; commits must target a branch"
                ))),
            },
            Err(HfError::RevisionNotFound) => {
                let refs = git.list_refs().await?;
                if refs.branches.is_empty() && branch == repo.default_branch {
                    Ok(None)
                } else {
                    Err(HfError::RevisionNotFound)
                }
            }
            Err(err) => Err(err),
        }
    }

    /// Verify every `lfsFile` oid is claimable by this repository and fix its
    /// size.
    ///
    /// "Claimable" means the repository uploaded the object under a repo-scoped
    /// grant or already references it; existence in the shared blob store is
    /// deliberately *not* enough (a write to repo B must not be able to claim
    /// private repo A's blob by naming its oid).
    async fn check_lfs_objects(
        &self,
        repo: &Repo,
        plan: &CommitPlan,
    ) -> Result<Vec<Option<ResolvedLfs>>, HfError> {
        let mut out = Vec::with_capacity(plan.ops.len());
        for op in &plan.ops {
            let (path, parsed, size) = match op {
                CommitOp::LfsFile { path, oid, size } => {
                    let parsed = Oid::from_hex(oid).map_err(|_| {
                        HfError::BadRequest(format!(
                            "lfsFile {path:?} has an invalid sha256 oid {oid:?}"
                        ))
                    })?;
                    (path, parsed, *size)
                }
                CommitOp::File { path, content } => {
                    let Ok(pointer) = LfsPointer::parse(content) else {
                        out.push(None);
                        continue;
                    };
                    (path, pointer.oid().clone(), Some(pointer.size()))
                }
                _ => {
                    out.push(None);
                    continue;
                }
            };
            // Check the repo claim before any shared-store lookup. In
            // particular, return the same rejection for unclaimed OIDs
            // regardless of their presence in the bucket.
            if !self.blob_claimable(&repo.id, &parsed).await? {
                return Err(HfError::BadRequest(format!(
                    "lfsFile {path:?} references oid {parsed}, which this repository did not upload and does not already reference"
                )));
            }
            let stored = match self.store.size(&parsed).await {
                Ok(size) => size,
                Err(StoreError::NotFound(_)) => {
                    return Err(HfError::BadRequest(format!(
                        "lfsFile {path:?} references oid {parsed}, which is not in the blob store"
                    )));
                }
                Err(err) => return Err(store_error(err)),
            };
            if let Some(declared) = size {
                if declared != stored {
                    return Err(HfError::BadRequest(format!(
                        "lfsFile {path:?} declares {declared} bytes but oid {parsed} is {stored} bytes"
                    )));
                }
            }
            out.push(Some(ResolvedLfs {
                oid: parsed,
                size: stored,
            }));
        }
        Ok(out)
    }

    /// Build a commit on `refs/pr/N` off `base`, retrying when another writer
    /// took the same number.
    #[allow(clippy::too_many_arguments)]
    async fn commit_pull_request(
        &self,
        git: &GitRepo,
        plan: &CommitPlan,
        lfs_objects: &[Option<ResolvedLfs>],
        base: Option<&str>,
        author: &Signature,
        committer: &Signature,
        message: &str,
    ) -> Result<(String, Option<u64>, bool), HfError> {
        let mut attempt = 0;
        loop {
            let number = next_pr_number(git).await?;
            let reference = format!("refs/pr/{number}");
            let mut builder = git.commit_builder(base);
            apply_ops(&mut builder, plan, lfs_objects)?;
            let result = builder
                .commit(
                    author.clone(),
                    committer.clone(),
                    message,
                    &reference,
                    RefExpect::MustNotExist,
                )
                .await;
            match result {
                Ok(outcome) => return Ok((outcome.commit, Some(number), outcome.no_change)),
                Err(HfError::PreconditionFailed(_)) if attempt + 1 < MAX_PR_ATTEMPTS => {
                    attempt += 1;
                    continue;
                }
                Err(err) => return Err(cas_conflict(err)),
            }
        }
    }

    /// Database, card and audit bookkeeping after a successful commit.
    async fn after_commit(
        &self,
        repo: &Repo,
        plan: &CommitPlan,
        commit: &str,
        actor: &Actor,
        pull_request: Option<u64>,
    ) -> Result<(), HfError> {
        if plan.touches_readme() && pull_request.is_none() {
            if let Err(err) = self.reindex_card(repo).await {
                tracing::warn!(repo = %repo.id, error = %err, "could not re-index the model card");
            }
        }
        if let Err(err) = self.db.bump_repo_updated_at(&repo.id, None).await {
            tracing::warn!(repo = %repo.id, error = %err, "could not bump updated_at");
        }

        let target = format!("{}:{}", repo.repo_type, repo.full_id());
        let details = serde_json::json!({
            "commit": commit,
            "operations": plan.ops.len(),
            "pullRequest": pull_request,
        });
        if let Err(err) = self
            .db
            .record_audit(
                Some(&actor.label()),
                "repo.commit",
                Some(&target),
                Some(&details.to_string()),
            )
            .await
        {
            tracing::warn!(repo = %repo.id, error = %err, "could not write the audit log");
        }
        Ok(())
    }
}

/// An `lfsFile` whose oid the store confirmed.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ResolvedLfs {
    /// Validated oid.
    oid: Oid,
    /// Real byte size from the store.
    size: u64,
}

/// Only new pointers that survive all operations enter the durable index.
fn published_lfs<'a>(
    plan: &'a CommitPlan,
    objects: &'a [Option<ResolvedLfs>],
) -> BTreeMap<String, &'a ResolvedLfs> {
    let mut pointers = BTreeMap::new();
    for (op, object) in plan.ops.iter().zip(objects) {
        match op {
            CommitOp::File { path, .. } | CommitOp::LfsFile { path, .. } => {
                if let Some(object) = object {
                    pointers.insert(path.clone(), object);
                } else {
                    pointers.remove(path);
                }
            }
            CommitOp::DeletedFile { path } => {
                pointers.remove(path);
            }
            CommitOp::DeletedFolder { path } if path.is_empty() => pointers.clear(),
            CommitOp::DeletedFolder { path } => {
                let prefix = format!("{path}/");
                // Slash and '0' are consecutive ASCII bytes: this range
                // is exactly the descendants of the directory.
                let descendants: Vec<_> = pointers
                    .range(prefix..format!("{path}0"))
                    .map(|(path, _)| path.clone())
                    .collect();
                for path in descendants {
                    pointers.remove(&path);
                }
            }
        }
    }
    pointers
}

/// Short branch name for a revision, rejecting everything that is not a branch.
fn branch_name(rev: &str) -> Result<String, HfError> {
    let short = rev.strip_prefix("refs/heads/").unwrap_or(rev);
    if short.is_empty() || short.starts_with("refs/") || short == "HEAD" {
        return Err(HfError::BadRequest(format!(
            "revision {rev:?} is not a branch; commits must target a branch"
        )));
    }
    Ok(short.to_owned())
}

/// Allocate the next free `refs/pr/N` number.
async fn next_pr_number(git: &GitRepo) -> Result<u64, HfError> {
    let refs = git.list_refs().await?;
    let mut highest = 0u64;
    for (name, _) in &refs.pulls {
        if let Some(number) = name
            .strip_prefix("refs/pr/")
            .and_then(|number| number.parse::<u64>().ok())
        {
            highest = highest.max(number);
        }
    }
    Ok(highest + 1)
}

/// Queue the plan's operations on `builder`.
fn apply_ops(
    builder: &mut CommitBuilder,
    plan: &CommitPlan,
    lfs_objects: &[Option<ResolvedLfs>],
) -> Result<(), HfError> {
    for (op, object) in plan.ops.iter().zip(lfs_objects) {
        match op {
            CommitOp::File { path, content } => {
                builder.put_file(path, content.clone())?;
            }
            CommitOp::LfsFile { path, .. } => {
                let resolved = object.as_ref().ok_or(HfError::EntryNotFound)?;
                builder.put_lfs(path, &LfsPointer::new(resolved.oid.clone(), resolved.size))?;
            }
            CommitOp::DeletedFile { path } => {
                builder.delete_file(path)?;
            }
            CommitOp::DeletedFolder { path } => {
                builder.delete_folder(path)?;
            }
        }
    }
    Ok(())
}

/// A stale `parentCommit` is a `409` in the HF API, not a `412`.
fn cas_conflict(err: HfError) -> HfError {
    match err {
        HfError::PreconditionFailed(message) => HfError::Conflict(message),
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn op_file(path: &str, content: &[u8]) -> CommitOp {
        CommitOp::File {
            path: path.to_owned(),
            content: content.to_vec(),
        }
    }

    #[test]
    fn message_joins_summary_and_description() {
        let plan = CommitPlan {
            header: CommitHeader {
                summary: "add model".into(),
                description: "longer body\n".into(),
                parent_commit: None,
            },
            ops: vec![op_file("a.txt", b"a")],
        };
        assert_eq!(plan.message(), "add model\n\nlonger body");
    }

    #[test]
    fn message_without_description() {
        let plan = CommitPlan {
            header: CommitHeader {
                summary: "add model  ".into(),
                description: String::new(),
                parent_commit: None,
            },
            ops: vec![op_file("a.txt", b"a")],
        };
        assert_eq!(plan.message(), "add model");
    }

    #[test]
    fn readme_detection() {
        let mut plan = CommitPlan::default();
        plan.ops.push(op_file("config.json", b"{}"));
        assert!(!plan.touches_readme());
        plan.ops.push(op_file("README.md", b"# card"));
        assert!(plan.touches_readme());

        let delete_root = CommitPlan {
            header: CommitHeader::default(),
            ops: vec![CommitOp::DeletedFolder {
                path: String::new(),
            }],
        };
        assert!(delete_root.touches_readme());
    }

    #[test]
    fn branch_names_are_validated() {
        assert_eq!(branch_name("main").expect("main"), "main");
        assert_eq!(branch_name("dev/x").expect("dev/x"), "dev/x");
        assert_eq!(branch_name("refs/heads/main").expect("full ref"), "main");
        for bad in ["", "HEAD", "refs/pr/1"] {
            assert!(branch_name(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn stale_parent_is_reported_as_conflict() {
        let err = cas_conflict(HfError::PreconditionFailed("stale".into()));
        assert!(matches!(err, HfError::Conflict(_)));
        assert_eq!(err.status().as_u16(), 409);
        // Everything else passes through untouched.
        assert!(matches!(
            cas_conflict(HfError::BadRequest("bad".into())),
            HfError::BadRequest(_)
        ));
    }
}
