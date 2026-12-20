//! Repository administration: create, delete, move, settings.
//!
//! Everything here is the write half of plan §4.3 and the permission gate of
//! plan §6:
//!
//! * creating needs a namespace the actor may write in ([`can_create_in`]),
//!   checked after resolving `organization` (or the caller's own namespace);
//! * deleting and moving need `admin` on the repo, and a move additionally needs
//!   write access to the *destination* namespace;
//! * settings only change the visibility flags — `gated` becomes the boolean the
//!   database stores and `xetEnabled` is ignored;
//! * mirrored repositories are read-only: every write answers `403`, exactly
//!   like `git receive-pack` (plan §4.4).
//!
//! Each successful change is written to the audit log; a failure to audit is
//! logged, never propagated, because the change itself has already happened.

use meltingface_auth::{can_create_in, is_reserved, Action, Actor, AuthDenied};
use meltingface_core::{HfError, RepoId, RepoType};
use meltingface_db::{Db, DbError, Repo};
use sqlx::{Sqlite, Transaction};
use tokio::sync::OwnedMutexGuard;

use crate::error::db_error;
use crate::hub::Hub;

/// Default branch of a freshly created repository.
pub const DEFAULT_BRANCH: &str = "main";

const STALE_REPO: &str =
    "The repository changed or this form is stale. Reload settings and try again.";

struct LockedAdminRepo {
    _guard: OwnedMutexGuard<()>,
    tx: Transaction<'static, Sqlite>,
    repo: Repo,
    actor: Actor,
}

/// Body of `POST /api/repos/create`, union of the 0.x and 1.x/2.x shapes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateRepoRequest {
    /// Repo name segment (no `/`).
    pub name: String,
    /// Namespace; `None` means the caller's own namespace.
    pub organization: Option<String>,
    /// `model` unless the client said otherwise.
    pub repo_type: RepoType,
    /// Resolved visibility (`private` on 0.x, `visibility` on 1.x/2.x).
    pub private: bool,
}

/// Result of [`Hub::create_repo_for`]: the repo plus whether it is new.
///
/// A pre-existing repo is not an error here — `create_repo(exist_ok=True)` needs
/// the URL to tell the client the repo is there, so the API answers `409` with
/// `{"url": ...}` using this row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateRepoOutcome {
    /// The row, newly created or already present.
    pub repo: Repo,
    /// `false` when the repo already existed.
    pub created: bool,
}

/// Visibility flags accepted by `PUT /api/{t}/{repo}/settings`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RepoSettings {
    /// `private` (0.x) / `visibility` (1.x/2.x), already normalised.
    pub private: Option<bool>,
    /// `false` | `"auto"` | `"manual"`.
    pub gated: Option<bool>,
}

impl RepoSettings {
    /// `true` when the client sent nothing we act on.
    pub fn is_empty(&self) -> bool {
        self.private.is_none() && self.gated.is_none()
    }
}

/// Reject writes to a mirrored repository.
pub fn ensure_writable(repo: &Repo) -> Result<(), HfError> {
    if repo.mirror_id.is_some() {
        return Err(HfError::Forbidden);
    }
    Ok(())
}

/// Validate a branch name from `POST|DELETE /api/{t}/{repo}/branch/{branch}`.
///
/// `refs/...` names are refused with `400` as api-compat §8.5 requires (the HF
/// client probes `refs/pr/5` and expects a rejection).
pub fn validate_branch_name(name: &str) -> Result<(), HfError> {
    if name.is_empty() || name.starts_with("refs/") || name == "HEAD" || name.ends_with('/') {
        return Err(HfError::BadRequest(format!("invalid branch name {name:?}")));
    }
    Ok(())
}

/// Validate a tag name from `POST|DELETE /api/{t}/{repo}/tag/{...}`.
pub fn validate_tag_name(name: &str) -> Result<(), HfError> {
    if name.is_empty() || name.starts_with("refs/") || name == "HEAD" || name.ends_with('/') {
        return Err(HfError::BadRequest(format!("invalid tag name {name:?}")));
    }
    Ok(())
}

impl Hub {
    /// Create (or find) a repo for `actor`.
    pub async fn create_repo_for(
        &self,
        actor: &Actor,
        request: &CreateRepoRequest,
    ) -> Result<CreateRepoOutcome, HfError> {
        let namespace = match request.organization.as_deref() {
            Some(namespace) if !namespace.is_empty() => namespace.to_owned(),
            _ => actor.name().ok_or(HfError::Unauthorized)?.to_owned(),
        };
        if is_reserved(&request.name) {
            return Err(HfError::BadRequest(format!(
                "repo name {:?} is reserved",
                request.name
            )));
        }
        let id = RepoId::new(Some(namespace.clone()), request.name.clone())
            .map_err(|err| HfError::BadRequest(err.to_string()))?;

        let resolved = self
            .db
            .resolve_namespace(&namespace)
            .await
            .map_err(db_error)?
            .ok_or_else(|| {
                HfError::BadRequest(format!("namespace {namespace:?} does not exist"))
            })?;
        can_create_in(&self.db, actor, &resolved)
            .await
            .map_err(AuthDenied::into_hf_error)?;

        if let Some(repo) = self.find_repo(request.repo_type, &id).await? {
            return Ok(CreateRepoOutcome {
                repo,
                created: false,
            });
        }

        let repo = self
            .create_repo(
                Some(actor),
                request.repo_type,
                &id,
                request.private,
                DEFAULT_BRANCH,
            )
            .await?;
        self.audit(
            actor,
            "repo.create",
            request.repo_type,
            &id,
            Some(
                serde_json::json!({ "private": request.private, "namespace": namespace })
                    .to_string(),
            ),
        )
        .await;
        Ok(CreateRepoOutcome {
            repo,
            created: true,
        })
    }

    /// Delete a repo: row first (so concurrent reads start failing), then disk.
    pub async fn delete_repo_for(
        &self,
        actor: &Actor,
        repo_type: RepoType,
        id: &RepoId,
    ) -> Result<Repo, HfError> {
        self.delete_repo_inner(actor, repo_type, id, None, None)
            .await
    }

    /// Delete a repo only when `id` still names the expected repository UUID.
    ///
    /// The UUID is rechecked after taking the repository's push lock so a
    /// stale form can never delete a same-name repository recreated later.
    pub async fn delete_repo_for_checked(
        &self,
        actor: &Actor,
        repo_type: RepoType,
        id: &RepoId,
        expected_id: &str,
        confirmation: &str,
    ) -> Result<Repo, HfError> {
        self.delete_repo_inner(actor, repo_type, id, Some(expected_id), Some(confirmation))
            .await
    }

    async fn delete_repo_inner(
        &self,
        actor: &Actor,
        repo_type: RepoType,
        id: &RepoId,
        expected_id: Option<&str>,
        confirmation: Option<&str>,
    ) -> Result<Repo, HfError> {
        let LockedAdminRepo {
            _guard,
            mut tx,
            repo,
            actor,
        } = self
            .lock_admin_repo(actor, repo_type, id, expected_id)
            .await?;
        if confirmation.is_some_and(|text| text != repo.full_id()) {
            return Err(HfError::Conflict(STALE_REPO.into()));
        }
        if !Db::delete_repo_on(&mut tx, &repo.id)
            .await
            .map_err(db_error)?
        {
            return Err(HfError::Conflict(STALE_REPO.into()));
        }
        tx.commit().await.map_err(DbError::from).map_err(db_error)?;
        let path = self.repo_path(&repo);
        if let Err(err) = tokio::fs::remove_dir_all(&path).await {
            if err.kind() != std::io::ErrorKind::NotFound {
                tracing::warn!(repo = %repo.id, path = %path.display(), error = %err, "could not remove the git directory");
            }
        }
        self.audit(&actor, "repo.delete", repo_type, id, None).await;
        Ok(repo)
    }

    /// Rename/move a repo. Pure database work: repositories are stored under a
    /// UUID, so nothing on disk or in git changes.
    pub async fn move_repo_for(
        &self,
        actor: &Actor,
        repo_type: RepoType,
        from: &RepoId,
        to: &RepoId,
    ) -> Result<Repo, HfError> {
        self.move_repo_inner(actor, repo_type, from, to, None).await
    }

    /// Rename/move a repo only when `from` still names the expected UUID.
    ///
    /// The UUID is rechecked after taking the push lock, so a stale form cannot
    /// move a same-name repository that was recreated after the page loaded.
    pub async fn move_repo_for_checked(
        &self,
        actor: &Actor,
        repo_type: RepoType,
        from: &RepoId,
        to: &RepoId,
        expected_id: &str,
    ) -> Result<Repo, HfError> {
        self.move_repo_inner(actor, repo_type, from, to, Some(expected_id))
            .await
    }

    async fn move_repo_inner(
        &self,
        actor: &Actor,
        repo_type: RepoType,
        from: &RepoId,
        to: &RepoId,
        expected_id: Option<&str>,
    ) -> Result<Repo, HfError> {
        let LockedAdminRepo {
            _guard,
            mut tx,
            repo,
            actor,
        } = self
            .lock_admin_repo(actor, repo_type, from, expected_id)
            .await?;
        let Some(namespace) = to.namespace() else {
            return Err(HfError::BadRequest(
                "toRepo must be a namespace/name repository id".into(),
            ));
        };
        if is_reserved(to.name()) {
            return Err(HfError::BadRequest(format!(
                "repo name {:?} is reserved",
                to.name()
            )));
        }
        let destination = self
            .db
            .resolve_namespace(namespace)
            .await
            .map_err(db_error)?
            .ok_or_else(|| {
                HfError::BadRequest(format!("namespace {namespace:?} does not exist"))
            })?;
        can_create_in(&self.db, &actor, &destination)
            .await
            .map_err(AuthDenied::into_hf_error)?;

        let moved = Db::rename_repo_in(&mut tx, &repo.id, Some(&destination.name), to.name())
            .await
            .map_err(db_error)?;
        let moved_id = moved
            .repo_id()
            .map_err(|err| HfError::Internal(err.into()))?;
        tx.commit().await.map_err(DbError::from).map_err(db_error)?;
        self.audit(
            &actor,
            "repo.move",
            repo_type,
            &moved_id,
            Some(serde_json::json!({ "from": from.to_string() }).to_string()),
        )
        .await;
        Ok(moved)
    }

    /// Apply the web visibility form only to its expected repository UUID.
    pub async fn set_visibility_for_checked(
        &self,
        actor: &Actor,
        repo_type: RepoType,
        id: &RepoId,
        expected_id: &str,
        private: bool,
    ) -> Result<Repo, HfError> {
        let LockedAdminRepo {
            _guard,
            mut tx,
            repo,
            actor,
        } = self
            .lock_admin_repo(actor, repo_type, id, Some(expected_id))
            .await?;
        let updated = Db::update_repo_settings_on(&mut tx, &repo.id, Some(private), None, None)
            .await
            .map_err(db_error)?;
        tx.commit().await.map_err(DbError::from).map_err(db_error)?;
        self.audit(
            &actor,
            "repo.settings",
            repo_type,
            id,
            Some(serde_json::json!({ "private": private }).to_string()),
        )
        .await;
        Ok(updated)
    }

    /// Apply `PUT /api/{t}/{repo}/settings`.
    pub async fn update_settings_for(
        &self,
        actor: &Actor,
        repo_type: RepoType,
        id: &RepoId,
        settings: &RepoSettings,
    ) -> Result<Repo, HfError> {
        if settings.is_empty() {
            return Err(HfError::BadRequest(
                "settings payload must contain `visibility`/`private` or `gated`".into(),
            ));
        }
        let LockedAdminRepo {
            _guard,
            mut tx,
            repo,
            actor,
        } = self.lock_admin_repo(actor, repo_type, id, None).await?;
        let updated =
            Db::update_repo_settings_on(&mut tx, &repo.id, settings.private, settings.gated, None)
                .await
                .map_err(db_error)?;
        tx.commit().await.map_err(DbError::from).map_err(db_error)?;
        self.audit(
            &actor,
            "repo.settings",
            repo_type,
            id,
            Some(
                serde_json::json!({
                    "private": settings.private,
                    "gated": settings.gated,
                })
                .to_string(),
            ),
        )
        .await;
        Ok(updated)
    }

    /// Take the Git lock first; never wait for it while holding the SQLite writer.
    /// Once the immediate transaction starts, fresh reads from the WAL read pool
    /// see stable repo names, namespaces, memberships and collaborator grants
    /// through the mutation. Destination checks must use this same write window.
    async fn lock_admin_repo(
        &self,
        actor: &Actor,
        repo_type: RepoType,
        id: &RepoId,
        expected_id: Option<&str>,
    ) -> Result<LockedAdminRepo, HfError> {
        let requested = self.require_repo(actor, repo_type, id).await?;
        self.authorize(actor, &requested, Action::Admin).await?;
        ensure_writable(&requested)?;
        if expected_id.is_some_and(|expected| requested.id != expected) {
            return Err(HfError::Conflict(STALE_REPO.into()));
        }
        let guard = self.lock_push(&requested.id).await;
        let tx = self
            .db
            .write_pool()
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(DbError::from)
            .map_err(db_error)?;
        let repo = self.require_repo(actor, repo_type, id).await?;
        if repo.id != requested.id || expected_id.is_some_and(|expected| repo.id != expected) {
            return Err(HfError::Conflict(STALE_REPO.into()));
        }
        // A queued request must not retain a site admin flag or active account
        // status revoked while it waited. Never expand its authenticated scope.
        let user_id = actor.id().ok_or(HfError::Unauthorized)?;
        let user = self
            .db
            .user_by_id(user_id)
            .await
            .map_err(db_error)?
            .filter(meltingface_db::User::is_active)
            .ok_or(HfError::Unauthorized)?;
        let actor = Actor::user(
            user_id,
            user.username,
            user.is_admin && actor.is_admin(),
            actor.scope(),
        );
        self.authorize(&actor, &repo, Action::Admin).await?;
        ensure_writable(&repo)?;
        Ok(LockedAdminRepo {
            _guard: guard,
            tx,
            repo,
            actor,
        })
    }

    /// Load a repo or report "not found", honouring the anonymous/401 split.
    async fn require_repo(
        &self,
        actor: &Actor,
        repo_type: RepoType,
        id: &RepoId,
    ) -> Result<Repo, HfError> {
        self.find_repo(repo_type, id)
            .await?
            .ok_or_else(|| HfError::repo_not_found(actor.is_anonymous()))
    }

    /// Append an audit entry; failures are logged and swallowed.
    async fn audit(
        &self,
        actor: &Actor,
        action: &str,
        repo_type: RepoType,
        id: &RepoId,
        details: Option<String>,
    ) {
        let target = format!("{}:{}", repo_type.as_str(), id);
        if let Err(err) = self
            .db
            .record_audit(
                Some(&actor.label()),
                action,
                Some(&target),
                details.as_deref(),
            )
            .await
        {
            tracing::warn!(action, target, error = %err, "could not write the audit log");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn repo(mirror: Option<i64>) -> Repo {
        Repo {
            id: "11111111-1111-1111-1111-111111111111".into(),
            repo_type: "model".into(),
            namespace: Some("acme".into()),
            name: "tiny-model".into(),
            private: false,
            gated: false,
            disabled: false,
            created_at: 0,
            updated_at: 0,
            default_branch: DEFAULT_BRANCH.into(),
            mirror_id: mirror,
            card_data: None,
            tags: "[]".into(),
            pipeline_tag: None,
            library_name: None,
            downloads: 0,
            likes: 0,
        }
    }

    #[test]
    fn mirrors_are_read_only() {
        assert!(ensure_writable(&repo(None)).is_ok());
        let err = ensure_writable(&repo(Some(7))).expect_err("mirror");
        assert_eq!(err.status().as_u16(), 403);
    }

    #[test]
    fn settings_need_at_least_one_flag() {
        assert!(RepoSettings::default().is_empty());
        assert!(!RepoSettings {
            private: Some(true),
            gated: None
        }
        .is_empty());
        assert!(!RepoSettings {
            private: None,
            gated: Some(false)
        }
        .is_empty());
    }

    #[test]
    fn branch_names_reject_refs() {
        for good in ["main", "dev/x", "v1.0", "feature-1"] {
            assert!(validate_branch_name(good).is_ok(), "{good}");
        }
        for bad in ["", "HEAD", "refs/pr/5", "refs/heads/main", "trailing/"] {
            assert!(validate_branch_name(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn tag_names_reject_refs() {
        assert!(validate_tag_name("v0.1").is_ok());
        assert!(validate_tag_name("").is_err());
        assert!(validate_tag_name("refs/tags/v1").is_err());
    }
}
