//! The [`Hub`]: database, blob store, configuration, and bare git repos.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use meltingface_auth::{authorize_or_hf, can_create_in, is_reserved, Action, Actor};
use meltingface_core::{Config, HfError, RepoId, RepoType};
use meltingface_db::{CardMeta, Db, DbError, NewRepo, Repo};
use meltingface_git::{EntryKind, GitRepo};
use meltingface_store::{DynBlobStore, FsBlobStore};

use crate::card::{parse_card, MAX_README_BYTES};
use crate::error::{db_error, store_error};
use crate::push_check::{hook_executable, install_push_hooks};
use crate::secret::SECRET_LEN;
use crate::xet::XetService;

/// Everything the API needs to answer a request, minus HTTP state.
#[derive(Clone)]
pub struct Hub {
    /// Database handle (write + read pools).
    pub db: Db,
    /// Content-addressed LFS blob store.
    pub store: DynBlobStore,
    /// Process configuration the hub was built from.
    pub cfg: Config,
    /// Directory holding `{repo uuid}.git` bare repositories.
    pub repos_root: PathBuf,
    /// Server-owned git hook directory mounted as `core.hooksPath` for every
    /// `git receive-pack` (see [`crate::push_check`]).
    pub hooks_path: PathBuf,
    /// Executable the push hook runs (`melt`; `MELT_PUSH_HOOK_EXE` for tests).
    pub hook_exe: PathBuf,
    /// Raw 32-byte server secret from `{data}/secret.key`.
    ///
    /// Never used directly: features derive purpose-bound keys from it with
    /// `meltingface_service::secret::derive_key`.
    pub secret: [u8; SECRET_LEN],
    /// Key that signs LFS upload/verify URLs (`derive_key(secret, "lfs-upload-v1")`).
    pub lfs_upload_key: [u8; SECRET_LEN],
    /// Xet CAS ingest, when `MELT_XET_ENABLED` allows it.
    pub xet: Option<XetService>,
}

impl Hub {
    /// Build a hub for `cfg`: create the data directories, load (or create) the
    /// server secret, open the database (applying migrations) and the blob
    /// store, and prepare the Xet ingest service when it is enabled.
    pub async fn open(cfg: &Config) -> Result<Self, HfError> {
        tokio::fs::create_dir_all(&cfg.data_dir)
            .await
            .map_err(|err| HfError::Internal(anyhow::anyhow!(err)))?;
        let repos_root = cfg.data_dir.join("repos");
        tokio::fs::create_dir_all(&repos_root)
            .await
            .map_err(|err| HfError::Internal(anyhow::anyhow!(err)))?;

        let secret = crate::secret::load_or_create_secret_for(cfg).map_err(|err| {
            HfError::Internal(anyhow::anyhow!(
                "loading server secret from {}: {err}",
                crate::secret::secret_path_for(cfg).display()
            ))
        })?;
        let lfs_upload_key =
            crate::secret::derive_key(&secret, crate::secret::LFS_UPLOAD_KEY_LABEL);
        let xet = XetService::open_if_enabled(cfg, &secret).await?;

        let db = Db::connect(&cfg.database_url())
            .await
            .map_err(|err| HfError::Internal(anyhow::anyhow!("opening database: {err}")))?;
        // `FsBlobStore` roots at the data dir: it writes `blobs/sha256/...` and
        // stages uploads in `tmp/`, exactly as plan §3.2 describes.
        let store: DynBlobStore = Arc::new(
            FsBlobStore::new(cfg.data_dir.clone())
                .await
                .map_err(|err| HfError::Internal(anyhow::anyhow!("opening blob store: {err}")))?,
        );
        // Pushes are only accepted through a server-owned pre-receive hook.
        // Failing to install it fails the whole open: a hub that cannot validate
        // pushes must not serve write access (fail closed).
        let hooks_path = install_push_hooks(&cfg.data_dir).await?;
        let hook_exe = hook_executable()?;
        Ok(Self {
            db,
            store,
            cfg: cfg.clone(),
            repos_root,
            hooks_path,
            hook_exe,
            secret,
            lfs_upload_key,
            xet,
        })
    }

    /// On-disk path of a repo's bare git directory.
    pub fn repo_path(&self, repo: &Repo) -> PathBuf {
        self.repos_root.join(format!("{}.git", repo.id))
    }

    /// Look a repo up without deciding what a miss means to the caller.
    pub async fn find_repo(
        &self,
        repo_type: RepoType,
        id: &RepoId,
    ) -> Result<Option<Repo>, HfError> {
        self.db
            .repo_by_full_id(repo_type, id)
            .await
            .map_err(db_error)
    }

    /// Open a repo row and its git handle; [`HfError::RepoNotFound`] when the
    /// row is missing.
    pub async fn open_repo(
        &self,
        repo_type: RepoType,
        id: &RepoId,
    ) -> Result<(Repo, GitRepo), HfError> {
        let repo = self
            .find_repo(repo_type, id)
            .await?
            .ok_or(HfError::RepoNotFound)?;
        let git = self.open_git(&repo)?;
        Ok((repo, git))
    }

    /// Git handle for an already loaded row.
    pub fn open_git(&self, repo: &Repo) -> Result<GitRepo, HfError> {
        GitRepo::open(self.repo_path(repo))
    }

    /// Create a repo row and an empty bare repository, rolling the row back if
    /// `git init` fails.
    ///
    /// An authenticated caller must have write access to an existing namespace.
    /// `None` is reserved for trusted local operations such as CLI tooling.
    pub async fn create_repo(
        &self,
        actor: Option<&Actor>,
        repo_type: RepoType,
        id: &RepoId,
        private: bool,
        default_branch: &str,
    ) -> Result<Repo, HfError> {
        if let Some(actor) = actor {
            let name = id.namespace().ok_or_else(|| {
                HfError::BadRequest("Repository must have an owner namespace.".into())
            })?;
            let namespace = self
                .db
                .resolve_namespace(name)
                .await
                .map_err(db_error)?
                .ok_or_else(|| HfError::BadRequest("Owner namespace does not exist.".into()))?;
            can_create_in(&self.db, actor, &namespace)
                .await
                .map_err(|err| err.into_hf_error())?;
        } else if let Some(namespace) = id.namespace() {
            self.ensure_namespace(namespace).await?;
        }

        let mut new = NewRepo::new(repo_type, id, private);
        new.default_branch = default_branch.to_owned();
        let repo = self.insert_repo(&new).await?;

        let path = self.repo_path(&repo);
        if let Err(err) = GitRepo::init_bare(&path, default_branch).await {
            self.rollback(&repo).await;
            return Err(err);
        }
        Ok(repo)
    }

    /// Authorize `actor` for `action` on `repo`, mapped onto [`HfError`].
    pub async fn authorize(
        &self,
        actor: &Actor,
        repo: &Repo,
        action: Action,
    ) -> Result<(), HfError> {
        authorize_or_hf(&self.db, actor, repo, action).await
    }

    /// Change who can discover and access a repository. Write permission alone
    /// does not grant control over visibility.
    pub async fn set_visibility(
        &self,
        actor: &Actor,
        repo: &Repo,
        private: bool,
    ) -> Result<Repo, HfError> {
        self.authorize(actor, repo, Action::Admin).await?;
        self.db
            .update_repo_settings(&repo.id, Some(private), None, None)
            .await
            .map_err(db_error)
    }

    /// Create `name` as an organization namespace when it is not claimed yet.
    ///
    /// Reserved route names stay refused here, including for imports.
    pub async fn ensure_namespace(&self, name: &str) -> Result<(), HfError> {
        if is_reserved(name) {
            return Err(HfError::BadRequest(format!(
                "namespace {name:?} is reserved"
            )));
        }
        if self
            .db
            .resolve_namespace(name)
            .await
            .map_err(db_error)?
            .is_some()
        {
            return Ok(());
        }
        match self.db.create_org(name).await {
            Ok(_) => Ok(()),
            // Another process may have created it between the check and here.
            Err(DbError::Conflict(message)) => {
                if self
                    .db
                    .resolve_namespace(name)
                    .await
                    .map_err(db_error)?
                    .is_some()
                {
                    Ok(())
                } else {
                    Err(HfError::Conflict(message))
                }
            }
            Err(err) => Err(db_error(err)),
        }
    }

    /// Re-read `README.md` at the default branch and store the card metadata.
    ///
    /// A repo with no default branch yet (freshly created) or no README keeps
    /// empty metadata; both are successes.
    pub async fn reindex_card(&self, repo: &Repo) -> Result<Repo, HfError> {
        let git = self.open_git(repo)?;
        let resolved = match git.resolve_rev(&repo.default_branch).await {
            Ok(resolved) => resolved,
            Err(HfError::RevisionNotFound) => return Ok(repo.clone()),
            Err(err) => return Err(err),
        };

        let meta = match git.get_entry(&resolved.commit, "README.md").await {
            Ok(entry) if entry.kind == EntryKind::File => {
                let bytes = git
                    .read_blob(&entry.blob_oid, Some(MAX_README_BYTES))
                    .await?;
                match String::from_utf8(bytes) {
                    Ok(text) => parse_card(&text),
                    Err(_) => CardMeta::default(),
                }
            }
            Ok(_) => CardMeta::default(),
            Err(HfError::EntryNotFound) => CardMeta::default(),
            Err(err) => return Err(err),
        };

        self.db
            .update_repo_card(&repo.id, &meta)
            .await
            .map_err(db_error)
    }

    pub(crate) async fn insert_repo(&self, new: &NewRepo) -> Result<Repo, HfError> {
        self.db.create_repo(new).await.map_err(db_error)
    }

    pub(crate) async fn rollback(&self, repo: &Repo) {
        if let Err(err) = self.db.delete_repo(&repo.id).await {
            tracing::warn!(repo = %repo.id, error = %err, "could not roll back repo row");
        }
        if let Err(err) = tokio::fs::remove_dir_all(self.repo_path(repo)).await {
            if err.kind() != std::io::ErrorKind::NotFound {
                tracing::warn!(repo = %repo.id, error = %err, "could not remove repo directory");
            }
        }
    }

    /// Check that a blob exists in the store.
    pub async fn blob_exists(&self, oid: &meltingface_store::Oid) -> Result<bool, HfError> {
        self.store.exists(oid).await.map_err(store_error)
    }

    /// Size of a blob in the store.
    pub async fn blob_size(&self, oid: &meltingface_store::Oid) -> Result<u64, HfError> {
        self.store.size(oid).await.map_err(store_error)
    }

    /// How long an upload grant stays valid after the bytes were stored.
    ///
    /// The commit (or git push) that references the object follows within
    /// seconds; a day leaves room for a slow client without keeping a claim
    /// alive forever.
    pub const UPLOAD_GRANT_TTL_SECS: i64 = 24 * 60 * 60;

    /// Record that `repo_id` uploaded `oid` itself.
    pub async fn record_upload_grant(
        &self,
        repo_id: &str,
        oid: &meltingface_store::Oid,
        size: u64,
    ) -> Result<(), HfError> {
        let size = i64::try_from(size).map_err(|_| {
            HfError::BadRequest("the object is too large to record an upload grant for".into())
        })?;
        let expires = meltingface_db::now().saturating_add(Self::UPLOAD_GRANT_TTL_SECS);
        self.db
            .record_upload_grant(repo_id, oid.as_str(), size, expires)
            .await
            .map_err(db_error)
    }

    /// Whether `repo_id` may claim `oid`.
    ///
    /// The blob store is shared by every repository, so *existing bytes* prove
    /// nothing. Only two things make an object claimable: this repository
    /// uploaded it (a repo-scoped grant written after a signed URL was redeemed
    /// and the bytes were verified) or this repository already references it
    /// (`repo_lfs_refs`, written by a commit or a push that passed this check).
    /// Without this rule a write to repo B could claim a private repo A's blob
    /// just by naming its sha256.
    pub async fn blob_claimable(
        &self,
        repo_id: &str,
        oid: &meltingface_store::Oid,
    ) -> Result<bool, HfError> {
        if self
            .db
            .repo_references_lfs_oid(repo_id, oid.as_str())
            .await
            .map_err(db_error)?
        {
            return Ok(true);
        }
        self.db
            .upload_granted(repo_id, oid.as_str(), meltingface_db::now())
            .await
            .map_err(db_error)
    }

    /// Path of the blob store root (diagnostics and the CLI).
    pub fn data_dir(&self) -> &Path {
        &self.cfg.data_dir
    }
}
