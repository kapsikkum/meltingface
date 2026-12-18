//! The [`Hub`]: database, blob store, configuration, and bare git repos.

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use meltingface_auth::{authorize_or_hf, is_reserved, Action, Actor};
use meltingface_core::{Config, HfError, RepoId, RepoType};
use meltingface_db::{CardMeta, Db, DbError, NewRepo, Repo};
use meltingface_git::{EntryKind, GitRepo};
use meltingface_store::{DynBlobStore, FsBlobStore};

use crate::card::{parse_card, MAX_README_BYTES};
use crate::error::{db_error, store_error};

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
    /// Secret used to sign short-lived LFS upload URLs.
    pub secret_key: Arc<[u8; 32]>,
}

impl Hub {
    /// Build a hub for `cfg`: create the data directories, open the database
    /// (applying migrations) and the blob store.
    pub async fn open(cfg: &Config) -> Result<Self, HfError> {
        tokio::fs::create_dir_all(&cfg.data_dir)
            .await
            .map_err(|err| HfError::Internal(anyhow::anyhow!(err)))?;
        let repos_root = cfg.data_dir.join("repos");
        tokio::fs::create_dir_all(&repos_root)
            .await
            .map_err(|err| HfError::Internal(anyhow::anyhow!(err)))?;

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
        let secret_key = load_secret_key(cfg).await?;

        Ok(Self {
            db,
            store,
            cfg: cfg.clone(),
            repos_root,
            secret_key,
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
    /// `actor` is accepted so the M3 write path can reuse this; it does not
    /// change the outcome yet.
    pub async fn create_repo(
        &self,
        actor: Option<&Actor>,
        repo_type: RepoType,
        id: &RepoId,
        private: bool,
        default_branch: &str,
    ) -> Result<Repo, HfError> {
        let _ = actor;
        if let Some(namespace) = id.namespace() {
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

    /// Path of the blob store root (diagnostics and the CLI).
    pub fn data_dir(&self) -> &Path {
        &self.cfg.data_dir
    }
}

/// Load the HMAC secret for signed LFS upload URLs, creating it on first use.
///
/// Path: `config.secret_key_file` (also settable as `MELT_SECRET_KEY_FILE`),
/// defaulting to `{data_dir}/secret.key`. The
/// generated file holds 32 raw random bytes with mode `0600`; an existing file
/// may hold more (only the first 32 bytes are used, so an operator can drop in
/// any hex/base64 blob of at least 32 bytes). If another process wins the create
/// race, its key is read back rather than overwriting it.
async fn load_secret_key(cfg: &Config) -> Result<Arc<[u8; 32]>, HfError> {
    let path = match cfg.secret_key_file.as_ref() {
        Some(path) if !path.as_os_str().is_empty() => path.clone(),
        _ => cfg.data_dir.join("secret.key"),
    };

    if let Some(key) = read_secret_key(&path).await? {
        return Ok(Arc::new(key));
    }

    let key = random_key();
    write_secret_key(&path, &key)?;
    match read_secret_key(&path).await? {
        Some(key) => Ok(Arc::new(key)),
        None => Err(HfError::Internal(anyhow::anyhow!(
            "secret key {} vanished right after it was written",
            path.display()
        ))),
    }
}

/// Read an existing secret key, `None` when the file does not exist yet.
async fn read_secret_key(path: &Path) -> Result<Option<[u8; 32]>, HfError> {
    let bytes = match tokio::fs::read(path).await {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(HfError::Internal(anyhow::anyhow!(
                "reading secret key {}: {err}",
                path.display()
            )))
        }
    };
    if bytes.len() < 32 {
        return Err(HfError::Internal(anyhow::anyhow!(
            "secret key {} is {} bytes, expected at least 32",
            path.display(),
            bytes.len()
        )));
    }
    let mut key = [0u8; 32];
    key.copy_from_slice(&bytes[..32]);
    Ok(Some(key))
}

/// Create the secret file with mode `0600`. Losing the create race is fine: the
/// winner's key is read back by the caller.
fn write_secret_key(path: &Path, key: &[u8; 32]) -> Result<(), HfError> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|err| {
            HfError::Internal(anyhow::anyhow!(
                "creating {} for the secret key: {err}",
                parent.display()
            ))
        })?;
    }

    #[cfg(unix)]
    let opened = {
        use std::os::unix::fs::OpenOptionsExt;
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
    };
    #[cfg(not(unix))]
    let opened = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path);

    match opened {
        Ok(mut file) => {
            file.write_all(key).map_err(|err| {
                HfError::Internal(anyhow::anyhow!(
                    "writing secret key {}: {err}",
                    path.display()
                ))
            })?;
            file.sync_all().map_err(|err| {
                HfError::Internal(anyhow::anyhow!(
                    "flushing secret key {}: {err}",
                    path.display()
                ))
            })?;
            Ok(())
        }
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(err) => Err(HfError::Internal(anyhow::anyhow!(
            "creating secret key {}: {err}",
            path.display()
        ))),
    }
}

/// 32 random bytes from the kernel, mixed with the clock as a last resort.
fn random_key() -> [u8; 32] {
    use std::io::Read as _;

    let mut key = [0u8; 32];
    if let Ok(mut source) = std::fs::File::open("/dev/urandom") {
        if source.read_exact(&mut key).is_ok() {
            return key;
        }
    }

    // No `/dev/urandom`: derive from the clock and the pid. This is a fallback
    // for exotic hosts only; a Linux or macOS deployment always takes the branch
    // above.
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or_default();
    let pid = std::process::id() as u128;
    let mut seed = Vec::with_capacity(32);
    seed.extend_from_slice(&nanos.to_le_bytes());
    seed.extend_from_slice(&pid.to_le_bytes());
    seed.extend_from_slice(&nanos.rotate_left(37).to_le_bytes());
    key.copy_from_slice(&meltingface_store::hash::sha256(&seed));
    key
}
