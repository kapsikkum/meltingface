//! The Xet CAS service: token signer, stores, and ingest concurrency caps.
//!
//! Wire formats and validation live in `meltingface-xet`; this type only owns
//! the *process-wide* pieces the API must share: the HMAC signing key, the
//! on-disk stores under `{data}/xet`, the size caps, and the global semaphores
//! that bound how many xorb/shard ingests run at once.
//!
//! Enabled by default. Until `meltingface_core::Config` grows an `xet` section
//! the switch is the environment variable `MELT_XET_ENABLED` (`1`/`true`/`on`
//! enables, `0`/`false`/`off` disables); see [`enabled_from_env`].

use std::path::{Path, PathBuf};
use std::sync::Arc;

use meltingface_core::{Config, HfError};
use meltingface_xet::{ShardStore, XetLimits, XetTokens, XorbStore};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::secret::{derive_key, XET_KEY_LABEL};

/// Directory under the data dir that holds xorbs, shards, and staging.
pub const XET_DIR: &str = "xet";

/// Environment variable that switches the whole Xet surface on or off.
pub const ENABLED_ENV: &str = "MELT_XET_ENABLED";

/// How many footerless xorb bodies may be ingested at once.
///
/// The client holds one upload permit per in-flight transport and adaptively
/// grows that pool, so a server-side cap of 8 keeps memory bounded
/// (`max_xorb_bytes` per ingest) without stalling a normal upload.
pub const XORB_CONCURRENCY: usize = 8;

/// How many shard rebuilds may run at once. Reconstruction is CPU bound
/// (LZ4 + sha256), so this follows the core count the doc budgets for.
pub const SHARD_CONCURRENCY: usize = 2;

/// Directory holding one sub-tree per repository.
pub const REPO_DIR: &str = "repos";

/// Per-repository Xet stores.
///
/// Xet data is **not** shared between repositories: a xorb uploaded by repo A
/// must not be reachable when repo B reconstructs a shard, because a shard that
/// names A's xorbs would otherwise rebuild A's private blob. Each repository
/// gets `{data}/xet/repos/{repo_uuid}` with its own `xorbs/`, `shards/` and
/// `tmp/`, so reconstruction can only see chunks that repository uploaded.
#[derive(Clone, Debug)]
pub struct RepoXetStore {
    root: PathBuf,
    xorbs: XorbStore,
    shards: ShardStore,
}

impl RepoXetStore {
    /// Root of this repository's Xet tree.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Footered xorb store for this repository.
    pub fn xorbs(&self) -> &XorbStore {
        &self.xorbs
    }

    /// Raw shard store for this repository.
    pub fn shards(&self) -> &ShardStore {
        &self.shards
    }

    /// Staging directory on the same filesystem.
    pub fn tmp_dir(&self) -> PathBuf {
        self.xorbs.tmp_dir()
    }
}

/// Shared Xet ingest state.
#[derive(Clone)]
pub struct XetService {
    root: PathBuf,
    tokens: XetTokens,
    read_tokens: Option<XetTokens>,
    limits: XetLimits,
    xorb_slots: Arc<Semaphore>,
    shard_slots: Arc<Semaphore>,
}

impl XetService {
    /// Build the service for `cfg`, deriving the token key from `secret`.
    ///
    /// Creates `{data}/xet` so a misconfigured data directory fails at startup
    /// rather than on the first upload; the per-repository trees are created on
    /// demand by [`Self::repo_store`].
    pub async fn open(cfg: &Config, secret: &[u8; 32]) -> Result<Self, HfError> {
        Self::open_with_limits(cfg, secret, XetLimits::default()).await
    }

    /// Like [`Self::open`] with explicit caps (tests and future config).
    pub async fn open_with_limits(
        cfg: &Config,
        secret: &[u8; 32],
        limits: XetLimits,
    ) -> Result<Self, HfError> {
        let root = xet_root(&cfg.data_dir);
        tokio::fs::create_dir_all(&root).await.map_err(|err| {
            HfError::Internal(anyhow::anyhow!(
                "creating xet directory {}: {err}",
                root.display()
            ))
        })?;

        Ok(Self {
            root,
            tokens: XetTokens::new(derive_key(secret, XET_KEY_LABEL)),
            read_tokens: cfg
                .xet_reads_enabled
                .then(|| XetTokens::new(derive_key(secret, "xet-read-v1"))),
            limits,
            xorb_slots: Arc::new(Semaphore::new(XORB_CONCURRENCY)),
            shard_slots: Arc::new(Semaphore::new(SHARD_CONCURRENCY)),
        })
    }

    /// Root of the whole Xet tree (`{data}/xet`).
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Stores for one repository, created on first use.
    ///
    /// `repo_id` is a server-generated repository UUID; anything else is
    /// rejected so a hand-crafted id can never escape `{data}/xet/repos`.
    pub async fn repo_store(&self, repo_id: &str) -> Result<RepoXetStore, HfError> {
        let store = self.repo_store_view(repo_id)?;
        for dir in [
            store.xorbs.xorbs_root(),
            store.shards.shards_root(),
            store.tmp_dir(),
        ] {
            tokio::fs::create_dir_all(&dir).await.map_err(|err| {
                HfError::Internal(anyhow::anyhow!(
                    "creating xet directory {}: {err}",
                    dir.display()
                ))
            })?;
        }
        Ok(store)
    }

    /// Determine the actual storage layout without creating directories.
    pub fn repo_store_view(&self, repo_id: &str) -> Result<RepoXetStore, HfError> {
        if !valid_repo_id(repo_id) {
            return Err(HfError::BadRequest(format!(
                "invalid repository id {repo_id:?} for the xet store"
            )));
        }
        let root = self.root.join(REPO_DIR).join(repo_id);
        let xorbs = XorbStore::with_limits(&root, self.limits);
        let shards = ShardStore::new(&root);
        Ok(RepoXetStore {
            root,
            xorbs,
            shards,
        })
    }

    /// Build the service when enabled, `None` when the switch is off.
    pub async fn open_if_enabled(cfg: &Config, secret: &[u8; 32]) -> Result<Option<Self>, HfError> {
        if !enabled_from_env() {
            tracing::info!("xet ingest is disabled ({ENABLED_ENV})");
            return Ok(None);
        }
        Self::open(cfg, secret).await.map(Some)
    }

    /// Token signer/verifier.
    pub fn tokens(&self) -> &XetTokens {
        &self.tokens
    }

    /// Separate key and opt-in switch for read capabilities.
    pub fn read_tokens(&self) -> Option<&XetTokens> {
        self.read_tokens.as_ref()
    }

    /// Open a read-only view of existing storage without creating directories.
    pub fn read_store(&self, repo_id: &str) -> Option<XorbStore> {
        self.read_tokens()?;
        valid_repo_id(repo_id)
            .then(|| XorbStore::with_limits(self.root.join(REPO_DIR).join(repo_id), self.limits))
    }

    /// Size caps enforced before any parsing.
    pub fn limits(&self) -> XetLimits {
        self.limits
    }

    /// Take one xorb ingest slot; the caller waits rather than being rejected.
    pub async fn xorb_slot(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.xorb_slots).acquire_owned().await.ok()
    }

    /// Take one shard rebuild slot; the caller waits rather than being rejected.
    pub async fn shard_slot(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.shard_slots).acquire_owned().await.ok()
    }
}

impl std::fmt::Debug for XetService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("XetService")
            .field("root", &self.root)
            .field("limits", &self.limits)
            .field("xorb_concurrency", &XORB_CONCURRENCY)
            .field("shard_concurrency", &SHARD_CONCURRENCY)
            .finish()
    }
}

/// `{data}/xet`.
pub fn xet_root(data_dir: &Path) -> PathBuf {
    data_dir.join(XET_DIR)
}

/// Repository UUIDs are server-generated (`uuid::Uuid::new_v4().to_string()`):
/// hexadecimal and dashes only, never a path separator.
pub fn valid_repo_id(repo_id: &str) -> bool {
    !repo_id.is_empty()
        && repo_id.len() <= 64
        && repo_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
}

/// Whether the Xet ingest surface is enabled.
///
/// Defaults to `true`; only an explicit false-ish value disables it. An
/// unparseable value is treated as false so a typo cannot silently enable
/// uploads the operator tried to switch off (the token route answers `404`).
pub fn enabled_from_env() -> bool {
    match std::env::var(ENABLED_ENV) {
        Err(_) => true,
        Ok(value) => parse_enabled(&value),
    }
}

/// Parse the `MELT_XET_ENABLED` value.
pub fn parse_enabled(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "" | "1" | "true" | "yes" | "on" | "enable" | "enabled"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_switch() {
        for value in ["1", "true", "TRUE", "on", "yes", " enabled ", ""] {
            assert!(parse_enabled(value), "{value:?} must enable");
        }
        for value in ["0", "false", "off", "no", "disabled", "maybe"] {
            assert!(!parse_enabled(value), "{value:?} must disable");
        }
    }

    #[tokio::test]
    async fn opens_the_layout_and_caps_slots() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = Config {
            data_dir: dir.path().to_path_buf(),
            ..Config::default()
        };
        let service = XetService::open(&cfg, &[3u8; 32]).await.expect("open");
        let store = service
            .repo_store("11111111-2222-3333-4444-555555555555")
            .await
            .expect("store");
        assert!(store.xorbs().xorbs_root().is_dir());
        assert!(store.shards().shards_root().is_dir());
        assert!(store.tmp_dir().is_dir());
        assert_eq!(service.limits().max_xorb_bytes, 96 * 1024 * 1024);

        // Per-repository trees do not overlap, and ids cannot escape the root.
        let other = service
            .repo_store("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")
            .await
            .expect("store");
        assert_ne!(store.root(), other.root());
        assert_eq!(
            store.root().parent(),
            Some(xet_root(dir.path()).join(REPO_DIR).as_path())
        );
        for bad in ["..", "a/b", "", "a b"] {
            assert!(service.repo_store(bad).await.is_err(), "{bad:?}");
        }

        let mut slots = Vec::new();
        for _ in 0..XORB_CONCURRENCY {
            slots.push(service.xorb_slot().await);
        }
        for slot in slots {
            assert!(slot.is_some());
        }
    }
}
