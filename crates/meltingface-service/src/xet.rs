//! The Xet CAS service: token signer, stores, and ingest concurrency caps.
//!
//! Wire formats and validation live in `meltingface-xet`; this type only owns
//! the *process-wide* pieces the API must share: the HMAC signing key, the
//! on-disk stores under `{data}/xet`, the size caps, and the global semaphores
//! that bound how many xorb/shard ingests run at once (plan §9: cap concurrent
//! CAS uploads).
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

/// Shared Xet ingest state.
#[derive(Clone)]
pub struct XetService {
    tokens: XetTokens,
    xorbs: XorbStore,
    shards: ShardStore,
    limits: XetLimits,
    xorb_slots: Arc<Semaphore>,
    shard_slots: Arc<Semaphore>,
}

impl XetService {
    /// Build the service for `cfg`, deriving the token key from `secret`.
    ///
    /// Creates `{data}/xet/{xorbs,shards,tmp}` so a misconfigured data
    /// directory fails at startup rather than on the first upload.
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
        for dir in [root.clone(), root.join("xorbs"), root.join("shards")] {
            tokio::fs::create_dir_all(&dir).await.map_err(|err| {
                HfError::Internal(anyhow::anyhow!(
                    "creating xet directory {}: {err}",
                    dir.display()
                ))
            })?;
        }

        let xorbs = XorbStore::with_limits(&root, limits);
        let shards = ShardStore::new(&root);
        tokio::fs::create_dir_all(xorbs.tmp_dir())
            .await
            .map_err(|err| {
                HfError::Internal(anyhow::anyhow!(
                    "creating xet staging directory {}: {err}",
                    xorbs.tmp_dir().display()
                ))
            })?;

        Ok(Self {
            tokens: XetTokens::new(derive_key(secret, XET_KEY_LABEL)),
            xorbs,
            shards,
            limits,
            xorb_slots: Arc::new(Semaphore::new(XORB_CONCURRENCY)),
            shard_slots: Arc::new(Semaphore::new(SHARD_CONCURRENCY)),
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

    /// Footered xorb store under `{data}/xet/xorbs`.
    pub fn xorbs(&self) -> &XorbStore {
        &self.xorbs
    }

    /// Raw shard store under `{data}/xet/shards`.
    pub fn shards(&self) -> &ShardStore {
        &self.shards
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
            .field("root", &self.xorbs.xet_root())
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
    match value.trim().to_ascii_lowercase().as_str() {
        "" => true,
        "1" | "true" | "yes" | "on" | "enable" | "enabled" => true,
        _ => false,
    }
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
        assert!(xet_root(dir.path()).join("xorbs").is_dir());
        assert!(xet_root(dir.path()).join("shards").is_dir());
        assert!(service.xorbs().tmp_dir().is_dir());
        assert_eq!(service.limits().max_xorb_bytes, 96 * 1024 * 1024);

        let mut slots = Vec::new();
        for _ in 0..XORB_CONCURRENCY {
            slots.push(service.xorb_slot().await);
        }
        for slot in slots {
            assert!(slot.is_some());
        }
    }
}
