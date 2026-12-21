//! On-disk storage for xorbs and raw shards.

pub mod shard;
pub mod xorb;

pub use shard::ShardStore;
pub use xorb::{XorbHandle, XorbStore};

use std::io;
use std::path::{Path, PathBuf};

use tokio::io::AsyncWriteExt;
use uuid::Uuid;

use crate::error::XetError;

/// Default cap for an uploaded xorb body. The client never exceeds
/// `MAX_XORB_BYTES` (64 MiB, `xet_core_structures::xorb_object::constants`); the
/// server cap is deliberately higher so the limit is ours, not the client's.
pub const DEFAULT_MAX_XORB_BYTES: u64 = 96 * 1024 * 1024;

/// Default cap for an uploaded shard body.
pub const DEFAULT_MAX_SHARD_BYTES: u64 = 256 * 1024 * 1024;

/// Default cap for one reconstructed file (256 GiB).
pub const DEFAULT_MAX_FILE_BYTES: u64 = 256 * 1024 * 1024 * 1024;

/// Default cap for the bytes one shard may reconstruct in total (1 TiB).
pub const DEFAULT_MAX_RECONSTRUCT_BYTES: u64 = 1024 * 1024 * 1024 * 1024;

/// Upload size caps enforced before parsing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct XetLimits {
    /// Largest accepted footerless xorb body, in bytes.
    pub max_xorb_bytes: u64,
    /// Largest accepted shard body, in bytes.
    pub max_shard_bytes: u64,
    /// Largest file a shard may reconstruct. Segments may reference the same
    /// xorb repeatedly, so a tiny shard can describe an enormous file.
    pub max_file_bytes: u64,
    /// Most bytes one shard may reconstruct across all of its files.
    pub max_reconstruct_bytes: u64,
}

impl Default for XetLimits {
    fn default() -> Self {
        Self {
            max_xorb_bytes: DEFAULT_MAX_XORB_BYTES,
            max_shard_bytes: DEFAULT_MAX_SHARD_BYTES,
            max_file_bytes: DEFAULT_MAX_FILE_BYTES,
            max_reconstruct_bytes: DEFAULT_MAX_RECONSTRUCT_BYTES,
        }
    }
}

/// Write `bytes` to `dest` atomically: stage in `tmp_dir`, fsync, rename, then
/// fsync the destination's directory. Same rule as the blob store
/// (`crates/meltingface-store/src/fs.rs:1-14`), which matters because the
/// destination must sit on the blob store's filesystem for later renames.
pub(crate) async fn write_atomic(
    tmp_dir: &Path,
    dest: &Path,
    bytes: &[u8],
    label: &str,
) -> Result<(), XetError> {
    install_atomic(tmp_dir, dest, bytes, label, false).await?;
    Ok(())
}

/// Like `write_atomic`, but never replace a previously installed object.
pub(crate) async fn install_once(
    tmp_dir: &Path,
    dest: &Path,
    bytes: &[u8],
    label: &str,
) -> Result<bool, XetError> {
    install_atomic(tmp_dir, dest, bytes, label, true).await
}

async fn install_atomic(
    tmp_dir: &Path,
    dest: &Path,
    bytes: &[u8],
    label: &str,
    no_replace: bool,
) -> Result<bool, XetError> {
    tokio::fs::create_dir_all(tmp_dir).await?;
    let tmp_path = tmp_dir.join(format!("{label}-{}", Uuid::new_v4()));
    let (file, tmp) = tokio::task::spawn_blocking(move || {
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)?;
        Ok::<_, io::Error>((file, StagedFile(tmp_path)))
    })
    .await
    .map_err(io::Error::other)??;
    let mut file = tokio::fs::File::from_std(file);
    file.write_all(bytes).await?;
    // Tokio's sync_all drains pending writes but does not return their errors.
    // A failed final write must not publish a short xorb, shard or manifest.
    file.flush().await?;
    file.sync_all().await?;
    drop(file);

    let parent = dest.parent().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "destination path has no parent directory",
        )
    })?;
    tokio::fs::create_dir_all(parent).await?;
    let inserted = if no_replace {
        match tokio::fs::hard_link(&tmp.0, dest).await {
            Ok(()) => true,
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => false,
            Err(err) => return Err(err.into()),
        }
    } else {
        tokio::fs::rename(&tmp.0, dest).await?;
        true
    };
    fsync_dir(parent).await?;
    Ok(inserted)
}

struct StagedFile(PathBuf);

impl Drop for StagedFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[cfg(unix)]
pub(crate) async fn fsync_dir(path: &Path) -> io::Result<()> {
    // Opening a directory read-only and fsyncing it makes the rename durable.
    let dir = tokio::fs::File::open(path).await?;
    dir.sync_all().await
}

#[cfg(not(unix))]
pub(crate) async fn fsync_dir(_path: &Path) -> io::Result<()> {
    Ok(())
}

/// Two-level directory fan-out for a 64-hex-character hash.
pub(crate) fn fanout(hex: &str) -> (String, String) {
    let ab: String = hex.chars().take(2).collect();
    let cd: String = hex.chars().skip(2).take(2).collect();
    (ab, cd)
}
