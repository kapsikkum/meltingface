//! Raw shard storage: `{data}/xet/shards/{aa}/{bb}/{64 hex data hash}`.
//!
//! Kept for audit and replay: if a shard variant we do not understand arrives,
//! the bytes are still on disk and the reconstruction can be retried without
//! asking the user to re-upload (doc §8 risk 7).

use std::path::{Path, PathBuf};

use meltingface_store::ByteStream;
use xet_core_structures::merklehash::MerkleHash;

use crate::error::XetError;
use crate::format::shard::shard_hash;
use crate::store::{fanout, write_atomic};

const SHARDS_DIR: &str = "shards";

/// Filesystem store for raw, uploaded shard bytes.
#[derive(Clone, Debug)]
pub struct ShardStore {
    xet_root: PathBuf,
}

impl ShardStore {
    /// Create a store rooted at `{data}/xet`.
    pub fn new(xet_root: impl Into<PathBuf>) -> Self {
        Self {
            xet_root: xet_root.into(),
        }
    }

    /// Root of the Xet tree (`{data}/xet`).
    pub fn xet_root(&self) -> &Path {
        &self.xet_root
    }

    /// Directory holding raw shards.
    pub fn shards_root(&self) -> PathBuf {
        self.xet_root.join(SHARDS_DIR)
    }

    /// Path of a stored shard.
    pub fn path(&self, hash: &MerkleHash) -> PathBuf {
        let hex = hash.hex();
        let (ab, cd) = fanout(&hex);
        self.shards_root().join(ab).join(cd).join(hex)
    }

    /// Whether the shard is already stored.
    pub async fn exists(&self, hash: &MerkleHash) -> Result<bool, XetError> {
        Ok(tokio::fs::try_exists(self.path(hash)).await?)
    }

    /// Store raw shard bytes. Returns the shard hash and whether it was new.
    ///
    /// `tmp` is a staging directory on the same filesystem; the write is
    /// atomic, so a duplicate upload only discards its staging file.
    pub async fn put(
        &self,
        bytes: &[u8],
        tmp: &Path,
        max_bytes: u64,
    ) -> Result<(MerkleHash, bool), XetError> {
        let size = bytes.len() as u64;
        if size > max_bytes {
            return Err(XetError::ShardTooLarge {
                size,
                max: max_bytes,
            });
        }
        let hash = shard_hash(bytes);
        let dest = self.path(&hash);
        if tokio::fs::try_exists(&dest).await? {
            return Ok((hash, false));
        }
        write_atomic(tmp, &dest, bytes, "shard").await?;
        Ok((hash, true))
    }

    /// Read a stored shard back.
    pub async fn read(&self, hash: &MerkleHash) -> Result<Vec<u8>, XetError> {
        match tokio::fs::read(self.path(hash)).await {
            Ok(bytes) => Ok(bytes),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                Err(XetError::BadShard(format!("shard {hash} is not stored")))
            }
            Err(err) => Err(err.into()),
        }
    }

    /// Read a stored shard through the blob-store byte stream type.
    pub async fn read_stream(&self, hash: &MerkleHash) -> Result<ByteStream, XetError> {
        let bytes = self.read(hash).await?;
        let item: std::io::Result<bytes::Bytes> = Ok(bytes.into());
        Ok(Box::pin(futures::stream::once(async move { item })))
    }
}
