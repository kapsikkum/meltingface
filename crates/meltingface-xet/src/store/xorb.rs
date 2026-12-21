//! Xorb storage: `{data}/xet/xorbs/{ab}/{cd}/{64 hex merklehash}.xorb`.
//!
//! Uploads arrive footerless and are stored footered, validated against the
//! request hash first. Re-putting an existing hash is a no-op (xorb dedupe).

use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};

use futures::StreamExt;
use meltingface_store::ByteStream;
use xet_core_structures::merklehash::MerkleHash;
use xet_core_structures::xorb_object::XorbObject;

use crate::error::XetError;
use crate::format::xorb::{rebuild_footerless, RebuiltXorb, XorbShape};
use crate::store::{fanout, install_once, XetLimits};

const XORBS_DIR: &str = "xorbs";
const TMP_DIR: &str = "tmp";

/// Filesystem store for footered xorbs.
#[derive(Clone, Debug)]
pub struct XorbStore {
    xet_root: PathBuf,
    limits: XetLimits,
}

impl XorbStore {
    /// Create a store rooted at `{data}/xet`, with default caps.
    pub fn new(xet_root: impl Into<PathBuf>) -> Self {
        Self::with_limits(xet_root, XetLimits::default())
    }

    /// Create a store rooted at `{data}/xet` with explicit caps.
    pub fn with_limits(xet_root: impl Into<PathBuf>, limits: XetLimits) -> Self {
        Self {
            xet_root: xet_root.into(),
            limits,
        }
    }

    /// Root of the Xet tree (`{data}/xet`).
    pub fn xet_root(&self) -> &Path {
        &self.xet_root
    }

    /// Configured caps.
    pub fn limits(&self) -> XetLimits {
        self.limits
    }

    /// Directory holding xorbs.
    pub fn xorbs_root(&self) -> PathBuf {
        self.xet_root.join(XORBS_DIR)
    }

    /// Staging directory on the same filesystem.
    pub fn tmp_dir(&self) -> PathBuf {
        self.xet_root.join(TMP_DIR)
    }

    /// Path of a stored xorb.
    pub fn path(&self, hash: &MerkleHash) -> PathBuf {
        let hex = hash.hex();
        let (ab, cd) = fanout(&hex);
        self.xorbs_root()
            .join(ab)
            .join(cd)
            .join(format!("{hex}.xorb"))
    }

    /// Whether the xorb is already stored.
    pub async fn exists(&self, hash: &MerkleHash) -> Result<bool, XetError> {
        Ok(tokio::fs::try_exists(self.path(hash)).await?)
    }

    /// Store a footerless xorb body. Returns whether anything was inserted.
    ///
    /// Returns `Ok(false)` without decoding anything when the hash is already
    /// present, which is the common re-upload case.
    pub async fn put_footerless(&self, hash: &MerkleHash, body: &[u8]) -> Result<bool, XetError> {
        if self.exists(hash).await? {
            return Ok(false);
        }
        if body.len() as u64 > self.limits.max_xorb_bytes {
            return Err(XetError::XorbTooLarge {
                size: body.len() as u64,
                max: self.limits.max_xorb_bytes,
            });
        }
        let rebuilt = rebuild_footerless(hash, body, self.limits.max_xorb_bytes)?;
        self.commit(hash, &rebuilt).await
    }

    /// Store a footerless xorb body read from a stream. The body is buffered
    /// (bounded by `max_xorb_bytes`) because the footer rebuild needs a slice.
    pub async fn put_footerless_stream(
        &self,
        hash: &MerkleHash,
        stream: ByteStream,
    ) -> Result<bool, XetError> {
        if self.exists(hash).await? {
            return Ok(false);
        }
        let body = read_capped(stream, self.limits.max_xorb_bytes).await?;
        self.put_footerless(hash, &body).await
    }

    /// Open a stored xorb for footer inspection and chunk-range reads.
    pub async fn open(&self, hash: &MerkleHash) -> Result<XorbHandle, XetError> {
        let path = self.path(hash);
        let hash = *hash;
        let opened = tokio::task::spawn_blocking(move || XorbHandle::open(&path, &hash))
            .await
            .map_err(|err| XetError::Io(io::Error::other(err.to_string())))?;
        match opened {
            Err(XetError::Io(err)) if err.kind() == io::ErrorKind::NotFound => {
                Err(XetError::MissingXorb(hash))
            }
            other => other,
        }
    }

    /// Chunk layout advertised by a stored xorb's footer.
    pub async fn shape(&self, hash: &MerkleHash) -> Result<XorbShape, XetError> {
        let handle = self.open(hash).await?;
        Ok(handle.shape().clone())
    }

    /// Read chunks `[start, end)` of a stored xorb, decompressed.
    pub async fn read_chunk_range(
        &self,
        hash: &MerkleHash,
        start: u32,
        end: u32,
    ) -> Result<Vec<u8>, XetError> {
        let mut handle = self.open(hash).await?;
        tokio::task::spawn_blocking(move || handle.read_chunk_range(start, end))
            .await
            .map_err(|err| XetError::Io(io::Error::other(err.to_string())))?
    }

    async fn commit(&self, hash: &MerkleHash, rebuilt: &RebuiltXorb) -> Result<bool, XetError> {
        // A hash commits to decoded chunks, not their physical encoding. Keep
        // byte offsets stable even when concurrent uploads use different encodings.
        install_once(&self.tmp_dir(), &self.path(hash), &rebuilt.bytes, "xorb").await
    }
}

/// Read a byte stream into memory, rejecting anything above `max` bytes.
async fn read_capped(mut stream: ByteStream, max: u64) -> Result<Vec<u8>, XetError> {
    let mut out: Vec<u8> = Vec::new();
    while let Some(item) = stream.next().await {
        let chunk =
            item.map_err(|err| XetError::BadXorb(format!("could not read upload body: {err}")))?;
        let size = match (out.len() as u64).checked_add(chunk.len() as u64) {
            Some(size) => size,
            None => {
                return Err(XetError::XorbTooLarge {
                    size: u64::MAX,
                    max,
                })
            }
        };
        if size > max {
            return Err(XetError::XorbTooLarge { size, max });
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

/// An open, footered xorb: footer metadata plus a file handle for chunk reads.
pub struct XorbHandle {
    file: File,
    object: XorbObject,
    shape: XorbShape,
}

impl XorbHandle {
    /// Open a stored xorb and read its footer.
    pub fn open(path: &Path, hash: &MerkleHash) -> Result<Self, XetError> {
        let mut file = File::open(path)?;
        let object = XorbObject::deserialize(&mut file)?;
        if object.info.xorb_hash != *hash {
            return Err(XetError::XorbHashMismatch {
                expected: *hash,
                actual: object.info.xorb_hash,
            });
        }
        let mut shape = XorbShape::from_object(&object)?;
        shape.stored_size = file.metadata()?.len();
        Ok(Self {
            file,
            object,
            shape,
        })
    }

    /// Chunk layout from the footer.
    pub fn shape(&self) -> &XorbShape {
        &self.shape
    }

    /// Physical (serialized chunk) byte offsets, end exclusive.
    pub fn byte_offsets(&self, start: u32, end: u32) -> Result<(u32, u32), XetError> {
        Ok(self.object.get_byte_offset(start, end)?)
    }

    /// Read chunks `[start, end)`, decompressed and concatenated.
    pub fn read_chunk_range(&mut self, start: u32, end: u32) -> Result<Vec<u8>, XetError> {
        if start >= end || end > self.shape.num_chunks {
            return Err(XetError::BadChunkRange {
                start,
                end,
                num_chunks: self.shape.num_chunks,
            });
        }
        Ok(self
            .object
            .get_bytes_by_chunk_range(&mut self.file, start, end)?)
    }
}
