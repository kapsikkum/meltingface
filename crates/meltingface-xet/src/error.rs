//! Errors raised by the Xet ingest path, mapped onto Hub/CAS HTTP statuses.

use meltingface_core::HfError;
use meltingface_store::{Oid, StoreError};
use xet_core_structures::merklehash::MerkleHash;
use xet_core_structures::CoreError;

/// Failure while minting/verifying tokens, storing xorbs or reconstructing a
/// file from a shard.
#[derive(Debug, thiserror::Error)]
pub enum XetError {
    /// Filesystem or blob-store failure.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// Local I/O failure.
    #[error("xet io error: {0}")]
    Io(#[from] std::io::Error),

    /// The footerless xorb body is not a sequence of valid chunks.
    #[error("invalid xorb: {0}")]
    BadXorb(String),
    /// The recomputed xorb hash does not match the hash in the URL.
    #[error("xorb body hashes to {actual}, but the request asked for {expected}")]
    XorbHashMismatch {
        /// Hash from the request path.
        expected: MerkleHash,
        /// Hash recomputed from the uploaded chunks.
        actual: MerkleHash,
    },
    /// Xorb body (or its reconstructed content) exceeds the configured cap.
    #[error("xorb of {size} bytes exceeds the limit of {max} bytes")]
    XorbTooLarge {
        /// Observed size.
        size: u64,
        /// Configured cap.
        max: u64,
    },
    /// Xorb holds more chunks than the protocol allows.
    #[error("xorb has more than {max} chunks")]
    TooManyChunks {
        /// Configured cap.
        max: usize,
    },

    /// The uploaded shard is malformed or fails a structural check.
    #[error("invalid shard: {0}")]
    BadShard(String),
    /// Shard body exceeds the configured cap.
    #[error("shard of {size} bytes exceeds the limit of {max} bytes")]
    ShardTooLarge {
        /// Observed size.
        size: u64,
        /// Configured cap.
        max: u64,
    },
    /// A file (or a whole shard) would reconstruct to more bytes than allowed.
    #[error("reconstruction of {size} bytes exceeds the limit of {max} bytes")]
    FileTooLarge {
        /// Claimed reconstructed size.
        size: u64,
        /// Configured cap.
        max: u64,
    },
    /// The shard references a xorb that is not stored locally.
    #[error("xorb {0} referenced by the shard is not stored")]
    MissingXorb(MerkleHash),
    /// The shard's file entry carries no sha256 metadata extension.
    #[error("file {0} in the shard has no sha256 metadata extension")]
    MissingMetadataExt(MerkleHash),
    /// The claimed file hash does not match the claimed chunk list.
    #[error("file {file} claims hash {claimed}, but its chunks hash to {computed}")]
    FileHashMismatch {
        /// File hash from the shard.
        file: MerkleHash,
        /// Claimed file hash (same as `file`; kept for a readable message).
        claimed: MerkleHash,
        /// Hash computed from the chunk list.
        computed: MerkleHash,
    },
    /// A chunk referenced by the shard does not match the stored xorb.
    #[error("chunk {index} of xorb {xorb} does not match the stored xorb")]
    ChunkHashMismatch {
        /// Referenced xorb.
        xorb: MerkleHash,
        /// Chunk index inside that xorb.
        index: u32,
    },
    /// A chunk's uncompressed length does not match the stored xorb.
    #[error("chunk {index} of xorb {xorb}: shard claims {claimed} bytes, xorb stores {stored}")]
    ChunkSizeMismatch {
        /// Referenced xorb.
        xorb: MerkleHash,
        /// Chunk index inside that xorb.
        index: u32,
        /// Size claimed by the shard.
        claimed: u32,
        /// Size stored in the xorb footer.
        stored: u32,
    },
    /// A segment's declared size does not match the sum of its chunks.
    #[error("segment of file {file} claims {claimed} bytes but its chunks hold {computed}")]
    SegmentSizeMismatch {
        /// File the segment belongs to.
        file: MerkleHash,
        /// Size claimed by the segment entry.
        claimed: u32,
        /// Sum of the chunk lengths.
        computed: u64,
    },
    /// A segment's range verification hash does not match.
    #[error("range verification failed for file {0}")]
    VerificationMismatch(MerkleHash),
    /// A chunk range is empty or outside the stored xorb.
    #[error("chunk range [{start}, {end}) is invalid for a xorb with {num_chunks} chunks")]
    BadChunkRange {
        /// First chunk index.
        start: u32,
        /// One past the last chunk index.
        end: u32,
        /// Chunks in the xorb.
        num_chunks: u32,
    },
    /// The reconstructed bytes did not match the size the shard claimed.
    #[error("size mismatch: expected {expected} bytes, got {actual}")]
    SizeMismatch {
        /// Size claimed by the shard.
        expected: u64,
        /// Bytes actually reconstructed.
        actual: u64,
    },
    /// The reconstructed bytes hash to a different sha256 than claimed.
    #[error("reconstructed file hashes to {actual}, but the shard claimed {expected}")]
    Sha256Mismatch {
        /// sha256 claimed by the shard.
        expected: Oid,
        /// sha256 of the reconstructed bytes.
        actual: Oid,
    },

    /// The presented bearer token is not a valid `mfx1` token.
    #[error("invalid xet token: {0}")]
    BadToken(String),
    /// The token's `exp` claim is in the past.
    #[error("xet token expired")]
    TokenExpired,
    /// The token's scope does not permit the request.
    #[error("xet token scope {scope:?} does not allow writes")]
    WrongScope {
        /// Scope carried by the token.
        scope: String,
    },
    /// The token is valid but bound to a different repository.
    #[error("xet token is not valid for this repository")]
    WrongRepo,
    /// The signing key is not 32 bytes / not decodable.
    #[error("invalid xet signing key: {0}")]
    BadSigningKey(String),
    /// Serializing token claims failed.
    #[error("invalid xet token payload: {0}")]
    BadTokenPayload(String),

    /// xet-core rejected the format.
    #[error("xet format error: {0}")]
    Format(String),
}

impl From<CoreError> for XetError {
    fn from(err: CoreError) -> Self {
        Self::Format(err.to_string())
    }
}

impl XetError {
    /// HTTP status the CAS route should return for this error.
    ///
    /// The client retries `5xx | 408 | 429` and treats other `4xx` as fatal
    /// (`xet:xet_client/src/cas_client/retry_wrapper.rs:583-591`), so upload
    /// validation failures must never be 5xx.
    pub fn status_code(&self) -> u16 {
        match self {
            Self::BadToken(_) | Self::TokenExpired | Self::WrongScope { .. } | Self::WrongRepo => {
                401
            }
            Self::XorbTooLarge { .. } | Self::ShardTooLarge { .. } | Self::FileTooLarge { .. } => {
                413
            }

            Self::BadXorb(_)
            | Self::XorbHashMismatch { .. }
            | Self::TooManyChunks { .. }
            | Self::MissingXorb(_)
            | Self::BadShard(_)
            | Self::MissingMetadataExt(_)
            | Self::FileHashMismatch { .. }
            | Self::ChunkHashMismatch { .. }
            | Self::ChunkSizeMismatch { .. }
            | Self::SegmentSizeMismatch { .. }
            | Self::VerificationMismatch(_)
            | Self::BadChunkRange { .. }
            | Self::SizeMismatch { .. }
            | Self::Sha256Mismatch { .. }
            | Self::Format(_) => 400,

            // A store-level hash/size mismatch means the client's claimed sha256
            // or size is wrong: that is a client error, not a server fault.
            Self::Store(StoreError::HashMismatch { .. })
            | Self::Store(StoreError::SizeMismatch { .. })
            | Self::Store(StoreError::RangeNotSatisfiable { .. }) => 400,
            Self::Io(err) if err.kind() == std::io::ErrorKind::TimedOut => 400,

            Self::Store(_) | Self::Io(_) | Self::BadSigningKey(_) | Self::BadTokenPayload(_) => 500,
        }
    }

    /// Client-visible message.
    pub fn message(&self) -> String {
        self.to_string()
    }

    /// Stable `X-Error-Code` value for the Hub error body shape.
    pub fn error_code(&self) -> &'static str {
        match self.status_code() {
            400 => "BadRequest",
            401 => "Unauthorized",
            404 => "EntryNotFound",
            413 => "PayloadTooLarge",
            _ => "InternalServerError",
        }
    }

    /// Convert into the Hub error type so API handlers can reuse one response
    /// builder. `5xx` collapses to [`HfError::Internal`], which masks the
    /// message from clients.
    pub fn to_hf_error(&self) -> HfError {
        match self.status_code() {
            401 => HfError::Unauthorized,
            404 => HfError::EntryNotFound,
            400 | 413 => HfError::BadRequest(self.message()),
            _ => HfError::Internal(anyhow::anyhow!("xet: {self}")),
        }
    }
}

impl From<XetError> for HfError {
    fn from(err: XetError) -> Self {
        err.to_hf_error()
    }
}
