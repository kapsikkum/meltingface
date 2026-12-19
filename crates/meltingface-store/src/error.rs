//! Store error type.

use crate::oid::{InvalidOid, Oid};
use crate::pointer::PointerError;

/// Failure while reading or writing blobs.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// Filesystem error.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// Remote store request failed. Do not include provider response text,
    /// request URLs, signed headers or credentials in the error chain.
    #[error("S3 blob store: {0}")]
    Remote(&'static str),
    /// Blob not present.
    #[error("blob {0} not found")]
    NotFound(Oid),
    /// Requested range starts past the end of the blob.
    #[error("range start {start} is beyond blob size {size}")]
    RangeNotSatisfiable {
        /// Requested start offset.
        start: u64,
        /// Blob size.
        size: u64,
    },
    /// Declared size does not match the written bytes.
    #[error("size mismatch: expected {expected} bytes, got {actual}")]
    SizeMismatch {
        /// Expected size.
        expected: u64,
        /// Actual size.
        actual: u64,
    },
    /// Written bytes hash to a different oid.
    #[error("hash mismatch: expected {expected}, got {actual}")]
    HashMismatch {
        /// Expected oid.
        expected: Oid,
        /// Actual oid.
        actual: Oid,
    },
    /// Invalid oid input.
    #[error(transparent)]
    InvalidOid(#[from] InvalidOid),
    /// Invalid LFS pointer.
    #[error(transparent)]
    Pointer(#[from] PointerError),
}
