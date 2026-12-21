//! Content-addressed blob storage and Git LFS pointer handling.

pub mod error;
pub mod fs;
pub mod oid;
pub mod pointer;
pub mod s3;
mod stage;
pub mod store;

pub use error::StoreError;
pub use fs::FsBlobStore;
pub use oid::{InvalidOid, Oid};
pub use pointer::{is_pointer, LfsPointer, PointerError, MAX_POINTER_LEN, POINTER_VERSION_LINE};
pub use s3::S3BlobStore;
pub use store::{read_stream, BlobReader, BlobStore, ByteStream, DynBlobStore, LocalWriteTarget};
