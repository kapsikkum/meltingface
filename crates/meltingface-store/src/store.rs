//! Blob store abstraction.

use std::io;
use std::path::PathBuf;

use async_trait::async_trait;
use bytes::Bytes;
use futures::Stream;
use tokio::fs::File;
use tokio::io::Take;

use crate::error::StoreError;
use crate::oid::Oid;

/// Chunk stream accepted by [`BlobStore::put_stream`].
pub type ByteStream = std::pin::Pin<Box<dyn Stream<Item = io::Result<Bytes>> + Send>>;

/// File handle limited to an optional byte range.
pub type BlobReader = Take<File>;

/// Content-addressed blob store.
///
/// Implementations must be safe for concurrent use. A successful put makes the
/// blob readable before it returns.
#[async_trait]
pub trait BlobStore: Send + Sync {
    /// Whether the blob exists.
    async fn exists(&self, oid: &Oid) -> Result<bool, StoreError>;

    /// Size of an existing blob.
    async fn size(&self, oid: &Oid) -> Result<u64, StoreError>;

    /// Open the whole blob for sequential reading.
    async fn open_read(&self, oid: &Oid) -> Result<File, StoreError>;

    /// Open `len` bytes (or to EOF) starting at `start`.
    async fn open_range(
        &self,
        oid: &Oid,
        start: u64,
        len: Option<u64>,
    ) -> Result<BlobReader, StoreError>;

    /// Stream bytes into the store, hashing while writing.
    ///
    /// When `expected` is given, both size and hash are verified before the
    /// blob becomes visible; a mismatch leaves the store unchanged. Returns the
    /// content oid and size.
    async fn put_stream(
        &self,
        expected: Option<(Oid, u64)>,
        stream: ByteStream,
    ) -> Result<(Oid, u64), StoreError>;

    /// Filesystem path of a blob. Meaningful for local stores only.
    fn path(&self, oid: &Oid) -> PathBuf;

    /// Delete a blob, returning whether it existed.
    async fn delete(&self, oid: &Oid) -> Result<bool, StoreError>;

    /// Enumerate stored blobs (GC input). Order is unspecified.
    async fn list(&self) -> Result<Vec<Oid>, StoreError>;
}

/// Object-safe handle used by the rest of the server.
pub type DynBlobStore = std::sync::Arc<dyn BlobStore>;

/// Adapt an [`tokio::io::AsyncRead`] into a [`ByteStream`] for
/// [`BlobStore::put_stream`].
///
/// Used by the LFS upload route, which receives an HTTP body rather than a
/// stream of buffers: the body is wrapped into an `AsyncRead` and streamed here,
/// so the store hashes and size-checks it while writing instead of buffering the
/// whole file in memory.
pub fn read_stream<R>(mut reader: R, buffer: usize) -> ByteStream
where
    R: tokio::io::AsyncRead + Send + Unpin + 'static,
{
    let buffer = buffer.max(1);
    let stream = futures::stream::unfold(reader, move |mut reader| async move {
        let mut chunk = vec![0u8; buffer];
        match tokio::io::AsyncReadExt::read(&mut reader, &mut chunk).await {
            Ok(0) => None,
            Ok(read) => {
                chunk.truncate(read);
                Some((Ok(Bytes::from(chunk)), reader))
            }
            Err(err) => Some((Err(err), reader)),
        }
    });
    Box::pin(stream)
}
