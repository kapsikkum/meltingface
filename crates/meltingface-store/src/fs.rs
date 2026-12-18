//! Filesystem blob store.
//!
//! Layout under the store root:
//!
//! ```text
//! blobs/sha256/ab/cd/<64 hex>   immutable content, mode 0444
//! tmp/<random>                  in-flight writes on the same filesystem
//! ```
//!
//! Writes stream into `tmp/`, hash and size are verified, the file is fsynced,
//! then renamed into place and the parent directory fsynced. A rename onto an
//! existing target means another writer won the race with identical content;
//! the temporary file is discarded.

use std::io;
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use futures::StreamExt;
use sha2::{Digest, Sha256};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use uuid::Uuid;

use crate::error::StoreError;
use crate::oid::Oid;
use crate::store::{BlobReader, BlobStore, ByteStream};

const BLOB_PREFIX: &str = "blobs/sha256";
const TMP_DIR: &str = "tmp";

/// Blob store rooted at a local directory.
#[derive(Debug, Clone)]
pub struct FsBlobStore {
    root: PathBuf,
}

impl FsBlobStore {
    /// Create the store directories if needed.
    pub async fn new(root: impl Into<PathBuf>) -> io::Result<Self> {
        let store = Self { root: root.into() };
        tokio::fs::create_dir_all(store.blob_dir()).await?;
        tokio::fs::create_dir_all(store.tmp_dir()).await?;
        Ok(store)
    }

    /// Store root.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Wrap an existing root without creating any directory.
    ///
    /// Read-only maintenance (`melt fsck`, `melt gc`) must not create a layout
    /// on a data directory that is missing one; [`Self::list`] already reports
    /// an absent blob tree as empty.
    pub fn existing(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    /// Path of an object in the store rooted at `root`, without opening it.
    pub fn blob_path(root: &Path, oid: &Oid) -> PathBuf {
        let (ab, cd) = oid.fanout();
        root.join(BLOB_PREFIX).join(ab).join(cd).join(oid.as_str())
    }

    fn blob_dir(&self) -> PathBuf {
        self.root.join(BLOB_PREFIX)
    }

    fn tmp_dir(&self) -> PathBuf {
        self.root.join(TMP_DIR)
    }

    fn tmp_path(&self) -> PathBuf {
        self.tmp_dir().join(format!("blob-{}", Uuid::new_v4()))
    }

    /// Stream into `tmp_path`, returning the content oid and size. The file is
    /// fsynced but not yet visible.
    async fn stage(
        &self,
        tmp_path: &Path,
        expected: Option<(Oid, u64)>,
        stream: &mut ByteStream,
    ) -> Result<(Oid, u64), StoreError> {
        let mut file = File::create(tmp_path).await?;
        let mut hasher = Sha256::new();
        let mut size: u64 = 0;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            hasher.update(&chunk);
            size += chunk.len() as u64;
            file.write_all(&chunk).await?;
        }
        file.sync_all().await?;
        drop(file);

        let actual = Oid::from_hex(hex::encode(hasher.finalize()))?;
        if let Some((expected_oid, expected_size)) = expected {
            if size != expected_size {
                return Err(StoreError::SizeMismatch {
                    expected: expected_size,
                    actual: size,
                });
            }
            if actual != expected_oid {
                return Err(StoreError::HashMismatch {
                    expected: expected_oid,
                    actual,
                });
            }
        }
        Ok((actual, size))
    }

    /// Move the staged file into place and make it immutable.
    async fn commit(&self, tmp_path: &Path, oid: &Oid) -> Result<(), StoreError> {
        let dest = self.path(oid);
        if tokio::fs::try_exists(&dest).await? {
            return Ok(());
        }
        let parent = dest.parent().expect("blob path has a parent");
        tokio::fs::create_dir_all(parent).await?;
        // Immutable before it becomes visible. Concurrent identical writers may
        // both rename; the last one atomically replaces equal content.
        set_read_only(tmp_path).await?;
        tokio::fs::rename(tmp_path, &dest).await?;
        // Persist the new entry and any directories created above it.
        fsync_dir(parent).await?;
        if let Some(fan) = parent.parent() {
            fsync_dir(fan).await?;
        }
        fsync_dir(&self.blob_dir()).await?;
        Ok(())
    }
}

#[async_trait]
impl BlobStore for FsBlobStore {
    async fn exists(&self, oid: &Oid) -> Result<bool, StoreError> {
        Ok(tokio::fs::try_exists(self.path(oid)).await?)
    }

    async fn size(&self, oid: &Oid) -> Result<u64, StoreError> {
        match tokio::fs::metadata(self.path(oid)).await {
            Ok(meta) => Ok(meta.len()),
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                Err(StoreError::NotFound(oid.clone()))
            }
            Err(err) => Err(err.into()),
        }
    }

    async fn open_read(&self, oid: &Oid) -> Result<File, StoreError> {
        match File::open(self.path(oid)).await {
            Ok(file) => Ok(file),
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                Err(StoreError::NotFound(oid.clone()))
            }
            Err(err) => Err(err.into()),
        }
    }

    async fn open_range(
        &self,
        oid: &Oid,
        start: u64,
        len: Option<u64>,
    ) -> Result<BlobReader, StoreError> {
        let mut file = self.open_read(oid).await?;
        let total = file.metadata().await?.len();
        if start > total {
            return Err(StoreError::RangeNotSatisfiable { start, size: total });
        }
        let available = total - start;
        let limit = len.map_or(available, |len| len.min(available));
        file.seek(io::SeekFrom::Start(start)).await?;
        Ok(file.take(limit))
    }

    async fn put_stream(
        &self,
        expected: Option<(Oid, u64)>,
        mut stream: ByteStream,
    ) -> Result<(Oid, u64), StoreError> {
        // The guard removes the temporary file on error and when this future is
        // dropped mid-write; after a successful rename the path no longer exists.
        let guard = TmpGuard(self.tmp_path());
        let (oid, size) = self.stage(&guard.0, expected, &mut stream).await?;
        self.commit(&guard.0, &oid).await?;
        Ok((oid, size))
    }

    fn path(&self, oid: &Oid) -> PathBuf {
        Self::blob_path(&self.root, oid)
    }

    async fn delete(&self, oid: &Oid) -> Result<bool, StoreError> {
        match tokio::fs::remove_file(self.path(oid)).await {
            Ok(()) => Ok(true),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(err) => Err(err.into()),
        }
    }

    async fn list(&self) -> Result<Vec<Oid>, StoreError> {
        let mut out = Vec::new();
        let base = self.blob_dir();
        let mut dir_a = match tokio::fs::read_dir(&base).await {
            Ok(dir) => dir,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(out),
            Err(err) => return Err(err.into()),
        };
        while let Some(entry_a) = dir_a.next_entry().await? {
            if !entry_a.file_type().await?.is_dir() {
                continue;
            }
            let Some(hex_a) = entry_a.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            let mut dir_b = tokio::fs::read_dir(entry_a.path()).await?;
            while let Some(entry_b) = dir_b.next_entry().await? {
                if !entry_b.file_type().await?.is_dir() {
                    continue;
                }
                let Some(hex_b) = entry_b.file_name().to_str().map(str::to_owned) else {
                    continue;
                };
                let mut files = tokio::fs::read_dir(entry_b.path()).await?;
                while let Some(entry) = files.next_entry().await? {
                    if !entry.file_type().await?.is_file() {
                        continue;
                    }
                    let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                        continue;
                    };
                    let Ok(oid) = Oid::from_hex(&name) else {
                        continue;
                    };
                    let (ab, cd) = oid.fanout();
                    if ab == hex_a && cd == hex_b {
                        out.push(oid);
                    }
                }
            }
        }
        out.sort();
        Ok(out)
    }
}

/// Removes a staged temporary file when dropped.
struct TmpGuard(PathBuf);

impl Drop for TmpGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[cfg(unix)]
async fn set_read_only(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o444)).await
}

#[cfg(not(unix))]
async fn set_read_only(_path: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(unix)]
async fn fsync_dir(path: &Path) -> io::Result<()> {
    // Opening a directory read-only and calling fsync makes the rename durable.
    let dir = File::open(path).await?;
    dir.sync_all().await
}

#[cfg(not(unix))]
async fn fsync_dir(_path: &Path) -> io::Result<()> {
    Ok(())
}
