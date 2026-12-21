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
//! then linked into place without replacing an existing object. The parent
//! directory is fsynced and the temporary file is discarded.

use std::io;
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use crate::error::StoreError;
use crate::oid::Oid;
use crate::stage::{stage, verify_size};
use crate::store::{BlobReader, BlobStore, ByteStream, LocalWriteTarget};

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

    /// Local object path, for offline filesystem tools only.
    pub fn path(&self, oid: &Oid) -> PathBuf {
        Self::blob_path(&self.root, oid)
    }

    async fn open_file(&self, oid: &Oid) -> Result<File, StoreError> {
        match File::open(self.path(oid)).await {
            Ok(file) => Ok(file),
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                Err(StoreError::NotFound(oid.clone()))
            }
            Err(err) => Err(err.into()),
        }
    }

    /// Create the final directory entry without replacing an existing object.
    async fn commit(&self, tmp_path: &Path, oid: &Oid, size: u64) -> Result<(), StoreError> {
        let dest = self.path(oid);
        let parent = dest.parent().expect("blob path has a parent");
        tokio::fs::create_dir_all(parent).await?;
        set_read_only(tmp_path).await?;
        match tokio::fs::hard_link(tmp_path, &dest).await {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                verify_size(self.size(oid).await?, size)?;
            }
            Err(err) => return Err(err.into()),
        }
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
    fn local_write_target(&self, oid: &Oid) -> Option<LocalWriteTarget> {
        Some(LocalWriteTarget {
            staging: self.tmp_dir(),
            destination: Some(self.path(oid)),
        })
    }

    async fn exists(&self, oid: &Oid) -> Result<bool, StoreError> {
        match self.size(oid).await {
            Ok(_) => Ok(true),
            Err(StoreError::NotFound(_)) => Ok(false),
            Err(err) => Err(err),
        }
    }

    async fn size(&self, oid: &Oid) -> Result<u64, StoreError> {
        match tokio::fs::symlink_metadata(self.path(oid)).await {
            Ok(meta) if meta.is_file() => Ok(meta.len()),
            Ok(_) => Err(StoreError::NotFound(oid.clone())),
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                Err(StoreError::NotFound(oid.clone()))
            }
            Err(err) => Err(err.into()),
        }
    }

    async fn open_read(&self, oid: &Oid) -> Result<BlobReader, StoreError> {
        Ok(Box::new(self.open_file(oid).await?))
    }

    async fn open_range(
        &self,
        oid: &Oid,
        start: u64,
        len: Option<u64>,
    ) -> Result<BlobReader, StoreError> {
        let mut file = self.open_file(oid).await?;
        let total = file.metadata().await?.len();
        if start > total {
            return Err(StoreError::RangeNotSatisfiable { start, size: total });
        }
        let available = total - start;
        let limit = len.map_or(available, |len| len.min(available));
        file.seek(io::SeekFrom::Start(start)).await?;
        Ok(Box::new(file.take(limit)))
    }

    async fn put_stream(
        &self,
        expected: Option<(Oid, u64)>,
        stream: ByteStream,
    ) -> Result<(Oid, u64), StoreError> {
        let (path, oid, size) = stage(&self.tmp_dir(), expected, stream).await?;
        self.commit(&path, &oid, size).await?;
        Ok((oid, size))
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
