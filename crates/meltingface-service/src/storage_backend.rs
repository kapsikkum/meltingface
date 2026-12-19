//! Backend selection, including a durable guard against local-only tooling
//! silently opening a directory whose LFS payloads live in S3.

use std::fs;
use std::io::{self, Write};
use std::path::Path;
use std::sync::Arc;

use meltingface_core::{Config, HfError, S3Config};
use meltingface_store::{BlobStore, DynBlobStore, FsBlobStore, S3BlobStore};
use sha2::{Digest, Sha256};

use crate::error::store_error;

const MARKER: &str = ".lfs-s3";
const OFFLINE_ERROR: &str =
    "offline storage tooling does not support S3 LFS stores; see docs/storage.md";

/// Refuse offline commands before any scans, reports or destination writes.
/// Use both configuration and the persisted marker, since CLI invocations
/// need not have the serving process's TOML or environment.
pub fn require_local(root: &Path, cfg: Option<&Config>) -> io::Result<()> {
    if cfg.is_some_and(|cfg| cfg.lfs_s3.is_some()) || marker_present(root)? {
        return Err(io::Error::new(io::ErrorKind::Unsupported, OFFLINE_ERROR));
    }
    Ok(())
}

fn marker_present(root: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(root.join(MARKER)) {
        Ok(_) => Ok(true),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err),
    }
}

// Bind the data root to the object namespace. Addressing style matters for a
// custom endpoint; rotating credentials does not change the namespace.
fn identity(s3: &S3Config) -> String {
    let fields = (
        &s3.bucket,
        &s3.region,
        &s3.prefix,
        s3.endpoint.as_deref().map(|s| s.trim_end_matches('/')),
        s3.virtual_hosted_style,
    );
    let hash = Sha256::digest(serde_json::to_vec(&fields).expect("serializable S3 location"));
    format!("s3-v1 {}\n", hex::encode(hash))
}

fn verify_marker(root: &Path, expected: &str) -> io::Result<()> {
    let path = root.join(MARKER);
    let meta = fs::symlink_metadata(&path)?;
    if !meta.is_file()
        || meta.len() != expected.len() as u64
        || fs::read(&path)? != expected.as_bytes()
    {
        return Err(io::Error::other(
            "data directory is bound to a different S3 LFS namespace",
        ));
    }
    Ok(())
}

fn create_marker(root: &Path, expected: &str) -> io::Result<()> {
    let mut stage = tempfile::NamedTempFile::new_in(root)?;
    stage.write_all(expected.as_bytes())?;
    stage.as_file().sync_all()?;
    match stage.persist_noclobber(root.join(MARKER)) {
        Ok(_) => {}
        Err(err) if err.error.kind() == io::ErrorKind::AlreadyExists => {
            verify_marker(root, expected)?
        }
        Err(err) => return Err(err.error),
    }
    #[cfg(unix)]
    fs::File::open(root)?.sync_all()?;
    Ok(())
}

pub(crate) async fn open(cfg: &Config) -> Result<DynBlobStore, HfError> {
    let root = &cfg.data_dir;
    let marked = marker_present(root)?;
    let Some(s3) = &cfg.lfs_s3 else {
        if marked {
            return Err(io::Error::other(
                "data directory uses S3 LFS storage; supply the original [lfs_s3] configuration",
            )
            .into());
        }
        return Ok(Arc::new(FsBlobStore::new(root).await?));
    };
    let expected = identity(s3);
    if marked {
        verify_marker(root, &expected)?;
    } else if !FsBlobStore::existing(root)
        .list()
        .await
        .map_err(store_error)?
        .is_empty()
    {
        return Err(io::Error::other(
            "cannot switch a nonempty local LFS store to S3; use a fresh data directory",
        )
        .into());
    }
    let store = S3BlobStore::new(
        root.join("tmp"),
        &s3.bucket,
        &s3.region,
        &s3.prefix,
        s3.endpoint.as_deref(),
        s3.allow_http,
        s3.virtual_hosted_style,
    )
    .await
    .map_err(store_error)?;
    if !marked {
        create_marker(root, &expected)?;
    }
    Ok(Arc::new(store))
}
