//! Consistent offline backup and restore of the data directory.
//!
//! The procedure is deliberately conservative:
//!
//! * it is **offline**: the caller stops `melt serve` first, so the single-file
//!   SQLite snapshot and the copied git refs agree;
//! * the database is exported with `VACUUM INTO`, never by copying a live
//!   `*.db`/`*.db-wal` pair;
//! * `secret.key` is part of the snapshot (signed LFS URLs and Xet tokens are
//!   derived from it) and its hash is recorded;
//! * `repos/`, `blobs/` and `xet/` are copied with permissions preserved;
//!   in-flight `tmp/` staging directories are skipped when the service is
//!   stopped but leftovers may exist;
//! * a manifest records a sha256 for the database, the secret, and a digest of
//!   every area's sorted `path\0size` list;
//! * restore refuses a non-empty destination, re-verifies every manifest
//!   digest, runs `PRAGMA integrity_check`, and (unless `quick`) re-hashes every
//!   blob file against its oid.
//!
//! Custom `db_url` setups are out of scope: [`backup_data_dir`] requires the
//! default `{data}/meltingface.db` so it can create a consistent copy. Back up a
//! custom database separately and document it next to the snapshot.

use std::collections::BTreeMap;
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use meltingface_core::HfError;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{Connection, SqliteConnection};

/// Name of the manifest inside a snapshot directory.
pub const MANIFEST_NAME: &str = "meltingface-backup.json";

/// Manifest format version written by this build.
pub const FORMAT_VERSION: u32 = 1;

/// Default SQLite filename inside the data directory.
pub const DB_FILE: &str = "meltingface.db";

/// Server secret filename inside the data directory.
pub const SECRET_FILE: &str = "secret.key";

/// One copied subtree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AreaManifest {
    /// Regular files copied (symlinks are counted too).
    pub files: u64,
    /// Total regular-file bytes.
    pub bytes: u64,
    /// sha256 over sorted `relative/path\0size\n` lines.
    pub digest: String,
}

/// Snapshot manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupManifest {
    /// [`FORMAT_VERSION`].
    pub format: u32,
    /// Unix seconds when the snapshot started.
    pub created_at: i64,
    /// Absolute source data directory, for operators reading old snapshots.
    pub source_data_dir: String,
    /// sha256 of the snapshot database file.
    pub db_sha256: String,
    /// Size of the snapshot database file.
    pub db_bytes: u64,
    /// sha256 of `secret.key`, when the source had one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub secret_sha256: Option<String>,
    /// `repos`, `blobs`, `xet` and any future areas, keyed by directory name.
    pub areas: BTreeMap<String, AreaManifest>,
}

/// What a restore verified.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RestoreReport {
    /// Destination data directory.
    pub data_dir: String,
    /// Manifest creation timestamp.
    pub backup_created_at: i64,
    /// Areas copied, with their file counts.
    pub areas: BTreeMap<String, u64>,
    /// `PRAGMA integrity_check` result (`ok` on success).
    pub db_integrity: String,
    /// Database hash matched the manifest.
    pub db_verified: bool,
    /// Secret was present and matched the manifest.
    pub secret_verified: bool,
    /// Blob files re-hashed against their oid.
    pub blobs_verified: u64,
    /// `false` when the caller requested a quick restore.
    pub blob_contents_checked: bool,
}

/// Write a consistent offline snapshot of `data_dir` into `snapshot_dir`.
///
/// `snapshot_dir` must not exist or be empty. The source directory is only
/// read; the only write is the `VACUUM INTO` target inside the snapshot.
pub async fn backup_data_dir(
    data_dir: &Path,
    snapshot_dir: &Path,
) -> Result<BackupManifest, HfError> {
    if !data_dir.is_dir() {
        return Err(HfError::BadRequest(format!(
            "data directory {} does not exist",
            data_dir.display()
        )));
    }
    ensure_empty_destination(snapshot_dir)?;
    tokio::fs::create_dir_all(snapshot_dir)
        .await
        .map_err(|err| internal(format!("creating {}: {err}", snapshot_dir.display())))?;

    let db_path = data_dir.join(DB_FILE);
    if !db_path.is_file() {
        return Err(HfError::BadRequest(format!(
            "{} is missing; this command only supports the default SQLite database",
            db_path.display()
        )));
    }
    let snapshot_db = snapshot_dir.join(DB_FILE);
    vacuum_into(&db_path, &snapshot_db).await?;
    let db_bytes = tokio::fs::metadata(&snapshot_db)
        .await
        .map_err(|err| internal(format!("stat {}: {err}", snapshot_db.display())))?
        .len();
    let db_sha256 = sha256_file_blocking(snapshot_db).map_err(io_internal)?;

    let mut areas = BTreeMap::new();
    for area in ["repos", "blobs", "xet"] {
        let source = data_dir.join(area);
        let destination = snapshot_dir.join(area);
        let stats = copy_area_blocking(source, destination).map_err(io_internal)?;
        areas.insert(area.to_owned(), stats);
    }

    let secret_path = data_dir.join(SECRET_FILE);
    let secret_sha256 = if secret_path.is_file() {
        let destination = snapshot_dir.join(SECRET_FILE);
        tokio::fs::copy(&secret_path, &destination)
            .await
            .map_err(|err| internal(format!("copying {}: {err}", secret_path.display())))?;
        set_secret_mode(&destination).map_err(io_internal)?;
        Some(sha256_file_blocking(destination).map_err(io_internal)?)
    } else {
        None
    };

    let manifest = BackupManifest {
        format: FORMAT_VERSION,
        created_at: meltingface_db::now(),
        source_data_dir: absolute_display(data_dir),
        db_sha256,
        db_bytes,
        secret_sha256,
        areas,
    };
    let encoded = serde_json::to_vec_pretty(&manifest)
        .map_err(|err| internal(format!("encoding the manifest: {err}")))?;
    tokio::fs::write(snapshot_dir.join(MANIFEST_NAME), encoded)
        .await
        .map_err(|err| internal(format!("writing the manifest: {err}")))?;
    Ok(manifest)
}

/// Restore a snapshot into an empty `data_dir`.
///
/// Does not run migrations: the next `melt serve` (or `Hub::open`) does that.
/// With `verify_blobs` every file under `blobs/sha256` is re-hashed and checked
/// against its oid; that is the slow part of a large restore.
pub async fn restore_data_dir(
    snapshot_dir: &Path,
    data_dir: &Path,
    verify_blobs: bool,
) -> Result<RestoreReport, HfError> {
    if !snapshot_dir.is_dir() {
        return Err(HfError::BadRequest(format!(
            "snapshot directory {} does not exist",
            snapshot_dir.display()
        )));
    }
    let raw = tokio::fs::read(snapshot_dir.join(MANIFEST_NAME))
        .await
        .map_err(|err| internal(format!("reading the backup manifest: {err}")))?;
    let manifest: BackupManifest = serde_json::from_slice(&raw)
        .map_err(|err| HfError::BadRequest(format!("invalid backup manifest: {err}")))?;
    if manifest.format != FORMAT_VERSION {
        return Err(HfError::BadRequest(format!(
            "unsupported backup format {}; this build reads {FORMAT_VERSION}",
            manifest.format
        )));
    }
    ensure_empty_destination(data_dir)?;
    tokio::fs::create_dir_all(data_dir)
        .await
        .map_err(|err| internal(format!("creating {}: {err}", data_dir.display())))?;

    let mut copied = BTreeMap::new();
    for (area, expected) in &manifest.areas {
        let source = snapshot_dir.join(area);
        if !source.is_dir() {
            if expected.files == 0 && expected.bytes == 0 {
                copied.insert(area.clone(), 0);
                continue;
            }
            return Err(HfError::BadRequest(format!(
                "snapshot is missing the {area} tree"
            )));
        }
        let actual = copy_area_blocking(source, data_dir.join(area)).map_err(io_internal)?;
        if &actual != expected {
            return Err(HfError::BadRequest(format!(
                "restored {area} tree does not match the manifest (files {} vs {}, bytes {} vs {})",
                actual.files, expected.files, actual.bytes, expected.bytes
            )));
        }
        copied.insert(area.clone(), actual.files);
    }

    let db_source = snapshot_dir.join(DB_FILE);
    let db_bytes = tokio::fs::metadata(&db_source)
        .await
        .map_err(|err| HfError::BadRequest(format!("snapshot database is missing: {err}")))?
        .len();
    if db_bytes != manifest.db_bytes {
        return Err(HfError::BadRequest(format!(
            "snapshot database is {db_bytes} bytes, manifest says {}",
            manifest.db_bytes
        )));
    }
    let db_hash = sha256_file_blocking(&db_source).map_err(io_internal)?;
    if db_hash != manifest.db_sha256 {
        return Err(HfError::BadRequest(
            "snapshot database hash does not match the manifest".to_owned(),
        ));
    }
    let db_destination = data_dir.join(DB_FILE);
    tokio::fs::copy(&db_source, &db_destination)
        .await
        .map_err(|err| internal(format!("copying the database: {err}")))?;
    let restored_hash = sha256_file_blocking(&db_destination).map_err(io_internal)?;
    if restored_hash != manifest.db_sha256 {
        return Err(HfError::BadRequest(
            "restored database hash does not match the manifest".to_owned(),
        ));
    }
    let db_integrity = sqlite_integrity_check(&db_destination).await?;
    if db_integrity != "ok" {
        return Err(HfError::BadRequest(format!(
            "restored database failed integrity_check: {db_integrity}"
        )));
    }

    let mut secret_verified = false;
    if let Some(expected) = &manifest.secret_sha256 {
        let source = snapshot_dir.join(SECRET_FILE);
        let hash = sha256_file_blocking(&source).map_err(|err| {
            HfError::BadRequest(format!(
                "snapshot secret.key is missing or unreadable: {err}"
            ))
        })?;
        if &hash != expected {
            return Err(HfError::BadRequest(
                "snapshot secret.key hash does not match the manifest".to_owned(),
            ));
        }
        let destination = data_dir.join(SECRET_FILE);
        tokio::fs::copy(&source, &destination)
            .await
            .map_err(|err| internal(format!("copying secret.key: {err}")))?;
        set_secret_mode(&destination).map_err(io_internal)?;
        if sha256_file_blocking(&destination).map_err(io_internal)? != *expected {
            return Err(HfError::BadRequest(
                "restored secret.key hash does not match the manifest".to_owned(),
            ));
        }
        secret_verified = true;
    }

    let blobs_verified = if verify_blobs {
        verify_blob_tree(&data_dir.join("blobs").join("sha256")).map_err(io_internal)?
    } else {
        0
    };

    Ok(RestoreReport {
        data_dir: absolute_display(data_dir),
        backup_created_at: manifest.created_at,
        areas: copied,
        db_integrity,
        db_verified: true,
        secret_verified,
        blobs_verified,
        blob_contents_checked: verify_blobs,
    })
}

fn ensure_empty_destination(path: &Path) -> Result<(), HfError> {
    match std::fs::read_dir(path) {
        Ok(mut entries) => {
            if entries.next().is_some() {
                return Err(HfError::BadRequest(format!(
                    "{} is not empty; restore/backup needs a fresh directory",
                    path.display()
                )));
            }
            Ok(())
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(internal(format!("reading {}: {err}", path.display()))),
    }
}

async fn vacuum_into(source: &Path, destination: &Path) -> Result<(), HfError> {
    let options = SqliteConnectOptions::new()
        .filename(source)
        .create_if_missing(false);
    let mut connection = SqliteConnection::connect_with(&options)
        .await
        .map_err(|err| internal(format!("opening {}: {err}", source.display())))?;
    let escaped = destination.to_string_lossy().replace('\'', "''");
    let result = sqlx::query(&format!("VACUUM INTO '{escaped}'"))
        .execute(&mut connection)
        .await;
    let closed = connection.close().await;
    result.map_err(|err| internal(format!("VACUUM INTO {}: {err}", destination.display())))?;
    closed.map_err(|err| internal(format!("closing the database: {err}")))?;
    Ok(())
}

async fn sqlite_integrity_check(path: &Path) -> Result<String, HfError> {
    let options = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(false)
        .read_only(true);
    let mut connection = SqliteConnection::connect_with(&options)
        .await
        .map_err(|err| internal(format!("opening {}: {err}", path.display())))?;
    let result: String = sqlx::query_scalar("PRAGMA integrity_check")
        .fetch_one(&mut connection)
        .await
        .map_err(|err| internal(format!("integrity_check: {err}")))?;
    connection
        .close()
        .await
        .map_err(|err| internal(format!("closing the restored database: {err}")))?;
    Ok(result)
}

struct AreaAccumulator {
    files: u64,
    bytes: u64,
    digest: Sha256,
}

impl AreaAccumulator {
    fn new() -> Self {
        Self {
            files: 0,
            bytes: 0,
            digest: Sha256::new(),
        }
    }

    fn entry(&mut self, relative: &str, bytes: u64) {
        self.files += 1;
        self.bytes = self.bytes.saturating_add(bytes);
        self.digest.update(relative.as_bytes());
        self.digest.update([0]);
        self.digest.update(bytes.to_string().as_bytes());
        self.digest.update(b"\n");
    }

    fn finish(self) -> AreaManifest {
        AreaManifest {
            files: self.files,
            bytes: self.bytes,
            digest: hex::encode(self.digest.finalize()),
        }
    }
}

/// Copy `source` into `destination`, skipping `tmp` staging directories.
///
/// Performs blocking I/O; the async entry points call it directly today but it
/// is kept separate so tests can exercise the same code without a runtime.
fn copy_area_blocking(source: PathBuf, destination: PathBuf) -> io::Result<AreaManifest> {
    let mut accumulator = AreaAccumulator::new();
    if !source.is_dir() {
        return Ok(accumulator.finish());
    }
    copy_dir_blocking(&source, &destination, "", &mut accumulator)?;
    Ok(accumulator.finish())
}

fn copy_dir_blocking(
    source: &Path,
    destination: &Path,
    relative: &str,
    accumulator: &mut AreaAccumulator,
) -> io::Result<()> {
    std::fs::create_dir_all(destination)?;
    let mut entries: Vec<std::fs::DirEntry> =
        std::fs::read_dir(source)?.collect::<Result<_, _>>()?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let file_type = entry.file_type()?;
        let name = entry.file_name().to_string_lossy().to_string();
        if file_type.is_dir() && name == "tmp" {
            continue;
        }
        let child = if relative.is_empty() {
            name.clone()
        } else {
            format!("{relative}/{name}")
        };
        let target = destination.join(&name);
        if file_type.is_dir() {
            copy_dir_blocking(&entry.path(), &target, &child, accumulator)?;
        } else if file_type.is_file() {
            std::fs::copy(entry.path(), &target)?;
            let bytes = std::fs::metadata(&target)?.len();
            accumulator.entry(&child, bytes);
        } else if file_type.is_symlink() {
            #[cfg(unix)]
            {
                let link = std::fs::read_link(entry.path())?;
                let _ = std::fs::remove_file(&target);
                std::os::unix::fs::symlink(&link, &target)?;
                accumulator.entry(&child, link.to_string_lossy().as_bytes().len() as u64);
            }
            #[cfg(not(unix))]
            {}
        }
    }
    Ok(())
}

fn set_secret_mode(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn sha256_file_blocking(path: impl AsRef<Path>) -> io::Result<String> {
    let mut file = std::fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; 1024 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(hex::encode(hasher.finalize()))
}

/// Re-hash every blob and compare it with its filename and fan-out.
fn verify_blob_tree(root: &Path) -> io::Result<u64> {
    if !root.is_dir() {
        return Ok(0);
    }
    let mut stack = vec![root.to_path_buf()];
    let mut verified = 0u64;
    while let Some(directory) = stack.pop() {
        for entry in std::fs::read_dir(&directory)? {
            let entry = entry?;
            let file_type = entry.file_type()?;
            if file_type.is_dir() {
                stack.push(entry.path());
                continue;
            }
            if !file_type.is_file() {
                continue;
            }
            let name = entry.file_name().to_string_lossy().to_string();
            if name.len() != 64
                || !name
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("blob file name {name:?} is not a sha256 oid"),
                ));
            }
            let cd = directory
                .file_name()
                .map(|name| name.to_string_lossy().to_string())
                .unwrap_or_default();
            let ab = directory
                .parent()
                .and_then(Path::file_name)
                .map(|name| name.to_string_lossy().to_string())
                .unwrap_or_default();
            if ab != name[..2] || cd != name[2..4] {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("blob {name} is in the wrong fan-out directory {ab}/{cd}"),
                ));
            }
            let digest = sha256_file_blocking(entry.path())?;
            if digest != name {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("blob {name} hashes to {digest}"),
                ));
            }
            verified += 1;
        }
    }
    Ok(verified)
}

fn absolute_display(path: &Path) -> String {
    path.canonicalize()
        .unwrap_or_else(|_| path.to_path_buf())
        .display()
        .to_string()
}

fn internal(message: String) -> HfError {
    HfError::Internal(anyhow::anyhow!(message))
}

fn io_internal(err: io::Error) -> HfError {
    HfError::Internal(anyhow::anyhow!(err))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn area_digest_tracks_paths_and_sizes() {
        let mut a = AreaAccumulator::new();
        a.entry("a", 1);
        a.entry("b", 2);
        let first = a.finish();

        let mut b = AreaAccumulator::new();
        b.entry("a", 1);
        b.entry("b", 2);
        assert_eq!(first, b.finish());

        let mut c = AreaAccumulator::new();
        c.entry("a", 2);
        c.entry("b", 1);
        assert_ne!(first, c.finish());
    }

    #[test]
    fn rejects_non_oid_blob_names() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("blobs/sha256/aa/bb");
        std::fs::create_dir_all(&root).expect("dirs");
        std::fs::write(root.join("not-a-hash"), b"x").expect("write");
        assert!(verify_blob_tree(&dir.path().join("blobs/sha256")).is_err());
    }
}
