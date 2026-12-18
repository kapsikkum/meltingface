//! Offline snapshot and restore. Publish a private, verified directory only
//! after all work succeeds. No manifest field is used as a filesystem path.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use anyhow::Context as _;
use meltingface_core::HfError;
use meltingface_store::Oid;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{Connection, SqliteConnection};

use crate::secret::parse_secret;
use crate::storage_path::{self as paths, invalid};

pub use crate::secret::SECRET_FILE;
pub const MANIFEST_NAME: &str = "meltingface-backup.json";
pub const FORMAT_VERSION: u32 = 2;
pub const DB_FILE: &str = "meltingface.db";
const AREAS: [&str; 3] = ["blobs", "repos", "xet"];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AreaManifest {
    pub files: u64,
    pub bytes: u64,
    /// Digest of path, entry type and per-file content hashes in walk order.
    pub digest: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackupManifest {
    pub format: u32,
    pub created_at: i64,
    pub source_data_dir: String,
    pub db_sha256: String,
    pub db_bytes: u64,
    pub secret_sha256: String,
    pub areas: BTreeMap<String, AreaManifest>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RestoreReport {
    pub data_dir: String,
    pub backup_created_at: i64,
    pub areas: BTreeMap<String, u64>,
    pub db_integrity: String,
    pub db_verified: bool,
    pub secret_verified: bool,
    pub blobs_verified: u64,
    pub blob_contents_checked: bool,
}

/// Snapshot the default local layout. All writers must remain stopped.
pub async fn backup_data_dir(source: &Path, destination: &Path) -> Result<BackupManifest, HfError> {
    Ok(backup(source, destination).await?)
}

async fn backup(source: &Path, destination: &Path) -> anyhow::Result<BackupManifest> {
    let (source, destination) = check_locations(source, destination)?;
    crate::storage_backend::require_local(&source, None)?;
    let db = source.join(DB_FILE);
    paths::offline_database(&db)?;
    let secret = read_secret(&source.join(SECRET_FILE))?;
    let stage = Stage::new(&destination)?;
    let snapshot_db = stage.root.join(DB_FILE);
    let db_target = snapshot_db
        .to_str()
        .context("SQLite output path must be UTF-8")?;
    let mut conn = open_db(&db).await?;
    sqlx::query("VACUUM INTO ?")
        .bind(db_target)
        .execute(&mut conn)
        .await
        .context("exporting the snapshot database")?;
    conn.close().await?;
    set_private(&snapshot_db)?;
    File::open(&snapshot_db)?.sync_all()?;
    check_db(&snapshot_db).await?;
    let (db_bytes, db_sha256) = hash_file(&snapshot_db)?;

    let mut areas = BTreeMap::new();
    for area in AREAS {
        let (manifest, _) = copy_area(&source, &stage.root, area, true, true)?;
        areas.insert(area.to_owned(), manifest);
    }
    private_write(&stage.root.join(SECRET_FILE), &secret)?;
    let manifest = BackupManifest {
        format: FORMAT_VERSION,
        created_at: meltingface_db::now(),
        source_data_dir: source.display().to_string(),
        db_sha256,
        db_bytes,
        secret_sha256: hex::encode(Sha256::digest(&secret)),
        areas,
    };
    private_write(
        &stage.root.join(MANIFEST_NAME),
        &serde_json::to_vec_pretty(&manifest)?,
    )?;
    paths::offline_database(&db)?;
    stage.publish(&destination)?;
    Ok(manifest)
}

/// Restore and verify before publishing at a path that does not exist.
/// `verify_blobs` additionally checks that LFS filenames match their hashes;
/// even a quick restore matches every byte against the backup manifest.
pub async fn restore_data_dir(
    source: &Path,
    destination: &Path,
    verify_blobs: bool,
) -> Result<RestoreReport, HfError> {
    Ok(restore(source, destination, verify_blobs).await?)
}

async fn restore(
    source: &Path,
    destination: &Path,
    verify_blobs: bool,
) -> anyhow::Result<RestoreReport> {
    let (source, destination) = check_locations(source, destination)?;
    crate::storage_backend::require_local(&source, None)?;
    let manifest_path = source.join(MANIFEST_NAME);
    anyhow::ensure!(
        paths::regular(&manifest_path)?.len() <= 64 * 1024,
        "oversized backup manifest"
    );
    let manifest: BackupManifest = serde_json::from_slice(&fs::read(manifest_path)?)?;
    anyhow::ensure!(
        manifest.format == FORMAT_VERSION,
        "unsupported backup format {}",
        manifest.format
    );
    anyhow::ensure!(
        manifest.areas.len() == AREAS.len()
            && AREAS.iter().all(|area| manifest.areas.contains_key(*area)),
        "unexpected backup area names"
    );
    let db = source.join(DB_FILE);
    paths::offline_database(&db)?;
    let secret = read_secret(&source.join(SECRET_FILE))?;
    anyhow::ensure!(
        hex::encode(Sha256::digest(&secret)) == manifest.secret_sha256,
        "snapshot secret hash does not match the manifest"
    );

    let stage = Stage::new(&destination)?;
    let restored_db = stage.root.join(DB_FILE);
    let (bytes, digest) = copy_file(&db, &restored_db, true)?;
    anyhow::ensure!(
        bytes == manifest.db_bytes && digest == manifest.db_sha256,
        "snapshot database does not match the manifest"
    );
    check_db(&restored_db).await?;
    private_write(&stage.root.join(SECRET_FILE), &secret)?;

    let mut areas = BTreeMap::new();
    let mut blobs_verified = 0;
    for area in AREAS {
        let (actual, checked) = copy_area(&source, &stage.root, area, false, verify_blobs)?;
        anyhow::ensure!(
            actual == manifest.areas[area],
            "snapshot {area} tree does not match the manifest"
        );
        areas.insert(area.to_owned(), actual.files);
        blobs_verified += checked;
    }
    stage.publish(&destination)?;
    Ok(RestoreReport {
        data_dir: destination.display().to_string(),
        backup_created_at: manifest.created_at,
        areas,
        db_integrity: "ok".to_owned(),
        db_verified: true,
        secret_verified: true,
        blobs_verified,
        blob_contents_checked: verify_blobs,
    })
}

fn check_locations(source: &Path, destination: &Path) -> io::Result<(PathBuf, PathBuf)> {
    let source = paths::absolute(source)?;
    let destination = paths::absolute(destination)?;
    if source.starts_with(&destination) || destination.starts_with(&source) {
        return Err(invalid("source and destination must not overlap"));
    }
    if !paths::directory(&source)? {
        return Err(invalid(format!(
            "source {} does not exist",
            source.display()
        )));
    }
    if paths::metadata(&destination)?.is_some() {
        return Err(invalid(format!(
            "destination {} already exists",
            destination.display()
        )));
    }
    if !paths::directory(
        destination
            .parent()
            .ok_or_else(|| invalid("no destination parent"))?,
    )? {
        return Err(invalid("destination parent directory must already exist"));
    }
    Ok((source, destination))
}

struct Stage {
    _guard: tempfile::TempDir,
    root: PathBuf,
}

impl Stage {
    fn new(destination: &Path) -> io::Result<Self> {
        let parent = destination
            .parent()
            .ok_or_else(|| invalid("no destination parent"))?;
        let guard = tempfile::Builder::new()
            .prefix(".melt-incomplete-")
            .tempdir_in(parent)?;
        let root = guard.path().join("payload");
        fs::create_dir(&root)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&root, fs::Permissions::from_mode(0o700))?;
        }
        Ok(Self {
            _guard: guard,
            root,
        })
    }

    #[cfg(target_os = "linux")]
    fn publish(self, destination: &Path) -> io::Result<()> {
        use rustix::fs::{renameat_with, RenameFlags, CWD};
        let parent = File::open(
            destination
                .parent()
                .ok_or_else(|| invalid("no destination parent"))?,
        )?;
        File::open(&self.root)?.sync_all()?;
        renameat_with(CWD, &self.root, CWD, destination, RenameFlags::NOREPLACE)?;
        // A directory-sync failure means publication is complete but durability
        // could not be confirmed. Never roll back a published directory.
        parent.sync_all()
    }

    #[cfg(not(target_os = "linux"))]
    fn publish(self, _destination: &Path) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "atomic storage publication requires Linux",
        ))
    }
}

async fn open_db(path: &Path) -> anyhow::Result<SqliteConnection> {
    Ok(SqliteConnection::connect_with(
        &SqliteConnectOptions::new()
            .filename(path)
            .read_only(true)
            .immutable(true),
    )
    .await?)
}

async fn check_db(path: &Path) -> anyhow::Result<()> {
    let mut conn = open_db(path).await?;
    let result: String = sqlx::query_scalar("PRAGMA integrity_check")
        .fetch_one(&mut conn)
        .await?;
    anyhow::ensure!(result == "ok", "SQLite integrity_check failed: {result}");
    anyhow::ensure!(
        sqlx::query("PRAGMA foreign_key_check")
            .fetch_optional(&mut conn)
            .await?
            .is_none(),
        "SQLite foreign_key_check failed"
    );
    conn.close().await?;
    Ok(())
}

fn read_secret(path: &Path) -> io::Result<Vec<u8>> {
    if paths::regular(path)?.len() > 4096 {
        return Err(invalid("server secret file is oversized"));
    }
    let bytes = fs::read(path)?;
    parse_secret(path, &bytes)?;
    Ok(bytes)
}

fn open_output(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

fn set_private(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn private_write(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = open_output(path)?;
    file.write_all(bytes)?;
    file.sync_all()
}

fn hash_file(path: &Path) -> io::Result<(u64, String)> {
    hash_stream(File::open(path)?, io::sink())
}

fn copy_file(source: &Path, destination: &Path, private: bool) -> io::Result<(u64, String)> {
    let mut out = open_output(destination)?;
    let result = hash_stream(File::open(source)?, &mut out)?;
    if !private {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(source)?.permissions().mode();
            out.set_permissions(fs::Permissions::from_mode(mode & 0o777))?;
        }
    }
    out.sync_all()?;
    Ok(result)
}

fn hash_stream(mut input: impl Read, mut output: impl Write) -> io::Result<(u64, String)> {
    let mut hash = Sha256::new();
    let mut bytes = 0;
    let mut buffer = vec![0; 128 * 1024];
    loop {
        let len = input.read(&mut buffer)?;
        if len == 0 {
            break;
        }
        output.write_all(&buffer[..len])?;
        hash.update(&buffer[..len]);
        bytes += len as u64;
    }
    Ok((bytes, hex::encode(hash.finalize())))
}

fn copy_area(
    source: &Path,
    destination: &Path,
    area: &str,
    backup: bool,
    verify_blobs: bool,
) -> io::Result<(AreaManifest, u64)> {
    let from = source.join(area);
    let to = destination.join(area);
    let mut walk = CopyArea {
        area,
        backup,
        verify_blobs,
        files: 0,
        bytes: 0,
        checked: 0,
        hash: Sha256::new(),
    };
    if paths::directory(&from)? {
        walk.directory(&from, &to, Path::new(""))?;
    } else if backup && area == "xet" {
        // Xet can be disabled; represent it as an empty tree in the snapshot.
        fs::create_dir(&to)?;
        File::open(&to)?.sync_all()?;
    } else {
        return Err(invalid(format!("missing storage area {}", from.display())));
    }
    Ok((
        AreaManifest {
            files: walk.files,
            bytes: walk.bytes,
            digest: hex::encode(walk.hash.finalize()),
        },
        walk.checked,
    ))
}

struct CopyArea<'a> {
    area: &'a str,
    backup: bool,
    verify_blobs: bool,
    files: u64,
    bytes: u64,
    checked: u64,
    hash: Sha256,
}

impl CopyArea<'_> {
    fn entry(&mut self, path: &Path, kind: u8) {
        let name = path.as_os_str().as_encoded_bytes();
        self.hash.update([kind]);
        self.hash.update((name.len() as u64).to_le_bytes());
        self.hash.update(name);
    }

    fn directory(&mut self, from: &Path, to: &Path, relative: &Path) -> io::Result<()> {
        if relative.components().count() > 128 {
            return Err(invalid("storage directory nesting is too deep"));
        }
        fs::create_dir(to)?;
        let mut entries = fs::read_dir(from)?.collect::<io::Result<Vec<_>>>()?;
        entries.sort_by_key(fs::DirEntry::file_name);
        for entry in entries {
            let path = relative.join(entry.file_name());
            let target = to.join(entry.file_name());
            let kind = entry.file_type()?;
            if self.area == "repos" && relative.as_os_str().is_empty() {
                if !kind.is_dir() || path.extension().is_none_or(|ext| ext != "git") {
                    return Err(invalid(format!(
                        "unexpected repo entry {}",
                        entry.path().display()
                    )));
                }
                paths::check_git_layout(&entry.path())?;
            }
            if kind.is_dir() {
                if self.backup && self.area == "xet" && is_xet_staging(&path) {
                    continue;
                }
                self.entry(&path, b'd');
                self.directory(&entry.path(), &target, &path)?;
            } else if kind.is_file() {
                let (bytes, digest) = copy_file(&entry.path(), &target, false)?;
                if self.area == "blobs" && self.verify_blobs {
                    check_blob(&path, &digest)?;
                    self.checked += 1;
                }
                self.files += 1;
                self.bytes += bytes;
                self.entry(&path, b'f');
                self.hash.update(bytes.to_le_bytes());
                self.hash.update(digest.as_bytes());
            } else {
                return Err(invalid(format!(
                    "unexpected storage entry {}",
                    entry.path().display()
                )));
            }
        }
        File::open(to)?.sync_all()
    }
}

fn is_xet_staging(path: &Path) -> bool {
    if path == Path::new("tmp") {
        return true;
    }
    let mut parts = path.iter();
    matches!((parts.next(), parts.next(), parts.next(), parts.next()),
        (Some(repos), Some(id), Some(tmp), None) if repos == "repos" && tmp == "tmp" && id.to_str().is_some_and(crate::xet::valid_repo_id))
}

fn check_blob(path: &Path, digest: &str) -> io::Result<()> {
    let oid = Oid::from_hex(digest).map_err(|err| invalid(err.to_string()))?;
    let (ab, cd) = oid.fanout();
    if path != Path::new("sha256").join(ab).join(cd).join(digest) {
        return Err(invalid(format!(
            "blob {} hashes to {digest} or is misfiled",
            path.display()
        )));
    }
    Ok(())
}
