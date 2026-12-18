//! The server secret: one 32-byte random key per data directory.
//!
//! Lives at `{data}/secret.key` with mode `0600`, created on first boot. It is
//! *not* used directly: every feature derives a purpose-bound key from it with
//! [`derive_key`], so leaking one derived key cannot be replayed against another
//! feature, and rotating the file rotates all of them together.
//!
//! Nothing here is logged; only the path is ever mentioned.

use std::io::{self, Write};
use std::path::{Path, PathBuf};

use hmac::{Hmac, KeyInit, Mac};
use meltingface_core::Config;
use rand_core::{OsRng, RngCore};
use sha2::Sha256;

/// File name of the secret inside the data directory.
pub const SECRET_FILE: &str = "secret.key";

/// Length of the secret and of every derived key, in bytes.
pub const SECRET_LEN: usize = 32;

/// HMAC label that derives the Xet CAS token signing key.
pub const XET_KEY_LABEL: &str = "xet-v1";

/// HMAC label that derives the LFS upload/verify URL signing key.
pub const LFS_UPLOAD_KEY_LABEL: &str = "lfs-upload-v1";

/// Path of the secret file inside `data_dir`.
pub fn secret_path(data_dir: &Path) -> PathBuf {
    data_dir.join(SECRET_FILE)
}

/// Path of the secret file for `cfg`: `secret_key_file` when set, else
/// `{data_dir}/secret.key`.
pub fn secret_path_for(cfg: &Config) -> PathBuf {
    match cfg.secret_key_file.as_ref() {
        Some(path) if !path.as_os_str().is_empty() => path.clone(),
        _ => secret_path(&cfg.data_dir),
    }
}

/// Load `cfg`'s secret with [`load_or_create_secret_at`].
pub fn load_or_create_secret_for(cfg: &Config) -> io::Result<[u8; SECRET_LEN]> {
    load_or_create_secret_at(&secret_path_for(cfg))
}

/// Load `{data}/secret.key`, creating it when it does not exist yet.
pub fn load_or_create_secret(data_dir: &Path) -> io::Result<[u8; SECRET_LEN]> {
    load_or_create_secret_at(&secret_path(data_dir))
}

/// The single secret loader: read `path`, or create it race-safely.
///
/// Idempotent and safe to call from several processes: the file is created with
/// `create_new`, so a loser of the race re-reads the winner's key instead of
/// overwriting it. A file that is not exactly 32 bytes is an error rather than
/// a silent regeneration, because regenerating would invalidate live tokens.
pub fn load_or_create_secret_at(path: &Path) -> io::Result<[u8; SECRET_LEN]> {
    match std::fs::read(path) {
        Ok(bytes) => parse_secret(path, &bytes),
        Err(err) if err.kind() == io::ErrorKind::NotFound => create_secret(path),
        Err(err) => Err(err),
    }
}

/// Derive a purpose-bound 32-byte key: `HMAC-SHA256(secret, label)`.
///
/// Deterministic per (secret, label) pair, so every process reading the same
/// secret agrees on the key without storing it separately.
pub fn derive_key(secret: &[u8; SECRET_LEN], label: &str) -> [u8; SECRET_LEN] {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).expect("HMAC accepts any key length");
    mac.update(label.as_bytes());
    let digest = mac.finalize().into_bytes();
    let mut key = [0u8; SECRET_LEN];
    key.copy_from_slice(&digest[..SECRET_LEN]);
    key
}

pub(crate) fn parse_secret(path: &Path, bytes: &[u8]) -> io::Result<[u8; SECRET_LEN]> {
    if let Ok(raw) = bytes.try_into() {
        return Ok(raw);
    }
    // Editors and `echo` add a trailing newline; tolerate surrounding ASCII
    // whitespace, nothing else.
    let trimmed: &[u8] = {
        let start = bytes
            .iter()
            .position(|byte| !byte.is_ascii_whitespace())
            .unwrap_or(bytes.len());
        let end = bytes
            .iter()
            .rposition(|byte| !byte.is_ascii_whitespace())
            .map_or(start, |index| index + 1);
        &bytes[start..end]
    };
    if trimmed.len() != SECRET_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "{} must hold exactly {SECRET_LEN} raw bytes, found {}; refusing to regenerate it",
                path.display(),
                trimmed.len()
            ),
        ));
    }
    let mut secret = [0u8; SECRET_LEN];
    secret.copy_from_slice(trimmed);
    Ok(secret)
}

fn create_secret(path: &Path) -> io::Result<[u8; SECRET_LEN]> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }

    let mut secret = [0u8; SECRET_LEN];
    OsRng.fill_bytes(&mut secret);

    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }

    match options.open(path) {
        Ok(mut file) => {
            file.write_all(&secret)?;
            file.sync_all()?;
            drop(file);
            if let Some(parent) = path.parent() {
                fsync_dir(parent)?;
            }
            Ok(secret)
        }
        // Another process won the race. Its write may still be in flight, so
        // give it a moment before declaring the file unusable.
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
            let mut bytes = std::fs::read(path)?;
            for _ in 0..3 {
                if bytes.len() >= SECRET_LEN {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(50));
                bytes = std::fs::read(path)?;
            }
            parse_secret(path, &bytes)
        }
        Err(err) => Err(err),
    }
}

#[cfg(unix)]
fn fsync_dir(path: &Path) -> io::Result<()> {
    let dir = std::fs::File::open(path)?;
    dir.sync_all()
}

#[cfg(not(unix))]
fn fsync_dir(_path: &Path) -> io::Result<()> {
    Ok(())
}

/// A parsed LFS upload/verify URL grant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LfsUploadGrant {
    /// Repository UUID the URL was signed for. An upload can only ever be
    /// recorded against this repository.
    pub repo_id: String,
    /// Lowercase hex sha256 of the content.
    pub oid: String,
    /// Declared byte size.
    pub size: u64,
    /// Expiry, seconds since the UNIX epoch.
    pub expires: u64,
}

/// Why an LFS upload grant was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LfsGrantError {
    /// The URL is past its expiry.
    Expired,
    /// The MAC does not match, or the token is not hex.
    Invalid,
}

impl std::fmt::Display for LfsGrantError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Expired => "upload URL has expired",
            Self::Invalid => "invalid upload token",
        })
    }
}

/// The exact message covered by the LFS upload MAC.
fn lfs_upload_message(repo_id: &str, oid: &str, size: u64, expires: u64) -> String {
    format!("{repo_id}|{oid}|{size}|{expires}")
}

/// Mint the hex HMAC for an LFS upload/verify URL.
///
/// The key is purpose-bound ([`LFS_UPLOAD_KEY_LABEL`]), so an LFS token can
/// never be replayed as a Xet CAS token or vice versa, and the message binds
/// the repository: a URL minted for repo A cannot record a blob for repo B.
pub fn sign_lfs_upload(
    key: &[u8; SECRET_LEN],
    repo_id: &str,
    oid: &str,
    size: u64,
    expires: u64,
) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(lfs_upload_message(repo_id, oid, size, expires).as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

/// Verify an LFS upload grant in constant time.
///
/// Expiry is checked first so a stale URL is reported as such; the MAC check
/// then uses `verify_slice`, which compares without early exit.
pub fn verify_lfs_upload(
    key: &[u8; SECRET_LEN],
    grant: &LfsUploadGrant,
    token: &str,
    now: u64,
) -> Result<(), LfsGrantError> {
    if grant.expires < now {
        return Err(LfsGrantError::Expired);
    }
    let Ok(tag) = hex::decode(token) else {
        return Err(LfsGrantError::Invalid);
    };
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(
        lfs_upload_message(&grant.repo_id, &grant.oid, grant.size, grant.expires).as_bytes(),
    );
    mac.verify_slice(&tag).map_err(|_| LfsGrantError::Invalid)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn creates_stable_owner_only_secret() {
        let dir = tempfile::tempdir().expect("tempdir");
        let first = load_or_create_secret(dir.path()).expect("create");
        let second = load_or_create_secret(dir.path()).expect("reload");
        assert_eq!(first, second);
        assert_ne!(first, [0u8; SECRET_LEN]);

        let stored = std::fs::read(secret_path(dir.path())).expect("read secret");
        assert_eq!(stored, first.to_vec());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(secret_path(dir.path()))
                .expect("metadata")
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600);
        }
    }

    #[test]
    fn separate_directories_get_separate_secrets() {
        let left = tempfile::tempdir().expect("tempdir");
        let right = tempfile::tempdir().expect("tempdir");
        assert_ne!(
            load_or_create_secret(left.path()).expect("left"),
            load_or_create_secret(right.path()).expect("right")
        );
    }

    #[test]
    fn rejects_wrong_length_instead_of_regenerating() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(secret_path(dir.path()), b"too short").expect("write");
        let err = load_or_create_secret(dir.path()).expect_err("must not regenerate");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn raw_random_key_preserves_whitespace_bytes() {
        let raw = [b' '; SECRET_LEN];
        assert_eq!(parse_secret(Path::new("key"), &raw).unwrap(), raw);
    }

    #[test]
    fn tolerates_trailing_whitespace() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut raw = vec![7u8; SECRET_LEN];
        raw.push(b'\n');
        std::fs::write(secret_path(dir.path()), &raw).expect("write");
        assert_eq!(
            load_or_create_secret(dir.path()).expect("load"),
            [7u8; SECRET_LEN]
        );
    }

    #[test]
    fn derived_keys_are_label_bound() {
        let secret = [9u8; SECRET_LEN];
        let xet = derive_key(&secret, XET_KEY_LABEL);
        assert_eq!(xet, derive_key(&secret, XET_KEY_LABEL));
        assert_ne!(xet, derive_key(&secret, "other-v1"));
        assert_ne!(xet, derive_key(&[8u8; SECRET_LEN], XET_KEY_LABEL));
        assert_ne!(xet, secret);
    }
    #[test]
    fn lfs_tokens_are_repo_and_size_bound() {
        let secret = [3u8; SECRET_LEN];
        let key = derive_key(&secret, LFS_UPLOAD_KEY_LABEL);
        let oid = "a".repeat(64);
        let expires = 2_000_000_000;
        let token = sign_lfs_upload(&key, "repo-a", &oid, 42, expires);
        let grant = LfsUploadGrant {
            repo_id: "repo-a".into(),
            oid: oid.clone(),
            size: 42,
            expires,
        };
        assert!(verify_lfs_upload(&key, &grant, &token, 1).is_ok());

        // Another repository, size, object or key invalidates the MAC.
        let mut other = grant.clone();
        other.repo_id = "repo-b".into();
        assert_eq!(
            verify_lfs_upload(&key, &other, &token, 1),
            Err(LfsGrantError::Invalid)
        );
        let mut other = grant.clone();
        other.size = 43;
        assert_eq!(
            verify_lfs_upload(&key, &other, &token, 1),
            Err(LfsGrantError::Invalid)
        );
        let mut other = grant.clone();
        other.oid = "b".repeat(64);
        assert_eq!(
            verify_lfs_upload(&key, &other, &token, 1),
            Err(LfsGrantError::Invalid)
        );
        let other_key = derive_key(&secret, XET_KEY_LABEL);
        assert_eq!(
            verify_lfs_upload(&other_key, &grant, &token, 1),
            Err(LfsGrantError::Invalid)
        );

        // Expiry wins over the MAC.
        assert_eq!(
            verify_lfs_upload(&key, &grant, &token, expires + 1),
            Err(LfsGrantError::Expired)
        );
        // A non-hex token is rejected without panicking.
        assert_eq!(
            verify_lfs_upload(&key, &grant, "not hex", 1),
            Err(LfsGrantError::Invalid)
        );
    }

    #[test]
    fn lfs_and_xet_keys_are_disjoint() {
        let secret = [4u8; SECRET_LEN];
        assert_ne!(
            derive_key(&secret, LFS_UPLOAD_KEY_LABEL),
            derive_key(&secret, XET_KEY_LABEL)
        );
    }
}
