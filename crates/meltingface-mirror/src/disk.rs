//! Disk-space guard.
//!
//! Before a mirror job starts downloading it knows the exact byte count from
//! the LFS pointers (see [`crate::plan::SyncPlan::total_bytes`]). Refusing to
//! start when the data filesystem cannot hold that plus the configured reserve
//! is cheaper than resuming a half-finished sync after `ENOSPC`.

use std::path::Path;

use crate::error::{MirrorError, MirrorResult};

/// Bytes available to non-privileged users on the filesystem containing `dir`.
///
/// Blocking syscall (`statvfs`); call it from the job layer, not per chunk.
pub fn free_space(dir: &Path) -> MirrorResult<u64> {
    Ok(fs4::available_space(dir)?)
}

/// Available bytes and allocation granularity from the same filesystem probe.
pub fn allocation_space(dir: &Path) -> MirrorResult<(u64, u64)> {
    let stats = fs4::statvfs(dir)?;
    Ok((stats.available_space(), stats.allocation_granularity()))
}

/// Total size of the filesystem containing `dir`.
pub fn total_space(dir: &Path) -> MirrorResult<u64> {
    Ok(fs4::total_space(dir)?)
}

/// Refuse to proceed unless `needed + reserve` bytes are free in `dir`.
///
/// Returns [`MirrorError::InsufficientSpace`] with all three numbers so the
/// job can report exactly how much is missing.
pub fn check_free_space(dir: &Path, needed: u64, reserve: u64) -> MirrorResult<()> {
    let free = free_space(dir)?;
    let required = needed.saturating_add(reserve);
    if free < required {
        return Err(MirrorError::InsufficientSpace {
            dir: dir.display().to_string(),
            needed,
            reserve,
            free,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tempdir_has_space() {
        let dir = tempfile::tempdir().expect("tempdir");
        let free = free_space(dir.path()).expect("free space");
        assert!(free > 0, "expected some free space in the temp dir");
        assert!(total_space(dir.path()).expect("total space") >= free);
        check_free_space(dir.path(), 1, 0).expect("one byte fits");
        check_free_space(dir.path(), free.min(4096), 0).expect("small request fits");
    }

    #[test]
    fn absurd_request_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let error = check_free_space(dir.path(), u64::MAX / 2, u64::MAX / 4)
            .expect_err("cannot fit half the address space");
        match error {
            MirrorError::InsufficientSpace {
                needed, reserve, ..
            } => {
                assert_eq!(needed, u64::MAX / 2);
                assert_eq!(reserve, u64::MAX / 4);
            }
            other => panic!("unexpected error {other:?}"),
        }
    }

    #[test]
    fn reserve_is_added() {
        let dir = tempfile::tempdir().expect("tempdir");
        let error = check_free_space(dir.path(), 0, u64::MAX)
            .expect_err("no filesystem can reserve the whole address space");
        match error {
            MirrorError::InsufficientSpace {
                needed, reserve, ..
            } => {
                assert_eq!(needed, 0);
                assert_eq!(reserve, u64::MAX);
            }
            other => panic!("unexpected error {other:?}"),
        }
    }

    #[test]
    fn missing_directory_is_an_io_error() {
        let error =
            free_space(Path::new("/definitely/not/here/meltingface")).expect_err("missing path");
        assert!(matches!(error, MirrorError::Io(_)), "{error:?}");
    }
}
