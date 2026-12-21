//! In-process accounting for the local files created by HTTP uploads.

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use meltingface_core::HfError;
use meltingface_store::LocalWriteTarget;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Keep slow LFS bodies out of the separate xorb and shard admission lanes.
pub const LFS_UPLOAD_SLOTS: usize = 4;

#[derive(Clone, Debug)]
pub struct UploadStorage {
    state: Arc<Mutex<StorageState>>,
    reserve_bytes: u64,
    lfs_slots: Arc<Semaphore>,
}

#[derive(Debug, Default)]
struct StorageState {
    reserved: HashMap<u64, u64>,
    // Even if disk space was sampled before a writer completed, its released
    // bytes must still count against that sample.
    total_released: u128,
}

#[derive(Debug)]
pub struct StorageReservation {
    state: Arc<Mutex<StorageState>>,
    bytes: HashMap<u64, u64>,
}

impl UploadStorage {
    pub fn new(reserve_bytes: u64) -> Self {
        Self {
            state: Arc::new(Mutex::new(StorageState::default())),
            reserve_bytes,
            lfs_slots: Arc::new(Semaphore::new(LFS_UPLOAD_SLOTS)),
        }
    }

    pub async fn lfs_slot(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.lfs_slots).acquire_owned().await.ok()
    }

    /// Reserve all files together, checking the actual staging and publication
    /// directories. No request disk I/O is admitted until every check succeeds.
    pub async fn reserve(
        &self,
        targets: Vec<(LocalWriteTarget, u64)>,
    ) -> Result<StorageReservation, HfError> {
        let released_before = lock(&self.state).total_released;
        let budgets = tokio::task::spawn_blocking(move || budgets(targets))
            .await
            .map_err(|err| {
                HfError::Internal(anyhow::anyhow!("probing upload filesystems: {err}"))
            })??;
        let mut state = lock(&self.state);
        if state.total_released == u128::MAX {
            return Err(HfError::InsufficientStorage);
        }
        let released_during = u64::try_from(state.total_released - released_before)
            .map_err(|_| HfError::InsufficientStorage)?;
        let mut bytes = HashMap::new();
        for (device, (available, needed)) in budgets {
            let required = needed
                .checked_add(self.reserve_bytes)
                .and_then(|n| n.checked_add(state.reserved.get(&device).copied().unwrap_or(0)))
                .and_then(|n| n.checked_add(released_during))
                .ok_or(HfError::InsufficientStorage)?;
            if available < required {
                return Err(HfError::InsufficientStorage);
            }
            bytes.insert(device, needed);
        }
        for (&device, &needed) in &bytes {
            *state.reserved.entry(device).or_default() += needed;
        }
        Ok(StorageReservation {
            state: self.state.clone(),
            bytes,
        })
    }

    pub fn reserved_bytes(&self) -> u64 {
        lock(&self.state)
            .reserved
            .values()
            .copied()
            .fold(0, u64::saturating_add)
    }
}

impl Drop for StorageReservation {
    fn drop(&mut self) {
        let mut state = lock(&self.state);
        for (&device, &bytes) in &self.bytes {
            if let Some(held) = state.reserved.get_mut(&device) {
                *held -= bytes;
                if *held == 0 {
                    state.reserved.remove(&device);
                }
            }
            state.total_released = state.total_released.saturating_add(u128::from(bytes));
        }
    }
}

#[derive(Clone, Copy)]
struct Probe {
    device: u64,
    available: u64,
    block: u64,
}

fn budgets(targets: Vec<(LocalWriteTarget, u64)>) -> Result<HashMap<u64, (u64, u64)>, HfError> {
    let mut probes = HashMap::new();
    let mut totals = HashMap::<u64, (u64, u64)>::new();
    for (target, bytes) in targets {
        let staging = probe(&target.staging, &mut probes)?;
        let available = if let Some(dest) = target.destination {
            let parent = dest
                .parent()
                .ok_or_else(|| layout_error("missing upload parent"))?;
            let publication = probe(parent, &mut probes)?;
            if staging.device != publication.device {
                return Err(layout_error(
                    "upload staging and publication are on different filesystems",
                ));
            }
            staging.available.min(publication.available)
        } else {
            staging.available
        };
        // Round each file individually, including a small headroom for its
        // directory entries and fanout. This is not a filesystem extent or
        // inode reservation.
        let needed = bytes
            .div_ceil(staging.block)
            .checked_add(4)
            .and_then(|blocks| blocks.checked_mul(staging.block))
            .ok_or(HfError::InsufficientStorage)?;
        let total = totals.entry(staging.device).or_insert((available, 0));
        total.0 = total.0.min(available);
        total.1 = total
            .1
            .checked_add(needed)
            .ok_or(HfError::InsufficientStorage)?;
    }
    Ok(totals)
}

fn probe(path: &Path, probes: &mut HashMap<PathBuf, Probe>) -> Result<Probe, HfError> {
    // Probe the nearest existing directory. Do not create fanout directories
    // before admission, and do not treat a broken symlink as a missing path.
    let path = if path.as_os_str().is_empty() {
        Path::new(".")
    } else {
        path
    };
    if let Some(&result) = probes.get(path) {
        return Ok(result);
    }
    let result = match std::fs::metadata(path) {
        Ok(meta) if meta.is_dir() => {
            let (available, block) = meltingface_mirror::allocation_space(path)
                .map_err(|err| layout_error(err.to_string()))?;
            if block == 0 {
                return Err(layout_error("filesystem reported zero block size"));
            }
            Probe {
                device: device(&meta),
                available,
                block,
            }
        }
        Ok(_) => return Err(layout_error("upload directory is not a directory")),
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            if std::fs::symlink_metadata(path).is_ok() {
                return Err(layout_error("unresolved upload directory symlink"));
            }
            let parent = path.parent().ok_or_else(|| layout_error(err.to_string()))?;
            probe(parent, probes)?
        }
        Err(err) => return Err(layout_error(err.to_string())),
    };
    probes.insert(path.to_path_buf(), result);
    Ok(result)
}

#[cfg(unix)]
fn device(meta: &std::fs::Metadata) -> u64 {
    use std::os::unix::fs::MetadataExt;
    meta.dev()
}

// Without a POSIX device ID, charge all simultaneous writes against every
// target tested. An unsupported cross-volume hardlink/rename still fails.
#[cfg(not(unix))]
fn device(_: &std::fs::Metadata) -> u64 {
    0
}

fn layout_error(message: impl std::fmt::Display) -> HfError {
    HfError::Internal(anyhow::anyhow!("probing upload filesystems: {message}"))
}

fn lock(mutex: &Mutex<StorageState>) -> std::sync::MutexGuard<'_, StorageState> {
    mutex.lock().unwrap_or_else(|poison| poison.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn accounts_for_rounded_files_and_releases_capacity() {
        let dir = tempfile::tempdir().unwrap();
        let guard = UploadStorage::new(0);
        let (_, block) = meltingface_mirror::allocation_space(dir.path()).unwrap();
        let target = || {
            (
                LocalWriteTarget {
                    staging: dir.path().join("staging"),
                    destination: Some(dir.path().join("fanout/aa/blob")),
                },
                1,
            )
        };
        let first = guard.reserve(vec![target(), target()]).await.unwrap();
        let second = guard.reserve(vec![target()]).await.unwrap();
        assert_eq!(guard.reserved_bytes(), 15 * block);
        drop(first);
        assert_eq!(guard.reserved_bytes(), 5 * block);
        drop(second);
        assert_eq!(guard.reserved_bytes(), 0);
        assert!(!dir.path().join("staging").exists());
    }

    #[tokio::test]
    async fn overflows_and_floor_fail_closed() {
        let dir = tempfile::tempdir().unwrap();
        let target = |bytes| {
            vec![(
                LocalWriteTarget {
                    staging: dir.path().into(),
                    destination: None,
                },
                bytes,
            )]
        };
        for (floor, bytes) in [(0, u64::MAX), (u64::MAX, 1)] {
            let guard = UploadStorage::new(floor);
            assert!(matches!(
                guard.reserve(target(bytes)).await,
                Err(HfError::InsufficientStorage)
            ));
            assert_eq!(guard.reserved_bytes(), 0);
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn checks_the_resolved_staging_mount_and_rejects_cross_device_publication() {
        let dir = tempfile::tempdir().unwrap();
        let other = Path::new("/dev/shm");
        if !other.is_dir()
            || device(&other.metadata().unwrap()) == device(&dir.path().metadata().unwrap())
        {
            return;
        }
        let staging = dir.path().join("custom-staging");
        std::os::unix::fs::symlink(other, &staging).unwrap();
        let target = |destination| LocalWriteTarget {
            staging: staging.clone(),
            destination,
        };
        let volume_size = meltingface_mirror::total_space(other).unwrap();
        let guard = UploadStorage::new(volume_size);
        assert!(matches!(
            guard.reserve(vec![(target(None), 1)]).await,
            Err(HfError::InsufficientStorage)
        ));
        let guard = UploadStorage::new(0);
        assert!(matches!(
            guard
                .reserve(vec![(target(Some(dir.path().join("dst/blob"))), 1)])
                .await,
            Err(HfError::Internal(_))
        ));
        assert_eq!(guard.reserved_bytes(), 0);
    }
}
