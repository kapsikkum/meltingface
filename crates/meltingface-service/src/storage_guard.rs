//! Process-wide physical disk reservation for untrusted uploads.
//!
//! Logical namespace quotas count only verified LFS payloads. Raw Xet CAS,
//! rejected/canceled staging, and S3's local staging files consume real disk
//! without being charged there, so this guard reserves a conservative byte
//! estimate for every in-flight local write before the body is read.
//!
//! The guard also bounds global upload concurrency. A reservation owns a semaphore
//! permit and releases both the permit and its byte accounting when dropped, so
//! errors, timeouts, and canceled request futures return capacity automatically.
//! Free space is read with `statvfs` on Tokio's blocking pool, never directly on
//! an async request thread.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use meltingface_core::HfError;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Maximum concurrent LFS/Xet upload writes across the whole process.
///
/// Each in-flight write may hold a staging file and a large reservation, so one
/// global cap keeps disk and memory pressure bounded across repositories.
pub const MAX_CONCURRENT_UPLOADS: usize = 8;

/// Shared process-wide upload storage guard.
#[derive(Clone, Debug)]
pub struct UploadStorage {
    inner: Arc<UploadStorageInner>,
}

#[derive(Debug)]
struct UploadStorageInner {
    root: PathBuf,
    reserve_bytes: u64,
    upload_slots: Arc<Semaphore>,
    state: Mutex<StorageState>,
}

#[derive(Debug, Default)]
struct StorageState {
    /// Bytes currently held by live reservations in this process.
    reserved_bytes: u64,
    /// Cumulative bytes released since startup. Used to make a free-space
    /// snapshot conservative if a reservation completed while `statvfs` ran.
    total_released: u128,
}

/// RAII byte reservation and upload concurrency permit.
///
/// Dropping it (including when a request future is canceled) releases both.
#[derive(Debug)]
pub struct StorageReservation {
    inner: Arc<UploadStorageInner>,
    bytes: u64,
    _slot: OwnedSemaphorePermit,
}

impl UploadStorage {
    /// Create a guard for `root` that keeps at least `reserve_bytes` free.
    pub fn new(root: PathBuf, reserve_bytes: u64) -> Self {
        Self {
            inner: Arc::new(UploadStorageInner {
                root,
                reserve_bytes,
                upload_slots: Arc::new(Semaphore::new(MAX_CONCURRENT_UPLOADS)),
                state: Mutex::new(StorageState::default()),
            }),
        }
    }

    /// Reserve `bytes` of local disk space and one upload slot.
    ///
    /// The check and insertion are synchronized with in-flight accounting. A
    /// free-space snapshot is tightened by any reservation released while
    /// `statvfs` was running, so a just-finished write cannot make the snapshot
    /// stale in the unsafe direction.
    pub async fn reserve(&self, bytes: u64) -> Result<StorageReservation, HfError> {
        let slot = Arc::clone(&self.inner.upload_slots)
            .acquire_owned()
            .await
            .map_err(|_| HfError::Internal(anyhow::anyhow!("upload storage guard is closed")))?;

        let before_released = self.released_total();
        let root = self.inner.root.clone();
        let free = tokio::task::spawn_blocking(move || meltingface_mirror::free_space(&root))
            .await
            .map_err(|err| HfError::Internal(anyhow::anyhow!("checking free disk space: {err}")))?
            .map_err(|err| HfError::Internal(anyhow::anyhow!("checking free disk space: {err}")))?;

        let mut state = lock_state(&self.inner.state);
        let released_during_probe = state.total_released.saturating_sub(before_released);
        let released_delta = u64::try_from(released_during_probe).unwrap_or(u64::MAX);
        // Conservative: subtract bytes from reservations that completed while
        // the snapshot was in flight, even if they freed temp files on error.
        let required = bytes
            .checked_add(self.inner.reserve_bytes)
            .and_then(|value| value.checked_add(state.reserved_bytes))
            .and_then(|value| value.checked_add(released_delta))
            .ok_or(HfError::InsufficientStorage)?;
        if free < required {
            return Err(HfError::InsufficientStorage);
        }
        state.reserved_bytes = state
            .reserved_bytes
            .checked_add(bytes)
            .ok_or(HfError::InsufficientStorage)?;
        drop(state);

        Ok(StorageReservation {
            inner: Arc::clone(&self.inner),
            bytes,
            _slot: slot,
        })
    }

    /// Bytes currently reserved by live upload writes.
    pub fn reserved_bytes(&self) -> u64 {
        lock_state(&self.inner.state).reserved_bytes
    }

    /// Configured free-space safety floor in bytes.
    pub fn reserve_bytes(&self) -> u64 {
        self.inner.reserve_bytes
    }

    fn released_total(&self) -> u128 {
        lock_state(&self.inner.state).total_released
    }
}

impl StorageReservation {
    /// Bytes this reservation holds.
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
}

impl Drop for StorageReservation {
    fn drop(&mut self) {
        let mut state = lock_state(&self.inner.state);
        state.reserved_bytes = state.reserved_bytes.saturating_sub(self.bytes);
        state.total_released = state.total_released.saturating_add(u128::from(self.bytes));
    }
}

fn lock_state(mutex: &Mutex<StorageState>) -> std::sync::MutexGuard<'_, StorageState> {
    mutex.lock().unwrap_or_else(|poison| poison.into_inner())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn reserve_and_drop_release_capacity() {
        let dir = tempfile::tempdir().expect("tempdir");
        let guard = UploadStorage::new(dir.path().to_path_buf(), 0);
        let reservation = guard.reserve(1024).await.expect("reserve");
        assert_eq!(reservation.bytes(), 1024);
        assert_eq!(guard.reserved_bytes(), 1024);
        drop(reservation);
        assert_eq!(guard.reserved_bytes(), 0);
    }

    #[tokio::test]
    async fn reserve_denial_uses_configured_floor() {
        let dir = tempfile::tempdir().expect("tempdir");
        let guard = UploadStorage::new(dir.path().to_path_buf(), u64::MAX);
        let err = guard.reserve(1).await.expect_err("no disk can hold it");
        assert!(matches!(err, HfError::InsufficientStorage), "{err:?}");
        assert_eq!(err.status().as_u16(), 507);
        assert_eq!(guard.reserved_bytes(), 0);
    }

    #[tokio::test]
    async fn operations_never_exceed_the_concurrency_cap() {
        let dir = tempfile::tempdir().expect("tempdir");
        let guard = UploadStorage::new(dir.path().to_path_buf(), 0);
        let mut held = Vec::new();
        for _ in 0..MAX_CONCURRENT_UPLOADS {
            held.push(guard.reserve(1).await.expect("slot"));
        }
        assert_eq!(guard.reserved_bytes(), MAX_CONCURRENT_UPLOADS as u64);

        let waiting_guard = guard.clone();
        let waiting = tokio::spawn(async move { waiting_guard.reserve(1).await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiting.is_finished(), "ninth upload must wait for a slot");
        assert_eq!(guard.reserved_bytes(), MAX_CONCURRENT_UPLOADS as u64);

        let _ = held.pop();
        let reservation = tokio::time::timeout(Duration::from_secs(5), waiting)
            .await
            .expect("slot should be granted after release")
            .expect("task")
            .expect("reservation");
        assert_eq!(reservation.bytes(), 1);
        drop(reservation);
        assert_eq!(guard.reserved_bytes(), 0);
    }

    #[tokio::test]
    async fn aborting_a_waiting_reservation_leaks_nothing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let guard = UploadStorage::new(dir.path().to_path_buf(), 0);
        let mut held = Vec::new();
        for _ in 0..MAX_CONCURRENT_UPLOADS {
            held.push(guard.reserve(1).await.expect("slot"));
        }
        let waiting_guard = guard.clone();
        let waiting = tokio::spawn(async move { waiting_guard.reserve(64).await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        waiting.abort();
        let _ = waiting.await;
        assert_eq!(guard.reserved_bytes(), MAX_CONCURRENT_UPLOADS as u64);
        drop(held);
        assert_eq!(guard.reserved_bytes(), 0);
        let reservation = guard.reserve(64).await.expect("capacity returned");
        drop(reservation);
    }
}
