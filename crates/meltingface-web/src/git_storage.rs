//! Bounded, non-following measurement of apparent file lengths in one bare repo.

use std::path::PathBuf;
use std::sync::Arc;

use tokio::sync::Semaphore;

#[cfg(target_os = "linux")]
pub(crate) async fn measure(path: PathBuf, slots: &Arc<Semaphore>) -> Option<u64> {
    use std::time::{Duration, Instant};

    let deadline = Instant::now() + Duration::from_millis(750);
    measure_blocking(slots, Duration::from_secs(1), move || {
        linux::measure_dir(&path, deadline)
    })
    .await
}

#[cfg(target_os = "linux")]
async fn measure_blocking(
    slots: &Arc<Semaphore>,
    timeout: std::time::Duration,
    scan: impl FnOnce() -> Option<u64> + Send + 'static,
) -> Option<u64> {
    // Do not queue work behind busy or stuck filesystem walks.
    let permit = Arc::clone(slots).try_acquire_owned().ok()?;
    let mut task = tokio::task::spawn_blocking(move || {
        // A timed-out or cancelled request must not free an in-use worker slot.
        let _permit = permit;
        scan()
    });
    match tokio::time::timeout(timeout, &mut task).await {
        Ok(result) => result.ok().flatten(),
        Err(_) => {
            // Cancels tasks which have not started; running tasks hold the permit.
            task.abort();
            None
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
#[tokio::test]
async fn timeout_does_not_release_slot_held_by_running_scan() {
    use std::time::Duration;

    let slots = Arc::new(Semaphore::new(1));
    let worker_slots = Arc::clone(&slots);
    let (started, running) = tokio::sync::oneshot::channel();
    let (release, held) = std::sync::mpsc::channel();
    let scan = tokio::spawn(async move {
        measure_blocking(&worker_slots, Duration::from_millis(250), move || {
            started.send(()).unwrap();
            held.recv().unwrap();
            Some(1)
        })
        .await
    });
    running.await.unwrap();
    assert_eq!(scan.await.unwrap(), None);
    assert_eq!(slots.available_permits(), 0);
    assert_eq!(
        measure_blocking(&slots, Duration::from_secs(1), || Some(2)).await,
        None
    );
    release.send(()).unwrap();
    let permit = tokio::time::timeout(Duration::from_secs(5), slots.acquire())
        .await
        .unwrap()
        .unwrap();
    drop(permit);
    assert_eq!(
        measure_blocking(&slots, Duration::from_secs(5), || Some(2)).await,
        Some(2)
    );
}

#[cfg(not(target_os = "linux"))]
pub(crate) async fn measure(_path: PathBuf, _slots: &Arc<Semaphore>) -> Option<u64> {
    None
}

#[cfg(target_os = "linux")]
mod linux {
    use std::path::{Component, Path};
    use std::time::Instant;

    use rustix::fd::OwnedFd;
    use rustix::fs::{openat, statat, AtFlags, Dir, FileType, Mode, OFlags, CWD};

    const MAX_ENTRIES: usize = 100_000;
    const MAX_DEPTH: usize = 64;
    const OPEN_DIR: OFlags = OFlags::RDONLY
        .union(OFlags::DIRECTORY)
        .union(OFlags::NOFOLLOW)
        .union(OFlags::CLOEXEC);

    pub(super) fn measure_dir(path: &Path, deadline: Instant) -> Option<u64> {
        // Open all path components without following symlinks, not just the
        // UUID directory's leaf. Descend using open handles, never a checked
        // pathname that could be replaced by a symlink before read_dir.
        let anchor = if path.is_absolute() { "/" } else { "." };
        let mut fd = openat(CWD, anchor, OPEN_DIR, Mode::empty()).ok()?;
        for part in path.components() {
            if Instant::now() >= deadline {
                return None;
            }
            match part {
                Component::RootDir | Component::CurDir => {}
                Component::Normal(name) => fd = openat(&fd, name, OPEN_DIR, Mode::empty()).ok()?,
                _ => return None,
            }
        }
        let mut remaining = MAX_ENTRIES;
        walk(fd, deadline, MAX_DEPTH, &mut remaining)
    }

    fn walk(fd: OwnedFd, deadline: Instant, depth: usize, remaining: &mut usize) -> Option<u64> {
        let mut dir = Dir::new(fd).ok()?;
        let mut total = 0u64;
        loop {
            if Instant::now() >= deadline {
                return None;
            }
            let Some(entry) = dir.next() else {
                return (Instant::now() < deadline).then_some(total);
            };
            let entry = entry.ok()?;
            let name = entry.file_name();
            if matches!(name.to_bytes(), b"." | b"..") {
                continue;
            }
            *remaining = remaining.checked_sub(1)?;
            let fd = dir.fd().ok()?;
            let stat = statat(fd, name, AtFlags::SYMLINK_NOFOLLOW).ok()?;
            let bytes = match FileType::from_raw_mode(stat.st_mode) {
                FileType::RegularFile => u64::try_from(stat.st_size).ok()?,
                FileType::Directory => {
                    let depth = depth.checked_sub(1)?;
                    let child = openat(fd, name, OPEN_DIR, Mode::empty()).ok()?;
                    walk(child, deadline, depth, remaining)?
                }
                _ => return None,
            };
            total = total.checked_add(bytes)?;
        }
    }

    #[cfg(test)]
    mod tests {
        use std::fs;
        use std::os::unix::fs::symlink;
        use std::time::Duration;

        use super::*;

        #[test]
        fn git_walk_counts_file_lengths_and_rejects_symlinks_at_any_depth() {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path().join("repo.git");
            fs::create_dir_all(root.join("objects/subdir")).unwrap();
            fs::write(root.join("HEAD"), b"ref: refs/heads/main\n").unwrap();
            fs::write(root.join("objects/subdir/payload"), b"123").unwrap();
            let measure = |path: &Path| measure_dir(path, Instant::now() + Duration::from_secs(5));
            assert_eq!(measure(&root), Some(24));

            let alias = temp.path().join("alias");
            symlink(temp.path(), &alias).unwrap();
            assert_eq!(measure(&alias.join("repo.git")), None);
            symlink(&root, temp.path().join("linked.git")).unwrap();
            assert_eq!(measure(&temp.path().join("linked.git")), None);
            symlink(temp.path(), root.join("objects/link")).unwrap();
            assert_eq!(measure(&root), None);
        }
    }
}
