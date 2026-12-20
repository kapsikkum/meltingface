//! Bounded, best-effort repository activity recording.
//!
//! HTTP handlers enqueue a repository id with a non-blocking bounded channel;
//! one background worker applies the database upserts. When the queue is full
//! or the worker is gone the measurement is dropped and counted, never blocking
//! or failing the transfer. Errors from SQLite are logged without request data.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use meltingface_db::{now, Db};
use tokio::sync::{mpsc, oneshot, Mutex};
use tokio::task::JoinHandle;
use tokio::time::{self, Instant, MissedTickBehavior};

/// Maximum queued measurements before new ones are dropped.
pub const ACTIVITY_QUEUE_CAPACITY: usize = 1024;
const PRUNE_INTERVAL: Duration = Duration::from_secs(3600);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);

enum Command {
    Record { repo_id: String, at: i64 },
    Flush(oneshot::Sender<()>),
    Shutdown,
}

/// Cloneable handle to the activity write queue.
#[derive(Clone)]
pub(crate) struct ActivityRecorder {
    tx: mpsc::Sender<Command>,
    dropped: Arc<AtomicU64>,
    worker: Arc<Mutex<Option<JoinHandle<()>>>>,
}

impl ActivityRecorder {
    /// Start the background writer for `db`.
    pub(crate) fn spawn(db: Db) -> Self {
        let (tx, mut rx) = mpsc::channel::<Command>(ACTIVITY_QUEUE_CAPACITY);
        let worker = tokio::spawn(async move {
            let mut prune = time::interval_at(Instant::now() + PRUNE_INTERVAL, PRUNE_INTERVAL);
            prune.set_missed_tick_behavior(MissedTickBehavior::Skip);
            let mut failed = 0_u64;
            loop {
                let command = tokio::select! {
                    command = rx.recv() => match command {
                        Some(command) => command,
                        None => break,
                    },
                    _ = prune.tick() => {
                        if db.prune_repo_activity().await.is_err() {
                            tracing::warn!("could not prune expired repository activity");
                        }
                        continue;
                    }
                };
                match command {
                    Command::Record { repo_id, at } => {
                        if db.record_repo_file_response(&repo_id, at).await.is_err() {
                            failed = failed.wrapping_add(1);
                            if failed.is_power_of_two() {
                                tracing::warn!(failed, "could not persist repository activity");
                            }
                        }
                    }
                    Command::Flush(done) => {
                        let _ = done.send(());
                    }
                    Command::Shutdown => break,
                }
            }
        });
        Self {
            tx,
            dropped: Arc::new(AtomicU64::new(0)),
            worker: Arc::new(Mutex::new(Some(worker))),
        }
    }

    /// Enqueue one measurement without waiting. Returns `false` when dropped.
    pub(crate) fn record(&self, repo_id: &str) -> bool {
        if let Ok(permit) = self.tx.try_reserve() {
            permit.send(Command::Record {
                repo_id: repo_id.to_owned(),
                at: now(),
            });
            return true;
        }
        let dropped = self.dropped.fetch_add(1, Ordering::Relaxed).wrapping_add(1);
        if dropped.is_power_of_two() {
            tracing::warn!(
                dropped = dropped,
                "repository activity queue is full or closed; dropped measurement"
            );
        }
        false
    }

    /// Wait until all commands queued before this call have been processed.
    /// Used by tests; never called on the HTTP response path.
    pub(crate) async fn flush(&self) {
        let (done, wait) = oneshot::channel();
        if self.tx.send(Command::Flush(done)).await.is_ok() {
            let _ = wait.await;
        }
    }

    /// Stop accepting work after HTTP has drained. Bound how long queued
    /// measurements can delay shutdown; unprocessed measurements are lost.
    pub(crate) async fn shutdown(&self) {
        let mut worker = self.worker.lock().await;
        if let Some(handle) = worker.as_mut() {
            let drained = time::timeout(SHUTDOWN_TIMEOUT, async {
                let _ = self.tx.send(Command::Shutdown).await;
                (&mut *handle).await
            })
            .await;
            match drained {
                Ok(Ok(())) => {}
                Ok(Err(_)) => tracing::warn!("repository activity writer stopped unexpectedly"),
                Err(_) => {
                    tracing::warn!(
                        "repository activity drain timed out; pending measurements lost"
                    );
                    handle.abort();
                    let _ = (&mut *handle).await;
                }
            }
            *worker = None;
        }
    }

    /// Measurements dropped because the bounded queue was full or closed.
    pub(crate) fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}
