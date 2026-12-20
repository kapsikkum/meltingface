//! Bounded, best-effort repository activity recording.
//!
//! HTTP handlers enqueue a repository id with a non-blocking bounded channel;
//! one background worker applies the database upserts. When the queue is full
//! or the worker is gone the measurement is dropped and counted, never blocking
//! or failing the transfer. Errors from SQLite are logged without request data.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use meltingface_db::{now, Db};
use tokio::sync::{mpsc, oneshot};

/// Maximum queued measurements before new ones are dropped.
pub const ACTIVITY_QUEUE_CAPACITY: usize = 1024;

enum Command {
    Record { repo_id: String, at: i64 },
    Flush(oneshot::Sender<()>),
}

/// Cloneable handle to the activity write queue.
#[derive(Clone)]
pub(crate) struct ActivityRecorder {
    tx: mpsc::Sender<Command>,
    dropped: Arc<AtomicU64>,
}

impl ActivityRecorder {
    /// Start the background writer for `db`.
    pub(crate) fn spawn(db: Db) -> Self {
        let (tx, mut rx) = mpsc::channel::<Command>(ACTIVITY_QUEUE_CAPACITY);
        tokio::spawn(async move {
            while let Some(command) = rx.recv().await {
                match command {
                    Command::Record { repo_id, at } => {
                        if let Err(err) = db.record_repo_file_response(&repo_id, at).await {
                            // The error text has no bound repository id or request data.
                            tracing::warn!(error = %err, "could not record repository activity");
                        }
                    }
                    Command::Flush(done) => {
                        let _ = done.send(());
                    }
                }
            }
        });
        Self {
            tx,
            dropped: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Enqueue one measurement without waiting. Returns `false` when dropped.
    pub(crate) fn record(&self, repo_id: &str) -> bool {
        let command = Command::Record {
            repo_id: repo_id.to_owned(),
            at: now(),
        };
        if self.tx.try_send(command).is_ok() {
            return true;
        }
        let dropped = self.dropped.fetch_add(1, Ordering::Relaxed) + 1;
        if dropped.is_power_of_two() {
            tracing::warn!(
                dropped = dropped,
                "repository activity queue is full or closed; dropped measurement"
            );
        }
        false
    }

    /// Wait until all commands queued before this call have been processed.
    /// Used by shutdown/tests; never called on the HTTP response path.
    pub(crate) async fn flush(&self) {
        let (done, wait) = oneshot::channel();
        if self.tx.send(Command::Flush(done)).await.is_ok() {
            let _ = wait.await;
        }
    }

    /// Measurements dropped because the bounded queue was full or closed.
    pub(crate) fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}
