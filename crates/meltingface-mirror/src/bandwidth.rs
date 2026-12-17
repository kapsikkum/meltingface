//! Optional shared bandwidth limit.
//!
//! A single [`TokenBucket`] can be shared by every concurrent download of a
//! mirror job (wrap it in [`std::sync::Arc`]), which is what
//! `mirror.bandwidth` means: a ceiling for the whole process, not per file.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Mutex;
use tokio::time::Instant;

/// Longest single sleep inside [`TokenBucket::acquire`].
///
/// Bounding the wait keeps the limiter responsive when the caller learns the
/// job was cancelled, at the cost of a few extra wakeups.
const MAX_SLEEP: Duration = Duration::from_millis(250);

#[derive(Debug)]
struct State {
    tokens: f64,
    last: Instant,
}

/// Classic token bucket over bytes.
///
/// Burst capacity equals one second of bandwidth, so a 10 MiB/s limit allows a
/// 10 MiB burst and then paces at 10 MiB/s.
#[derive(Debug)]
pub struct TokenBucket {
    rate: u64,
    capacity: u64,
    state: Mutex<State>,
}

impl TokenBucket {
    /// Create a limiter of `bytes_per_sec` bytes per second.
    ///
    /// `0` means "unlimited"; every [`Self::acquire`] returns immediately.
    pub fn new(bytes_per_sec: u64) -> Self {
        let capacity = bytes_per_sec.max(1);
        Self {
            rate: bytes_per_sec,
            capacity,
            state: Mutex::new(State {
                tokens: capacity as f64,
                last: Instant::now(),
            }),
        }
    }

    /// A ceil'd byte rate from a human-ish value, for config plumbing.
    pub fn from_bytes_per_sec(bytes_per_sec: u64) -> Arc<Self> {
        Arc::new(Self::new(bytes_per_sec))
    }

    /// Configured rate in bytes per second (`0` = unlimited).
    pub fn rate(&self) -> u64 {
        self.rate
    }

    /// Wait until `bytes` may be transferred, then account for them.
    ///
    /// Requests larger than one second of bandwidth are clamped so a single
    /// huge chunk cannot stall the limiter indefinitely.
    pub async fn acquire(&self, bytes: u64) {
        if self.rate == 0 || bytes == 0 {
            return;
        }
        let need = (bytes as f64).min(self.capacity as f64);
        loop {
            let wait = {
                let mut state = self.state.lock().await;
                let now = Instant::now();
                let elapsed = now.saturating_duration_since(state.last).as_secs_f64();
                state.last = now;
                state.tokens =
                    (state.tokens + elapsed * self.rate as f64).min(self.capacity as f64);
                if state.tokens >= need {
                    state.tokens -= need;
                    return;
                }
                let deficit = need - state.tokens;
                Duration::from_secs_f64(deficit / self.rate as f64).min(MAX_SLEEP)
            };
            tokio::time::sleep(wait).await;
            // After sleeping the bucket has refilled; the loop re-checks.
        }
    }
}

impl Default for TokenBucket {
    fn default() -> Self {
        Self::new(0)
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::*;

    #[tokio::test]
    async fn unlimited_returns_immediately() {
        let bucket = TokenBucket::new(0);
        let start = Instant::now();
        for _ in 0..1000 {
            bucket.acquire(1024 * 1024).await;
        }
        assert!(start.elapsed() < Duration::from_millis(100));
    }

    #[tokio::test]
    async fn paces_above_the_burst() {
        // 64 KiB/s with a 64 KiB burst: the first 64 KiB is free, the next
        // 64 KiB must wait about a second.
        let bucket = TokenBucket::new(64 * 1024);
        let start = Instant::now();
        bucket.acquire(64 * 1024).await;
        bucket.acquire(64 * 1024).await;
        let elapsed = start.elapsed();
        assert!(
            elapsed >= Duration::from_millis(700),
            "expected to wait ~1s, waited {elapsed:?}"
        );
    }
}
