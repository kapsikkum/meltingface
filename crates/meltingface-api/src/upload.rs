//! Body deadlines live on input reads, not around filesystem futures. A worker
//! retains its lease until any pending file I/O has completed and staging has
//! been cleaned up, even if the response future is dropped.

use std::future::Future;
use std::io;
use std::time::Duration;

use axum::body::Bytes;
use futures::{Stream, StreamExt};
use meltingface_store::ByteStream;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

pub(crate) const BODY_IDLE_TIMEOUT: Duration = Duration::from_secs(60);
pub(crate) const SLOT_WAIT: Duration = Duration::from_secs(30);

pub(crate) async fn worker<T, F>(
    run: impl FnOnce(CancellationToken) -> F,
) -> Result<T, tokio::task::JoinError>
where
    T: Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    let cancel = CancellationToken::new();
    let _signal_on_drop = cancel.clone().drop_guard();
    tokio::spawn(run(cancel)).await
}

pub(crate) fn bounded_stream(
    input: impl Stream<Item = io::Result<Bytes>> + Send + 'static,
    cancel: CancellationToken,
    deadline: Instant,
    idle: Option<Duration>,
) -> ByteStream {
    Box::pin(futures::stream::unfold(
        Some(Box::pin(input)),
        move |input| {
            let cancel = cancel.clone();
            async move {
                let mut input = input?;
                let now = Instant::now();
                let limit = idle.map_or(deadline, |idle| deadline.min(now + idle));
                let result = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => Err(io::Error::new(io::ErrorKind::Interrupted, "upload canceled")),
                    _ = tokio::time::sleep_until(limit) => Err(io::Error::new(io::ErrorKind::TimedOut, "upload input timed out")),
                    item = input.next() => item?,
                };
                let keep = result.is_ok().then_some(input);
                Some((result, keep))
            }
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn stalled_and_total_deadlines_close_the_input() {
        for (idle, total, expected) in [(1, 5, 1), (5, 1, 1)] {
            let start = Instant::now();
            let mut input = bounded_stream(
                futures::stream::pending(),
                CancellationToken::new(),
                start + Duration::from_secs(total),
                Some(Duration::from_secs(idle)),
            );
            assert_eq!(
                input.next().await.unwrap().unwrap_err().kind(),
                io::ErrorKind::TimedOut
            );
            assert_eq!(start.elapsed(), Duration::from_secs(expected));
            assert!(input.next().await.is_none());
        }
    }
}
