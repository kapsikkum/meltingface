use std::path::Path;

use futures::StreamExt;
use sha2::{Digest, Sha256};
use tempfile::TempPath;
use tokio::fs::File;
use tokio::io::AsyncWriteExt;

use crate::{ByteStream, Oid, StoreError};

/// Spool input to a private local file. Its guard removes it on error or
/// cancellation, and nothing is published until this function succeeds.
pub(crate) async fn stage(
    dir: &Path,
    expected: Option<(Oid, u64)>,
    mut stream: ByteStream,
) -> Result<(TempPath, Oid, u64), StoreError> {
    let (file, path) = tempfile::Builder::new()
        .prefix("blob-")
        .tempfile_in(dir)?
        .into_parts();
    let mut file = File::from_std(file);
    let mut hasher = Sha256::new();
    let mut size = 0_u64;
    let streamed = async {
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            size = size
                .checked_add(chunk.len() as u64)
                .ok_or_else(|| std::io::Error::other("blob size overflow"))?;
            if let Some((_, limit)) = &expected {
                if size > *limit {
                    return Err(StoreError::SizeMismatch {
                        expected: *limit,
                        actual: size,
                    });
                }
            }
            hasher.update(&chunk);
            file.write_all(&chunk).await?;
        }
        Ok::<(), StoreError>(())
    }
    .await;
    // Tokio can finish a write on its blocking pool after write_all returns.
    // Drain it even on an input error, while the caller still holds its lease.
    let flushed = file.flush().await;
    streamed?;
    flushed?;
    let actual = Oid::from_hex(hex::encode(hasher.finalize()))?;
    if let Some((oid, expected_size)) = expected {
        if size != expected_size {
            return Err(StoreError::SizeMismatch {
                expected: expected_size,
                actual: size,
            });
        }
        if actual != oid {
            return Err(StoreError::HashMismatch {
                expected: oid,
                actual,
            });
        }
    }
    file.sync_all().await?;
    Ok((path, actual, size))
}

pub(crate) fn verify_size(actual: u64, expected: u64) -> Result<(), StoreError> {
    if actual != expected {
        return Err(StoreError::SizeMismatch { expected, actual });
    }
    Ok(())
}
