use std::io;
use std::net::SocketAddr;
use std::sync::Arc;

use bytes::Bytes;
use futures::stream;
use meltingface_store::{
    read_stream, BlobStore, ByteStream, FsBlobStore, Oid, S3BlobStore, StoreError,
};
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;

fn oid(bytes: &[u8]) -> Oid {
    Oid::from_hex(hex::encode(Sha256::digest(bytes))).unwrap()
}

fn input(bytes: Bytes) -> ByteStream {
    read_stream(std::io::Cursor::new(bytes), 64 * 1024)
}

async fn exercise(store: Arc<dyn BlobStore>) {
    let payload: Bytes = (0..17 * 1024 * 1024 + 13)
        .map(|i| (i % 251) as u8)
        .collect::<Vec<_>>()
        .into();
    let hash = oid(&payload);
    let size = payload.len() as u64;
    let wrong = oid(b"different bytes");
    assert!(matches!(
        store.size(&hash).await,
        Err(StoreError::NotFound(_))
    ));
    assert!(matches!(
        store.open_read(&hash).await,
        Err(StoreError::NotFound(_))
    ));
    assert!(!store.exists(&hash).await.unwrap());
    assert!(matches!(
        store
            .put_stream(Some((hash.clone(), size + 1)), input(payload.clone()))
            .await,
        Err(StoreError::SizeMismatch { .. })
    ));
    assert!(matches!(
        store
            .put_stream(Some((wrong.clone(), size)), input(payload.clone()))
            .await,
        Err(StoreError::HashMismatch { .. })
    ));
    let interrupted = Box::pin(stream::iter([
        Ok(payload.slice(..128)),
        Err(io::Error::other("test input interrupted")),
    ]));
    assert!(matches!(
        store
            .put_stream(Some((hash.clone(), size)), interrupted)
            .await,
        Err(StoreError::Io(_))
    ));
    assert!(
        store.list().await.unwrap().is_empty(),
        "rejected uploads are not published"
    );

    let (one, two) = tokio::join!(
        store.put_stream(Some((hash.clone(), size)), input(payload.clone())),
        store.put_stream(None, input(payload.clone())),
    );
    assert_eq!(one.unwrap(), (hash.clone(), size));
    assert_eq!(two.unwrap(), (hash.clone(), size));
    assert_eq!(store.list().await.unwrap(), vec![hash.clone()]);
    assert_eq!(store.size(&hash).await.unwrap(), size);
    let mut full = Vec::new();
    store
        .open_read(&hash)
        .await
        .unwrap()
        .read_to_end(&mut full)
        .await
        .unwrap();
    assert_eq!(full.as_slice(), payload.as_ref());
    let boundary = 16 * 1024 * 1024;
    for (start, len, end) in [
        (boundary - 11, Some(35), boundary + 24),
        (size as usize - 7, None, size as usize),
        (size as usize - 7, Some(u64::MAX), size as usize),
        (size as usize, Some(3), size as usize),
        (4, Some(0), 4),
    ] {
        let mut actual = Vec::new();
        store
            .open_range(&hash, start as u64, len)
            .await
            .unwrap()
            .read_to_end(&mut actual)
            .await
            .unwrap();
        assert_eq!(actual, &payload[start..end]);
    }
    assert!(matches!(
        store.open_range(&hash, size + 1, None).await,
        Err(StoreError::RangeNotSatisfiable { .. })
    ));

    assert!(store.delete(&hash).await.unwrap());
    assert!(!store.delete(&hash).await.unwrap());
    assert!(!store.exists(&hash).await.unwrap());
    // Recovery after re-upload; a zero-byte object is valid too.
    let empty = oid(b"");
    assert_eq!(
        store.put_stream(None, input(Bytes::new())).await.unwrap(),
        (empty.clone(), 0)
    );
    assert_eq!(
        store
            .open_range(&empty, 0, None)
            .await
            .unwrap()
            .read_u8()
            .await
            .unwrap_err()
            .kind(),
        io::ErrorKind::UnexpectedEof
    );
    assert_eq!(
        store.put_stream(None, input(payload)).await.unwrap(),
        (hash.clone(), size)
    );
    assert!(store.delete(&empty).await.unwrap());
    assert!(store.delete(&hash).await.unwrap());
}

#[tokio::test]
async fn filesystem_parity() {
    let dir = tempfile::tempdir().unwrap();
    exercise(Arc::new(FsBlobStore::new(dir.path()).await.unwrap())).await;
    assert_eq!(
        std::fs::read_dir(dir.path().join("tmp")).unwrap().count(),
        0
    );
}

#[tokio::test]
#[ignore = "requires a disposable loopback S3-compatible service; see docs/storage.md"]
async fn s3_parity() {
    let addr: SocketAddr = std::env::var("MELTFACE_TEST_S3_ADDR")
        .unwrap()
        .parse()
        .unwrap();
    assert!(addr.ip().is_loopback());
    assert!(std::env::var("AWS_ACCESS_KEY_ID").is_ok_and(|s| s == "melt-test-key"));
    assert!(std::env::var("AWS_SECRET_ACCESS_KEY").is_ok_and(|s| s == "melt-test-secret"));
    assert!(std::env::var_os("AWS_SESSION_TOKEN").is_none());
    let dir = tempfile::tempdir().unwrap();
    let prefix = format!("test/{}", dir.path().file_name().unwrap().to_str().unwrap());
    let endpoint = format!("http://{addr}");
    let tmp = dir.path().join("tmp");
    let store = S3BlobStore::new(
        tmp.clone(),
        "melt-test",
        "us-east-1",
        &prefix,
        Some(&endpoint),
        true,
        false,
    )
    .await
    .unwrap();
    exercise(Arc::new(store)).await;
    assert_eq!(std::fs::read_dir(&tmp).unwrap().count(), 0);

    let reopened = S3BlobStore::new(
        tmp.clone(),
        "melt-test",
        "us-east-1",
        &prefix,
        Some(&endpoint),
        true,
        false,
    )
    .await
    .unwrap();
    let contents = Bytes::from_static(b"persistent S3 bytes");
    let (hash, _) = reopened
        .put_stream(None, input(contents.clone()))
        .await
        .unwrap();
    drop(reopened);
    let isolated = S3BlobStore::new(
        tmp.clone(),
        "melt-test",
        "us-east-1",
        &format!("{prefix}-other"),
        Some(&endpoint),
        true,
        false,
    )
    .await
    .unwrap();
    assert!(!isolated.exists(&hash).await.unwrap());
    let reopened = S3BlobStore::new(
        tmp,
        "melt-test",
        "us-east-1",
        &prefix,
        Some(&endpoint),
        true,
        false,
    )
    .await
    .unwrap();
    let mut found = Vec::new();
    reopened
        .open_read(&hash)
        .await
        .unwrap()
        .read_to_end(&mut found)
        .await
        .unwrap();
    assert_eq!(found.as_slice(), contents.as_ref());
    assert!(reopened.delete(&hash).await.unwrap());
}
