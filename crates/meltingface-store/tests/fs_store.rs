use std::io;
use std::sync::Arc;

use bytes::Bytes;
use futures::{stream, StreamExt};
use meltingface_store::store::ByteStream;
use meltingface_store::{BlobStore, FsBlobStore, Oid, StoreError};
use tokio::io::AsyncReadExt;

fn byte_stream(chunks: &[&'static [u8]]) -> ByteStream {
    let items: Vec<io::Result<Bytes>> = chunks
        .iter()
        .map(|chunk| Ok(Bytes::from_static(chunk)))
        .collect();
    Box::pin(stream::iter(items))
}

async fn store() -> (tempfile::TempDir, FsBlobStore) {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = FsBlobStore::new(dir.path()).await.expect("store");
    (dir, store)
}

async fn read_all(store: &FsBlobStore, oid: &Oid) -> Vec<u8> {
    let mut file = store.open_read(oid).await.expect("open blob");
    let mut buf = Vec::new();
    file.read_to_end(&mut buf).await.expect("read blob");
    buf
}

#[tokio::test]
async fn put_get_roundtrip() {
    let (dir, store) = store().await;
    let (oid, size) = store
        .put_stream(None, byte_stream(&[b"hello ", b"world"]))
        .await
        .expect("put");
    assert_eq!(size, 11);
    assert_eq!(oid.as_str().len(), 64);
    assert_eq!(store.size(&oid).await.expect("size"), 11);
    assert!(store.exists(&oid).await.expect("exists"));
    assert_eq!(read_all(&store, &oid).await, b"hello world");
    assert_eq!(store.list().await.expect("list"), vec![oid.clone()]);

    let path = store.path(&oid);
    assert!(path.starts_with(dir.path()));
    assert_eq!(
        path,
        dir.path()
            .join("blobs/sha256")
            .join(&oid.as_str()[..2])
            .join(&oid.as_str()[2..4])
            .join(oid.as_str())
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&path)
            .expect("metadata")
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o444);
    }
}

#[tokio::test]
async fn expected_hash_and_size_verified() {
    let (dir, store) = store().await;
    let (oid, size) = store
        .put_stream(None, byte_stream(&[b"payload"]))
        .await
        .expect("seed");
    assert!(store.exists(&oid).await.expect("exists"));
    let again = store
        .put_stream(Some((oid.clone(), size)), byte_stream(&[b"payload"]))
        .await
        .expect("expected match");
    assert_eq!(again, (oid.clone(), size));

    let wrong_size = store
        .put_stream(Some((oid.clone(), size + 1)), byte_stream(&[b"payload"]))
        .await;
    assert!(matches!(wrong_size, Err(StoreError::SizeMismatch { .. })));

    let wrong_hash_oid = Oid::from_hex("b".repeat(64)).expect("oid");
    let wrong_hash = store
        .put_stream(Some((wrong_hash_oid, size)), byte_stream(&[b"payload"]))
        .await;
    assert!(matches!(wrong_hash, Err(StoreError::HashMismatch { .. })));

    // Rejected writes leave no blobs or temp files behind.
    let mut blobs = store.list().await.expect("list");
    blobs.sort();
    assert_eq!(blobs, vec![oid]);
    let mut tmp = tokio::fs::read_dir(dir.path().join("tmp"))
        .await
        .expect("tmp dir");
    assert!(tmp.next_entry().await.expect("tmp entry").is_none());
}

#[tokio::test]
async fn double_put_is_idempotent() {
    let (dir, store) = store().await;
    let first = store
        .put_stream(None, byte_stream(&[b"same content"]))
        .await
        .expect("first");
    let second = store
        .put_stream(None, byte_stream(&[b"same ", b"content"]))
        .await
        .expect("second");
    assert_eq!(first, second);
    assert_eq!(store.list().await.expect("list").len(), 1);
    let mut tmp = tokio::fs::read_dir(dir.path().join("tmp"))
        .await
        .expect("tmp dir");
    assert!(tmp.next_entry().await.expect("tmp entry").is_none());
    assert_eq!(read_all(&store, &first.0).await, b"same content");
}

#[tokio::test]
async fn concurrent_identical_puts() {
    let (_dir, store) = store().await;
    let store = Arc::new(store);
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let store = Arc::clone(&store);
        tasks.push(tokio::spawn(async move {
            store
                .put_stream(None, byte_stream(&[b"concurrent ", b"payload"]))
                .await
        }));
    }
    let mut oids = Vec::new();
    for task in tasks {
        let (oid, size) = task.await.expect("join").expect("put");
        assert_eq!(size, 18);
        oids.push(oid);
    }
    assert!(oids.windows(2).all(|pair| pair[0] == pair[1]));
    assert_eq!(store.list().await.expect("list").len(), 1);
    assert_eq!(read_all(&store, &oids[0]).await, b"concurrent payload");
}

#[tokio::test]
async fn range_reads() {
    let (_dir, store) = store().await;
    let (oid, _) = store
        .put_stream(None, byte_stream(&[b"0123456789"]))
        .await
        .expect("put");

    let mut reader = store.open_range(&oid, 3, Some(4)).await.expect("range");
    let mut buf = String::new();
    reader.read_to_string(&mut buf).await.expect("read range");
    assert_eq!(buf, "3456");

    let mut reader = store.open_range(&oid, 5, None).await.expect("range tail");
    let mut buf = Vec::new();
    reader.read_to_end(&mut buf).await.expect("read tail");
    assert_eq!(buf, b"56789");

    let mut reader = store.open_range(&oid, 0, Some(100)).await.expect("clamped");
    let mut buf = Vec::new();
    reader.read_to_end(&mut buf).await.expect("read clamped");
    assert_eq!(buf, b"0123456789");

    assert!(matches!(
        store.open_range(&oid, 11, None).await,
        Err(StoreError::RangeNotSatisfiable {
            start: 11,
            size: 10
        })
    ));
    let mut reader = store.open_range(&oid, 10, None).await.expect("at end");
    let mut buf = Vec::new();
    reader.read_to_end(&mut buf).await.expect("read empty");
    assert!(buf.is_empty());
}

#[tokio::test]
async fn delete_and_missing() {
    let (_dir, store) = store().await;
    let (oid, _) = store
        .put_stream(None, byte_stream(&[b"bye"]))
        .await
        .expect("put");
    assert!(store.delete(&oid).await.expect("delete"));
    assert!(!store.delete(&oid).await.expect("delete missing"));
    assert!(!store.exists(&oid).await.expect("exists"));
    assert!(matches!(
        store.size(&oid).await,
        Err(StoreError::NotFound(_))
    ));
    assert!(matches!(
        store.open_read(&oid).await,
        Err(StoreError::NotFound(_))
    ));
}

#[tokio::test]
async fn list_ignores_foreign_files() {
    let (dir, store) = store().await;
    let (oid, _) = store
        .put_stream(None, byte_stream(&[b"real"]))
        .await
        .expect("put");
    tokio::fs::write(dir.path().join("blobs/sha256/zz"), b"not a dir")
        .await
        .expect("write junk");
    tokio::fs::write(dir.path().join("tmp/wip"), b"in flight")
        .await
        .expect("write tmp");
    assert_eq!(store.list().await.expect("list"), vec![oid]);
}

#[tokio::test]
async fn dropped_put_cleans_tmp() {
    let (dir, store) = store().await;
    let pending: ByteStream =
        Box::pin(stream::iter(vec![Ok(Bytes::from_static(b"partial"))]).chain(stream::pending()));
    let result = tokio::time::timeout(
        std::time::Duration::from_millis(100),
        store.put_stream(None, pending),
    )
    .await;
    assert!(result.is_err(), "put should still be pending");
    let mut tmp = tokio::fs::read_dir(dir.path().join("tmp"))
        .await
        .expect("tmp dir");
    assert!(tmp.next_entry().await.expect("tmp entry").is_none());
    assert!(store.list().await.expect("list").is_empty());
}

#[tokio::test]
async fn stream_error_cleans_tmp() {
    let (dir, store) = store().await;
    let failing: ByteStream = Box::pin(stream::iter(vec![
        Ok(Bytes::from_static(b"partial")),
        Err(io::Error::other("boom")),
    ]));
    assert!(matches!(
        store.put_stream(None, failing).await,
        Err(StoreError::Io(_))
    ));
    let mut tmp = tokio::fs::read_dir(dir.path().join("tmp"))
        .await
        .expect("tmp dir");
    assert!(tmp.next_entry().await.expect("tmp entry").is_none());
    assert!(store.list().await.expect("list").is_empty());
}
