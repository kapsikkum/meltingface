//! Regression coverage for upload deadlines, physical reservations, and LFS/Xet
//! write guards. Every fixture uses an isolated temporary data directory.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::body::{to_bytes, Body};
use axum::response::Response;
use futures::StreamExt;
use http::header::{self, HeaderMap, HeaderValue};
use http::{Method, StatusCode};
use meltingface_api::state::AppState;
use meltingface_api::{lfs, xet};
use meltingface_auth::{Actor, AuthConfig, Scope};
use meltingface_core::{Config, RepoId, RepoType, Revision};
use meltingface_service::{users, Hub};
use meltingface_store::Oid;
use meltingface_xet::format::rebuild_footerless;
use meltingface_xet::{MerkleHash, XetError};
use serde_json::{json, Value};
use xet_core_structures::merklehash::{compute_data_hash, file_hash};
use xet_core_structures::metadata_shard::file_structs::{
    FileDataSequenceEntry, FileDataSequenceHeader, FileMetadataExt, MDBFileInfo,
};
use xet_core_structures::metadata_shard::shard_in_memory::MDBInMemoryShard;
use xet_core_structures::metadata_shard::xorb_structs::{
    MDBXorbInfo, XorbChunkSequenceEntry, XorbChunkSequenceHeader,
};

const OID_HELLO: &str = "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9";
const HELLO: &[u8] = b"hello world";

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path =
            std::env::temp_dir().join(format!("melt-upload-bounds-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&path).expect("tempdir");
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Fixture {
    _dir: TempDir,
    hub: Arc<Hub>,
    state: AppState,
    actor: Actor,
    repo_id: RepoId,
    repo_uuid: String,
}

impl Fixture {
    async fn start(storage_reserve_bytes: u64) -> Self {
        let dir = TempDir::new();
        let hub = Arc::new(
            Hub::open(&Config {
                data_dir: dir.path().join("data"),
                storage_reserve_bytes,
                ..Config::default()
            })
            .await
            .expect("open hub"),
        );
        users::create_user(&hub, "alice", None, "fixture-password", true)
            .await
            .expect("create user");
        let user = hub
            .db
            .user_by_name("alice")
            .await
            .expect("lookup user")
            .expect("user exists");
        let actor = Actor::user(user.id, "alice", true, Scope::Write);
        let repo_id = RepoId::parse("alice/demo").expect("repo id");
        let repo = hub
            .create_repo(None, RepoType::Model, &repo_id, false, "main")
            .await
            .expect("create repo");
        let state = AppState::new(
            Arc::clone(&hub),
            "http://meltingface.test",
            AuthConfig::default(),
        );
        Self {
            _dir: dir,
            hub,
            state,
            actor,
            repo_id,
            repo_uuid: repo.id,
        }
    }

    async fn batch(&self, operation: &str, objects: Value) -> (StatusCode, Value) {
        let body = json!({ "operation": operation, "objects": objects });
        let response = lfs::batch(
            &self.state,
            &self.actor,
            &HeaderMap::new(),
            RepoType::Model,
            &self.repo_id,
            Body::from(body.to_string()),
        )
        .await;
        read_json(response).await
    }

    async fn xet_headers(&self) -> HeaderMap {
        let revision = Revision::new("main").expect("revision");
        let response = xet::write_token(
            &self.state,
            &self.actor,
            RepoType::Model,
            &self.repo_id,
            &revision,
            None,
        )
        .await;
        let (status, value) = read_json(response).await;
        assert_eq!(status, StatusCode::OK, "xet token response: {value}");
        let token = value["accessToken"].as_str().expect("access token");
        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}")).expect("auth header"),
        );
        headers
    }
}

async fn read_json(response: Response) -> (StatusCode, Value) {
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1 << 20)
        .await
        .expect("response body");
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, value)
}

fn action_query(batch: &Value, action: &str) -> String {
    let href = batch["objects"][0]["actions"][action]["href"]
        .as_str()
        .unwrap_or_else(|| panic!("missing {action} href in {batch}"));
    href.split_once('?')
        .unwrap_or_else(|| panic!("missing query in {href}"))
        .1
        .to_owned()
}

fn footerless_xorb(payload: &[u8]) -> (MerkleHash, Vec<u8>) {
    let len = payload.len() as u32;
    let mut body = Vec::with_capacity(8 + payload.len());
    body.push(0); // xorb chunk version
    body.extend_from_slice(&len.to_le_bytes()[..3]);
    body.push(0); // CompressionScheme::None
    body.extend_from_slice(&len.to_le_bytes()[..3]);
    body.extend_from_slice(payload);
    let err = rebuild_footerless(&MerkleHash::default(), &body, 1024 * 1024)
        .expect_err("dummy hash differs");
    let hash = match err {
        XetError::XorbHashMismatch { actual, .. } => actual,
        other => panic!("unexpected xorb validation error: {other}"),
    };
    rebuild_footerless(&hash, &body, 1024 * 1024).expect("valid xorb body");
    (hash, body)
}

#[tokio::test]
async fn valid_lfs_upload_roundtrip_releases_reservation() {
    let fx = Fixture::start(0).await;
    let payload = json!([{ "oid": OID_HELLO, "size": HELLO.len() }]);
    let (status, batch) = fx.batch("upload", payload.clone()).await;
    assert_eq!(status, StatusCode::OK);
    let query = action_query(&batch, "upload");
    let verify_query = action_query(&batch, "verify");

    let response = lfs::upload(
        &fx.state,
        OID_HELLO,
        Some(&query),
        &HeaderMap::new(),
        Body::from(HELLO.to_vec()),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(fx.hub.upload_storage.reserved_bytes(), 0);
    let oid = Oid::from_hex(OID_HELLO).expect("oid");
    assert_eq!(
        fx.hub.store.size(&oid).await.expect("stored size"),
        HELLO.len() as u64
    );

    let verify_body = json!({ "oid": OID_HELLO, "size": HELLO.len() }).to_string();
    let response = lfs::verify(
        &fx.state,
        OID_HELLO,
        Some(&verify_query),
        Body::from(verify_body),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);

    let (_, again) = fx.batch("upload", payload).await;
    assert!(
        again["objects"][0].get("actions").is_none(),
        "uploaded object is reported present"
    );
    assert_eq!(fx.hub.upload_storage.reserved_bytes(), 0);
}

#[tokio::test]
async fn concurrent_lfs_uploads_keep_one_verified_blob() {
    let fx = Fixture::start(0).await;
    let (_, batch) = fx
        .batch("upload", json!([{ "oid": OID_HELLO, "size": HELLO.len() }]))
        .await;
    let query = action_query(&batch, "upload");
    let headers = HeaderMap::new();
    let both_started = Arc::new(tokio::sync::Barrier::new(2));
    let send = || {
        let barrier = both_started.clone();
        let body = Body::from_stream(futures::stream::once(async move {
            barrier.wait().await;
            Ok::<_, std::io::Error>(HELLO.to_vec())
        }));
        lfs::upload(&fx.state, OID_HELLO, Some(&query), &headers, body)
    };
    let (first, second) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(send(), send())
    })
    .await
    .expect("both valid uploads reached staging");
    assert_eq!(first.status(), StatusCode::OK);
    assert_eq!(second.status(), StatusCode::OK);
    assert_eq!(
        fx.hub.store.list().await.unwrap(),
        [Oid::from_hex(OID_HELLO).unwrap()]
    );
    assert_eq!(fx.hub.upload_storage.reserved_bytes(), 0);
}

#[tokio::test]
async fn lfs_batch_count_cap_is_rejected() {
    let fx = Fixture::start(0).await;
    let objects: Vec<Value> = (0..=lfs::MAX_BATCH_OBJECTS)
        .map(|_| json!({ "oid": OID_HELLO, "size": HELLO.len() }))
        .collect();
    let (status, _) = fx.batch("upload", Value::Array(objects)).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(fx.hub.upload_storage.reserved_bytes(), 0);
}

#[tokio::test]
async fn lfs_upload_denies_capacity_before_writing() {
    let fx = Fixture::start(u64::MAX).await;
    let (status, batch) = fx
        .batch("upload", json!([{ "oid": OID_HELLO, "size": HELLO.len() }]))
        .await;
    assert_eq!(status, StatusCode::OK);
    let query = action_query(&batch, "upload");

    let response = lfs::upload(
        &fx.state,
        OID_HELLO,
        Some(&query),
        &HeaderMap::new(),
        Body::from_stream(futures::stream::poll_fn(
            |_| -> std::task::Poll<Option<Result<Vec<u8>, std::io::Error>>> {
                panic!("an upload denied before admission must not poll its body")
            },
        )),
    )
    .await;
    assert_eq!(response.status(), StatusCode::INSUFFICIENT_STORAGE);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        lfs::LFS_CONTENT_TYPE
    );
    assert_eq!(response.headers()["x-error-code"], "InsufficientStorage");
    assert_eq!(fx.hub.upload_storage.reserved_bytes(), 0);
    let oid = Oid::from_hex(OID_HELLO).expect("oid");
    assert!(!fx.hub.store.exists(&oid).await.expect("exists"));
}

#[tokio::test]
async fn canceled_lfs_upload_releases_reserved_capacity() {
    let fx = Fixture::start(0).await;
    let (status, batch) = fx
        .batch("upload", json!([{ "oid": OID_HELLO, "size": HELLO.len() }]))
        .await;
    assert_eq!(status, StatusCode::OK);
    let query = action_query(&batch, "upload");
    let state = fx.state.clone();
    let oid = OID_HELLO.to_owned();
    let (staged, ready) = tokio::sync::oneshot::channel();
    let upload = tokio::spawn(async move {
        let stalled = futures::stream::once(async { Ok::<_, std::io::Error>(HELLO[..4].to_vec()) })
            .chain(futures::stream::once(async move {
                let _ = staged.send(());
                futures::future::pending::<Result<Vec<u8>, std::io::Error>>().await
            }));
        lfs::upload(
            &state,
            &oid,
            Some(&query),
            &HeaderMap::new(),
            Body::from_stream(stalled),
        )
        .await
        .status()
    });

    tokio::time::timeout(Duration::from_secs(5), ready)
        .await
        .unwrap()
        .unwrap();
    assert!(fx.hub.upload_storage.reserved_bytes() > 0);
    upload.abort();
    let _ = upload.await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while fx.hub.upload_storage.reserved_bytes() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("worker drains staging and drops its lease");
    assert_eq!(fx.hub.upload_storage.reserved_bytes(), 0);
    assert_eq!(
        std::fs::read_dir(fx.hub.cfg.data_dir.join("tmp"))
            .unwrap()
            .count(),
        0
    );
}

#[tokio::test]
async fn lfs_signed_upload_checks_target_quota_before_staging() {
    let fx = Fixture::start(0).await;
    let (_, batch) = fx
        .batch("upload", json!([{ "oid": OID_HELLO, "size": HELLO.len() }]))
        .await;
    let query = action_query(&batch, "upload");
    fx.hub
        .db
        .set_quota_limit(Some("alice"), Some(1))
        .await
        .unwrap();
    let response = lfs::upload(
        &fx.state,
        OID_HELLO,
        Some(&query),
        &HeaderMap::new(),
        Body::from(HELLO.to_vec()),
    )
    .await;
    assert_eq!(response.status(), StatusCode::INSUFFICIENT_STORAGE);
    assert_eq!(response.headers()["x-error-code"], "StorageQuotaExceeded");
    assert_eq!(fx.hub.upload_storage.reserved_bytes(), 0);
    assert_eq!(
        std::fs::read_dir(fx.hub.cfg.data_dir.join("tmp"))
            .unwrap()
            .count(),
        0
    );
}

#[tokio::test]
async fn disabled_repo_rejects_lfs_batch_and_signed_uploads() {
    let fx = Fixture::start(0).await;
    let payload = json!([{ "oid": OID_HELLO, "size": HELLO.len() }]);
    let (status, batch) = fx.batch("upload", payload.clone()).await;
    assert_eq!(status, StatusCode::OK);
    let query = action_query(&batch, "upload");

    fx.hub
        .db
        .update_repo_settings(&fx.repo_uuid, None, None, Some(true))
        .await
        .expect("disable repo");

    let response = lfs::upload(
        &fx.state,
        OID_HELLO,
        Some(&query),
        &HeaderMap::new(),
        Body::from(HELLO.to_vec()),
    )
    .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(fx.hub.upload_storage.reserved_bytes(), 0);

    let (status, _) = fx.batch("upload", payload).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn valid_xet_xorb_upload_roundtrip_releases_reservation() {
    let fx = Fixture::start(0).await;
    // All LFS admission slots may be held by uploads reading their bodies.
    // Native CAS must still have capacity to perform its independent write.
    let mut lfs_slots = Vec::new();
    for _ in 0..meltingface_service::storage_guard::LFS_UPLOAD_SLOTS {
        lfs_slots.push(fx.hub.upload_storage.lfs_slot().await.unwrap());
    }
    assert!(fx.hub.xet.is_some(), "xet ingest must be enabled");
    let (hash, body) = footerless_xorb(b"hello xet payload");
    let headers = fx.xet_headers().await;
    let mut post_headers = headers.clone();
    post_headers.insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&body.len().to_string()).expect("content length"),
    );
    let tail = vec![
        fx.repo_uuid.clone(),
        "v1".to_owned(),
        "xorbs".to_owned(),
        "default".to_owned(),
        hash.hex(),
    ];

    let response = xet::cas(
        &fx.state,
        &Method::POST,
        &post_headers,
        &tail,
        None,
        Body::from(body.clone()),
    )
    .await;
    let (status, value) = read_json(response).await;
    assert_eq!(status, StatusCode::OK, "xet upload: {value}");
    assert_eq!(value["was_inserted"].as_bool(), Some(true));
    assert_eq!(fx.hub.upload_storage.reserved_bytes(), 0);
    let store = fx
        .hub
        .xet
        .as_ref()
        .expect("xet")
        .repo_store(&fx.repo_uuid)
        .await
        .expect("repo xet store");
    assert!(store.xorbs().exists(&hash).await.expect("xorb exists"));

    let response = xet::cas(
        &fx.state,
        &Method::POST,
        &post_headers,
        &tail,
        None,
        Body::from(body),
    )
    .await;
    let (status, value) = read_json(response).await;
    assert_eq!(status, StatusCode::OK, "duplicate xet upload: {value}");
    assert_eq!(value["was_inserted"].as_bool(), Some(false));
    assert_eq!(fx.hub.upload_storage.reserved_bytes(), 0);
}

#[tokio::test]
async fn xet_xorb_upload_denies_capacity_before_writing() {
    let fx = Fixture::start(u64::MAX).await;
    let headers = fx.xet_headers().await;
    let hash = "a".repeat(64);
    let tail = vec![
        fx.repo_uuid.clone(),
        "v1".to_owned(),
        "xorbs".to_owned(),
        "default".to_owned(),
        hash,
    ];
    let response = xet::cas(
        &fx.state,
        &Method::POST,
        &headers,
        &tail,
        None,
        Body::from(vec![0_u8; 16]),
    )
    .await;
    assert_eq!(response.status(), StatusCode::INSUFFICIENT_STORAGE);
    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
    assert_eq!(response.headers()["x-error-code"], "InsufficientStorage");
    assert_eq!(fx.hub.upload_storage.reserved_bytes(), 0);
}

#[tokio::test]
async fn native_fileless_shard_acknowledges_without_allocating_disk() {
    let fx = Fixture::start(u64::MAX).await;
    let (xorb, _) = footerless_xorb(HELLO);
    let (shard, _) = one_chunk_shard_base(xorb);
    let bytes = shard.to_bytes().expect("CAS-only metadata");
    let hash = meltingface_xet::format::shard::shard_hash(&bytes);
    let tail = [fx.repo_uuid.clone(), "v1".into(), "shards".into()];
    let response = xet::cas(
        &fx.state,
        &Method::POST,
        &fx.xet_headers().await,
        &tail,
        None,
        Body::from(bytes),
    )
    .await;
    let (status, json) = read_json(response).await;
    assert_eq!(status, StatusCode::OK, "CAS ack: {json}");
    assert_eq!(json["result"], 1);
    assert_eq!(json["shard_hash"], hash.hex());
    let store = fx
        .hub
        .xet
        .as_ref()
        .unwrap()
        .repo_store_view(&fx.repo_uuid)
        .unwrap();
    assert!(!store.root().exists());
    assert_eq!(fx.hub.upload_storage.reserved_bytes(), 0);
}

fn one_chunk_shard_base(xorb: MerkleHash) -> (MDBInMemoryShard, MerkleHash) {
    let chunk = compute_data_hash(HELLO);
    let mut shard = MDBInMemoryShard::default();
    shard
        .add_xorb_block(MDBXorbInfo {
            metadata: XorbChunkSequenceHeader::new(xorb, 1, HELLO.len() as u32),
            chunks: vec![XorbChunkSequenceEntry::new(chunk, HELLO.len(), 0)],
        })
        .unwrap();
    (shard, chunk)
}

#[tokio::test]
async fn shard_respects_repo_quota_and_retries_after_capacity_is_restored() {
    let fx = Fixture::start(0).await;
    let (xorb, body) = footerless_xorb(HELLO);
    let headers = fx.xet_headers().await;
    let xorb_route = [
        fx.repo_uuid.clone(),
        "v1".into(),
        "xorbs".into(),
        "default".into(),
        xorb.hex(),
    ];
    let response = xet::cas(
        &fx.state,
        &Method::POST,
        &headers,
        &xorb_route,
        None,
        Body::from(body),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);

    let (mut shard, chunk) = one_chunk_shard_base(xorb);
    let file = file_hash(&[(chunk, HELLO.len() as u64)]);
    shard
        .add_file_reconstruction_info(MDBFileInfo {
            metadata: FileDataSequenceHeader::new(file, 1_u32, false, true),
            segments: vec![FileDataSequenceEntry {
                xorb_hash: xorb,
                xorb_flags: 0,
                unpacked_segment_bytes: HELLO.len() as u32,
                chunk_index_start: 0,
                chunk_index_end: 1,
            }],
            verification: vec![],
            metadata_ext: Some(FileMetadataExt::new(
                MerkleHash::from_hex(OID_HELLO).unwrap(),
            )),
        })
        .unwrap();
    let bytes = shard.to_bytes().unwrap();
    let hash = meltingface_xet::format::shard::shard_hash(&bytes);
    let route = [fx.repo_uuid.clone(), "v1".into(), "shards".into()];
    let send = || {
        xet::cas(
            &fx.state,
            &Method::POST,
            &headers,
            &route,
            None,
            Body::from(bytes.clone()),
        )
    };
    let store = fx
        .hub
        .xet
        .as_ref()
        .unwrap()
        .repo_store_view(&fx.repo_uuid)
        .unwrap();
    fx.hub
        .db
        .set_quota_limit(Some("alice"), Some(1))
        .await
        .unwrap();
    let response = send().await;
    assert_eq!(response.status(), StatusCode::INSUFFICIENT_STORAGE);
    assert_eq!(response.headers()["x-error-code"], "StorageQuotaExceeded");
    assert!(!store.shards().path(&hash).exists());
    assert_eq!(fx.hub.upload_storage.reserved_bytes(), 0);

    fx.hub
        .db
        .set_quota_limit(Some("alice"), None)
        .await
        .unwrap();
    let (status, json) = read_json(send().await).await;
    assert_eq!(status, StatusCode::OK, "shard retry: {json}");
    assert!(store.shards().path(&hash).exists());
    assert_eq!(
        fx.hub
            .store
            .size(&Oid::from_hex(OID_HELLO).unwrap())
            .await
            .unwrap(),
        HELLO.len() as u64
    );
    assert_eq!(fx.hub.upload_storage.reserved_bytes(), 0);
}
