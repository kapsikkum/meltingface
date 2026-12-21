//! Format round-trips: put xorb -> ingest shard -> blob, plus rejection
//! paths for malformed and invalid inputs.

use bytes::Bytes;
use meltingface_store::{BlobStore, FsBlobStore, Oid};
use meltingface_xet::format::shard::shard_hash;
use meltingface_xet::{
    ingest_shard, ShardStore, XetError, XetLimits, XetScope, XetTokenClaims, XetTokens, XorbStore,
};
use sha2::{Digest, Sha256};
use xet_core_structures::merklehash::{file_hash as compute_file_hash, MerkleHash};
use xet_core_structures::metadata_shard::chunk_verification::range_hash_from_chunks;
use xet_core_structures::metadata_shard::file_structs::{
    FileDataSequenceEntry, FileDataSequenceHeader, FileMetadataExt, FileVerificationEntry,
    MDBFileInfo,
};
use xet_core_structures::metadata_shard::shard_in_memory::MDBInMemoryShard;
use xet_core_structures::metadata_shard::xorb_structs::{
    MDBXorbInfo, XorbChunkSequenceEntry, XorbChunkSequenceHeader,
};
use xet_core_structures::xorb_object::{
    Chunk, CompressionScheme, RawXorbData, SerializedXorbObject,
};

/// Deterministic pseudo-random bytes; content only needs to be non-uniform.
fn pseudo_random(size: usize, seed: u64) -> Vec<u8> {
    let mut state = seed | 1;
    let mut out = Vec::with_capacity(size);
    for _ in 0..size {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        out.push((state >> 33) as u8);
    }
    out
}

fn make_chunks(sizes: &[usize]) -> Vec<Chunk> {
    sizes
        .iter()
        .enumerate()
        .map(|(index, &size)| Chunk::new(Bytes::from(pseudo_random(size, index as u64 + 1))))
        .collect()
}

fn file_bytes(chunks: &[Chunk]) -> Vec<u8> {
    let mut out = Vec::new();
    for chunk in chunks {
        out.extend_from_slice(&chunk.data);
    }
    out
}

fn chunk_hash_sizes(chunks: &[Chunk]) -> Vec<(MerkleHash, u64)> {
    chunks
        .iter()
        .map(|chunk| (chunk.hash, chunk.data.len() as u64))
        .collect()
}

fn sha256(bytes: &[u8]) -> [u8; 32] {
    let digest: [u8; 32] = Sha256::digest(bytes).into();
    digest
}

fn oid_of(bytes: &[u8]) -> Oid {
    Oid::from_bytes(&sha256(bytes)).expect("32-byte digest")
}

/// Build a footerless xorb body (no footer, exactly what the upload sends).
fn footerless_xorb(chunks: &[Chunk]) -> (MerkleHash, Vec<u8>) {
    let boundaries = if chunks.is_empty() {
        Vec::new()
    } else {
        vec![0]
    };
    let raw = RawXorbData::from_chunks(chunks, boundaries);
    let hash = raw.hash();
    let serialized =
        SerializedXorbObject::from_xorb_with_compression(raw, CompressionScheme::None, false, 0)
            .expect("serialize footerless xorb");
    (hash, serialized.serialized_data)
}

/// Build a one-file shard referencing `chunks` inside `xorb_hash_value`.
fn build_shard(
    chunks: &[Chunk],
    xorb_hash_value: MerkleHash,
    sha256_digest: [u8; 32],
    with_metadata_ext: bool,
) -> Vec<u8> {
    let mut offset: u32 = 0;
    let mut entries = Vec::with_capacity(chunks.len());
    for chunk in chunks {
        entries.push(XorbChunkSequenceEntry::new(
            chunk.hash,
            chunk.data.len(),
            offset,
        ));
        offset += chunk.data.len() as u32;
    }
    let xorb_info = MDBXorbInfo {
        metadata: XorbChunkSequenceHeader::new(xorb_hash_value, entries.len(), offset),
        chunks: entries,
    };

    let hashes: Vec<MerkleHash> = chunks.iter().map(|chunk| chunk.hash).collect();
    let xet_file_hash = compute_file_hash(&chunk_hash_sizes(chunks));

    let segment = FileDataSequenceEntry {
        xorb_hash: xorb_hash_value,
        xorb_flags: 0,
        unpacked_segment_bytes: offset,
        chunk_index_start: 0,
        chunk_index_end: chunks.len() as u32,
    };
    let metadata = FileDataSequenceHeader::new(xet_file_hash, 1u32, true, with_metadata_ext);
    let file = MDBFileInfo {
        metadata,
        segments: vec![segment],
        verification: vec![FileVerificationEntry::new(range_hash_from_chunks(&hashes))],
        metadata_ext: with_metadata_ext
            .then(|| FileMetadataExt::new(MerkleHash::from_be_bytes(sha256_digest))),
    };

    let mut shard = MDBInMemoryShard::default();
    shard.add_xorb_block(xorb_info).expect("add xorb block");
    shard
        .add_file_reconstruction_info(file)
        .expect("add file info");
    shard.to_bytes().expect("serialize shard")
}

struct Fixture {
    _dir: tempfile::TempDir,
    xorbs: XorbStore,
    blobs: FsBlobStore,
    tmp: std::path::PathBuf,
    xet_root: std::path::PathBuf,
}

async fn fixture() -> Fixture {
    let dir = tempfile::tempdir().expect("tempdir");
    let xet_root = dir.path().join("xet");
    let tmp = xet_root.join("tmp");
    let blobs = FsBlobStore::new(dir.path().join("data"))
        .await
        .expect("blob store");
    let xorbs = XorbStore::new(&xet_root);
    Fixture {
        _dir: dir,
        xorbs,
        blobs,
        tmp,
        xet_root,
    }
}

#[tokio::test]
async fn xorb_put_then_shard_ingest_roundtrip() {
    let fixture = fixture().await;
    let chunks = make_chunks(&[100, 64 * 1024 + 7, 5]);
    let (xorb_hash, body) = footerless_xorb(&chunks);

    assert!(
        fixture
            .xorbs
            .put_footerless(&xorb_hash, &body)
            .await
            .expect("put xorb"),
        "first put inserts"
    );
    assert!(
        !fixture
            .xorbs
            .put_footerless(&xorb_hash, &body)
            .await
            .expect("re-put xorb"),
        "re-put is a no-op"
    );
    assert!(fixture.xorbs.exists(&xorb_hash).await.expect("exists"));
    let stored_size = tokio::fs::metadata(fixture.xorbs.path(&xorb_hash))
        .await
        .expect("stored xorb metadata")
        .len();
    assert!(
        stored_size <= meltingface_xet::max_stored_xorb_bytes(body.len() as u64),
        "footer reservation bound must cover the rebuilt xorb file"
    );

    // The stored xorb is footered and chunk-range reads decompress.
    let middle = fixture
        .xorbs
        .read_chunk_range(&xorb_hash, 1, 3)
        .await
        .expect("read chunks");
    let mut expected = chunks[1].data.to_vec();
    expected.extend_from_slice(&chunks[2].data);
    assert_eq!(middle, expected);

    let bytes = file_bytes(&chunks);
    let shard = build_shard(&chunks, xorb_hash, sha256(&bytes), true);
    let ingested = ingest_shard(&shard, &fixture.xorbs, &fixture.blobs, &fixture.tmp)
        .await
        .expect("ingest shard");

    assert_eq!(ingested.len(), 1);
    assert_eq!(ingested[0].sha256, oid_of(&bytes));
    assert_eq!(ingested[0].size, bytes.len() as u64);
    assert_eq!(
        ingested[0].xet_file_hash,
        compute_file_hash(&chunk_hash_sizes(&chunks))
    );

    let stored = tokio::fs::read(fixture.blobs.path(&ingested[0].sha256))
        .await
        .expect("read blob");
    assert_eq!(stored, bytes);

    // Raw shard is retained for audit/replay.
    let shards = ShardStore::new(&fixture.xet_root);
    assert!(shards
        .exists(&shard_hash(&shard))
        .await
        .expect("shard exists"));
    assert_eq!(
        shards.read(&shard_hash(&shard)).await.expect("read shard"),
        shard
    );

    // Ingest is idempotent.
    let again = ingest_shard(&shard, &fixture.xorbs, &fixture.blobs, &fixture.tmp)
        .await
        .expect("re-ingest shard");
    assert_eq!(again, ingested);
}

#[tokio::test]
async fn verified_manifest_projects_ranges_without_exposing_other_chunks() {
    let fixture = fixture().await;
    let chunks = make_chunks(&[100, 256, 64]);
    let (xorb_hash, body) = footerless_xorb(&chunks);
    assert!(fixture
        .xorbs
        .put_footerless(&xorb_hash, &body)
        .await
        .unwrap());
    let bytes = file_bytes(&chunks);
    let shard = build_shard(&chunks, xorb_hash, sha256(&bytes), true);
    let files = ingest_shard(&shard, &fixture.xorbs, &fixture.blobs, &fixture.tmp)
        .await
        .unwrap();
    let file = &files[0];
    assert!(fixture
        .xorbs
        .read_manifest(&file.sha256)
        .await
        .unwrap()
        .is_none());
    fixture
        .xorbs
        .record_manifest(file.read_manifest.as_ref().unwrap())
        .await
        .unwrap();

    let reopened = XorbStore::new(&fixture.xet_root);
    let manifest = reopened.read_manifest(&file.sha256).await.unwrap().unwrap();
    assert!(manifest.available(&reopened).await);
    let range = manifest.reconstruct(&reopened, 101..355).await.unwrap();
    assert_eq!(range.offset_into_first_range, 1);
    assert_eq!(range.terms.len(), 1);
    assert_eq!(range.terms[0].chunks, 1..2);
    assert_eq!(range.terms[0].unpacked_length, 256);
    let fetch = &range.fetch[&xorb_hash][0];
    assert_eq!(fetch.chunks, 1..2);
    // An uncompressed serialized chunk has an 8-byte framing header.
    assert_eq!(fetch.bytes, 108..372);
    let another_repo = XorbStore::new(fixture.xet_root.join("other"));
    assert!(another_repo
        .read_manifest(&file.sha256)
        .await
        .unwrap()
        .is_none());
    assert!(!manifest.available(&another_repo).await);
}

#[tokio::test]
async fn reconstruction_keeps_file_order_but_does_not_join_across_chunk_gaps() {
    let fixture = fixture().await;
    let chunks = make_chunks(&[100, 113, 200, 80]);
    let (xorb, body) = footerless_xorb(&chunks);
    fixture.xorbs.put_footerless(&xorb, &body).await.unwrap();

    // Three segments from the same xorb, in file order rather than xorb order.
    let order = [2, 0, 3];
    let selected = order.map(|index| chunks[index].clone());
    let bytes = file_bytes(&selected);
    let mut shard = MDBInMemoryShard::default();
    shard
        .add_file_reconstruction_info(MDBFileInfo {
            metadata: FileDataSequenceHeader::new(
                compute_file_hash(&chunk_hash_sizes(&selected)),
                3u32,
                false,
                true,
            ),
            segments: order
                .map(|index| FileDataSequenceEntry {
                    xorb_hash: xorb,
                    xorb_flags: 0,
                    unpacked_segment_bytes: chunks[index].data.len() as u32,
                    chunk_index_start: index as u32,
                    chunk_index_end: index as u32 + 1,
                })
                .into(),
            verification: Vec::new(),
            metadata_ext: Some(FileMetadataExt::new(MerkleHash::from_be_bytes(sha256(
                &bytes,
            )))),
        })
        .unwrap();
    let files = ingest_shard(
        &shard.to_bytes().unwrap(),
        &fixture.xorbs,
        &fixture.blobs,
        &fixture.tmp,
    )
    .await
    .unwrap();
    let layout = files[0]
        .read_manifest
        .as_ref()
        .unwrap()
        .reconstruct(&fixture.xorbs, 199..301)
        .await
        .unwrap();
    assert_eq!(layout.offset_into_first_range, 199);
    assert_eq!(
        layout
            .terms
            .iter()
            .map(|term| term.chunks.clone())
            .collect::<Vec<_>>(),
        [2..3, 0..1, 3..4],
    );
    let ranges = &layout.fetch[&xorb];
    assert_eq!(ranges.len(), 2);
    assert_eq!(ranges[0].chunks, 0..1);
    assert_eq!(ranges[0].bytes, 0..108);
    assert_eq!(ranges[1].chunks, 2..4);
    assert_eq!(ranges[1].bytes, 229..525);
}

#[tokio::test]
async fn tampered_xorb_hash_is_rejected() {
    let fixture = fixture().await;
    let chunks = make_chunks(&[256, 512]);
    let (_, body) = footerless_xorb(&chunks);
    let wrong = MerkleHash::from([9u8; 32]);

    let err = fixture
        .xorbs
        .put_footerless(&wrong, &body)
        .await
        .expect_err("hash mismatch must be rejected");
    assert_eq!(err.status_code(), 400, "{err}");
    assert!(
        !fixture.xorbs.exists(&wrong).await.expect("exists"),
        "nothing is stored for a rejected body"
    );
}

#[tokio::test]
async fn empty_and_malformed_xorb_bodies_are_rejected() {
    let fixture = fixture().await;

    let err = fixture
        .xorbs
        .put_footerless(&MerkleHash::default(), &[])
        .await
        .expect_err("empty body");
    assert_eq!(err.status_code(), 400, "{err}");

    let err = fixture
        .xorbs
        .put_footerless(&MerkleHash::default(), &[0xff; 8])
        .await
        .expect_err("garbage body");
    assert_eq!(err.status_code(), 400, "{err}");
}

#[tokio::test]
async fn oversized_xorb_body_is_rejected() {
    let dir = tempfile::tempdir().expect("tempdir");
    let xorbs = XorbStore::with_limits(
        dir.path().join("xet"),
        XetLimits {
            max_xorb_bytes: 16,
            max_shard_bytes: 1024,
            ..XetLimits::default()
        },
    );
    let chunks = make_chunks(&[1024]);
    let (xorb_hash, body) = footerless_xorb(&chunks);

    let err = xorbs
        .put_footerless(&xorb_hash, &body)
        .await
        .expect_err("oversized body");
    assert_eq!(err.status_code(), 413, "{err}");
}

#[tokio::test]
async fn shard_referencing_missing_xorb_is_rejected() {
    let fixture = fixture().await;
    let chunks = make_chunks(&[64, 128]);
    let (xorb_hash, _body) = footerless_xorb(&chunks);

    let bytes = file_bytes(&chunks);
    let shard = build_shard(&chunks, xorb_hash, sha256(&bytes), true);
    let err = ingest_shard(&shard, &fixture.xorbs, &fixture.blobs, &fixture.tmp)
        .await
        .expect_err("missing xorb must reject the shard");
    assert!(matches!(err, XetError::MissingXorb(_)), "{err}");
    assert_eq!(err.status_code(), 400, "{err}");
    assert!(
        !fixture
            .blobs
            .exists(&oid_of(&bytes))
            .await
            .expect("blob exists"),
        "no blob is written for a rejected shard"
    );
}

#[tokio::test]
async fn wrong_sha256_in_metadata_is_rejected() {
    let fixture = fixture().await;
    let chunks = make_chunks(&[300, 400]);
    let (xorb_hash, body) = footerless_xorb(&chunks);
    fixture
        .xorbs
        .put_footerless(&xorb_hash, &body)
        .await
        .expect("put xorb");

    let bytes = file_bytes(&chunks);
    let lying_digest = sha256(b"something else entirely");
    let shard = build_shard(&chunks, xorb_hash, lying_digest, true);
    let err = ingest_shard(&shard, &fixture.xorbs, &fixture.blobs, &fixture.tmp)
        .await
        .expect_err("recomputed sha256 must win");
    assert_eq!(err.status_code(), 400, "{err}");
    assert!(
        !fixture
            .blobs
            .exists(&Oid::from_bytes(&lying_digest).expect("oid"))
            .await
            .expect("blob exists"),
        "the claimed oid must not appear in the store"
    );
    assert!(
        !fixture
            .blobs
            .exists(&oid_of(&bytes))
            .await
            .expect("blob exists"),
        "and neither may any partially written blob"
    );
}

#[tokio::test]
async fn missing_metadata_ext_is_rejected() {
    let fixture = fixture().await;
    let chunks = make_chunks(&[128, 128]);
    let (xorb_hash, body) = footerless_xorb(&chunks);
    fixture
        .xorbs
        .put_footerless(&xorb_hash, &body)
        .await
        .expect("put xorb");

    let bytes = file_bytes(&chunks);
    let shard = build_shard(&chunks, xorb_hash, sha256(&bytes), false);
    let err = ingest_shard(&shard, &fixture.xorbs, &fixture.blobs, &fixture.tmp)
        .await
        .expect_err("file without sha256 metadata is rejected");
    assert_eq!(err.status_code(), 400, "{err}");
    assert!(matches!(err, XetError::MissingMetadataExt(_)), "{err}");
}

#[tokio::test]
async fn shard_with_lying_chunk_hash_is_rejected() {
    let fixture = fixture().await;
    let chunks = make_chunks(&[128, 256]);
    let (xorb_hash, body) = footerless_xorb(&chunks);
    fixture
        .xorbs
        .put_footerless(&xorb_hash, &body)
        .await
        .expect("put xorb");

    // Rebuild the shard with a chunk hash that does not match the stored xorb.
    let bytes = file_bytes(&chunks);
    let mut entries = Vec::new();
    let mut offset = 0u32;
    for (index, chunk) in chunks.iter().enumerate() {
        let hash = if index == 0 {
            MerkleHash::from([0x55u8; 32])
        } else {
            chunk.hash
        };
        entries.push(XorbChunkSequenceEntry::new(hash, chunk.data.len(), offset));
        offset += chunk.data.len() as u32;
    }
    let xorb_info = MDBXorbInfo {
        metadata: XorbChunkSequenceHeader::new(xorb_hash, entries.len(), offset),
        chunks: entries,
    };
    let segment = FileDataSequenceEntry {
        xorb_hash,
        xorb_flags: 0,
        unpacked_segment_bytes: offset,
        chunk_index_start: 0,
        chunk_index_end: chunks.len() as u32,
    };
    let metadata = FileDataSequenceHeader::new(
        compute_file_hash(&chunk_hash_sizes(&chunks)),
        1u32,
        false,
        true,
    );
    let file = MDBFileInfo {
        metadata,
        segments: vec![segment],
        verification: Vec::new(),
        metadata_ext: Some(FileMetadataExt::new(MerkleHash::from_be_bytes(sha256(
            &bytes,
        )))),
    };
    let mut shard = MDBInMemoryShard::default();
    shard.add_xorb_block(xorb_info).expect("add xorb");
    shard.add_file_reconstruction_info(file).expect("add file");

    let err = ingest_shard(
        &shard.to_bytes().expect("serialize"),
        &fixture.xorbs,
        &fixture.blobs,
        &fixture.tmp,
    )
    .await
    .expect_err("chunk hash mismatch");
    assert_eq!(err.status_code(), 400, "{err}");
    assert!(matches!(err, XetError::ChunkHashMismatch { .. }), "{err}");
}

#[tokio::test]
async fn shard_with_lying_range_hash_is_rejected() {
    let fixture = fixture().await;
    let chunks = make_chunks(&[512, 512]);
    let (xorb_hash, body) = footerless_xorb(&chunks);
    fixture
        .xorbs
        .put_footerless(&xorb_hash, &body)
        .await
        .expect("put xorb");

    let bytes = file_bytes(&chunks);
    // Build a fresh shard with a bogus verification entry.
    let segment = FileDataSequenceEntry {
        xorb_hash,
        xorb_flags: 0,
        unpacked_segment_bytes: bytes.len() as u32,
        chunk_index_start: 0,
        chunk_index_end: chunks.len() as u32,
    };
    let metadata = FileDataSequenceHeader::new(
        compute_file_hash(&chunk_hash_sizes(&chunks)),
        1u32,
        true,
        true,
    );
    let file = MDBFileInfo {
        metadata,
        segments: vec![segment],
        verification: vec![FileVerificationEntry::new(MerkleHash::from([0x77u8; 32]))],
        metadata_ext: Some(FileMetadataExt::new(MerkleHash::from_be_bytes(sha256(
            &bytes,
        )))),
    };
    let mut shard = MDBInMemoryShard::default();
    shard
        .add_xorb_block(MDBXorbInfo {
            metadata: XorbChunkSequenceHeader::new(xorb_hash, chunks.len(), bytes.len() as u32),
            chunks: chunks
                .iter()
                .scan(0u32, |offset, chunk| {
                    let start = *offset;
                    *offset += chunk.data.len() as u32;
                    Some(XorbChunkSequenceEntry::new(
                        chunk.hash,
                        chunk.data.len(),
                        start,
                    ))
                })
                .collect(),
        })
        .expect("add xorb");
    shard.add_file_reconstruction_info(file).expect("add file");

    let err = ingest_shard(
        &shard.to_bytes().expect("serialize"),
        &fixture.xorbs,
        &fixture.blobs,
        &fixture.tmp,
    )
    .await
    .expect_err("verification mismatch");
    assert_eq!(err.status_code(), 400, "{err}");
    assert!(matches!(err, XetError::VerificationMismatch(_)), "{err}");
}

#[tokio::test]
async fn corrupt_shard_header_is_rejected() {
    let fixture = fixture().await;
    let chunks = make_chunks(&[64]);
    let (_, body) = footerless_xorb(&chunks);
    assert!(!body.is_empty());
    let garbage = vec![0u8; 512];
    let err = ingest_shard(&garbage, &fixture.xorbs, &fixture.blobs, &fixture.tmp)
        .await
        .expect_err("garbage shard");
    assert_eq!(err.status_code(), 400, "{err}");
}

#[test]
fn token_roundtrip_expiry_tamper_and_scope() {
    let tokens = XetTokens::new([7u8; 32]);
    let claims = XetTokenClaims::write("repo-uuid", "main", 1_700_000_000);
    let token = tokens.issue(&claims).expect("issue");
    assert!(token.starts_with("mfx1."), "{token}");
    assert_eq!(token.split('.').count(), 3);

    assert_eq!(
        tokens.verify(&token, 1_699_999_999).expect("verify"),
        claims
    );
    assert_eq!(
        tokens.verify_write(&token, 1_699_999_999).expect("write"),
        claims
    );

    let expired = tokens.verify(&token, 1_700_000_000).expect_err("expired");
    assert_eq!(expired.status_code(), 401, "{expired}");

    // Signature from another claims payload.
    let other = XetTokenClaims::write("repo-uuid", "main", 9_999_999_999);
    let other_token = tokens.issue(&other).expect("issue other");
    let payload = token.split('.').nth(1).expect("payload");
    let other_payload = other_token.split('.').nth(1).expect("payload");
    let signature = token.split('.').nth(2).expect("signature");
    let swapped = format!("mfx1.{other_payload}.{signature}");
    assert_eq!(
        tokens
            .verify(&swapped, 0)
            .expect_err("payload swap")
            .status_code(),
        401
    );

    // Flipped signature character.
    let mut flipped = signature.to_owned();
    let first = if signature.starts_with('A') { "B" } else { "A" };
    flipped.replace_range(0..1, first);
    let tampered = format!("mfx1.{payload}.{flipped}");
    assert_eq!(
        tokens
            .verify(&tampered, 0)
            .expect_err("signature flip")
            .status_code(),
        401
    );

    // Different key.
    let stranger = XetTokens::new([8u8; 32]);
    assert_eq!(
        stranger
            .verify(&token, 0)
            .expect_err("wrong key")
            .status_code(),
        401
    );

    // Read-scoped token may not upload.
    let read_claims = XetTokenClaims::new("repo-uuid", "main", XetScope::Read, 1_700_000_000);
    let read_token = tokens.issue(&read_claims).expect("issue read");
    let wrong_scope = tokens
        .verify_write(&read_token, 0)
        .expect_err("read token cannot write");
    assert!(matches!(wrong_scope, XetError::WrongScope { .. }));
    assert_eq!(wrong_scope.status_code(), 401);

    // Malformed tokens.
    assert_eq!(tokens.verify("", 0).expect_err("empty").status_code(), 401);
    assert_eq!(
        tokens
            .verify("nope.abc.def", 0)
            .expect_err("prefix")
            .status_code(),
        401
    );
    assert_eq!(
        tokens
            .verify("mfx1.abc", 0)
            .expect_err("missing signature")
            .status_code(),
        401
    );
}

#[test]
fn token_response_shape() {
    let tokens = XetTokens::new([3u8; 32]);
    let claims = XetTokenClaims::write("repo-uuid", "main", 1_700_000_000);
    let response = tokens
        .response(&claims, "https://hub.example/xet")
        .expect("response");

    assert_eq!(response.access_token, tokens.issue(&claims).expect("issue"));
    assert_eq!(response.exp, 1_700_000_000);
    assert_eq!(response.cas_url, "https://hub.example/xet");

    let json = serde_json::to_value(&response).expect("serialize response");
    assert!(json.get("accessToken").is_some(), "{json}");
    assert!(json.get("casUrl").is_some(), "{json}");
    assert_eq!(
        json.get("exp").and_then(|value| value.as_u64()),
        Some(1_700_000_000)
    );

    let headers = response.headers();
    assert_eq!(
        headers[0],
        (
            "X-Xet-Cas-Url".to_owned(),
            "https://hub.example/xet".to_owned()
        )
    );
    assert_eq!(
        headers[1],
        (
            "X-Xet-Access-Token".to_owned(),
            response.access_token.clone()
        )
    );
    assert_eq!(
        headers[2],
        ("X-Xet-Token-Expiration".to_owned(), "1700000000".to_owned())
    );
}

#[test]
fn signing_key_parsing() {
    use base64::engine::general_purpose::STANDARD;
    use base64::Engine;

    let encoded = STANDARD.encode([3u8; 32]);
    let tokens = XetTokens::from_base64(&encoded).expect("base64 key");
    assert_eq!(tokens.key(), &[3u8; 32]);

    let err = XetTokens::from_base64("AAAA").expect_err("short key");
    assert_eq!(err.status_code(), 500, "{err}");
}
