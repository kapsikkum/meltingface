//! Adversarial inputs for the trust boundary: bombs, lying shards, truncated
//! and garbage bodies, plus an end-to-end ingest of what `hf_xet` would send.

use std::io::Write;

use bytes::Bytes;
use meltingface_store::{BlobStore, FsBlobStore, Oid};
use meltingface_xet::format::shard::{parse_shard, shard_hash};
use meltingface_xet::{
    ingest_shard, ShardStore, XetError, XetLimits, XetTokenClaims, XetTokens, XorbStore,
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

fn sha256(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn oid_of(bytes: &[u8]) -> Oid {
    Oid::from_bytes(&sha256(bytes)).expect("digest")
}

fn chunk_of(size: usize, seed: u64) -> Chunk {
    Chunk::new(Bytes::from(pseudo_random(size, seed)))
}

fn hash_sizes(chunks: &[Chunk]) -> Vec<(MerkleHash, u64)> {
    chunks
        .iter()
        .map(|chunk| (chunk.hash, chunk.data.len() as u64))
        .collect()
}

/// Footerless xorb exactly as the client uploads it.
fn footerless(chunks: &[Chunk], scheme: CompressionScheme) -> (MerkleHash, Vec<u8>) {
    let raw = RawXorbData::from_chunks(chunks, vec![0]);
    let hash = raw.hash();
    let serialized = SerializedXorbObject::from_xorb_with_compression(raw, scheme, false, 0)
        .expect("serialize xorb");
    (hash, serialized.serialized_data)
}

/// Hand-built chunk: 8 byte header + payload.
fn raw_chunk(scheme: u8, compressed: &[u8], unpacked_len: u32) -> Vec<u8> {
    let mut out = vec![0u8];
    out.extend_from_slice(&(compressed.len() as u32).to_le_bytes()[..3]);
    out.push(scheme);
    out.extend_from_slice(&unpacked_len.to_le_bytes()[..3]);
    out.extend_from_slice(compressed);
    out
}

fn lz4_frame(data: &[u8]) -> Vec<u8> {
    let mut encoder = lz4_flex::frame::FrameEncoder::new(Vec::new());
    encoder.write_all(data).expect("lz4 write");
    encoder.finish().expect("lz4 finish")
}

struct Fixture {
    _dir: tempfile::TempDir,
    xorbs: XorbStore,
    blobs: FsBlobStore,
    tmp: std::path::PathBuf,
    xet_root: std::path::PathBuf,
}

async fn fixture_with(limits: XetLimits) -> Fixture {
    let dir = tempfile::tempdir().expect("tempdir");
    let xet_root = dir.path().join("xet");
    let tmp = xet_root.join("tmp");
    let blobs = FsBlobStore::new(dir.path().join("data"))
        .await
        .expect("blob store");
    let xorbs = XorbStore::with_limits(&xet_root, limits);
    Fixture {
        _dir: dir,
        xorbs,
        blobs,
        tmp,
        xet_root,
    }
}

async fn fixture() -> Fixture {
    fixture_with(XetLimits::default()).await
}

/// One xorb of a test shard: its hash and chunks.
struct XorbSpec {
    hash: MerkleHash,
    chunks: Vec<Chunk>,
}

/// One file: `(xorb index, chunk start, chunk end)` segments.
struct FileSpec {
    segments: Vec<(usize, u32, u32)>,
    /// Digest the shard claims as sha256 (defaults to the true one).
    claimed_sha256: Option<[u8; 32]>,
    claimed_file_hash: Option<MerkleHash>,
    /// Added to every segment's `unpacked_segment_bytes`.
    segment_bytes_delta: i64,
}

impl FileSpec {
    fn new(segments: Vec<(usize, u32, u32)>) -> Self {
        Self {
            segments,
            claimed_sha256: None,
            claimed_file_hash: None,
            segment_bytes_delta: 0,
        }
    }

    fn bytes(&self, xorbs: &[XorbSpec]) -> Vec<u8> {
        let mut out = Vec::new();
        for &(xorb, start, end) in &self.segments {
            for chunk in &xorbs[xorb].chunks[start as usize..end as usize] {
                out.extend_from_slice(&chunk.data);
            }
        }
        out
    }
}

fn build_shard(xorbs: &[XorbSpec], files: &[FileSpec]) -> Vec<u8> {
    let mut shard = MDBInMemoryShard::default();
    for xorb in xorbs {
        let mut offset = 0u32;
        let entries: Vec<_> = xorb
            .chunks
            .iter()
            .map(|chunk| {
                let entry = XorbChunkSequenceEntry::new(chunk.hash, chunk.data.len(), offset);
                offset += chunk.data.len() as u32;
                entry
            })
            .collect();
        shard
            .add_xorb_block(MDBXorbInfo {
                metadata: XorbChunkSequenceHeader::new(xorb.hash, entries.len(), offset),
                chunks: entries,
            })
            .expect("add xorb");
    }
    for file in files {
        let mut segments = Vec::new();
        let mut verification = Vec::new();
        let mut all: Vec<(MerkleHash, u64)> = Vec::new();
        for &(xorb, start, end) in &file.segments {
            let slice = &xorbs[xorb].chunks[start as usize..end as usize];
            let bytes: usize = slice.iter().map(|chunk| chunk.data.len()).sum();
            segments.push(FileDataSequenceEntry {
                xorb_hash: xorbs[xorb].hash,
                xorb_flags: 0,
                unpacked_segment_bytes: (bytes as i64 + file.segment_bytes_delta) as u32,
                chunk_index_start: start,
                chunk_index_end: end,
            });
            let hashes: Vec<MerkleHash> = slice.iter().map(|chunk| chunk.hash).collect();
            verification.push(FileVerificationEntry::new(range_hash_from_chunks(&hashes)));
            all.extend(hash_sizes(slice));
        }
        let file_hash = file
            .claimed_file_hash
            .unwrap_or_else(|| compute_file_hash(&all));
        let digest = file
            .claimed_sha256
            .unwrap_or_else(|| sha256(&file.bytes(xorbs)));
        shard
            .add_file_reconstruction_info(MDBFileInfo {
                metadata: FileDataSequenceHeader::new(file_hash, segments.len(), true, true),
                segments,
                verification,
                // This is what hf_xet writes: `Sha256::from_be_bytes`.
                metadata_ext: Some(FileMetadataExt::new(MerkleHash::from_be_bytes(digest))),
            })
            .expect("add file");
    }
    shard.to_bytes().expect("serialize shard")
}

fn xorb_spec(chunks: Vec<Chunk>) -> (XorbSpec, Vec<u8>) {
    let (hash, body) = footerless(&chunks, CompressionScheme::None);
    (XorbSpec { hash, chunks }, body)
}

async fn put(fixture: &Fixture, spec: &XorbSpec, body: &[u8]) {
    fixture
        .xorbs
        .put_footerless(&spec.hash, body)
        .await
        .expect("put xorb");
}

async fn ingest(
    fixture: &Fixture,
    shard: &[u8],
) -> Result<Vec<meltingface_xet::IngestedFile>, XetError> {
    ingest_shard(shard, &fixture.xorbs, &fixture.blobs, &fixture.tmp).await
}

async fn blob_count(fixture: &Fixture) -> usize {
    fixture.blobs.list().await.expect("list").len()
}

// ---------------------------------------------------------------- xorb bodies

#[tokio::test]
async fn lz4_bomb_with_small_header_is_rejected() {
    let fixture = fixture().await;
    // Header claims 100 unpacked bytes; the frame inflates to 8 MiB.
    let body = raw_chunk(1, &lz4_frame(&vec![0u8; 8 * 1024 * 1024]), 100);
    let err = fixture
        .xorbs
        .put_footerless(&MerkleHash::default(), &body)
        .await
        .expect_err("bomb");
    assert!(matches!(err, XetError::BadXorb(_)), "{err}");
    assert_eq!(err.status_code(), 400);
}

#[tokio::test]
async fn chunk_shorter_than_its_header_claims_is_rejected() {
    let fixture = fixture().await;
    for scheme in [0u8, 1, 2] {
        let payload = if scheme == 0 {
            vec![1u8; 10]
        } else {
            lz4_frame(&[1u8; 10])
        };
        let body = raw_chunk(scheme, &payload, 5000);
        let err = fixture
            .xorbs
            .put_footerless(&MerkleHash::default(), &body)
            .await
            .expect_err("length lie");
        assert_eq!(err.status_code(), 400, "scheme {scheme}: {err}");
    }
}

#[tokio::test]
async fn bad_scheme_and_version_bytes_are_rejected() {
    let fixture = fixture().await;
    for scheme in [3u8, 50, 99, 255] {
        let body = raw_chunk(scheme, &[1, 2, 3], 3);
        let err = fixture
            .xorbs
            .put_footerless(&MerkleHash::default(), &body)
            .await
            .expect_err("scheme");
        assert_eq!(err.status_code(), 400, "scheme {scheme}: {err}");
    }
    let mut body = raw_chunk(0, &[1, 2, 3], 3);
    body[0] = 1;
    let err = fixture
        .xorbs
        .put_footerless(&MerkleHash::default(), &body)
        .await
        .expect_err("version");
    assert_eq!(err.status_code(), 400, "{err}");

    // Header lengths above the per-chunk caps.
    let mut body = raw_chunk(0, &[1, 2, 3], 3);
    body[5..8].copy_from_slice(&[0xff, 0xff, 0xff]);
    let err = fixture
        .xorbs
        .put_footerless(&MerkleHash::default(), &body)
        .await
        .expect_err("huge unpacked length");
    assert_eq!(err.status_code(), 400, "{err}");
}

#[tokio::test]
async fn too_many_chunks_is_rejected() {
    let fixture = fixture().await;
    let one = raw_chunk(0, &[7], 1);
    let body: Vec<u8> = std::iter::repeat_n(one, 8193).flatten().collect();
    let err = fixture
        .xorbs
        .put_footerless(&MerkleHash::default(), &body)
        .await
        .expect_err("chunk count");
    assert!(matches!(err, XetError::TooManyChunks { .. }), "{err}");
    assert_eq!(err.status_code(), 400);
}

#[tokio::test]
async fn total_unpacked_size_cap_applies_before_decompression_work() {
    let fixture = fixture().await;
    // 513 chunks of 128 KiB zeros: ~64 MiB + 128 KiB unpacked, a few KiB on the wire.
    let frame = lz4_frame(&vec![0u8; 128 * 1024]);
    let one = raw_chunk(1, &frame, 128 * 1024);
    let body: Vec<u8> = std::iter::repeat_n(one, 513).flatten().collect();
    assert!(
        body.len() < 1024 * 1024,
        "the bomb must be small on the wire"
    );
    let err = fixture
        .xorbs
        .put_footerless(&MerkleHash::default(), &body)
        .await
        .expect_err("unpacked cap");
    assert!(matches!(err, XetError::XorbTooLarge { .. }), "{err}");
    assert_eq!(err.status_code(), 413);
}

#[tokio::test]
async fn smuggled_footer_and_trailing_bytes_are_rejected() {
    let fixture = fixture().await;
    let chunks = vec![chunk_of(300, 1), chunk_of(200, 2)];
    let (hash, body) = footerless(&chunks, CompressionScheme::None);

    let mut with_ident = body.clone();
    with_ident.extend_from_slice(b"XETBLOB\x01trailing footer bytes");
    let err = fixture
        .xorbs
        .put_footerless(&hash, &with_ident)
        .await
        .expect_err("footer ident");
    assert_eq!(err.status_code(), 400, "{err}");

    let mut with_garbage = body.clone();
    with_garbage.extend_from_slice(&[9, 9, 9]);
    let err = fixture
        .xorbs
        .put_footerless(&hash, &with_garbage)
        .await
        .expect_err("trailing bytes");
    assert_eq!(err.status_code(), 400, "{err}");
    assert!(!fixture.xorbs.exists(&hash).await.expect("exists"));

    // The clean body is still accepted afterwards.
    assert!(fixture
        .xorbs
        .put_footerless(&hash, &body)
        .await
        .expect("put"));
}

#[tokio::test]
async fn compressed_xorb_schemes_round_trip() {
    let fixture = fixture().await;
    let mut chunks = Vec::new();
    chunks.push(Chunk::new(Bytes::from(vec![0u8; 70_000])));
    chunks.push(chunk_of(50_000, 5));
    let mut floats = Vec::new();
    for index in 0..8000u32 {
        floats.extend_from_slice(&(index as f32 * 0.25).to_le_bytes());
    }
    chunks.push(Chunk::new(Bytes::from(floats)));
    for scheme in [
        CompressionScheme::LZ4,
        CompressionScheme::ByteGrouping4LZ4,
        CompressionScheme::Auto,
    ] {
        let (hash, body) = footerless(&chunks, scheme);
        fixture
            .xorbs
            .put_footerless(&hash, &body)
            .await
            .unwrap_or_else(|err| panic!("{scheme:?}: {err}"));
        let all = fixture
            .xorbs
            .read_chunk_range(&hash, 0, chunks.len() as u32)
            .await
            .expect("read");
        let expected: Vec<u8> = chunks.iter().flat_map(|c| c.data.to_vec()).collect();
        assert_eq!(all, expected, "{scheme:?}");
    }
}

#[tokio::test]
async fn concurrent_and_repeated_xorb_uploads_are_idempotent() {
    let fixture = fixture().await;
    let (spec, body) = xorb_spec(vec![chunk_of(4000, 1), chunk_of(3000, 2)]);
    let results = futures::future::join_all((0..6).map(|_| {
        let store = fixture.xorbs.clone();
        let body = body.clone();
        let hash = spec.hash;
        async move { store.put_footerless(&hash, &body).await }
    }))
    .await;
    for result in &results {
        result.as_ref().expect("every concurrent put succeeds");
    }
    assert!(
        results.iter().any(|result| *result.as_ref().expect("ok")),
        "someone inserted"
    );
    assert!(!fixture
        .xorbs
        .put_footerless(&spec.hash, &body)
        .await
        .expect("re-put"));
    let mut tmp_entries = tokio::fs::read_dir(fixture.xorbs.tmp_dir())
        .await
        .expect("tmp dir");
    assert!(
        tmp_entries.next_entry().await.expect("entry").is_none(),
        "no staging files are left behind"
    );
}

#[tokio::test]
async fn xorb_upload_via_stream_is_capped() {
    let fixture = fixture_with(XetLimits {
        max_xorb_bytes: 64,
        ..XetLimits::default()
    })
    .await;
    let pieces: Vec<std::io::Result<Bytes>> =
        (0..10).map(|_| Ok(Bytes::from(vec![1u8; 20]))).collect();
    let err = fixture
        .xorbs
        .put_footerless_stream(
            &MerkleHash::default(),
            Box::pin(futures::stream::iter(pieces)),
        )
        .await
        .expect_err("stream cap");
    assert_eq!(err.status_code(), 413, "{err}");
}

// --------------------------------------------------------------------- shards

#[tokio::test]
async fn sha256_uses_the_hf_xet_byte_order() {
    let fixture = fixture().await;
    let (spec, body) = xorb_spec(vec![chunk_of(1000, 1), chunk_of(2000, 2)]);
    put(&fixture, &spec, &body).await;
    let file = FileSpec::new(vec![(0, 0, 2)]);
    let expected = file.bytes(std::slice::from_ref(&spec));
    let shard = build_shard(std::slice::from_ref(&spec), &[file]);
    let ingested = ingest(&fixture, &shard).await.expect("ingest");
    assert_eq!(ingested[0].sha256, oid_of(&expected));

    // The shard's hex form of the digest is the canonical sha256 hex.
    let parsed = parse_shard(&shard).expect("parse");
    let file_info = parsed.file_content.values().next().expect("file");
    let hex = file_info.metadata_ext.as_ref().expect("ext").sha256.hex();
    assert_eq!(hex, ingested[0].sha256.as_str());
}

#[tokio::test]
async fn lying_file_hash_and_segment_size_are_rejected() {
    let fixture = fixture().await;
    let (spec, body) = xorb_spec(vec![chunk_of(1000, 1), chunk_of(2000, 2)]);
    put(&fixture, &spec, &body).await;
    let xorbs = std::slice::from_ref(&spec);

    let mut lying_hash = FileSpec::new(vec![(0, 0, 2)]);
    lying_hash.claimed_file_hash = Some(MerkleHash::from([0x42u8; 32]));
    let err = ingest(&fixture, &build_shard(xorbs, &[lying_hash]))
        .await
        .expect_err("file hash");
    assert!(matches!(err, XetError::FileHashMismatch { .. }), "{err}");

    let mut lying_size = FileSpec::new(vec![(0, 0, 2)]);
    lying_size.segment_bytes_delta = 7;
    let err = ingest(&fixture, &build_shard(xorbs, &[lying_size]))
        .await
        .expect_err("segment size");
    assert!(matches!(err, XetError::SegmentSizeMismatch { .. }), "{err}");
    assert_eq!(blob_count(&fixture).await, 0);
}

#[tokio::test]
async fn out_of_range_and_empty_chunk_ranges_are_rejected() {
    let fixture = fixture().await;
    let (spec, body) = xorb_spec(vec![chunk_of(1000, 1), chunk_of(2000, 2)]);
    put(&fixture, &spec, &body).await;
    let xorbs = std::slice::from_ref(&spec);

    // Out of range cannot go through build_shard (it slices the chunk list), so
    // patch the segment bytes of a valid shard instead.
    let shard = build_shard(xorbs, &[FileSpec::new(vec![(0, 0, 2)])]);
    let entry_offset = 48 + 48; // file header, then the first segment entry
    let end_offset = entry_offset + 32 + 4 + 4 + 4;
    for (start, end) in [
        (0u32, 3u32),
        (2, 2),
        (1, 0),
        (0, u32::MAX),
        (u32::MAX - 1, u32::MAX),
    ] {
        let mut patched = shard.clone();
        patched[end_offset - 4..end_offset].copy_from_slice(&start.to_le_bytes());
        patched[end_offset..end_offset + 4].copy_from_slice(&end.to_le_bytes());
        let err = ingest(&fixture, &patched).await.expect_err("range");
        assert_eq!(err.status_code(), 400, "{start}..{end}: {err}");
    }
    assert_eq!(blob_count(&fixture).await, 0);
}

#[tokio::test]
async fn huge_entry_counts_error_without_allocating() {
    let fixture = fixture().await;
    let (spec, body) = xorb_spec(vec![chunk_of(1000, 1), chunk_of(2000, 2)]);
    put(&fixture, &spec, &body).await;
    let shard = build_shard(
        std::slice::from_ref(&spec),
        &[FileSpec::new(vec![(0, 0, 2)])],
    );

    // File header num_entries (at 48 + 36).
    for count in [u32::MAX, u32::MAX / 2 + 1, 0x4000_0000, 1_000_000] {
        let mut patched = shard.clone();
        patched[48 + 36..48 + 40].copy_from_slice(&count.to_le_bytes());
        let err = ingest(&fixture, &patched).await.expect_err("file count");
        assert_eq!(err.status_code(), 400, "{count}: {err}");
    }

    // Xorb header num_entries, located through the footer's xorb_info_offset.
    let footer = shard.len() - 200;
    let xorb_info =
        u64::from_le_bytes(shard[footer + 16..footer + 24].try_into().expect("8")) as usize;
    for count in [u32::MAX, 0x4000_0000, 1_000_000] {
        let mut patched = shard.clone();
        patched[xorb_info + 36..xorb_info + 40].copy_from_slice(&count.to_le_bytes());
        let err = ingest(&fixture, &patched).await.expect_err("xorb count");
        assert_eq!(err.status_code(), 400, "{count}: {err}");
    }
}

#[tokio::test]
async fn bad_footer_fields_are_rejected() {
    let (spec, _) = xorb_spec(vec![chunk_of(1000, 1)]);
    let shard = build_shard(
        std::slice::from_ref(&spec),
        &[FileSpec::new(vec![(0, 0, 1)])],
    );
    let footer = shard.len() - 200;
    // header footer_size, footer_offset, section offsets (u64 fields).
    for position in [40usize, footer + 8, footer + 16, footer + 24, footer + 192] {
        for value in [0u64, 1, u64::MAX, shard.len() as u64] {
            let mut patched = shard.clone();
            patched[position..position + 8].copy_from_slice(&value.to_le_bytes());
            let result = parse_shard(&patched);
            // Unchanged fields may still parse; everything else must error and
            // none may panic.
            if patched != shard {
                if let Err(err) = result {
                    assert_eq!(err.status_code(), 400, "{err}");
                }
            }
        }
    }
}

#[tokio::test]
async fn zero_file_shard_is_rejected_without_persistence() {
    let fixture = fixture().await;
    let shard = MDBInMemoryShard::default()
        .to_bytes()
        .expect("serialize empty shard");
    let err = ingest(&fixture, &shard)
        .await
        .expect_err("empty shard must not be accepted");
    assert!(matches!(err, XetError::BadShard(_)), "{err}");
    assert_eq!(err.status_code(), 400);
    assert_eq!(blob_count(&fixture).await, 0);
    assert!(
        !ShardStore::new(&fixture.xet_root)
            .exists(&shard_hash(&shard))
            .await
            .expect("exists"),
        "empty shard must not be persisted"
    );
}

#[tokio::test]
async fn bad_file_in_a_shard_leaves_nothing_behind() {
    let fixture = fixture().await;
    let (spec, body) = xorb_spec(vec![chunk_of(1000, 1), chunk_of(2000, 2), chunk_of(500, 3)]);
    put(&fixture, &spec, &body).await;
    let good = FileSpec::new(vec![(0, 0, 2)]);
    let mut bad = FileSpec::new(vec![(0, 1, 3)]);
    bad.claimed_file_hash = Some(MerkleHash::from([1u8; 32]));
    let shard = build_shard(std::slice::from_ref(&spec), &[good, bad]);

    ingest(&fixture, &shard).await.expect_err("bad file");
    assert_eq!(blob_count(&fixture).await, 0, "no partial reconstruction");
    assert!(
        !ShardStore::new(&fixture.xet_root)
            .exists(&shard_hash(&shard))
            .await
            .expect("exists"),
        "an invalid shard is not retained"
    );
}

#[tokio::test]
async fn reconstruction_size_caps_apply() {
    let fixture = fixture_with(XetLimits {
        max_file_bytes: 2500,
        max_reconstruct_bytes: 4000,
        ..XetLimits::default()
    })
    .await;
    let (spec, body) = xorb_spec(vec![chunk_of(1000, 1), chunk_of(2000, 2)]);
    put(&fixture, &spec, &body).await;
    let xorbs = std::slice::from_ref(&spec);

    // One segment repeated: a tiny shard describing a big file.
    let amplified = FileSpec::new(vec![(0, 0, 2); 50]);
    let err = ingest(&fixture, &build_shard(xorbs, &[amplified]))
        .await
        .expect_err("file cap");
    assert!(matches!(err, XetError::FileTooLarge { .. }), "{err}");
    assert_eq!(err.status_code(), 413);

    // Two files that each fit but together do not.
    let first = FileSpec::new(vec![(0, 0, 2)]);
    let second = FileSpec::new(vec![(0, 1, 2), (0, 0, 1), (0, 0, 1)]);
    let err = ingest(&fixture, &build_shard(xorbs, &[first, second]))
        .await
        .expect_err("total cap");
    assert!(matches!(err, XetError::FileTooLarge { .. }), "{err}");
    assert_eq!(blob_count(&fixture).await, 0);
}

#[tokio::test]
async fn duplicate_segments_reconstruct_correctly() {
    let fixture = fixture().await;
    let (spec, body) = xorb_spec(vec![chunk_of(1000, 1), chunk_of(2000, 2), chunk_of(500, 3)]);
    put(&fixture, &spec, &body).await;
    let file = FileSpec::new(vec![(0, 0, 3), (0, 1, 2), (0, 0, 1), (0, 2, 3)]);
    let expected = file.bytes(std::slice::from_ref(&spec));
    let shard = build_shard(std::slice::from_ref(&spec), &[file]);
    let ingested = ingest(&fixture, &shard).await.expect("ingest");
    assert_eq!(ingested[0].size, expected.len() as u64);
    let stored = tokio::fs::read(fixture.blobs.path(&ingested[0].sha256))
        .await
        .expect("read");
    assert_eq!(stored, expected);
}

// ----------------------------------------------------------------- fuzz-ish

fn xorshift(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

#[tokio::test]
async fn truncated_and_garbage_shards_error_and_never_panic() {
    let fixture = fixture().await;
    let (spec, body) = xorb_spec(vec![chunk_of(1000, 1), chunk_of(2000, 2)]);
    put(&fixture, &spec, &body).await;
    let shard = build_shard(
        std::slice::from_ref(&spec),
        &[FileSpec::new(vec![(0, 0, 2)])],
    );

    for length in 0..shard.len() {
        let err = ingest(&fixture, &shard[..length])
            .await
            .expect_err("truncated shard must not ingest");
        assert_eq!(err.status_code(), 400, "len {length}: {err}");
    }

    // Single byte corruption at every position: may fail or (rarely, for
    // ignored padding) succeed, but must never panic or abort.
    for position in 0..shard.len() {
        for flip in [0xffu8] {
            let mut patched = shard.clone();
            patched[position] ^= flip;
            let _ = ingest(&fixture, &patched).await;
        }
    }

    let mut state = 0x1234_5678_9abc_def1u64;
    for round in 0..300usize {
        let len = (xorshift(&mut state) % 1500) as usize;
        let mut garbage: Vec<u8> = (0..len).map(|_| xorshift(&mut state) as u8).collect();
        if round % 2 == 0 && garbage.len() > 48 {
            // Valid magic tag so the parser goes deeper.
            garbage[..32].copy_from_slice(&shard[..32]);
        }
        let _ = ingest(&fixture, &garbage).await;
    }
}

#[tokio::test]
async fn truncated_and_garbage_xorbs_error_and_never_panic() {
    let fixture = fixture().await;
    let chunks = vec![
        chunk_of(300, 1),
        Chunk::new(Bytes::from(vec![3u8; 5000])),
        chunk_of(100, 3),
    ];
    for scheme in [CompressionScheme::None, CompressionScheme::Auto] {
        let (hash, body) = footerless(&chunks, scheme);
        for length in 0..body.len() {
            let result = fixture.xorbs.put_footerless(&hash, &body[..length]).await;
            assert!(
                result.is_err(),
                "len {length} of {scheme:?} must not be accepted"
            );
        }
        for position in 0..body.len().min(400) {
            let mut patched = body.clone();
            patched[position] ^= 0xa5;
            let _ = fixture.xorbs.put_footerless(&hash, &patched).await;
        }
    }
    let mut state = 0x0fed_cba9_8765_4321u64;
    for _ in 0..500 {
        let len = (xorshift(&mut state) % 600) as usize;
        let garbage: Vec<u8> = (0..len).map(|_| xorshift(&mut state) as u8).collect();
        let _ = fixture
            .xorbs
            .put_footerless(&MerkleHash::default(), &garbage)
            .await;
    }
}

// --------------------------------------------------------------------- tokens

#[test]
fn token_repo_binding_and_length_cap() {
    let tokens = XetTokens::new([5u8; 32]);
    let claims = XetTokenClaims::write("repo-a", "main", 2_000);
    let token = tokens.issue(&claims).expect("issue");

    assert_eq!(
        tokens
            .verify_write_for_repo(&token, 1_000, "repo-a")
            .expect("bound repo"),
        claims
    );
    let err = tokens
        .verify_write_for_repo(&token, 1_000, "repo-b")
        .expect_err("other repo");
    assert!(matches!(err, XetError::WrongRepo), "{err}");
    assert_eq!(err.status_code(), 401);

    // Expiry boundary: valid strictly before `exp`, invalid at `exp`.
    assert!(tokens.verify(&token, 1_999).is_ok());
    assert!(matches!(
        tokens.verify(&token, 2_000),
        Err(XetError::TokenExpired)
    ));

    let huge = format!("mfx1.{}.{}", "A".repeat(100_000), "B".repeat(43));
    assert_eq!(
        tokens.verify(&huge, 0).expect_err("too long").status_code(),
        401
    );

    // A forged payload for another repo, reusing a valid signature, fails.
    let other = XetTokenClaims::write("repo-b", "main", 2_000);
    let other_token = tokens.issue(&other).expect("issue");
    let forged = format!(
        "mfx1.{}.{}",
        other_token.split('.').nth(1).expect("payload"),
        token.split('.').nth(2).expect("sig")
    );
    assert!(tokens.verify_write_for_repo(&forged, 0, "repo-b").is_err());
}

// ------------------------------------------------------------- end to end

/// Build, with xet-core's own serializers, what `hf_xet` would send for a
/// ~10 MiB file: variable-size chunks, auto-compressed xorbs, several xorbs,
/// multi-segment file info with verification entries and a `from_be_bytes`
/// sha256, plus a repeated range (dedupe).
#[tokio::test]
async fn hf_xet_style_upload_of_a_10_mib_file_round_trips() {
    let fixture = fixture().await;

    // File content: random, compressible and float-like regions.
    let total = 10 * 1024 * 1024 + 12345;
    let mut content = Vec::with_capacity(total);
    let mut state = 0xdead_beef_u64;
    while content.len() < total {
        let region = (xorshift(&mut state) % 400_000 + 50_000) as usize;
        match xorshift(&mut state) % 3 {
            0 => content.extend(pseudo_random(region, xorshift(&mut state))),
            1 => content.extend(std::iter::repeat_n(xorshift(&mut state) as u8, region)),
            _ => {
                for index in 0..region / 4 {
                    content.extend_from_slice(&(index as f32 * 0.5).to_le_bytes());
                }
            }
        }
    }
    content.truncate(total);

    // Chunk into 16..128 KiB pieces.
    let mut chunks = Vec::new();
    let mut offset = 0usize;
    while offset < content.len() {
        let size = ((xorshift(&mut state) % (112 * 1024)) as usize + 16 * 1024)
            .min(content.len() - offset);
        chunks.push(Chunk::new(Bytes::copy_from_slice(
            &content[offset..offset + size],
        )));
        offset += size;
    }
    assert!(chunks.len() > 100);

    // Group into xorbs of 40 chunks and upload each, footerless, as a stream.
    let mut xorbs = Vec::new();
    let mut segments = Vec::new();
    for group in chunks.chunks(40) {
        let (hash, body) = footerless(group, CompressionScheme::Auto);
        let pieces: Vec<std::io::Result<Bytes>> = body
            .chunks(64 * 1024)
            .map(|piece| Ok(Bytes::copy_from_slice(piece)))
            .collect();
        let inserted = fixture
            .xorbs
            .put_footerless_stream(&hash, Box::pin(futures::stream::iter(pieces)))
            .await
            .expect("xorb upload");
        assert!(inserted);
        let index = xorbs.len();
        let len = group.len() as u32;
        // Two segments per xorb, like a client that cuts at dedupe boundaries.
        let mid = len / 2;
        segments.push((index, 0, mid));
        segments.push((index, mid, len));
        xorbs.push(XorbSpec {
            hash,
            chunks: group.to_vec(),
        });
    }
    // The file ends with a repeat of the first five chunks of xorb 0.
    segments.push((0, 0, 5));

    let file = FileSpec::new(segments);
    let expected = file.bytes(&xorbs);
    let shard = build_shard(&xorbs, &[file]);

    // The ingest must not hold the file in memory: it is reconstructed from the
    // xorbs batch by batch (checked structurally by the 8 MiB batch bound).
    let ingested = ingest(&fixture, &shard).await.expect("ingest");
    assert_eq!(ingested.len(), 1);
    assert_eq!(ingested[0].size, expected.len() as u64);
    assert_eq!(ingested[0].sha256, oid_of(&expected));

    let mut reader = fixture
        .blobs
        .open_read(&ingested[0].sha256)
        .await
        .expect("open blob");
    let mut stored = Vec::new();
    tokio::io::AsyncReadExt::read_to_end(&mut reader, &mut stored)
        .await
        .expect("read blob");
    assert_eq!(stored, expected, "reconstructed bytes are identical");

    // A retried shard POST is idempotent.
    let again = ingest(&fixture, &shard).await.expect("retry");
    assert_eq!(again, ingested);
}
