//! Shard ingest: validate an uploaded shard, then stream each file it describes
//! out of the stored xorbs into the sha256 blob store.
//!
//! The shard is client-authored, so nothing in it is trusted. The client's
//! sha256 is treated
//! as the *expected* value only; the blob store recomputes it while writing and
//! rejects a mismatch.

use std::collections::HashMap;
use std::io;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use futures::stream::unfold;
use meltingface_store::{BlobStore, ByteStream, Oid};
use xet_core_structures::merklehash::{file_hash as compute_file_hash, MerkleHash};
use xet_core_structures::metadata_shard::chunk_verification::range_hash_from_chunks;
use xet_core_structures::metadata_shard::file_structs::MDBFileInfo;
use xet_core_structures::metadata_shard::xorb_structs::MDBXorbInfo;

use crate::error::XetError;
use crate::format::shard::parse_shard;
use crate::format::XorbShape;
use crate::read::{ReadManifest, Segment, MAX_SEGMENTS};
use crate::store::{ShardStore, XorbHandle, XorbStore};

/// Chunks read per blocking file read: 64 × 128 KiB worst case = 8 MiB in
/// flight, so peak memory stays O(chunk batch) rather than O(file).
const CHUNKS_PER_BATCH: u32 = 64;

/// One file that was reconstructed and stored as a blob.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IngestedFile {
    /// sha256 content oid (recomputed by the blob store).
    pub sha256: Oid,
    /// File size in bytes.
    pub size: u64,
    /// Xet file merkle hash the shard claimed.
    pub xet_file_hash: MerkleHash,
    /// Read layout, if small enough to serve using the native read protocol.
    pub read_manifest: Option<ReadManifest>,
}

/// Validate a shard and materialize every file it describes into `blobs`.
///
/// The raw shard is kept under `{data}/xet/shards` for audit/replay, staged
/// through `tmp` (same filesystem, so the rename is atomic).
///
/// Returns one [`IngestedFile`] per file in the shard, in shard (hash) order.
pub async fn ingest_shard(
    bytes: &[u8],
    xorbs: &XorbStore,
    blobs: &dyn BlobStore,
    tmp: &Path,
) -> Result<Vec<IngestedFile>, XetError> {
    prepare_shard(bytes, xorbs).await?.ingest(blobs, tmp).await
}

type PreparedFile = (MerkleHash, Vec<BatchSpec>, Oid, u64, Option<ReadManifest>);

/// A validated reconstruction plan, before any files have been stored.
pub struct PreparedShard<'a> {
    bytes: &'a [u8],
    xorbs: &'a XorbStore,
    files: Vec<PreparedFile>,
}

pub async fn prepare_shard<'a>(
    bytes: &'a [u8],
    xorbs: &'a XorbStore,
) -> Result<PreparedShard<'a>, XetError> {
    let limits = xorbs.limits();
    if bytes.len() as u64 > limits.max_shard_bytes {
        return Err(XetError::ShardTooLarge {
            size: bytes.len() as u64,
            max: limits.max_shard_bytes,
        });
    }

    let shard = parse_shard(bytes)?;
    // Phase 1: validate every file against the stored xorbs before touching the
    // blob store, so a shard with one bad file leaves nothing behind.
    let mut shapes: HashMap<MerkleHash, Arc<XorbShape>> = HashMap::new();
    let mut prepared = Vec::with_capacity(shard.file_content.len());
    let mut total_bytes: u64 = 0;
    for file in shard.file_content.values() {
        let (plan, expected_sha256, expected_size) =
            prepare_file(file, xorbs, &shard.xorb_content, &mut shapes).await?;
        if expected_size > limits.max_file_bytes {
            return Err(XetError::FileTooLarge {
                size: expected_size,
                max: limits.max_file_bytes,
            });
        }
        total_bytes = total_bytes
            .checked_add(expected_size)
            .ok_or(XetError::FileTooLarge {
                size: u64::MAX,
                max: limits.max_reconstruct_bytes,
            })?;
        if total_bytes > limits.max_reconstruct_bytes {
            return Err(XetError::FileTooLarge {
                size: total_bytes,
                max: limits.max_reconstruct_bytes,
            });
        }
        let manifest = read_manifest(file, &expected_sha256, expected_size, &shapes);
        prepared.push((
            file.metadata.file_hash,
            plan,
            expected_sha256,
            expected_size,
            manifest,
        ));
    }
    Ok(PreparedShard {
        bytes,
        xorbs,
        files: prepared,
    })
}

impl PreparedShard<'_> {
    pub fn objects(&self) -> impl Iterator<Item = (&Oid, u64)> {
        self.files.iter().map(|(_, _, oid, size, _)| (oid, *size))
    }

    pub fn is_empty(&self) -> bool {
        self.files.is_empty()
    }

    pub async fn ingest(
        self,
        blobs: &dyn BlobStore,
        tmp: &Path,
    ) -> Result<Vec<IngestedFile>, XetError> {
        self.ingest_with_input(blobs, tmp, |stream| stream, || Ok(()))
            .await
    }

    /// Let the request layer stop input without dropping an ongoing write.
    pub async fn ingest_with_input(
        self,
        blobs: &dyn BlobStore,
        tmp: &Path,
        wrap: impl Fn(ByteStream) -> ByteStream + Send,
        check: impl Fn() -> Result<(), XetError> + Send,
    ) -> Result<Vec<IngestedFile>, XetError> {
        if self.is_empty() {
            // File-less metadata is a valid no-op and must not be retained.
            return Ok(Vec::new());
        }

        // Phase 2: stream each file out of its xorbs into the blob store. The store
        // recomputes sha256 and size; a lie in the shard is rejected and leaves no
        // blob behind. Re-running after a partial failure is idempotent.
        let mut ingested: Vec<IngestedFile> = Vec::with_capacity(self.files.len());
        for (xet_file_hash, plan, expected_sha256, expected_size, read_manifest) in self.files {
            check()?;
            let stream = wrap(batch_stream(self.xorbs.clone(), plan));
            let (sha256, size) = blobs
                .put_stream(Some((expected_sha256, expected_size)), stream)
                .await?;
            ingested.push(IngestedFile {
                sha256,
                size,
                xet_file_hash,
                read_manifest,
            });
        }

        // Retain raw metadata only after the blob store verified the payloads.
        check()?;
        ShardStore::new(self.xorbs.xet_root())
            .put(self.bytes, tmp, self.xorbs.limits().max_shard_bytes)
            .await?;

        Ok(ingested)
    }
}

fn read_manifest(
    file: &MDBFileInfo,
    oid: &Oid,
    size: u64,
    shapes: &HashMap<MerkleHash, Arc<XorbShape>>,
) -> Option<ReadManifest> {
    if file.segments.len() > MAX_SEGMENTS {
        return None;
    }
    let mut file_end = 0;
    let mut segments = Vec::with_capacity(file.segments.len());
    for segment in &file.segments {
        file_end += u64::from(segment.unpacked_segment_bytes);
        segments.push(Segment {
            xorb: segment.xorb_hash,
            start: segment.chunk_index_start,
            end: segment.chunk_index_end,
            file_end,
            stored_size: shapes.get(&segment.xorb_hash)?.stored_size,
        });
    }
    ReadManifest::new(oid, file.metadata.file_hash, size, segments)
}

/// Validate one file entry and turn it into a chunk-batch plan.
///
/// Returns `(plan, expected sha256, expected size)`.
async fn prepare_file(
    file: &MDBFileInfo,
    xorbs: &XorbStore,
    shard_xorbs: &HashMap<MerkleHash, MDBXorbInfo>,
    shapes: &mut HashMap<MerkleHash, Arc<XorbShape>>,
) -> Result<(Vec<BatchSpec>, Oid, u64), XetError> {
    let xet_file_hash = file.metadata.file_hash;

    // A file without the sha256 extension cannot be committed
    // by the client, so it is a bad request rather than a partial accept.
    let metadata_ext = file
        .metadata_ext
        .as_ref()
        .ok_or(XetError::MissingMetadataExt(xet_file_hash))?;
    // hf_xet stores the digest with `Sha256::from_be_bytes`, so the canonical
    // sha256 hex is `hex()`, not the in-memory byte order.
    let expected_sha256 = Oid::from_hex(metadata_ext.sha256.hex()).map_err(|err| {
        XetError::BadShard(format!(
            "file {xet_file_hash} carries an invalid sha256: {err}"
        ))
    })?;

    if file.contains_verification() && file.verification.len() != file.segments.len() {
        return Err(XetError::BadShard(format!(
            "file {xet_file_hash} has {} verification entries for {} segments",
            file.verification.len(),
            file.segments.len()
        )));
    }

    let mut plan: Vec<BatchSpec> = Vec::new();
    let mut chunk_hash_sizes: Vec<(MerkleHash, u64)> = Vec::new();

    for (segment_index, segment) in file.segments.iter().enumerate() {
        if segment.chunk_index_end <= segment.chunk_index_start {
            return Err(XetError::BadShard(format!(
                "file {xet_file_hash} segment {segment_index} has an empty chunk range"
            )));
        }

        let xorb_hash = segment.xorb_hash;
        let shape = match shapes.get(&xorb_hash) {
            Some(shape) => Arc::clone(shape),
            None => {
                let loaded = Arc::new(xorbs.shape(&xorb_hash).await?);
                shapes.insert(xorb_hash, Arc::clone(&loaded));
                loaded
            }
        };

        if segment.chunk_index_end > shape.num_chunks {
            return Err(XetError::BadShard(format!(
                "file {xet_file_hash} segment {segment_index} references chunks {}..{} of xorb {xorb_hash}, which has {} chunks",
                segment.chunk_index_start, segment.chunk_index_end, shape.num_chunks
            )));
        }

        // The shard's own xorb table must agree with the xorb
        // we stored. When the shard carries no table entry for a referenced
        // xorb, the stored footer is authoritative.
        if let Some(shard_xorb) = shard_xorbs.get(&xorb_hash) {
            for chunk_index in segment.chunk_index_start..segment.chunk_index_end {
                let entry = shard_xorb.chunks.get(chunk_index as usize).ok_or_else(|| {
                    XetError::BadShard(format!(
                        "xorb {xorb_hash} shard entry has no chunk {chunk_index}"
                    ))
                })?;
                let stored_hash = shape.chunk_hash(chunk_index).ok_or_else(|| {
                    XetError::BadShard(format!("xorb {xorb_hash} has no chunk {chunk_index}"))
                })?;
                if entry.chunk_hash != stored_hash {
                    return Err(XetError::ChunkHashMismatch {
                        xorb: xorb_hash,
                        index: chunk_index,
                    });
                }
                let stored_len = shape.chunk_len(chunk_index).ok_or_else(|| {
                    XetError::BadShard(format!(
                        "xorb {xorb_hash} has no length for chunk {chunk_index}"
                    ))
                })?;
                if entry.unpacked_segment_bytes != stored_len {
                    return Err(XetError::ChunkSizeMismatch {
                        xorb: xorb_hash,
                        index: chunk_index,
                        claimed: entry.unpacked_segment_bytes,
                        stored: stored_len,
                    });
                }
            }
        }

        // The file hash and each range hash are bound to
        // this chunk list.
        let mut segment_bytes: u64 = 0;
        let mut segment_hashes: Vec<MerkleHash> =
            Vec::with_capacity((segment.chunk_index_end - segment.chunk_index_start) as usize);
        for chunk_index in segment.chunk_index_start..segment.chunk_index_end {
            let stored_hash = shape.chunk_hash(chunk_index).ok_or_else(|| {
                XetError::BadShard(format!("xorb {xorb_hash} has no chunk {chunk_index}"))
            })?;
            let stored_len = u64::from(shape.chunk_len(chunk_index).ok_or_else(|| {
                XetError::BadShard(format!(
                    "xorb {xorb_hash} has no length for chunk {chunk_index}"
                ))
            })?);
            segment_bytes += stored_len;
            chunk_hash_sizes.push((stored_hash, stored_len));
            segment_hashes.push(stored_hash);
        }
        if segment_bytes != u64::from(segment.unpacked_segment_bytes) {
            return Err(XetError::SegmentSizeMismatch {
                file: xet_file_hash,
                claimed: segment.unpacked_segment_bytes,
                computed: segment_bytes,
            });
        }
        if file.contains_verification() {
            let verification = file.verification.get(segment_index).ok_or_else(|| {
                XetError::BadShard(format!(
                    "file {xet_file_hash} is missing verification entry {segment_index}"
                ))
            })?;
            if range_hash_from_chunks(&segment_hashes) != verification.range_hash {
                return Err(XetError::VerificationMismatch(xet_file_hash));
            }
        }

        let mut start = segment.chunk_index_start;
        while start < segment.chunk_index_end {
            let end = (start + CHUNKS_PER_BATCH).min(segment.chunk_index_end);
            plan.push(BatchSpec {
                xorb: xorb_hash,
                start,
                end,
            });
            start = end;
        }
    }

    let computed = compute_file_hash(&chunk_hash_sizes);
    if computed != xet_file_hash {
        return Err(XetError::FileHashMismatch {
            file: xet_file_hash,
            claimed: xet_file_hash,
            computed,
        });
    }

    Ok((plan, expected_sha256, file.file_size()))
}

/// One blocking read of `[start, end)` chunks from a single xorb.
#[derive(Clone, Copy, Debug)]
struct BatchSpec {
    xorb: MerkleHash,
    start: u32,
    end: u32,
}

struct StreamState {
    xorbs: XorbStore,
    plan: Vec<BatchSpec>,
    index: usize,
    handle: Option<(MerkleHash, XorbHandle)>,
}

/// Stream a file's bytes out of its xorbs, one bounded batch at a time.
fn batch_stream(xorbs: XorbStore, plan: Vec<BatchSpec>) -> ByteStream {
    let state = StreamState {
        xorbs,
        plan,
        index: 0,
        handle: None,
    };
    Box::pin(unfold(state, |mut state: StreamState| async move {
        if state.index >= state.plan.len() {
            return None;
        }
        let spec = state.plan[state.index];

        // Keep at most one xorb open, reopening when the plan switches xorb.
        if state.handle.as_ref().map(|(hash, _)| *hash) != Some(spec.xorb) {
            let xorbs = state.xorbs.clone();
            match xorbs.open(&spec.xorb).await {
                Ok(handle) => state.handle = Some((spec.xorb, handle)),
                Err(err) => {
                    state.index = state.plan.len();
                    state.handle = None;
                    return Some((Err(io_bad(&err)), state));
                }
            }
        }

        let Some((xorb_hash, handle)) = state.handle.take() else {
            state.index = state.plan.len();
            return Some((
                Err(io::Error::other("xorb handle vanished mid-reconstruction")),
                state,
            ));
        };

        let start = spec.start;
        let end = spec.end;
        let joined = tokio::task::spawn_blocking(move || {
            let mut handle = handle;
            let result = handle.read_chunk_range(start, end);
            (handle, result)
        })
        .await;

        match joined {
            Ok((handle, Ok(bytes))) => {
                state.handle = Some((xorb_hash, handle));
                state.index += 1;
                Some((Ok(Bytes::from(bytes)), state))
            }
            Ok((_, Err(err))) => {
                state.index = state.plan.len();
                Some((Err(io_bad(&err)), state))
            }
            Err(err) => {
                state.index = state.plan.len();
                Some((Err(io::Error::other(err.to_string())), state))
            }
        }
    }))
}

fn io_bad(err: &XetError) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, err.to_string())
}
