//! Durable read plans derived from fully verified shard ingest, never from raw
//! audit shards or the shared LFS store alone.

use std::collections::{BTreeMap, HashSet};
use std::io;
use std::ops::Range;
use std::path::PathBuf;

use meltingface_store::Oid;
use serde::{Deserialize, Serialize};
use tokio::io::AsyncReadExt;

use crate::store::{fanout, install_once};
use crate::{MerkleHash, XetError, XorbStore};

const VERSION: u8 = 1;
pub(crate) const MAX_SEGMENTS: usize = 8192;
pub const MAX_MANIFEST_BYTES: u64 = 2 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Segment {
    pub xorb: MerkleHash,
    pub start: u32,
    pub end: u32,
    pub file_end: u64,
    pub stored_size: u64,
}

/// Ordered segments for one verified file in a repository's XorbStore.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadManifest {
    version: u8,
    oid: String,
    hash: MerkleHash,
    size: u64,
    segments: Vec<Segment>,
}

/// A term in file order, with the uncompressed size of its complete chunks.
#[derive(Debug, PartialEq, Eq)]
pub struct Term {
    pub xorb: MerkleHash,
    pub chunks: Range<u32>,
    pub unpacked_length: u32,
}

/// Complete serialized chunks in a local xorb; both ranges are end-exclusive.
#[derive(Debug)]
pub struct FetchRange {
    pub chunks: Range<u32>,
    pub bytes: Range<u32>,
    pub stored_size: u64,
}

/// The v1 protocol response, before the API adds signed fetch URLs.
#[derive(Debug)]
pub struct Reconstruction {
    pub offset_into_first_range: u64,
    pub terms: Vec<Term>,
    pub fetch: BTreeMap<MerkleHash, Vec<FetchRange>>,
}

impl ReadManifest {
    pub(crate) fn new(
        oid: &Oid,
        hash: MerkleHash,
        size: u64,
        segments: Vec<Segment>,
    ) -> Option<Self> {
        let manifest = Self {
            version: VERSION,
            oid: oid.as_str().to_owned(),
            hash,
            size,
            segments,
        };
        manifest.valid().then_some(manifest)
    }

    fn valid(&self) -> bool {
        let mut last = 0;
        self.version == VERSION
            && !self.segments.is_empty()
            && self.segments.len() <= MAX_SEGMENTS
            && self.segments.iter().all(|segment| {
                let ok = segment.start < segment.end
                    && segment.file_end > last
                    && segment.stored_size > 0;
                last = segment.file_end;
                ok
            })
            && last == self.size
    }

    pub fn hash(&self) -> MerkleHash {
        self.hash
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    /// Suppress advertisement if any backing xorb is missing or truncated.
    pub async fn available(&self, xorbs: &XorbStore) -> bool {
        let mut seen = HashSet::new();
        for segment in &self.segments {
            if seen.insert(segment.xorb)
                && !tokio::fs::metadata(xorbs.path(&segment.xorb))
                    .await
                    .is_ok_and(|meta| meta.is_file() && meta.len() == segment.stored_size)
            {
                return false;
            }
        }
        true
    }

    /// Build ordered terms for file bytes `range`, trimming the first and last
    /// segments to complete chunks. The client drops bytes before/after its range.
    pub async fn reconstruct(
        &self,
        xorbs: &XorbStore,
        range: Range<u64>,
    ) -> Result<Reconstruction, XetError> {
        if range.start >= range.end || range.end > self.size {
            return Err(bad_manifest());
        }
        let first = self
            .segments
            .partition_point(|segment| segment.file_end <= range.start);
        let mut cursor = first
            .checked_sub(1)
            .map_or(0, |i| self.segments[i].file_end);
        let mut offset_into_first_range = 0;
        let mut terms = Vec::new();
        let mut fetch: BTreeMap<_, Vec<FetchRange>> = BTreeMap::new();
        let mut previous = None;
        for segment in &self.segments[first..] {
            if cursor >= range.end {
                break;
            }
            if previous
                .as_ref()
                .is_none_or(|(hash, _)| *hash != segment.xorb)
            {
                previous = Some((segment.xorb, xorbs.open(&segment.xorb).await?));
            }
            let handle = &previous.as_ref().ok_or_else(bad_manifest)?.1;
            let shape = handle.shape();
            let mut start = segment.start;
            let mut end = segment.end;
            if shape.stored_size != segment.stored_size || end > shape.num_chunks {
                return Err(bad_manifest());
            }
            let chunk_len = |index| {
                shape
                    .chunk_len(index)
                    .map(u64::from)
                    .ok_or_else(bad_manifest)
            };
            let mut chunk_start = cursor;
            let mut chunk_end = segment.file_end;
            while start < end {
                let next = chunk_start + chunk_len(start)?;
                if next > range.start {
                    break;
                }
                chunk_start = next;
                start += 1;
            }
            while end > start {
                let next = chunk_end
                    .checked_sub(chunk_len(end - 1)?)
                    .ok_or_else(bad_manifest)?;
                if next < range.end {
                    break;
                }
                chunk_end = next;
                end -= 1;
            }
            let unpacked_length = chunk_end
                .checked_sub(chunk_start)
                .and_then(|len| u32::try_from(len).ok())
                .filter(|len| *len > 0)
                .ok_or_else(bad_manifest)?;
            let (byte_start, byte_end) = handle.byte_offsets(start, end)?;
            if byte_start >= byte_end || u64::from(byte_end) >= segment.stored_size {
                return Err(bad_manifest());
            }
            if terms.is_empty() {
                offset_into_first_range = range
                    .start
                    .checked_sub(chunk_start)
                    .ok_or_else(bad_manifest)?;
            }
            terms.push(Term {
                xorb: segment.xorb,
                chunks: start..end,
                unpacked_length,
            });
            fetch.entry(segment.xorb).or_default().push(FetchRange {
                chunks: start..end,
                bytes: byte_start..byte_end,
                stored_size: segment.stored_size,
            });
            cursor = segment.file_end;
        }

        // Merge only consecutive or overlapping chunks, never across a gap:
        // that gap could hold chunks that belong to an uncommitted file.
        for ranges in fetch.values_mut() {
            ranges.sort_unstable_by_key(|range| range.chunks.start);
            let mut merged: Vec<FetchRange> = Vec::new();
            for next in ranges.drain(..) {
                if let Some(last) = merged
                    .last_mut()
                    .filter(|last| next.chunks.start <= last.chunks.end)
                {
                    last.chunks.end = last.chunks.end.max(next.chunks.end);
                    last.bytes.end = last.bytes.end.max(next.bytes.end);
                } else {
                    merged.push(next);
                }
            }
            *ranges = merged;
        }
        Ok(Reconstruction {
            offset_into_first_range,
            terms,
            fetch,
        })
    }
}

impl XorbStore {
    pub fn manifest_path(&self, oid: &Oid) -> PathBuf {
        let (ab, cd) = fanout(oid.as_str());
        self.xet_root()
            .join("read-v1")
            .join(ab)
            .join(cd)
            .join(oid.as_str())
    }

    /// Keep the first verified layout for an OID stable across retries, even
    /// if a later client uses different chunking for the same SHA-256.
    pub async fn record_manifest(&self, manifest: &ReadManifest) -> Result<(), XetError> {
        let oid = Oid::from_hex(&manifest.oid).map_err(|_| bad_manifest())?;
        let dest = self.manifest_path(&oid);
        if tokio::fs::try_exists(&dest).await? {
            return Ok(());
        }
        let bytes = serde_json::to_vec(manifest).map_err(io::Error::other)?;
        if bytes.len() as u64 > MAX_MANIFEST_BYTES {
            return Err(bad_manifest());
        }
        install_once(&self.tmp_dir(), &dest, &bytes, "manifest").await?;
        Ok(())
    }

    pub async fn read_manifest(&self, oid: &Oid) -> Result<Option<ReadManifest>, XetError> {
        let file = match tokio::fs::File::open(self.manifest_path(oid)).await {
            Ok(file) => file,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        let mut bytes = Vec::new();
        file.take(MAX_MANIFEST_BYTES + 1)
            .read_to_end(&mut bytes)
            .await?;
        if bytes.len() as u64 > MAX_MANIFEST_BYTES {
            return Err(bad_manifest());
        }
        let manifest: ReadManifest = serde_json::from_slice(&bytes).map_err(io::Error::other)?;
        if !manifest.valid() || manifest.oid != oid.as_str() {
            return Err(bad_manifest());
        }
        Ok(Some(manifest))
    }
}

fn bad_manifest() -> XetError {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid Xet read manifest or stored xorb",
    )
    .into()
}
