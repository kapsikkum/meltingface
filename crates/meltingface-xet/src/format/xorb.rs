//! Xorb body validation and footer reconstruction.
//!
//! Uploads carry a *footerless* xorb: `XETBLOB`-style footer omitted, only
//! `<CHUNK 0>..<CHUNK N>`. We rebuild the footer ourselves
//! (`xet:xet_core_structures/src/xorb_object/xorb_object_format.rs:1747-1798`),
//! which recomputes the merkle hash over `(chunk_hash, len)` leaves, then
//! compare that hash with the hash from the request path.

use std::io::{Cursor, Read};

use xet_core_structures::merklehash::{compute_data_hash, xorb_hash, MerkleHash};
use xet_core_structures::xorb_object::byte_grouping::bg4::bg4_regroup;
use xet_core_structures::xorb_object::constants::{MAX_XORB_BYTES, MAX_XORB_CHUNKS};
use xet_core_structures::xorb_object::{
    deserialize_chunk_header, CompressionScheme, XorbChunkHeader, XorbObject, XorbObjectInfoV1,
    XORB_CHUNK_HEADER_LENGTH,
};
use xet_core_structures::CoreError;

use crate::error::XetError;

/// Conservative fixed footer overhead added to every rebuilt xorb.
pub const XORB_FOOTER_FIXED_OVERHEAD: u64 = 128;
/// Conservative per-chunk footer overhead used for upload reservations.
pub const XORB_FOOTER_PER_CHUNK_OVERHEAD: u64 = 40;

/// Upper bound on the stored footered xorb file for a footerless body of
/// `body_bytes`, used to reserve local disk before reading the upload stream.
pub fn max_stored_xorb_bytes(body_bytes: u64) -> u64 {
    let max_chunks = *MAX_XORB_CHUNKS as u64;
    body_bytes
        .saturating_add(XORB_FOOTER_FIXED_OVERHEAD)
        .saturating_add(XORB_FOOTER_PER_CHUNK_OVERHEAD.saturating_mul(max_chunks))
}

/// A validated, footered xorb ready to be written to disk.
#[derive(Debug)]
pub struct RebuiltXorb {
    /// Chunks plus the footer we rebuilt, ready to store verbatim.
    pub bytes: Vec<u8>,
    /// Merkle hash over the xorb's chunks.
    pub hash: MerkleHash,
    /// Number of chunks.
    pub num_chunks: u32,
    /// Sum of the uncompressed chunk lengths.
    pub unpacked_bytes: u64,
}

/// Decompress one chunk, refusing to produce anything but exactly
/// `expected_len` bytes. The decoder is wrapped in `take(expected_len + 1)`, so a
/// decompression bomb costs at most one chunk's worth of memory.
fn decompress_chunk(
    scheme: CompressionScheme,
    compressed: &[u8],
    expected_len: usize,
) -> Result<Vec<u8>, XetError> {
    let bad = |what: &str| XetError::BadXorb(format!("chunk {what}"));
    let limit = expected_len as u64 + 1;
    match scheme {
        CompressionScheme::None => {
            if compressed.len() != expected_len {
                return Err(bad("length does not match its header"));
            }
            Ok(compressed.to_vec())
        }
        CompressionScheme::LZ4 | CompressionScheme::ByteGrouping4LZ4 => {
            let mut out = Vec::with_capacity(expected_len);
            lz4_flex::frame::FrameDecoder::new(compressed)
                .take(limit)
                .read_to_end(&mut out)
                .map_err(|err| XetError::BadXorb(format!("chunk fails to decompress: {err}")))?;
            if out.len() != expected_len {
                return Err(bad("decompresses to a size that differs from its header"));
            }
            if scheme == CompressionScheme::ByteGrouping4LZ4 {
                out = bg4_regroup(&out);
                if out.len() != expected_len {
                    return Err(bad("regroups to a size that differs from its header"));
                }
            }
            Ok(out)
        }
        CompressionScheme::Auto => Err(bad("uses the non-serializable Auto scheme")),
    }
}

/// Validate a footerless xorb body and rebuild its footer.
///
/// `expected` is the hash from the request path; a mismatch is a client error.
/// `max_body_bytes` is the configured upload cap (default 96 MiB, above the
/// client's 64 MiB `MAX_XORB_BYTES`).
///
/// Every limit is enforced *before* the work it protects: chunk count and total
/// unpacked size are checked as each header is read, and each chunk is
/// decompressed through a length-capped decoder.
pub fn rebuild_footerless(
    expected: &MerkleHash,
    body: &[u8],
    max_body_bytes: u64,
) -> Result<RebuiltXorb, XetError> {
    let size = body.len() as u64;
    if size > max_body_bytes {
        return Err(XetError::XorbTooLarge {
            size,
            max: max_body_bytes,
        });
    }
    if body.is_empty() {
        return Err(XetError::BadXorb("empty xorb body".to_owned()));
    }

    let max_chunks = *MAX_XORB_CHUNKS;
    let max_unpacked = *MAX_XORB_BYTES as u64;

    let mut reader = Cursor::new(body);
    let mut info = XorbObjectInfoV1::default();
    let mut hash_and_size: Vec<(MerkleHash, u64)> = Vec::new();
    let mut compressed_total: u64 = 0;
    let mut unpacked_total: u64 = 0;

    while (reader.position() as usize) < body.len() {
        if hash_and_size.len() >= max_chunks {
            return Err(XetError::TooManyChunks { max: max_chunks });
        }
        let header: XorbChunkHeader = match deserialize_chunk_header(&mut reader) {
            Ok(header) => header,
            Err(CoreError::ChunkHeaderParse) => {
                return Err(XetError::BadXorb(
                    "xorb carries a footer; uploads must be footerless".to_owned(),
                ));
            }
            Err(err) => return Err(err.into()),
        };
        let compressed_len = header.get_compressed_length() as usize;
        let unpacked_len = header.get_uncompressed_length() as usize;
        unpacked_total += unpacked_len as u64;
        if unpacked_total > max_unpacked {
            return Err(XetError::XorbTooLarge {
                size: unpacked_total,
                max: max_unpacked,
            });
        }

        let start = reader.position() as usize;
        let end = start
            .checked_add(compressed_len)
            .filter(|end| *end <= body.len())
            .ok_or_else(|| XetError::BadXorb("chunk data runs past the end of the body".into()))?;
        let compressed = &body[start..end];
        reader.set_position(end as u64);

        let data = decompress_chunk(header.get_compression_scheme()?, compressed, unpacked_len)?;
        hash_and_size.push((compute_data_hash(&data), unpacked_len as u64));
        info.chunk_hashes.push(
            hash_and_size
                .last()
                .map(|(hash, _)| *hash)
                .unwrap_or_default(),
        );

        compressed_total += (XORB_CHUNK_HEADER_LENGTH + compressed_len) as u64;
        // Bounded: body <= max_body_bytes and unpacked_total <= MAX_XORB_BYTES.
        info.chunk_boundary_offsets.push(compressed_total as u32);
        info.unpacked_chunk_offsets.push(unpacked_total as u32);
    }

    if hash_and_size.is_empty() {
        return Err(XetError::BadXorb("xorb contains no chunks".to_owned()));
    }
    debug_assert_eq!(compressed_total, body.len() as u64);

    let computed = xorb_hash(&hash_and_size);
    if computed != *expected {
        return Err(XetError::XorbHashMismatch {
            expected: *expected,
            actual: computed,
        });
    }
    info.xorb_hash = computed;
    info.num_chunks = hash_and_size.len() as u32;
    info.fill_in_boundary_offsets();

    let mut rebuilt = Vec::with_capacity(body.len() + 128 + 40 * hash_and_size.len());
    rebuilt.extend_from_slice(body);
    XorbObject::serialize_given_info(&mut rebuilt, info)?;
    if rebuilt.len() as u64 > max_stored_xorb_bytes(size) {
        return Err(XetError::BadXorb(
            "xorb footer exceeds the storage bound".to_owned(),
        ));
    }

    Ok(RebuiltXorb {
        bytes: rebuilt,
        hash: computed,
        num_chunks: hash_and_size.len() as u32,
        unpacked_bytes: unpacked_total,
    })
}

/// The chunk layout a stored xorb advertises in its footer: the values a shard
/// is checked against.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct XorbShape {
    /// Stored physical file size (set when opened from disk).
    pub stored_size: u64,
    /// Number of chunks.
    pub num_chunks: u32,
    /// Chunk hashes, in xorb order.
    pub chunk_hashes: Vec<MerkleHash>,
    /// Uncompressed length of each chunk, in xorb order.
    pub chunk_lens: Vec<u32>,
}

impl XorbShape {
    /// Read the shape out of a deserialized xorb footer.
    pub fn from_object(object: &XorbObject) -> Result<Self, XetError> {
        let num_chunks = object.info.num_chunks;
        if num_chunks == 0 {
            return Err(XetError::BadXorb("stored xorb has no chunks".to_owned()));
        }
        if object.info.chunk_hashes.len() != num_chunks as usize {
            return Err(XetError::BadXorb(
                "xorb footer chunk hash count does not match its chunk count".to_owned(),
            ));
        }
        let mut chunk_lens = Vec::with_capacity(num_chunks as usize);
        for index in 0..num_chunks {
            chunk_lens.push(object.uncompressed_chunk_length(index)?);
        }
        Ok(Self {
            stored_size: 0,
            num_chunks,
            chunk_hashes: object.info.chunk_hashes.clone(),
            chunk_lens,
        })
    }

    /// Chunk hash at `index`, if the index is valid.
    pub fn chunk_hash(&self, index: u32) -> Option<MerkleHash> {
        self.chunk_hashes.get(index as usize).copied()
    }

    /// Uncompressed chunk length at `index`, if the index is valid.
    pub fn chunk_len(&self, index: u32) -> Option<u32> {
        self.chunk_lens.get(index as usize).copied()
    }
}
