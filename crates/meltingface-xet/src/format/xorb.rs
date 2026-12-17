//! Xorb body validation and footer reconstruction.
//!
//! Uploads carry a *footerless* xorb: `XETBLOB`-style footer omitted, only
//! `<CHUNK 0>..<CHUNK N>`. We rebuild the footer ourselves
//! (`xet:xet_core_structures/src/xorb_object/xorb_object_format.rs:1747-1798`),
//! which recomputes the merkle hash over `(chunk_hash, len)` leaves, then
//! compare that hash with the hash from the request path.

use std::io::Cursor;

use xet_core_structures::merklehash::MerkleHash;
use xet_core_structures::xorb_object::constants::{MAX_XORB_BYTES, MAX_XORB_CHUNKS};
use xet_core_structures::xorb_object::reconstruct_xorb_with_footer;
use xet_core_structures::xorb_object::XorbObject;

use crate::error::XetError;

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

/// Validate a footerless xorb body and rebuild its footer.
///
/// `expected` is the hash from the request path; a mismatch is a client error.
/// `max_body_bytes` is the configured upload cap (default 96 MiB, above the
/// client's 64 MiB `MAX_XORB_BYTES`).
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

    // `reconstruct_xorb_with_footer` parses every chunk header, decompresses
    // each chunk (rejecting corrupt framing / bad compression bytes) and
    // appends a v1 footer.
    let mut rebuilt = Vec::with_capacity(body.len() + 512);
    let (object, computed) = reconstruct_xorb_with_footer(&mut rebuilt, body)?;

    let num_chunks = object.info.num_chunks;
    if num_chunks == 0 {
        return Err(XetError::BadXorb("xorb contains no chunks".to_owned()));
    }
    if num_chunks as usize > *MAX_XORB_CHUNKS {
        return Err(XetError::TooManyChunks {
            max: *MAX_XORB_CHUNKS,
        });
    }
    let unpacked_bytes = u64::from(
        object
            .info
            .unpacked_chunk_offsets
            .last()
            .copied()
            .unwrap_or(0),
    );
    if unpacked_bytes > *MAX_XORB_BYTES as u64 {
        return Err(XetError::XorbTooLarge {
            size: unpacked_bytes,
            max: *MAX_XORB_BYTES as u64,
        });
    }
    if computed != *expected {
        return Err(XetError::XorbHashMismatch {
            expected: *expected,
            actual: computed,
        });
    }

    // Cheap end-to-end sanity check of what we are about to store: chunk
    // hashes, boundary offsets and "no extra bytes" (doc §2.1 step 3).
    let mut cursor = Cursor::new(&rebuilt);
    match XorbObject::validate_xorb_object(&mut cursor, expected)? {
        Some(_) => {}
        None => {
            return Err(XetError::BadXorb(
                "rebuilt xorb failed its own validation".to_owned(),
            ));
        }
    }

    Ok(RebuiltXorb {
        bytes: rebuilt,
        hash: computed,
        num_chunks,
        unpacked_bytes,
    })
}

/// The chunk layout a stored xorb advertises in its footer: the values a shard
/// is checked against.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct XorbShape {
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
