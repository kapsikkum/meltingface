//! Shard parsing.
//!
//! A shard is `header | file info | xorb info | 3 lookup tables | footer`. Only
//! the two info sections matter for reconstruction; the lookup tables are what
//! clients use for dedupe. `MDBInMemoryShard::from_reader` reads exactly those
//! two sections (`xet:xet_core_structures/src/metadata_shard/shard_in_memory.rs:283-302`).

use std::io::Cursor;

use xet_core_structures::merklehash::compute_data_hash;
use xet_core_structures::metadata_shard::shard_in_memory::MDBInMemoryShard;
use xet_core_structures::metadata_shard::{MDBShardFileFooter, MDBShardFileHeader, MDBShardInfo};

use crate::error::XetError;

/// Identity of a shard: the merkle/data hash over its whole serialized body.
///
/// This is the value production CAS returns as `shard_hash`
/// (`xet:xet_client/src/cas_types/mod.rs:337-343`).
pub fn shard_hash(bytes: &[u8]) -> xet_core_structures::merklehash::MerkleHash {
    compute_data_hash(bytes)
}

/// Parse a shard, validating its header, footer and section layout.
pub fn parse_shard(bytes: &[u8]) -> Result<MDBInMemoryShard, XetError> {
    if bytes.len()
        < std::mem::size_of::<MDBShardFileHeader>() + std::mem::size_of::<MDBShardFileFooter>()
    {
        return Err(XetError::BadShard(
            "shard is shorter than its header and footer".to_owned(),
        ));
    }

    // Validates the 32-byte magic tag and the footer version.
    let info = MDBShardInfo::load_from_reader(&mut Cursor::new(bytes))?;
    let expected_header = MDBShardFileHeader::default();
    if info.header.version != expected_header.version {
        return Err(XetError::BadShard(format!(
            "unsupported shard header version {}",
            info.header.version
        )));
    }
    if info.header.footer_size == 0 {
        return Err(XetError::BadShard(
            "shard header declares an empty footer".to_owned(),
        ));
    }
    let footer_end = info
        .metadata
        .footer_offset
        .checked_add(info.header.footer_size)
        .ok_or_else(|| XetError::BadShard("footer offset overflows".to_owned()))?;
    if footer_end != bytes.len() as u64 {
        return Err(XetError::BadShard(format!(
            "footer offset {} plus footer size {} does not end at the shard length {}",
            info.metadata.footer_offset,
            info.header.footer_size,
            bytes.len()
        )));
    }
    if info.metadata.xorb_info_offset < info.metadata.file_info_offset
        || info.metadata.file_lookup_offset < info.metadata.xorb_info_offset
        || info.header.footer_size as u64 > bytes.len() as u64
    {
        return Err(XetError::BadShard(
            "shard section offsets are out of order".to_owned(),
        ));
    }

    MDBInMemoryShard::from_reader(&mut Cursor::new(bytes)).map_err(XetError::from)
}
