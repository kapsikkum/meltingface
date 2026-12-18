//! Shard parsing.
//!
//! A shard is `header | file info | xorb info | 3 lookup tables | footer`. Only
//! the two info sections matter for reconstruction; the lookup tables are what
//! clients use for dedupe.
//!
//! The shard is client-authored, so nothing in it is trusted. Section bounds
//! come from the footer, every record's claimed entry count is checked against
//! the bytes that remain before anything is allocated, and the sections must
//! end exactly where the footer says they do. (xet-core's own
//! `MDBInMemoryShard::from_reader` passes no size budget, so a header claiming
//! `u32::MAX` entries would try to allocate hundreds of GiB.)

use std::collections::{BTreeMap, HashMap};
use std::io::Cursor;
use std::mem::size_of;

use xet_core_structures::merklehash::{compute_data_hash, MerkleHash};
use xet_core_structures::metadata_shard::file_structs::MDBFileInfo;
use xet_core_structures::metadata_shard::streaming_shard::{
    process_shard_file_info_section, process_shard_xorb_info_section,
};
use xet_core_structures::metadata_shard::xorb_structs::MDBXorbInfo;
use xet_core_structures::metadata_shard::{MDBShardFileFooter, MDBShardFileHeader, MDBShardInfo};

use crate::error::XetError;

/// Identity of a shard: the merkle/data hash over its whole serialized body.
///
/// This is the value production CAS returns as `shard_hash`
/// (`xet:xet_client/src/cas_types/mod.rs:337-343`).
pub fn shard_hash(bytes: &[u8]) -> MerkleHash {
    compute_data_hash(bytes)
}

/// The two sections of a shard that reconstruction needs.
#[derive(Debug, Default)]
pub struct ParsedShard {
    /// Files by xet file hash. A repeated hash keeps the last entry.
    pub file_content: BTreeMap<MerkleHash, MDBFileInfo>,
    /// Xorb chunk tables by xorb hash.
    pub xorb_content: HashMap<MerkleHash, MDBXorbInfo>,
}

fn bad(message: impl Into<String>) -> XetError {
    XetError::BadShard(message.into())
}

/// Parse a shard, validating its header, footer and section layout.
pub fn parse_shard(bytes: &[u8]) -> Result<ParsedShard, XetError> {
    let header_len = size_of::<MDBShardFileHeader>() as u64;
    let footer_len = size_of::<MDBShardFileFooter>() as u64;
    let total = bytes.len() as u64;
    // Native hf_xet strips the lookup tables and footer on upload. The two
    // sentinel-terminated sections must consume the entire remaining body.
    let mut wire = Cursor::new(bytes);
    let header = MDBShardFileHeader::deserialize(&mut wire)?;
    if header.footer_size == 0 {
        if header.version != MDBShardFileHeader::default().version {
            return Err(bad("unsupported wire shard version"));
        }
        let mut parsed = ParsedShard::default();
        process_shard_file_info_section(
            &mut wire,
            |view| {
                let file = MDBFileInfo::from(&view);
                parsed.file_content.insert(file.metadata.file_hash, file);
                Ok(())
            },
            Some(total - header_len),
        )?;
        let remaining = total - wire.position();
        process_shard_xorb_info_section(
            &mut wire,
            |view| {
                let xorb = MDBXorbInfo::from(&view);
                parsed.xorb_content.insert(xorb.metadata.xorb_hash, xorb);
                Ok(())
            },
            Some(remaining),
        )?;
        if wire.position() != total {
            return Err(bad("unexpected bytes after wire shard"));
        }
        return Ok(parsed);
    }
    if total < header_len + footer_len {
        return Err(bad("shard is shorter than its header and footer"));
    }

    // Validates the 32-byte magic tag and the footer version.
    let info = MDBShardInfo::load_from_reader(&mut Cursor::new(bytes))?;
    if info.header.version != MDBShardFileHeader::default().version {
        return Err(bad(format!(
            "unsupported shard header version {}",
            info.header.version
        )));
    }
    if info.header.footer_size != footer_len {
        return Err(bad(format!(
            "shard header declares a {} byte footer, expected {footer_len}",
            info.header.footer_size
        )));
    }
    let meta = &info.metadata;
    if meta.footer_offset != total - footer_len {
        return Err(bad(format!(
            "footer offset {} does not match the shard length {total}",
            meta.footer_offset
        )));
    }
    if meta.file_info_offset != header_len
        || meta.xorb_info_offset < meta.file_info_offset
        || meta.file_lookup_offset < meta.xorb_info_offset
        || meta.file_lookup_offset > meta.footer_offset
    {
        return Err(bad("shard section offsets are out of order"));
    }

    let mut parsed = ParsedShard::default();
    let mut cursor = Cursor::new(bytes);
    cursor.set_position(meta.file_info_offset);

    process_shard_file_info_section(
        &mut cursor,
        |view| {
            let file = MDBFileInfo::from(&view);
            parsed.file_content.insert(file.metadata.file_hash, file);
            Ok(())
        },
        Some(meta.xorb_info_offset - meta.file_info_offset),
    )?;
    if cursor.position() != meta.xorb_info_offset {
        return Err(bad(
            "file info section does not end at the xorb info offset",
        ));
    }

    process_shard_xorb_info_section(
        &mut cursor,
        |view| {
            let xorb = MDBXorbInfo::from(&view);
            parsed.xorb_content.insert(xorb.metadata.xorb_hash, xorb);
            Ok(())
        },
        Some(meta.file_lookup_offset - meta.xorb_info_offset),
    )?;
    if cursor.position() != meta.file_lookup_offset {
        return Err(bad("xorb info section does not end at the lookup offset"));
    }

    Ok(parsed)
}
