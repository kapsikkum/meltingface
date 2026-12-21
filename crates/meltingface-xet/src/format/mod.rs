//! Parsing and validation of the Xet wire formats.

pub mod shard;
pub mod xorb;

pub use shard::parse_shard;
pub use xorb::{max_stored_xorb_bytes, rebuild_footerless, RebuiltXorb, XorbShape};
