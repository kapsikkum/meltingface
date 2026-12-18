//! Xet ingest domain layer: signed tokens, xorb storage, shard reconstruction.
//!
//! This crate is protocol logic only. It has no HTTP layer; the API crate wires
//! the CAS routes and the `xet-write-token` route onto these types. The wire
//! formats and the validation rules implemented here are specified in
//! `docs/xet-ingest.md`.
//!
//! Layout under `{data}/xet`:
//!
//! ```text
//! xorbs/{ab}/{cd}/{<64 hex merklehash>}.xorb   rebuilt footered xorb bytes
//! shards/{aa}/{bb}/{<64 hex data hash>}        raw uploaded shard (audit/replay)
//! tmp/                                         atomic-write staging on the same filesystem
//! ```

pub mod error;
pub mod format;
pub mod ingest;
pub mod read;
pub mod store;
pub mod token;

pub use error::XetError;
pub use ingest::{ingest_shard, IngestedFile};
pub use store::{ShardStore, XetLimits, XorbHandle, XorbStore};
pub use token::{
    XetScope, XetTokenClaims, XetTokenResponse, XetTokens, CAS_URL_HEADER, MAX_TOKEN_LEN,
    TOKEN_EXPIRATION_HEADER, XET_ACCESS_TOKEN_HEADER, XET_TOKEN_PREFIX,
};

/// Content-addressed 256-bit hash used by the Xet formats.
pub use xet_core_structures::merklehash::MerkleHash;
