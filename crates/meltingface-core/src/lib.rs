//! Core value types, errors, and configuration for meltingface.
//!
//! This crate has no runtime, database, or filesystem dependencies beyond
//! configuration loading. It defines the identifiers and error vocabulary that
//! every other crate shares.

pub mod config;
pub mod error;
pub mod repo;

pub use config::{Config, S3Config};
pub use error::HfError;
pub use repo::{InvalidRepoId, RepoId, RepoType, Revision};
