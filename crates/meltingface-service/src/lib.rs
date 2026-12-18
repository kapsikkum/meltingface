//! Domain layer: repositories, imports, card indexing, and authorization glue.
//!
//! This crate deliberately knows nothing about HTTP. It owns the [`Hub`] value
//! (database, blob store, configuration, and the root of the bare git repos)
//! and the operations the API and the CLI share: create a repo, open one,
//! import an existing git+LFS repository, and re-index its model card.

pub mod card;
pub mod error;
pub mod hub;
mod import;
pub mod jobs;
pub mod mirror;
mod push;
pub mod users;

pub use card::parse_card;
pub use error::{db_error, store_error};
pub use hub::Hub;
