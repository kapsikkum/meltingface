//! Git object access for meltingface.
//!
//! This crate wraps [`gix`] for the operations the Hub API and the smart-HTTP
//! endpoints need: resolving revisions, listing and reading trees, writing
//! commits with compare-and-swap reference updates, scanning for LFS pointers,
//! and spawning `git upload-pack` / `git receive-pack`.
//!
//! All repository work is blocking, so the public [`GitRepo`] methods are async
//! and delegate to [`tokio::task::spawn_blocking`] at the API boundary. Each
//! call opens the repository itself, which keeps [`GitRepo`] cheap to clone and
//! free of borrowed state.
//!
//! ```no_run
//! # async fn example() -> Result<(), meltingface_core::HfError> {
//! use meltingface_git::GitRepo;
//!
//! let repo = GitRepo::open("/srv/repos/example.git")?;
//! let rev = repo.resolve_rev("main").await?;
//! let entries = repo.list_tree(&rev.commit, "", false).await?;
//! # Ok(())
//! # }
//! ```

mod commit;
mod error;
mod lfs;
mod refs;
mod repo;
pub mod scan;
pub mod smart_http;
mod tree_edit;

pub use commit::{CommitBuilder, CommitOutcome, RefExpect, Signature};
pub use lfs::{HistoryPointer, HistoryScan, MAX_HISTORY_COMMITS};
pub use repo::{CommitInfo, EntryKind, FileChange, GitRepo, Refs, ResolvedRev, TreeEntry};
pub use smart_http::{
    advertise_refs, advertise_refs_with, service_rpc, PushGuardSpec, RpcExit, RpcProcess, Service,
};

/// Name used for the server identity on reference updates that do not carry
/// their own committer (branch/tag creation).
pub const SERVER_NAME: &str = "meltingface";
/// Email used for the server identity on reference updates.
pub const SERVER_EMAIL: &str = "meltingface@localhost";
