//! Domain layer: repositories, imports, card indexing, and authorization glue.
//!
//! This crate deliberately knows nothing about HTTP. It owns the [`Hub`] value
//! (database, blob store, configuration, and the root of the bare git repos)
//! and the operations the API and the CLI share: create a repo, open one,
//! import an existing git+LFS repository, and re-index its model card.

mod activity;
pub mod backup;
pub mod card;
pub mod commit;
pub mod discovery;
pub mod error;
pub mod hub;
mod import;
pub mod jobs;
pub mod maintenance;
pub mod mirror;
mod push;
pub mod push_check;
pub mod quota;
pub mod repo_admin;
pub mod secret;
pub mod storage_backend;
pub mod storage_guard;
mod storage_path;
pub mod users;
pub mod watches;
pub mod write_fence;
pub mod xet;

pub use activity::ACTIVITY_QUEUE_CAPACITY;
pub use backup::{
    backup_data_dir, restore_data_dir, AreaManifest, BackupManifest, RestoreReport, DB_FILE,
    FORMAT_VERSION, MANIFEST_NAME, SECRET_FILE,
};
pub use card::parse_card;
pub use commit::{AppliedCommit, CommitHeader, CommitOp, CommitPlan};
pub use error::{db_error, store_error};
pub use hub::Hub;
pub use maintenance::{
    fsck, gc_report, FsckIssue, FsckOptions, FsckReport, GcBlocker, GcOptions, GcReport,
    HashVerify, LfsCandidate, Severity, XetCandidate,
};
pub use repo_admin::{
    ensure_writable, validate_branch_name, validate_tag_name, CreateRepoOutcome, CreateRepoRequest,
    RepoSettings, DEFAULT_BRANCH,
};
pub use secret::{load_or_create_secret, load_or_create_secret_for};
pub use storage_guard::{StorageReservation, UploadStorage, MAX_CONCURRENT_UPLOADS};
pub use xet::XetService;
