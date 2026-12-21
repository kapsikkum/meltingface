//! Upstream side of mirroring: Hub HTTP client, LFS downloader, filters,
//! planner, disk guard, and the `git` subprocess helpers.
//!
//! Scope: this crate implements everything needed to talk to an upstream Hub
//! and get its data into local storage with commit shas identical to upstream.
//! The job table, scheduler, and engine wiring live elsewhere; the sync engine
//! is expected to combine:
//!
//! 1. [`UpstreamClient::repo_info`] for the cheap "did anything change?" check,
//! 2. [`git_mirror_fetch`] to pull refs into `refs/mirror-staging/*`,
//! 3. a tree walk over the staging tips (via `meltingface-git`) to collect LFS
//!    pointers,
//! 4. [`plan_sync`] with a [`MirrorFilter`] to compute the wanted set,
//! 5. [`check_free_space`] before starting,
//! 6. [`Downloader`] per object (LFS batch action first, resolve URL fallback),
//! 7. [`promote_staging`] once every wanted object is in the blob store.
//!
//! Security-relevant behaviour (see `net`): the endpoint must be allowlisted by
//! exact `scheme://host:port`, redirects must stay on `https` unless the target
//! origin is allowlisted, redirect targets that resolve to private or reserved
//! addresses are refused, and the upstream token is only ever sent to the
//! configured endpoint origin — never to an LFS CDN host.

pub mod bandwidth;
pub mod client;
pub mod disk;
pub mod download;
pub mod error;
pub mod filter;
pub mod git;
mod metadata;
pub mod net;
pub mod plan;
pub mod upstream;

pub use metadata::SEARCH_LIMIT;

#[cfg(test)]
mod testutil;

pub use bandwidth::TokenBucket;
pub use client::UpstreamClient;
pub use disk::{allocation_space, check_free_space, free_space, total_space};
pub use download::{
    download_to_store, hash_file, DownloadReport, DownloadSource, Downloader, ProgressFn,
    RetryPolicy,
};
pub use error::{MirrorError, MirrorResult};
pub use filter::MirrorFilter;
pub use git::{
    git_mirror_fetch, git_mirror_fetch_with, import_selected_objects, promote_staging,
    promote_staging_with, publish_selected_refs, rev_parse, upstream_head, GitFetchOptions,
    GitFetchReport, PromoteReport, DEFAULT_REFSPECS, STAGING_HEADS, STAGING_PREFIX, STAGING_TAGS,
};
pub use net::{is_forbidden_ip, Origin};
pub use plan::{plan_sync, SyncPlan, WantedObject};
pub use upstream::{
    Gated, LfsBatchError, LfsBatchItem, LfsBatchResponse, LfsDownloadAction, RepoInfo, RepoSibling,
    SiblingLfs, UpstreamConfig,
};
