//! Admin overview: bounded database totals for the hub dashboard.

use askama::Template;
use axum::response::Response;
use meltingface_db::{AdminCounts, AdminStorage};
use meltingface_service::db_error;

use crate::views::{render, size, Context, WebError};
use crate::WebState;

#[derive(Template)]
#[template(path = "admin-overview.html")]
struct Overview {
    ctx: Context,
    counts: CountsView,
    storage: StorageView,
}

struct CountsView {
    users: i64,
    admins: i64,
    disabled_users: i64,
    orgs: i64,
    models: i64,
    datasets: i64,
    mirrors: i64,
    mirrors_pending: i64,
    mirrors_syncing: i64,
    mirrors_ready: i64,
    mirrors_error: i64,
    mirrors_paused: i64,
    jobs_total: i64,
    jobs_queued: i64,
    jobs_running: i64,
    jobs_done: i64,
    jobs_failed: i64,
}

impl From<AdminCounts> for CountsView {
    fn from(counts: AdminCounts) -> Self {
        let jobs_total = counts
            .jobs_queued
            .saturating_add(counts.jobs_running)
            .saturating_add(counts.jobs_done)
            .saturating_add(counts.jobs_failed);
        Self {
            users: counts.users,
            admins: counts.admins,
            disabled_users: counts.disabled_users,
            orgs: counts.orgs,
            models: counts.models,
            datasets: counts.datasets,
            mirrors: counts.mirrors,
            mirrors_pending: counts.mirrors_pending,
            mirrors_syncing: counts.mirrors_syncing,
            mirrors_ready: counts.mirrors_ready,
            mirrors_error: counts.mirrors_error,
            mirrors_paused: counts.mirrors_paused,
            jobs_total,
            jobs_queued: counts.jobs_queued,
            jobs_running: counts.jobs_running,
            jobs_done: counts.jobs_done,
            jobs_failed: counts.jobs_failed,
        }
    }
}

struct StorageView {
    logical_bytes: String,
    logical_objects: i64,
    reserved_bytes: String,
    indexed_bytes: String,
    indexed_objects: i64,
    backend: &'static str,
}

impl StorageView {
    fn new(storage: AdminStorage, s3: bool) -> Self {
        Self {
            logical_bytes: size(storage.logical_lfs_bytes.max(0) as u64),
            logical_objects: storage.logical_lfs_objects,
            reserved_bytes: size(storage.reserved_lfs_bytes.max(0) as u64),
            indexed_bytes: size(storage.indexed_lfs_bytes.max(0) as u64),
            indexed_objects: storage.indexed_lfs_objects,
            backend: if s3 {
                "S3-compatible LFS store"
            } else {
                "Local filesystem LFS store"
            },
        }
    }
}

pub(crate) async fn page(state: &WebState, ctx: Context) -> Result<Response, WebError> {
    ctx.require_admin()?;
    let hub = &state.app.hub;
    let (counts, storage) =
        tokio::try_join!(hub.db.admin_counts(), hub.db.admin_storage()).map_err(db_error)?;
    render(Overview {
        ctx: ctx.titled("Admin: Overview"),
        counts: counts.into(),
        storage: StorageView::new(storage, hub.cfg.lfs_s3.is_some()),
    })
}
