//! sqlx models, migrations, and queries for meltingface.
//!
//! [`Db`] uses a single-connection pool for foreground writes and a small read
//! pool that can run concurrently under WAL. Best-effort activity writes have a
//! separate connection that does not wait on SQLite locks. Queries use the sqlx
//! *runtime* API, not compile-time checked macros, so the crate builds without
//! a live database or offline query data.
//!
//! Functions are grouped by domain in sibling modules but exposed as inherent
//! methods on [`Db`], e.g. [`Db::create_user`], [`Db::claim_next_job`].

use std::str::FromStr;
use std::time::Duration;

use sqlx::migrate::Migrator;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{Connection, SqlitePool};

mod activity;
mod admin;
mod audit;
mod catalog;
mod collaborators;
mod error;
mod follows;
mod jobs;
mod lfs;
mod mirrors;
mod namespaces;
mod orgs;
mod quotas;
mod repos;
mod search;
mod time;
mod tokens;
mod users;

pub use activity::{
    utc_day, RepoActivity, RepoActivityDay, ACTIVITY_RETENTION_DAYS, ACTIVITY_WINDOW_DAYS,
    SECONDS_PER_DAY,
};
pub use admin::{AdminCounts, AdminJobRow, AdminStorage, ADMIN_JOB_KIND_MAX_BYTES};
pub use audit::AuditEntry;
pub use catalog::{
    CatalogFacets, CatalogFilter, CatalogPage, CatalogSort, FacetCount, MAX_FACET_FILTERS,
    MAX_FACET_VALUE_BYTES,
};
pub use collaborators::Collaborator;
pub use error::{DbError, Result};
pub use follows::FollowUser;
pub use jobs::{Job, JobState, DEFAULT_LEASE, DEFAULT_MAX_ATTEMPTS};
pub use lfs::{LfsObject, RepoLfsUsage};
pub use mirrors::{Mirror, NewMirror};
pub use namespaces::{Namespace, NamespaceKind};
pub use orgs::{Org, OrgMember, OrgRole};
pub use quotas::{QuotaObject, QuotaPublication, QuotaUsage, ReservationFinish};
pub use repos::{
    CardMeta, NewRepo, Repo, RepoFilter, RepoSort, RepoViewer, DEFAULT_LIMIT, MAX_LIMIT,
};
pub use search::{escape_fts_query, fts_terms, has_search_terms};
pub use time::now;
pub use tokens::{Token, TokenWithUser, LAST_USED_THROTTLE};
pub use users::User;

/// Embedded migrations, run automatically by [`Db::connect`].
///
/// The path is relative to `crates/meltingface-db/`, so this points at the
/// workspace-level `migrations/` directory.
pub static MIGRATOR: Migrator = sqlx::migrate!("../../migrations");

/// Open handle to the database.
#[derive(Debug, Clone)]
pub struct Db {
    write: SqlitePool,
    read: SqlitePool,
    activity: Option<SqlitePool>,
}

impl Db {
    /// Connect to `url` (a `sqlite://path` URL), creating the file if needed and
    /// applying migrations.
    ///
    /// Reads use WAL with `synchronous=NORMAL`; foreign keys are enforced on
    /// every connection and a 5 s busy timeout absorbs short write bursts.
    pub async fn connect(url: &str) -> Result<Self> {
        let options = SqliteConnectOptions::from_str(url)?
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(5));

        // SQLite allows exactly one writer; serialising writes through one
        // connection removes SQLITE_BUSY between our own tasks.
        let write = SqlitePoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_secs(30))
            .connect_with(options.clone())
            .await?;

        let read = SqlitePoolOptions::new()
            .max_connections(8)
            .acquire_timeout(Duration::from_secs(30))
            .connect_with(options.clone())
            .await?;

        MIGRATOR.run(&write).await?;

        // A busy activity transaction must not hold the connection used for
        // foreground writes or wait out its five-second SQLite busy timeout.
        let activity = SqlitePoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_millis(250))
            .connect_lazy_with(options.busy_timeout(Duration::ZERO));
        Ok(Self {
            write,
            read,
            activity: Some(activity),
        })
    }

    /// Open an **existing** database read-only, without creating it or running
    /// migrations.
    ///
    /// Read a live WAL database without taking the migration lock or allowing
    /// any mutation. The admission hook uses `connect_live_for_push` instead
    /// because it must reserve capacity before opening the publication gate.
    pub async fn connect_live_read_only(url: &str) -> Result<Self> {
        let options = SqliteConnectOptions::from_str(url)?
            .create_if_missing(false)
            .read_only(true)
            .immutable(false)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(5));

        let read = SqlitePoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_secs(5))
            .connect_with(options)
            .await?;
        // Both halves share the same read-only pool: no write is ever attempted.
        Ok(Self {
            write: read.clone(),
            read,
            activity: None,
        })
    }

    /// Open the existing server database for the Git quota hook, without
    /// creating the file or attempting migrations from the child process.
    pub async fn connect_live_for_push(url: &str) -> Result<Self> {
        let options = SqliteConnectOptions::from_str(url)?
            .create_if_missing(false)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(5));
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_secs(5))
            .connect_with(options)
            .await?;
        Ok(Self {
            write: pool.clone(),
            read: pool,
            activity: None,
        })
    }

    /// The single-connection write pool.
    pub fn write_pool(&self) -> &SqlitePool {
        &self.write
    }

    /// The read pool.
    pub fn read_pool(&self) -> &SqlitePool {
        &self.read
    }

    /// Close the pools, waiting for in-flight queries.
    pub async fn close(&self) {
        if let Some(activity) = &self.activity {
            activity.close().await;
        }
        self.read.close().await;
        // Keep a standalone connection alive until the pool (including any
        // returned connections) closes. Its explicitly awaited close gives
        // SQLite a chance to checkpoint and remove WAL sidecars before exit.
        let final_connection = self.write.acquire().await.ok().map(|conn| conn.detach());
        self.write.close().await;
        if let Some(conn) = final_connection {
            let _ = conn.close().await;
        }
    }

    /// Open a checked, offline database file without migrations or sidecars.
    /// Callers must exclude writers and reject uncheckpointed sidecars first.
    pub async fn connect_read_only(path: &std::path::Path) -> Result<Self> {
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(false)
            .read_only(true)
            .immutable(true)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(5));

        let read = SqlitePoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_secs(30))
            .connect_with(options)
            .await?;
        Ok(Self {
            write: read.clone(),
            read,
            activity: None,
        })
    }

    /// Round-trip a trivial query; used by health checks and tests.
    pub async fn ping(&self) -> Result<()> {
        sqlx::query("SELECT 1").execute(&self.read).await?;
        Ok(())
    }
}

/// Convenience for tests and callers that build a URL from a path.
pub fn sqlite_url(path: impl AsRef<std::path::Path>) -> String {
    format!("sqlite://{}", path.as_ref().display())
}
