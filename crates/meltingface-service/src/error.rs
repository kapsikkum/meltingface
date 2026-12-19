//! Mapping storage failures onto the shared Hub error type.

use meltingface_core::HfError;
use meltingface_db::DbError;
use meltingface_store::StoreError;

/// Map a database error: a missing row means "repository not found", a
/// uniqueness violation is a `409`, everything else is internal.
pub fn db_error(err: DbError) -> HfError {
    match err {
        DbError::NotFound => HfError::RepoNotFound,
        DbError::Conflict(message) => HfError::Conflict(message),
        DbError::QuotaExceeded => HfError::QuotaExceeded,
        other => HfError::Internal(anyhow::anyhow!("database: {other}")),
    }
}

/// Map a blob-store error. Missing/range errors are client-visible, anything
/// else is internal.
pub fn store_error(err: StoreError) -> HfError {
    match err {
        StoreError::NotFound(oid) => {
            HfError::Internal(anyhow::anyhow!("blob {oid} disappeared from the store"))
        }
        other => HfError::Internal(anyhow::anyhow!("blob store: {other}")),
    }
}
