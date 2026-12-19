//! Database error type.

/// Result alias used throughout the crate.
pub type Result<T, E = DbError> = std::result::Result<T, E>;

/// Everything that can go wrong in the store.
#[derive(Debug, thiserror::Error)]
pub enum DbError {
    /// Any error reported by the driver.
    #[error("database error: {0}")]
    Sqlx(#[from] sqlx::Error),
    /// Migration application failed.
    #[error("migration error: {0}")]
    Migrate(#[from] sqlx::migrate::MigrateError),
    /// A row the caller required is missing.
    #[error("row not found")]
    NotFound,
    /// A unique constraint (or other conflict) was violated.
    #[error("conflict: {0}")]
    Conflict(String),
    /// A value could not be encoded for storage.
    #[error("invalid value: {0}")]
    Invalid(String),
    /// The namespace cannot take on new logical storage.
    #[error("Namespace storage quota exceeded.")]
    QuotaExceeded,
}

impl DbError {
    /// `true` for unique-constraint violations, which callers usually map onto
    /// `409 Conflict` / `RepoNotFound`-style responses.
    pub fn is_unique_violation(&self) -> bool {
        match self {
            Self::Sqlx(sqlx::Error::Database(db)) => db.is_unique_violation(),
            _ => false,
        }
    }

    /// Turn a unique violation into [`DbError::Conflict`], passing anything else
    /// through unchanged.
    pub fn unique_conflict(err: sqlx::Error, what: &str) -> Self {
        match &err {
            sqlx::Error::Database(db) if db.is_unique_violation() => {
                Self::Conflict(what.to_owned())
            }
            _ => Self::Sqlx(err),
        }
    }

    /// `true` when the row was not found.
    pub fn is_not_found(&self) -> bool {
        matches!(self, Self::NotFound)
    }
}

impl From<serde_json::Error> for DbError {
    fn from(err: serde_json::Error) -> Self {
        Self::Invalid(format!("json: {err}"))
    }
}

impl From<std::str::Utf8Error> for DbError {
    fn from(err: std::str::Utf8Error) -> Self {
        Self::Invalid(format!("utf8: {err}"))
    }
}
