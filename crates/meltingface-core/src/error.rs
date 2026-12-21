//! Hub error type and its mapping onto HTTP responses.
//!
//! Hugging Face clients key off both the status code and the `X-Error-Code`
//! header; the message is returned verbatim in `X-Error-Message` and in the
//! JSON body.

use http::StatusCode;

/// Errors that can be returned to a Hub client.
#[derive(Debug, thiserror::Error)]
pub enum HfError {
    /// The repository does not exist or is not visible to the caller.
    #[error("Repository not found.")]
    RepoNotFound,
    /// Like [`HfError::RepoNotFound`] for a caller who presented no credentials:
    /// status `401` (so a client may retry with a token) but still carrying
    /// `X-Error-Code: RepoNotFound`.
    ///
    /// `huggingface_hub` only remaps a bare 401 to `RepositoryNotFoundError`
    /// for `https://` endpoints, so the header is what makes `http://` work.
    #[error("Repository not found.")]
    RepoNotFoundAnonymous,
    /// The revision (branch, tag, sha) does not exist.
    #[error("Revision not found.")]
    RevisionNotFound,
    /// The requested path does not exist in the revision.
    #[error("Entry not found.")]
    EntryNotFound,
    /// The repository is gated and the caller has no access grant.
    #[error("You don't have access to this gated repository.")]
    GatedRepo,
    /// The repository has been disabled by the operator.
    #[error("Access to this resource is disabled.")]
    Disabled,
    /// Authentication is required or the credentials are invalid.
    #[error("Invalid credentials in Authorization header")]
    Unauthorized,
    /// Authenticated, but not allowed to perform the action.
    #[error("Permission denied.")]
    Forbidden,
    /// Malformed request.
    #[error("{0}")]
    BadRequest(String),
    /// Conflicting state, for example an existing repo or a concurrent commit.
    #[error("{0}")]
    Conflict(String),
    /// A conditional request failed (`parentCommit` mismatch).
    #[error("{0}")]
    PreconditionFailed(String),
    /// A namespace cannot store additional logical bytes.
    #[error("Namespace storage quota exceeded.")]
    QuotaExceeded,
    /// Local storage cannot safely fit another in-flight write.
    #[error("Insufficient server storage capacity.")]
    InsufficientStorage,
    /// Anything unexpected; the message is not shown to clients.
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

impl HfError {
    /// The right "repository missing or invisible" error for a caller:
    /// `401 RepoNotFound` when anonymous, `404 RepoNotFound` otherwise.
    pub fn repo_not_found(anonymous: bool) -> Self {
        if anonymous {
            Self::RepoNotFoundAnonymous
        } else {
            Self::RepoNotFound
        }
    }

    /// HTTP status for this error.
    pub fn status(&self) -> StatusCode {
        match self {
            Self::RepoNotFound | Self::RevisionNotFound | Self::EntryNotFound => {
                StatusCode::NOT_FOUND
            }
            Self::GatedRepo | Self::Disabled | Self::Forbidden => StatusCode::FORBIDDEN,
            Self::Unauthorized | Self::RepoNotFoundAnonymous => StatusCode::UNAUTHORIZED,
            Self::BadRequest(_) => StatusCode::BAD_REQUEST,
            Self::Conflict(_) => StatusCode::CONFLICT,
            Self::PreconditionFailed(_) => StatusCode::PRECONDITION_FAILED,
            Self::QuotaExceeded | Self::InsufficientStorage => StatusCode::INSUFFICIENT_STORAGE,
            Self::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    /// Value for the `X-Error-Code` response header, when the error has a
    /// stable Hugging Face code.
    pub fn code(&self) -> Option<&'static str> {
        match self {
            Self::RepoNotFound | Self::RepoNotFoundAnonymous => Some("RepoNotFound"),
            Self::RevisionNotFound => Some("RevisionNotFound"),
            Self::EntryNotFound => Some("EntryNotFound"),
            Self::GatedRepo => Some("GatedRepo"),
            Self::Disabled => Some("Disabled"),
            Self::Unauthorized => Some("Unauthorized"),
            Self::Forbidden => Some("Forbidden"),
            Self::BadRequest(_) => Some("BadRequest"),
            Self::Conflict(_) => Some("Conflict"),
            Self::PreconditionFailed(_) => Some("PreconditionFailed"),
            Self::QuotaExceeded => Some("StorageQuotaExceeded"),
            Self::InsufficientStorage => Some("InsufficientStorage"),
            Self::Internal(_) => None,
        }
    }

    /// Client-visible message. Internal errors are masked.
    pub fn message(&self) -> String {
        match self {
            Self::Internal(_) => "Internal error.".to_owned(),
            other => other.to_string(),
        }
    }
}

impl From<std::io::Error> for HfError {
    fn from(err: std::io::Error) -> Self {
        Self::Internal(err.into())
    }
}

impl From<serde_json::Error> for HfError {
    fn from(err: serde_json::Error) -> Self {
        Self::Internal(err.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_and_statuses() {
        let cases = [
            (HfError::RepoNotFound, StatusCode::NOT_FOUND, "RepoNotFound"),
            (
                HfError::RepoNotFoundAnonymous,
                StatusCode::UNAUTHORIZED,
                "RepoNotFound",
            ),
            (
                HfError::RevisionNotFound,
                StatusCode::NOT_FOUND,
                "RevisionNotFound",
            ),
            (
                HfError::EntryNotFound,
                StatusCode::NOT_FOUND,
                "EntryNotFound",
            ),
            (HfError::GatedRepo, StatusCode::FORBIDDEN, "GatedRepo"),
            (HfError::Disabled, StatusCode::FORBIDDEN, "Disabled"),
            (
                HfError::Unauthorized,
                StatusCode::UNAUTHORIZED,
                "Unauthorized",
            ),
            (HfError::Forbidden, StatusCode::FORBIDDEN, "Forbidden"),
        ];
        for (err, status, code) in cases {
            assert_eq!(err.status(), status, "{err:?}");
            assert_eq!(err.code(), Some(code), "{err:?}");
            assert!(!err.message().is_empty());
        }
    }

    #[test]
    fn repo_not_found_depends_on_credentials() {
        let anon = HfError::repo_not_found(true);
        assert_eq!(anon.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(anon.code(), Some("RepoNotFound"));
        assert_eq!(anon.message(), HfError::RepoNotFound.message());

        let authed = HfError::repo_not_found(false);
        assert_eq!(authed.status(), StatusCode::NOT_FOUND);
        assert_eq!(authed.code(), Some("RepoNotFound"));
    }

    #[test]
    fn request_errors() {
        assert_eq!(
            HfError::BadRequest("bad".into()).status(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            HfError::Conflict("conflict".into()).status(),
            StatusCode::CONFLICT
        );
        assert_eq!(
            HfError::PreconditionFailed("stale".into()).status(),
            StatusCode::PRECONDITION_FAILED
        );
        assert_eq!(HfError::BadRequest("bad".into()).message(), "bad");
    }

    #[test]
    fn client_visible_messages() {
        // huggingface_hub keys off these exact strings.
        assert_eq!(
            HfError::Disabled.message(),
            "Access to this resource is disabled."
        );
        assert_eq!(
            HfError::Unauthorized.message(),
            "Invalid credentials in Authorization header"
        );
    }

    #[test]
    fn internal_is_masked() {
        let err = HfError::Internal(anyhow::anyhow!("secret detail"));
        assert_eq!(err.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(err.code(), None);
        assert_eq!(err.message(), "Internal error.");
    }
}
