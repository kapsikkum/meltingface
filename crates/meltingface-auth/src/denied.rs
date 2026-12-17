//! Authorization failures and their HTTP mapping.

use http::StatusCode;
use meltingface_core::HfError;

/// Why an authorization check failed.
///
/// The distinction that matters most is [`AuthDenied::NotFound`]: a private repo
/// must look exactly like a missing one, and Hugging Face answers `401` for
/// anonymous callers (so a token can be tried) versus `404` for logged-in ones.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AuthDenied {
    /// The repo does not exist, or the caller may not know it exists.
    #[error("repository not found")]
    NotFound {
        /// `true` when no credentials were presented.
        anonymous: bool,
    },
    /// No credentials, or credentials that do not permit anything at all.
    #[error("authentication required")]
    Unauthorized,
    /// Authenticated, but the grant is too weak for the action.
    #[error("permission denied")]
    Forbidden,
    /// The repo is gated and the caller has no explicit grant.
    #[error("access to this gated repository requires a grant")]
    Gated,
    /// The operator disabled the repo.
    #[error("access to this resource is disabled")]
    Disabled,
    /// The authorization backend (database) failed. Details are logged, never
    /// returned to the client.
    #[error("authorization check failed")]
    Internal,
}

/// Result of an authorization check.
pub type AuthResult = Result<(), AuthDenied>;

impl AuthDenied {
    /// The `RepoNotFound` variant appropriate for an actor: `401` for anonymous
    /// callers, `404` for authenticated ones.
    pub fn not_found(anonymous: bool) -> Self {
        Self::NotFound { anonymous }
    }

    /// HTTP status this failure maps onto.
    pub fn status(&self) -> StatusCode {
        match self {
            Self::NotFound { anonymous: true } => StatusCode::UNAUTHORIZED,
            Self::NotFound { anonymous: false } => StatusCode::NOT_FOUND,
            Self::Unauthorized => StatusCode::UNAUTHORIZED,
            Self::Forbidden | Self::Gated | Self::Disabled => StatusCode::FORBIDDEN,
            Self::Internal => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    /// `true` when callers should get a `RepoNotFound`-shaped response.
    pub fn is_not_found(&self) -> bool {
        matches!(self, Self::NotFound { .. })
    }

    /// Convert into the shared error type used by the API and web layers.
    ///
    /// Note: `meltingface-core` has no "401 with `RepoNotFound`" variant, so an
    /// anonymous private-repo miss becomes [`HfError::Unauthorized`] (status
    /// `401`), which keeps the existence-leak rule and is still mapped by
    /// huggingface_hub onto `RepositoryNotFoundError`.
    pub fn into_hf_error(self) -> HfError {
        match self {
            Self::NotFound { anonymous: true } => HfError::Unauthorized,
            Self::NotFound { anonymous: false } => HfError::RepoNotFound,
            Self::Unauthorized => HfError::Unauthorized,
            Self::Forbidden => HfError::Forbidden,
            Self::Gated => HfError::GatedRepo,
            Self::Disabled => HfError::Disabled,
            Self::Internal => HfError::Internal(anyhow::anyhow!("authorization backend error")),
        }
    }
}

impl From<AuthDenied> for HfError {
    fn from(denied: AuthDenied) -> Self {
        denied.into_hf_error()
    }
}
