//! Error mapping helpers shared by the wrappers.

use meltingface_core::HfError;

/// Wrap a git library error as an internal error.
pub(crate) fn gix_error(err: impl std::fmt::Display) -> HfError {
    HfError::Internal(anyhow::anyhow!("git: {}", err))
}

/// Wrap a blocking task join error.
pub(crate) fn join_error(err: tokio::task::JoinError) -> HfError {
    HfError::Internal(anyhow::anyhow!("git task failed: {}", err))
}

/// Wrap a displayable error as an internal error with context.
pub(crate) fn internal(context: &str, err: impl std::fmt::Display) -> HfError {
    HfError::Internal(anyhow::anyhow!("{}: {}", context, err))
}
