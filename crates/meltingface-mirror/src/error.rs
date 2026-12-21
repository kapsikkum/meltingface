//! Errors raised by the upstream mirroring client.
//!
//! Everything that can go wrong while talking to an upstream Hub, walking
//! staging refs, or moving bytes into the blob store funnels through
//! [`MirrorError`]. The variants carry just enough structure for the sync
//! engine to decide between "retry", "fall back to another source", and
//! "give up", which is what [`MirrorError::is_retryable`] and
//! [`MirrorError::retry_after`] expose.

use std::time::Duration;

use meltingface_store::{Oid, StoreError};
use reqwest::{StatusCode, Url};

/// Convenience alias for fallible mirror operations.
pub type MirrorResult<T> = Result<T, MirrorError>;

/// Failure while mirroring from an upstream Hub.
#[derive(Debug, thiserror::Error)]
pub enum MirrorError {
    /// The configured endpoint origin is not in the upstream allowlist.
    #[error("upstream endpoint {endpoint} is not in the allowlist")]
    EndpointNotAllowed {
        /// Offending origin, rendered as `scheme://host:port`.
        endpoint: String,
    },

    /// The mirror configuration (or a request built from it) is invalid.
    #[error("invalid mirror configuration: {0}")]
    Config(String),

    /// A redirect pointed somewhere we refuse to go (SSRF guard).
    #[error("refusing to follow redirect to {url}: {reason}")]
    RedirectBlocked {
        /// Redirect target.
        url: String,
        /// Why it was rejected.
        reason: String,
    },

    /// The redirect chain exceeded the configured limit.
    #[error("more than {limit} redirects while fetching {url}")]
    TooManyRedirects {
        /// Original request URL.
        url: String,
        /// Configured limit.
        limit: usize,
    },

    /// Transport-level failure (DNS, TLS, connection reset, timeout, ...).
    /// The reqwest URL is stripped in [`From<reqwest::Error>`] so presigned
    /// query strings and credentials never reach logs or stored job errors.
    #[error("HTTP transport error: {0}")]
    Transport(reqwest::Error),

    /// Non-success status that has no more specific meaning.
    #[error("upstream {url} returned status {status}")]
    Status {
        /// Request URL.
        url: String,
        /// Response status.
        status: StatusCode,
    },

    /// Rate limited (429) or temporarily unavailable (503).
    #[error("upstream {url} is rate limited")]
    RateLimited {
        /// Request URL.
        url: String,
        /// Parsed `Retry-After` (seconds form only).
        retry_after: Option<Duration>,
    },

    /// The upstream rejected the token (401).
    #[error("upstream {url} rejected our credentials")]
    Unauthorized {
        /// Request URL.
        url: String,
    },

    /// The upstream repo is gated and the token has no access (403).
    #[error("upstream {url} is gated and the token has no access")]
    Gated {
        /// Request URL.
        url: String,
    },

    /// The upstream repo or path does not exist (404).
    #[error("upstream {url} does not exist")]
    NotFound {
        /// Request URL.
        url: String,
    },

    /// The upstream response could not be parsed, or a URL could not be built.
    #[error("malformed upstream response: {message}")]
    Decode {
        /// What went wrong.
        message: String,
    },

    /// A per-object error inside an LFS batch response.
    #[error("LFS batch entry for {oid} failed: {code} {message}")]
    LfsObject {
        /// Object id reported by the upstream.
        oid: Oid,
        /// LFS error code.
        code: i64,
        /// LFS error message.
        message: String,
    },

    /// A retryable problem that is not an HTTP status (short read, oversize
    /// response, server-side range reset, ...).
    #[error("transient download error: {0}")]
    Transient(String),

    /// Downloaded bytes hash to a different oid than the pointer declared.
    #[error("hash mismatch: expected {expected}, got {actual}")]
    HashMismatch {
        /// Oid from the pointer.
        expected: Oid,
        /// Oid of the bytes actually received.
        actual: Oid,
    },

    /// Every source and every attempt failed.
    #[error("download failed after {attempts} attempt(s): {last}")]
    DownloadFailed {
        /// Number of attempts made.
        attempts: u32,
        /// Last error, rendered.
        last: String,
    },

    /// The disk-space guard refused to start.
    #[error(
        "not enough free space in {dir}: need {needed} bytes plus {reserve} reserve, \
         only {free} bytes available"
    )]
    InsufficientSpace {
        /// Directory that was checked.
        dir: String,
        /// Bytes required by the download.
        needed: u64,
        /// Configured reserve.
        reserve: u64,
        /// Bytes available at check time.
        free: u64,
    },

    /// A `git` subprocess failed or timed out.
    #[error("git {op} failed: {message}")]
    Git {
        /// Subcommand name (`fetch`, `init`, `update-ref`, ...).
        op: &'static str,
        /// Exit status and captured output.
        message: String,
    },

    /// Blob store failure.
    #[error(transparent)]
    Store(#[from] StoreError),

    /// Filesystem failure outside the blob store (part files, temp dirs).
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

impl From<reqwest::Error> for MirrorError {
    fn from(err: reqwest::Error) -> Self {
        Self::Transport(err.without_url())
    }
}

/// Render only the origin for logs and errors. Signed URLs can carry secrets
/// in path segments as well as in userinfo, query strings or fragments.
pub(crate) fn redact_url(url: &Url) -> String {
    if matches!(url.scheme(), "http" | "https") {
        url.origin().ascii_serialization()
    } else {
        "upstream URL".into()
    }
}

impl MirrorError {
    /// Whether the sync engine should retry the same source.
    ///
    /// Hash mismatches, bad credentials, and missing files are never retried:
    /// repeating them only wastes time. Transport failures, 5xx, 408, 429 and
    /// explicit [`MirrorError::Transient`] errors are.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Transport(_) | Self::Transient(_) | Self::RateLimited { .. } => true,
            Self::Status { status, .. } => {
                status.is_server_error() || *status == StatusCode::REQUEST_TIMEOUT
            }
            _ => false,
        }
    }

    /// `Retry-After` hint from the upstream, when it sent one.
    pub fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::RateLimited { retry_after, .. } => *retry_after,
            _ => None,
        }
    }

    /// Whether this error means "no point talking to this source again"
    /// (404, gated, unauthorized, malformed body).
    pub fn is_source_fatal(&self) -> bool {
        matches!(
            self,
            Self::NotFound { .. }
                | Self::Gated { .. }
                | Self::Unauthorized { .. }
                | Self::LfsObject { .. }
                | Self::Decode { .. }
                | Self::RedirectBlocked { .. }
        )
    }
}
