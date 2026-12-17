//! Repository identifiers and revisions.
//!
//! A repository is addressed either as `namespace/name` or, for legacy
//! canonical models (`gpt2`, `bert-base-uncased`), as a bare `name` that maps
//! to the reserved empty namespace.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// Maximum length of a single repo id segment (namespace or name).
pub const MAX_SEGMENT_LEN: usize = 96;

/// Kind of repository.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RepoType {
    /// A model repository.
    Model,
    /// A dataset repository.
    Dataset,
}

impl RepoType {
    /// Canonical lower-case name, also used in the database and config.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Model => "model",
            Self::Dataset => "dataset",
        }
    }

    /// Web URL prefix used before the repo id (`""` or `"datasets/"`).
    pub const fn url_prefix(self) -> &'static str {
        match self {
            Self::Model => "",
            Self::Dataset => "datasets/",
        }
    }

    /// Plural API segment (`models` or `datasets`).
    pub const fn api_segment(self) -> &'static str {
        match self {
            Self::Model => "models",
            Self::Dataset => "datasets",
        }
    }

    /// Parse the wire/config spelling, accepting the singular and plural forms.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "model" | "models" => Some(Self::Model),
            "dataset" | "datasets" => Some(Self::Dataset),
            _ => None,
        }
    }
}

impl fmt::Display for RepoType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A repository identifier: optional namespace plus name.
///
/// The namespace is `None` for legacy single-segment ids, which the rest of the
/// system maps onto a reserved empty namespace.
///
/// Serialized as its display string (`ns/name` or `name`); deserialization
/// validates.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct RepoId {
    namespace: Option<String>,
    name: String,
}

impl RepoId {
    /// Build a repo id, validating both segments.
    pub fn new(namespace: Option<String>, name: impl Into<String>) -> Result<Self, InvalidRepoId> {
        let name = name.into();
        validate_segment(&name)?;
        if let Some(ns) = namespace.as_deref() {
            validate_segment(ns)?;
        }
        Ok(Self { namespace, name })
    }

    /// Parse `namespace/name` or a legacy bare `name`.
    pub fn parse(value: &str) -> Result<Self, InvalidRepoId> {
        if value.is_empty() {
            return Err(InvalidRepoId::Empty);
        }
        let mut parts = value.split('/');
        let first = parts.next().unwrap_or_default();
        match (parts.next(), parts.next()) {
            (None, _) => Self::new(None, first),
            (Some(name), None) => Self::new(Some(first.to_owned()), name),
            (Some(_), Some(_)) => Err(InvalidRepoId::TooManySegments(value.to_owned())),
        }
    }

    /// Namespace segment, empty for legacy single-segment ids.
    pub fn namespace(&self) -> Option<&str> {
        self.namespace.as_deref()
    }

    /// Repository name segment.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// `true` when the id has no namespace (legacy canonical repo).
    pub fn is_legacy(&self) -> bool {
        self.namespace.is_none()
    }
}

impl fmt::Display for RepoId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.namespace {
            Some(ns) => write!(f, "{ns}/{}", self.name),
            None => f.write_str(&self.name),
        }
    }
}

impl From<RepoId> for String {
    fn from(id: RepoId) -> Self {
        id.to_string()
    }
}

impl TryFrom<String> for RepoId {
    type Error = InvalidRepoId;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(&value)
    }
}

impl FromStr for RepoId {
    type Err = InvalidRepoId;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

/// Validation failure for a repo id.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InvalidRepoId {
    /// The input was empty.
    #[error("repo id must not be empty")]
    Empty,
    /// A repo id has at most one `/`.
    #[error("repo id {0:?} has more than two segments")]
    TooManySegments(String),
    /// A segment is empty.
    #[error("repo id segment must not be empty")]
    EmptySegment,
    /// A segment violates the allowed character set or length.
    #[error("invalid repo id segment {0:?}: must match ^[A-Za-z0-9][A-Za-z0-9._-]{{0,95}}$")]
    InvalidSegment(String),
    /// Path traversal attempt.
    #[error("repo id segment must not be \"..\"")]
    ParentSegment,
    /// `.git` suffix is reserved for git transports.
    #[error("repo id name must not end with \".git\"")]
    GitSuffix,
}

/// Validate one repo id segment: `^[A-Za-z0-9][A-Za-z0-9._-]{0,95}$`, no `..`,
/// no `.git` suffix on names.
fn validate_segment(segment: &str) -> Result<(), InvalidRepoId> {
    if segment.is_empty() {
        return Err(InvalidRepoId::EmptySegment);
    }
    if segment == ".." {
        return Err(InvalidRepoId::ParentSegment);
    }
    let bytes = segment.as_bytes();
    if bytes.len() > MAX_SEGMENT_LEN {
        return Err(InvalidRepoId::InvalidSegment(segment.to_owned()));
    }
    if !bytes[0].is_ascii_alphanumeric()
        || !bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(InvalidRepoId::InvalidSegment(segment.to_owned()));
    }
    // Applied to namespaces too, which keeps route parsing unambiguous.
    if segment.len() >= 4 && segment[segment.len() - 4..].eq_ignore_ascii_case(".git") {
        return Err(InvalidRepoId::GitSuffix);
    }
    Ok(())
}

/// A git revision as it appears in the URL: branch, tag, full sha, or `refs/...`.
///
/// Percent-decoding is the caller's responsibility; this newtype only enforces
/// that the value is non-empty.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Revision(String);

impl Revision {
    /// Wrap a revision string.
    pub fn new(value: impl Into<String>) -> Result<Self, InvalidRepoId> {
        let value = value.into();
        if value.is_empty() {
            return Err(InvalidRepoId::EmptySegment);
        }
        Ok(Self(value))
    }

    /// The raw revision string.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// `true` when the revision looks like a full 40-character git sha.
    pub fn is_full_sha(&self) -> bool {
        self.0.len() == 40 && self.0.bytes().all(|b| b.is_ascii_hexdigit())
    }
}

impl fmt::Display for Revision {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for Revision {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl From<Revision> for String {
    fn from(rev: Revision) -> Self {
        rev.0
    }
}

impl TryFrom<String> for Revision {
    type Error = InvalidRepoId;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl FromStr for Revision {
    type Err = InvalidRepoId;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::new(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_namespaced() {
        let id = RepoId::parse("meta-llama/Llama-3").expect("valid id");
        assert_eq!(id.namespace(), Some("meta-llama"));
        assert_eq!(id.name(), "Llama-3");
        assert_eq!(id.to_string(), "meta-llama/Llama-3");
        assert!(!id.is_legacy());
    }

    #[test]
    fn parse_legacy() {
        let id = RepoId::parse("gpt2").expect("valid id");
        assert_eq!(id.namespace(), None);
        assert_eq!(id.name(), "gpt2");
        assert_eq!(id.to_string(), "gpt2");
        assert!(id.is_legacy());
    }

    #[test]
    fn reject_bad_ids() {
        for bad in [
            "",
            "/",
            "a/b/c",
            "/name",
            "ns/",
            "ns//name",
            "ns/..",
            "../name",
            "ns/name.git",
            "ns/name.GIT",
            "ns.git/name",
            "ns/na\u{e9}me",
            "ns/name\0",
            "ns\\name",
            "ns/name\n",
            "ns/.name",
            "ns/na me",
            "ns/na+me",
            "ns/na:me",
        ] {
            assert!(RepoId::parse(bad).is_err(), "{bad:?} should be rejected");
        }
    }

    #[test]
    fn serde_validates() {
        let id: RepoId = serde_json::from_str("\"acme/model\"").expect("valid");
        assert_eq!(serde_json::to_string(&id).expect("ser"), "\"acme/model\"");
        let legacy: RepoId = serde_json::from_str("\"gpt2\"").expect("valid");
        assert!(legacy.is_legacy());
        for bad in ["\"../x\"", "\"a/b/c\"", "\"\"", "\"ns/x.git\""] {
            assert!(serde_json::from_str::<RepoId>(bad).is_err(), "{bad}");
        }
        assert!(serde_json::from_str::<Revision>("\"\"").is_err());
        assert_eq!(
            serde_json::from_str::<Revision>("\"main\"")
                .expect("rev")
                .as_str(),
            "main"
        );
    }

    #[test]
    fn reject_long_segments() {
        let ok = "a".repeat(MAX_SEGMENT_LEN);
        assert!(RepoId::parse(&ok).is_ok());
        let too_long = "a".repeat(MAX_SEGMENT_LEN + 1);
        assert!(matches!(
            RepoId::parse(&too_long),
            Err(InvalidRepoId::InvalidSegment(_))
        ));
    }

    #[test]
    fn accept_dots_and_dashes() {
        RepoId::parse("user.name/repo-name_v1.2").expect("valid id");
    }

    #[test]
    fn repo_type_helpers() {
        assert_eq!(RepoType::Model.url_prefix(), "");
        assert_eq!(RepoType::Dataset.url_prefix(), "datasets/");
        assert_eq!(RepoType::Model.api_segment(), "models");
        assert_eq!(RepoType::Dataset.api_segment(), "datasets");
        assert_eq!(RepoType::parse("datasets"), Some(RepoType::Dataset));
        assert_eq!(RepoType::parse("model"), Some(RepoType::Model));
        assert_eq!(RepoType::parse("space"), None);
        assert_eq!(RepoType::Dataset.as_str(), "dataset");
    }

    #[test]
    fn revision_sha_detection() {
        let sha = Revision::new("0123456789abcdef0123456789abcdef01234567").expect("revision");
        assert!(sha.is_full_sha());
        assert!(!Revision::new("main").expect("revision").is_full_sha());
        assert!(!Revision::new("0123456789abcdef0123456789abcdef0123456")
            .expect("short")
            .is_full_sha());
        assert!(!Revision::new("refs/pr/1").expect("ref").is_full_sha());
        assert!(Revision::new("").is_err());
    }
}
