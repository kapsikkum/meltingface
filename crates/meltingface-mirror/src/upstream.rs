//! Upstream endpoint configuration and Hub API wire types.
//!
//! [`UpstreamConfig`] is the security-relevant part: it pins the endpoint, the
//! allowlist, the token, and the timeouts. The rest of the module mirrors the
//! JSON shapes of `GET /api/{models,datasets}/{repo}/revision/{rev}` and
//! `POST /{repo}.git/info/lfs/objects/batch` closely enough that unknown
//! fields are ignored and missing optional fields default.

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use reqwest::Url;
use secrecy::SecretString;
use serde::Deserialize;

use crate::error::{MirrorError, MirrorResult};
use crate::net::Origin;

/// Endpoints mirrors may talk to unless the operator says otherwise.
pub const DEFAULT_ALLOWLIST: &[&str] = &["https://huggingface.co"];

/// Default endpoint.
pub const DEFAULT_ENDPOINT: &str = "https://huggingface.co";

/// Default redirect limit.
pub const DEFAULT_MAX_REDIRECTS: usize = 5;

/// Default TCP/TLS connect timeout.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// Default per-read timeout (not a total request timeout: downloads are long).
pub const DEFAULT_READ_TIMEOUT: Duration = Duration::from_secs(120);

/// Default total deadline for bounded metadata calls (`repo_info`, LFS batch).
pub const DEFAULT_METADATA_TIMEOUT: Duration = Duration::from_secs(5);

/// User agent sent with every upstream request.
pub const DEFAULT_USER_AGENT: &str = concat!("meltingface/", env!("CARGO_PKG_VERSION"));

/// Everything needed to build an [`crate::client::UpstreamClient`].
///
/// The token is a [`SecretString`]: it is redacted from `Debug` and only
/// exposed when a request is actually signed.
#[derive(Clone)]
pub struct UpstreamConfig {
    /// Endpoint base URL, for example `https://huggingface.co`.
    ///
    /// A path prefix is preserved, which lets a mirror target another
    /// HF-compatible hub mounted under a subpath.
    pub base_url: Url,
    /// Origins that may be contacted. The endpoint's own origin must be here.
    pub allowlist: Vec<Origin>,
    /// Upstream access token, if any.
    pub token: Option<SecretString>,
    /// `User-Agent` header value.
    pub user_agent: String,
    /// Connect timeout.
    pub connect_timeout: Duration,
    /// Read timeout (time between bytes, not for the whole body).
    pub read_timeout: Duration,
    /// Total deadline for metadata reads and LFS batch requests.
    pub metadata_timeout: Duration,
    /// Maximum redirects to follow per request.
    pub max_redirects: usize,
}

impl Default for UpstreamConfig {
    fn default() -> Self {
        Self::huggingface()
    }
}

impl fmt::Debug for UpstreamConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UpstreamConfig")
            .field("base_url", &crate::error::redact_url(&self.base_url))
            .field("allowlist", &self.allowlist)
            .field(
                "token",
                &self
                    .token
                    .as_ref()
                    .map(|_| "<redacted>")
                    .unwrap_or("<none>"),
            )
            .field("user_agent", &self.user_agent)
            .field("connect_timeout", &self.connect_timeout)
            .field("read_timeout", &self.read_timeout)
            .field("metadata_timeout", &self.metadata_timeout)
            .field("max_redirects", &self.max_redirects)
            .finish()
    }
}

impl UpstreamConfig {
    /// huggingface.co with the default allowlist.
    pub fn huggingface() -> Self {
        Self::with_allowlist(DEFAULT_ENDPOINT, DEFAULT_ALLOWLIST)
            .expect("the default endpoint is allowlisted")
    }

    /// Build a config for `base_url`, accepting only the default allowlist.
    pub fn new(base_url: impl AsRef<str>) -> MirrorResult<Self> {
        Self::with_allowlist(base_url, DEFAULT_ALLOWLIST)
    }

    /// Build a config for `base_url` with an explicit allowlist.
    ///
    /// Fails with [`MirrorError::EndpointNotAllowed`] when the endpoint origin
    /// is not in `allowlist`, which is the SSRF gate for mirror creation.
    pub fn with_allowlist(base_url: impl AsRef<str>, allowlist: &[&str]) -> MirrorResult<Self> {
        let raw = base_url.as_ref();
        let base_url = Url::parse(raw).map_err(|err| {
            MirrorError::Config(format!(
                "invalid upstream endpoint {:?}: {err}",
                crate::error::redact_url_text(raw)
            ))
        })?;
        let allowlist = allowlist
            .iter()
            .map(|entry| Origin::parse(entry))
            .collect::<MirrorResult<Vec<_>>>()?;
        let cfg = Self {
            base_url,
            allowlist,
            token: None,
            user_agent: DEFAULT_USER_AGENT.to_owned(),
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            read_timeout: DEFAULT_READ_TIMEOUT,
            metadata_timeout: DEFAULT_METADATA_TIMEOUT,
            max_redirects: DEFAULT_MAX_REDIRECTS,
        };
        cfg.validate()?;
        Ok(cfg)
    }

    /// Attach an upstream token.
    #[must_use]
    pub fn with_token(mut self, token: Option<SecretString>) -> Self {
        self.token = token;
        self
    }

    /// Override the user agent.
    #[must_use]
    pub fn with_user_agent(mut self, user_agent: impl Into<String>) -> Self {
        self.user_agent = user_agent.into();
        self
    }

    /// Override connect and read timeouts.
    ///
    /// The total metadata deadline is also clamped to a shorter read timeout so
    /// a tightening of the per-read limit never leaves metadata unbounded.
    #[must_use]
    pub fn with_timeouts(mut self, connect_timeout: Duration, read_timeout: Duration) -> Self {
        self.connect_timeout = connect_timeout;
        self.read_timeout = read_timeout;
        self.metadata_timeout = self.metadata_timeout.min(read_timeout);
        self
    }

    /// Override the total deadline for bounded metadata calls.
    #[must_use]
    pub fn with_metadata_timeout(mut self, metadata_timeout: Duration) -> Self {
        self.metadata_timeout = metadata_timeout;
        self
    }

    /// Override the redirect limit.
    #[must_use]
    pub fn with_max_redirects(mut self, max_redirects: usize) -> Self {
        self.max_redirects = max_redirects;
        self
    }

    /// Extend the allowlist, keeping the endpoint allowed.
    pub fn with_extra_allowlist(mut self, extra: &[&str]) -> MirrorResult<Self> {
        for entry in extra {
            self.allowlist.push(Origin::parse(entry)?);
        }
        self.validate()?;
        Ok(self)
    }

    /// Origin of the endpoint.
    pub fn base_origin(&self) -> MirrorResult<Origin> {
        Origin::from_url(&self.base_url).ok_or_else(|| {
            MirrorError::Config(format!(
                "upstream endpoint {} has no usable origin",
                self.base_url
            ))
        })
    }

    /// Check that the endpoint origin is allowlisted and the base URL cannot
    /// carry credentials or query values into request URLs, argv, or logs.
    pub fn validate(&self) -> MirrorResult<()> {
        if !self.base_url.username().is_empty()
            || self.base_url.password().is_some()
            || self.base_url.query().is_some()
            || self.base_url.fragment().is_some()
        {
            return Err(MirrorError::Config(
                "upstream endpoint must not contain credentials, a query, or a fragment".into(),
            ));
        }
        let origin = self.base_origin()?;
        if self.allowlist.contains(&origin) {
            Ok(())
        } else {
            Err(MirrorError::EndpointNotAllowed {
                endpoint: origin.to_string(),
            })
        }
    }

    /// Whether `url`'s origin is allowlisted.
    pub fn allows(&self, url: &Url) -> bool {
        self.allowlist.iter().any(|origin| origin.matches(url))
    }

    /// Whether `url` points at the configured endpoint.
    pub fn is_base_origin(&self, url: &Url) -> bool {
        Origin::from_url(&self.base_url).is_some_and(|base| base.matches(url))
    }
}

/// Gating state of an upstream repository.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Gated {
    /// Public, downloadable without a token.
    #[default]
    No,
    /// Gated, but the terms are accepted automatically.
    Auto,
    /// Gated, a human must be granted access.
    Manual,
    /// Some value we do not know.
    Other,
}

impl Gated {
    /// Whether the repository is gated at all.
    pub fn is_gated(self) -> bool {
        !matches!(self, Self::No)
    }
}

impl<'de> Deserialize<'de> for Gated {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Wire {
            Bool(bool),
            Text(String),
        }

        Ok(match Option::<Wire>::deserialize(deserializer)? {
            None | Some(Wire::Bool(false)) => Self::No,
            Some(Wire::Bool(true)) => Self::Manual,
            Some(Wire::Text(text)) => match text.as_str() {
                "auto" => Self::Auto,
                "manual" => Self::Manual,
                "false" | "" => Self::No,
                _ => Self::Other,
            },
        })
    }
}

/// Response of `GET /api/{models,datasets}/{repo}/revision/{rev}`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct RepoInfo {
    /// Canonical repo id (`namespace/name`).
    #[serde(default)]
    pub id: Option<String>,
    /// Commit sha the revision resolved to.
    #[serde(default)]
    pub sha: Option<String>,
    /// Files at that commit.
    #[serde(default)]
    pub siblings: Vec<RepoSibling>,
    /// Whether the upstream repo is private.
    #[serde(default)]
    pub private: bool,
    /// Gating state.
    #[serde(default)]
    pub gated: Gated,
    /// Whether the upstream repo has been disabled.
    #[serde(default)]
    pub disabled: bool,
    /// Parsed model card front matter.
    #[serde(default, rename = "cardData")]
    pub card_data: Option<serde_json::Value>,
    /// Tags from the model card.
    #[serde(default)]
    pub tags: Vec<String>,
    /// Last modification time, RFC 3339.
    #[serde(default, rename = "lastModified")]
    pub last_modified: Option<String>,
    /// Creation time, RFC 3339.
    #[serde(default, rename = "createdAt")]
    pub created_at: Option<String>,
    /// Owner namespace.
    #[serde(default)]
    pub author: Option<String>,
    /// Download counter, when requested.
    #[serde(default)]
    pub downloads: Option<u64>,
    /// Like counter.
    #[serde(default)]
    pub likes: Option<u64>,
    /// Library name from the model card.
    #[serde(default)]
    pub library_name: Option<String>,
    /// Pipeline tag from the model card.
    #[serde(default)]
    pub pipeline_tag: Option<String>,
}

impl RepoInfo {
    /// The resolved commit sha, if the upstream reported one.
    pub fn commit_sha(&self) -> Option<&str> {
        self.sha.as_deref()
    }
}

/// One file in [`RepoInfo::siblings`].
#[derive(Debug, Clone, Deserialize)]
pub struct RepoSibling {
    /// Repo-relative path.
    pub rfilename: String,
    /// Size in bytes (only with `?blobs=true` / `expand`).
    #[serde(default)]
    pub size: Option<u64>,
    /// Git blob id.
    #[serde(default, rename = "blobId")]
    pub blob_id: Option<String>,
    /// LFS metadata when the file is stored in LFS.
    #[serde(default)]
    pub lfs: Option<SiblingLfs>,
}

/// LFS fields of a sibling entry.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct SiblingLfs {
    /// sha256 of the content.
    #[serde(default)]
    pub oid: Option<String>,
    /// Content size.
    #[serde(default)]
    pub size: Option<u64>,
    /// Size of the pointer blob in git.
    #[serde(default, rename = "pointerSize")]
    pub pointer_size: Option<u64>,
}

/// `POST /{prefix}{repo}.git/info/lfs/objects/batch` response.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct LfsBatchResponse {
    /// Transfer adapter the upstream chose (`basic`).
    #[serde(default)]
    pub transfer: Option<String>,
    /// One entry per requested object, in request order.
    #[serde(default)]
    pub objects: Vec<LfsBatchItem>,
}

/// One object of an LFS batch response.
#[derive(Debug, Clone, Deserialize)]
pub struct LfsBatchItem {
    /// sha256 of the content.
    pub oid: String,
    /// Content size.
    pub size: u64,
    /// Whether the upstream considers the request authenticated.
    #[serde(default)]
    pub authenticated: bool,
    /// Actions for the requested operation.
    #[serde(default)]
    pub actions: Option<LfsActions>,
    /// Per-object failure; the batch request itself still succeeded.
    #[serde(default)]
    pub error: Option<LfsBatchError>,
}

impl LfsBatchItem {
    /// The `download` action, if the upstream provided one.
    pub fn download(&self) -> Option<&LfsDownloadAction> {
        self.actions
            .as_ref()
            .and_then(|actions| actions.download.as_ref())
    }
}

/// Action map of an LFS batch object.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct LfsActions {
    /// `download` action for a download batch.
    #[serde(default)]
    pub download: Option<LfsDownloadAction>,
}

/// Presigned download action.
#[derive(Debug, Clone, Deserialize)]
pub struct LfsDownloadAction {
    /// Absolute URL (may be a CDN host different from the endpoint).
    pub href: String,
    /// Headers that must accompany the request to `href`.
    #[serde(default)]
    pub header: BTreeMap<String, String>,
    /// Relative lifetime in seconds.
    #[serde(default)]
    pub expires_in: Option<u64>,
    /// Absolute expiry, RFC 3339.
    #[serde(default)]
    pub expires_at: Option<String>,
}

/// Per-object LFS failure.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct LfsBatchError {
    /// LFS error code.
    #[serde(default)]
    pub code: i64,
    /// Human readable message.
    #[serde(default)]
    pub message: String,
}

#[cfg(test)]
mod tests {
    use secrecy::ExposeSecret;

    use super::*;

    #[test]
    fn config_validates_endpoint_against_allowlist() {
        let cfg = UpstreamConfig::huggingface();
        assert_eq!(
            cfg.base_origin().expect("origin").to_string(),
            "https://huggingface.co:443"
        );
        let url = Url::parse("https://huggingface.co/api/models/gpt2").expect("url");
        assert!(cfg.allows(&url));
        assert!(cfg.is_base_origin(&url));

        let err = UpstreamConfig::new("http://127.0.0.1:8080").expect_err("not allowlisted");
        assert!(
            matches!(err, MirrorError::EndpointNotAllowed { .. }),
            "{err:?}"
        );

        let cfg =
            UpstreamConfig::with_allowlist("http://127.0.0.1:8080", &["http://127.0.0.1:8080"])
                .expect("explicit allowlist");
        assert!(cfg.allows(&Url::parse("http://127.0.0.1:8080/x").expect("url")));
        assert!(!cfg.allows(&Url::parse("http://127.0.0.1:9090/x").expect("url")));
    }

    #[test]
    fn extra_allowlist_keeps_endpoint_valid() {
        let cfg = UpstreamConfig::huggingface()
            .with_extra_allowlist(&["https://cdn-lfs.huggingface.co"])
            .expect("extra entry");
        assert!(cfg.allows(&Url::parse("https://cdn-lfs.huggingface.co/x").expect("url")));
        assert_eq!(cfg.allowlist.len(), 2);
    }

    #[test]
    fn token_is_redacted_and_usable() {
        let cfg = UpstreamConfig::huggingface()
            .with_token(Some(SecretString::from("hf_secret".to_owned())));
        let debug = format!("{cfg:?}");
        assert!(!debug.contains("hf_secret"), "{debug}");
        assert!(debug.contains("<redacted>"));
        assert_eq!(
            cfg.token.as_ref().expect("token").expose_secret(),
            "hf_secret"
        );
    }

    #[test]
    fn repo_info_parses_hf_shape() {
        let json = r#"{
            "id": "acme/tiny",
            "sha": "0123456789abcdef0123456789abcdef01234567",
            "private": false,
            "gated": "manual",
            "disabled": false,
            "author": "acme",
            "lastModified": "2024-01-01T00:00:00.000Z",
            "downloads": 12,
            "likes": 3,
            "tags": ["text-classification"],
            "library_name": "transformers",
            "pipeline_tag": "text-classification",
            "cardData": {"license": "mit"},
            "siblings": [
                {"rfilename": "config.json"},
                {"rfilename": "model.safetensors", "lfs": {"oid": "ab", "size": 7, "pointerSize": 130}}
            ]
        }"#;
        let info: RepoInfo = serde_json::from_str(json).expect("repo info");
        assert_eq!(
            info.commit_sha(),
            Some("0123456789abcdef0123456789abcdef01234567")
        );
        assert_eq!(info.gated, Gated::Manual);
        assert!(info.gated.is_gated());
        assert_eq!(info.siblings.len(), 2);
        assert_eq!(info.siblings[1].rfilename, "model.safetensors");
        assert_eq!(
            info.siblings[1].lfs.as_ref().expect("lfs").oid.as_deref(),
            Some("ab")
        );
        assert_eq!(info.downloads, Some(12));
    }

    #[test]
    fn gated_accepts_bool_and_string() {
        for (json, expected) in [
            ("false", Gated::No),
            ("true", Gated::Manual),
            ("\"auto\"", Gated::Auto),
            ("\"manual\"", Gated::Manual),
            ("\"weird\"", Gated::Other),
            ("null", Gated::No),
        ] {
            let gated: Gated = serde_json::from_str(json).expect("gated");
            assert_eq!(gated, expected, "{json}");
        }
        let info: RepoInfo = serde_json::from_str("{}").expect("empty repo info");
        assert_eq!(info.gated, Gated::No);
    }

    #[test]
    fn batch_response_parses_actions_and_errors() {
        let json = r#"{
            "transfer": "basic",
            "objects": [
                {
                    "oid": "8f0b5be5e0f9c1f2a3b4c5d6e7f8091a2b3c4d5e6f708192a3b4c5d6e7f8091a",
                    "size": 10,
                    "authenticated": true,
                    "actions": {
                        "download": {
                            "href": "https://cdn.example/blob?sig=1",
                            "header": {"Authorization": "Signed x"},
                            "expires_in": 3600
                        }
                    }
                },
                {
                    "oid": "aa0b5be5e0f9c1f2a3b4c5d6e7f8091a2b3c4d5e6f708192a3b4c5d6e7f8091a",
                    "size": 11,
                    "error": {"code": 404, "message": "Object does not exist"}
                }
            ]
        }"#;
        let resp: LfsBatchResponse = serde_json::from_str(json).expect("batch");
        assert_eq!(resp.transfer.as_deref(), Some("basic"));
        assert_eq!(resp.objects.len(), 2);
        let action = resp.objects[0].download().expect("action");
        assert_eq!(action.href, "https://cdn.example/blob?sig=1");
        assert_eq!(action.expires_in, Some(3600));
        assert_eq!(
            action.header.get("Authorization").map(String::as_str),
            Some("Signed x")
        );
        assert!(resp.objects[1].download().is_none());
        assert_eq!(
            resp.objects[1].error.as_ref().expect("error").message,
            "Object does not exist"
        );
    }
}
