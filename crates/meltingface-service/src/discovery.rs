//! Read-only browsing of operator-configured upstreams.

use meltingface_core::{HfError, RepoId, RepoType};
use meltingface_mirror::{MirrorError, UpstreamClient};
use url::Url;

use crate::{mirror, Hub};

pub use meltingface_mirror::SEARCH_LIMIT;

/// Safe status for display. Never includes response bodies, URLs or credentials.
#[derive(Debug, PartialEq, Eq)]
pub enum Unavailable {
    Offline,
    RateLimited(Option<u64>),
    AccessDenied,
    Missing,
    InvalidMetadata,
    InvalidEndpoint,
}

impl From<MirrorError> for Unavailable {
    fn from(error: MirrorError) -> Self {
        match error {
            MirrorError::RateLimited { retry_after, .. } => {
                Self::RateLimited(retry_after.map(|time| time.as_secs()))
            }
            MirrorError::Unauthorized { .. } | MirrorError::Gated { .. } => Self::AccessDenied,
            MirrorError::NotFound { .. } => Self::Missing,
            MirrorError::Decode { .. } => Self::InvalidMetadata,
            MirrorError::EndpointNotAllowed { .. } | MirrorError::Config(_) => {
                Self::InvalidEndpoint
            }
            _ => Self::Offline,
        }
    }
}

fn parse_endpoint(value: &str) -> Option<Url> {
    let url = Url::parse(value).ok()?;
    (matches!(url.scheme(), "http" | "https")
        && url.has_host()
        && url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none())
    .then_some(url)
}

/// Endpoint base URLs suitable for display and exact selection, not arbitrary origins.
pub fn configured_endpoints(hub: &Hub) -> Vec<&str> {
    let mut seen = std::collections::HashSet::new();
    hub.cfg
        .upstream_allowlist
        .iter()
        .map(String::as_str)
        .filter(|&endpoint| parse_endpoint(endpoint).is_some() && seen.insert(endpoint))
        .collect()
}

pub(crate) fn client(
    hub: &Hub,
    endpoint: &str,
    stored_token_ref: Option<&str>,
) -> Result<UpstreamClient, Unavailable> {
    let endpoint = parse_endpoint(endpoint).ok_or(Unavailable::InvalidEndpoint)?;
    let config = mirror::upstream_config(hub, endpoint.as_str(), stored_token_ref)
        .map_err(|_| Unavailable::InvalidEndpoint)?;
    UpstreamClient::new(config).map_err(Unavailable::from)
}

/// Results for one repository type; the other type can succeed independently.
pub struct SearchGroup {
    pub kind: RepoType,
    pub result: Result<Vec<RepoId>, Unavailable>,
}

/// Search a single configured endpoint. No credential reference is accepted.
pub async fn search_public(
    hub: &Hub,
    endpoint: &str,
    kind: Option<RepoType>,
    text: &str,
    tag: &str,
) -> Result<Vec<SearchGroup>, HfError> {
    if !configured_endpoints(hub).contains(&endpoint) {
        return Err(HfError::BadRequest(
            "Select a configured upstream endpoint.".into(),
        ));
    }
    let client = client(hub, endpoint, None);
    let run = |kind| {
        let client = &client;
        async move {
            SearchGroup {
                kind,
                result: match client {
                    Ok(client) => client
                        .search_public(kind, text, tag)
                        .await
                        .map_err(Unavailable::from),
                    Err(_) => Err(Unavailable::InvalidEndpoint),
                },
            }
        }
    };
    Ok(match kind {
        Some(kind) => vec![run(kind).await],
        None => {
            let (models, datasets) = tokio::join!(run(RepoType::Model), run(RepoType::Dataset));
            vec![models, datasets]
        }
    })
}
