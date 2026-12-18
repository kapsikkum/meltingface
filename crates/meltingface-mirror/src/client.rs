//! HTTP client for an upstream Hugging Face Hub.
//!
//! Design notes that matter for security and correctness:
//!
//! * Redirects are **not** followed by reqwest ([`reqwest::redirect::Policy::none`]).
//!   [`UpstreamClient::fetch`] implements the redirect loop itself so every hop
//!   can be checked against the async SSRF guard in
//!   [`UpstreamClient::check_target`] (a synchronous reqwest redirect policy
//!   cannot do DNS resolution).
//! * The bearer token is only attached when the request origin is the
//!   configured endpoint origin. That covers both cases we care about: HF LFS
//!   presigned URLs and the CDN hosts they redirect to are never sent the
//!   token. reqwest would also strip `Authorization` across hosts (documented
//!   on [`reqwest::redirect::Policy::custom`]); we keep the guarantee explicit
//!   rather than relying on it.
//! * Redirect targets must be `https`, unless the target origin is allowlisted
//!   verbatim (an operator may run an internal plain-HTTP mirror).
//! * DNS rebinding: [`UpstreamClient::check_target`] resolves before the
//!   request, but a hostile resolver could answer differently when reqwest
//!   resolves again. The client therefore installs [`GuardedResolver`], which
//!   refuses non-public addresses for every host that is not allowlisted *at
//!   connect time*, so the address that is checked is the address that is used.
//!   Proxies are disabled for the same reason (a proxy resolves on its own).
//! * Headers attached by the upstream to a presigned URL (LFS `action.header`)
//!   are only sent to the origin they were issued for, never to a redirect
//!   target on another origin.

use std::collections::HashSet;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use meltingface_core::{RepoId, RepoType, Revision};
use meltingface_store::Oid;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::header::{HeaderMap, ACCEPT, CONTENT_TYPE, LOCATION, RANGE, RETRY_AFTER};
use reqwest::{Response, StatusCode, Url};
use secrecy::ExposeSecret;
use serde::de::DeserializeOwned;

use crate::download::DownloadSource;
use crate::error::{MirrorError, MirrorResult};
use crate::net::{is_forbidden_ip, split_rel_path, Origin};
use crate::upstream::{LfsBatchItem, LfsBatchResponse, RepoInfo, UpstreamConfig};

/// Media type required by the Git LFS batch API.
pub const LFS_MIME: &str = "application/vnd.git-lfs+json";

/// Largest error body we keep when reporting an upstream failure.
const MAX_ERROR_BODY: usize = 2048;

/// Upstream Hub client.
#[derive(Clone, Debug)]
pub struct UpstreamClient {
    pub(crate) http: reqwest::Client,
    cfg: UpstreamConfig,
}

impl UpstreamClient {
    /// Build a client from a validated config.
    pub fn new(cfg: UpstreamConfig) -> MirrorResult<Self> {
        cfg.validate()?;
        let trusted_hosts = cfg
            .allowlist
            .iter()
            .map(|origin| origin.host().to_owned())
            .collect();
        let http = reqwest::Client::builder()
            .user_agent(cfg.user_agent.clone())
            .connect_timeout(cfg.connect_timeout)
            .read_timeout(cfg.read_timeout)
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .dns_resolver(Arc::new(GuardedResolver { trusted_hosts }))
            .build()?;
        Ok(Self { http, cfg })
    }

    /// The configuration this client was built from.
    pub fn config(&self) -> &UpstreamConfig {
        &self.cfg
    }

    /// Endpoint base URL.
    pub fn base_url(&self) -> &Url {
        &self.cfg.base_url
    }

    // ------------------------------------------------------------------ URLs

    /// Repo file-path segments: `datasets/` prefix, namespace, name.
    ///
    /// `RepoType::url_prefix()` (`datasets/`) and `RepoType::api_segment()`
    /// (`datasets`) agree, so the same segments build both file and API paths;
    /// the `/api` prefix is added by [`Self::api_url`].
    fn repo_segments(ty: RepoType, repo: &RepoId) -> Vec<String> {
        let mut segments = Vec::with_capacity(3);
        if ty == RepoType::Dataset {
            segments.push("datasets".to_owned());
        }
        if let Some(namespace) = repo.namespace() {
            segments.push(namespace.to_owned());
        }
        segments.push(repo.name().to_owned());
        segments
    }

    /// Resolve path segments against the endpoint base URL.
    ///
    /// Every segment is percent-encoded by the `url` crate, so a revision such
    /// as `refs/pr/1` becomes `refs%2Fpr%2F1`, exactly like the upstream
    /// clients send it.
    pub(crate) fn url_for(&self, segments: &[String]) -> MirrorResult<Url> {
        let mut url = self.cfg.base_url.clone();
        {
            let mut path = url.path_segments_mut().map_err(|_| {
                MirrorError::Config(format!(
                    "upstream endpoint {} cannot carry a path",
                    self.cfg.base_url
                ))
            })?;
            path.pop_if_empty();
            for segment in segments {
                path.push(segment);
            }
        }
        Ok(url)
    }

    /// `{endpoint}/{prefix}{repo}` — the browsable repo URL, which is also the
    /// git smart-HTTP remote HF accepts (with or without `.git`).
    pub fn repo_url(&self, ty: RepoType, repo: &RepoId) -> MirrorResult<Url> {
        self.url_for(&Self::repo_segments(ty, repo))
    }

    /// `{endpoint}/{prefix}{repo}.git`.
    pub fn git_url(&self, ty: RepoType, repo: &RepoId) -> MirrorResult<Url> {
        let mut segments = Self::repo_segments(ty, repo);
        let name = segments.pop().expect("repo segments always include a name");
        segments.push(format!("{name}.git"));
        self.url_for(&segments)
    }

    /// `{endpoint}/{prefix}{repo}/resolve/{revision}/{path}`.
    pub fn resolve_url(
        &self,
        ty: RepoType,
        repo: &RepoId,
        revision: &str,
        path: &str,
    ) -> MirrorResult<Url> {
        let mut segments = Self::repo_segments(ty, repo);
        segments.push("resolve".to_owned());
        segments.push(revision.to_owned());
        segments.extend(split_rel_path(path)?);
        self.url_for(&segments)
    }

    /// `{endpoint}/api/{models|datasets}/{repo}/...`.
    pub fn api_url(&self, ty: RepoType, repo: &RepoId, tail: &[&str]) -> MirrorResult<Url> {
        let mut segments = vec!["api".to_owned()];
        if ty == RepoType::Model {
            segments.push("models".to_owned());
        }
        segments.extend(Self::repo_segments(ty, repo));
        segments.extend(tail.iter().map(|segment| (*segment).to_owned()));
        self.url_for(&segments)
    }

    /// `{endpoint}/{prefix}{repo}.git/info/lfs/objects/batch`.
    pub fn lfs_batch_url(&self, ty: RepoType, repo: &RepoId) -> MirrorResult<Url> {
        let mut segments = Self::repo_segments(ty, repo);
        let name = segments.pop().expect("repo segments always include a name");
        segments.push(format!("{name}.git"));
        for tail in ["info", "lfs", "objects", "batch"] {
            segments.push(tail.to_owned());
        }
        self.url_for(&segments)
    }

    // ------------------------------------------------------------- API calls

    /// Fetch repo metadata at `revision`.
    pub async fn repo_info(
        &self,
        ty: RepoType,
        repo: &RepoId,
        revision: &Revision,
    ) -> MirrorResult<RepoInfo> {
        let url = self.api_url(ty, repo, &["revision", revision.as_str()])?;
        let response = self.fetch(&url, &[], None, true).await?;
        self.decode(url, response).await
    }

    /// Download batch for LFS objects.
    ///
    /// The batch request succeeding does not mean every object is available:
    /// per-object failures come back in [`LfsBatchItem::error`] and are
    /// reported per entry, so the caller can fall back to a resolve URL for
    /// exactly those objects.
    pub async fn lfs_batch_download(
        &self,
        ty: RepoType,
        repo: &RepoId,
        objects: &[(Oid, u64)],
    ) -> MirrorResult<LfsBatchResponse> {
        let url = self.lfs_batch_url(ty, repo)?;
        let body = serde_json::json!({
            "operation": "download",
            "transfers": ["basic"],
            "objects": objects
                .iter()
                .map(|(oid, size)| serde_json::json!({ "oid": oid.as_str(), "size": size }))
                .collect::<Vec<_>>(),
            "hash_algo": "sha256",
        });
        let mut request = self
            .http
            .post(url.clone())
            .header(ACCEPT, LFS_MIME)
            .header(CONTENT_TYPE, LFS_MIME)
            .json(&body);
        if let Some(token) = &self.cfg.token {
            request = request.bearer_auth(token.expose_secret());
        }
        let response = request.send().await?;
        self.decode(url, response).await
    }

    /// Convert one batch entry into a download source.
    ///
    /// Preference order: presigned `download` action, then `fallback` (the
    /// resolve URL built by the caller). A per-object LFS error is *not* fatal
    /// when a fallback exists; it is only reported when there is nothing else
    /// to try.
    pub fn batch_item_source(
        &self,
        item: &LfsBatchItem,
        fallback: Option<DownloadSource>,
    ) -> MirrorResult<DownloadSource> {
        if let Some(error) = &item.error {
            return fallback.ok_or_else(|| MirrorError::LfsObject {
                oid: item.oid.clone(),
                code: error.code,
                message: error.message.clone(),
            });
        }
        let Some(action) = item.download() else {
            return fallback.ok_or_else(|| MirrorError::LfsObject {
                oid: item.oid.clone(),
                code: 0,
                message: "no download action in batch response".to_owned(),
            });
        };
        let url = Url::parse(&action.href).map_err(|err| MirrorError::Decode {
            message: format!("invalid LFS href {:?}: {err}", action.href),
        })?;
        let headers = action
            .header
            .iter()
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
        Ok(DownloadSource::new(url, "lfs-batch")
            .with_headers(headers)
            .with_authorized(item.authenticated))
    }

    // --------------------------------------------------------- HTTP plumbing

    /// GET `url`, following redirects manually.
    ///
    /// `authorized` allows the upstream token to be attached, which only
    /// happens while the hop origin is the endpoint origin.
    pub async fn fetch(
        &self,
        url: &Url,
        headers: &[(String, String)],
        range_start: Option<u64>,
        authorized: bool,
    ) -> MirrorResult<Response> {
        let mut current = url.clone();
        let mut hops = 0usize;
        let issued_for = Origin::from_url(url);

        // The first hop may already be off-endpoint (an LFS presigned URL on a
        // CDN host), so it gets the same treatment as a redirect target.
        self.check_target(&current).await?;

        loop {
            let mut request = self.http.get(current.clone());
            if issued_for
                .as_ref()
                .is_some_and(|origin| origin.matches(&current))
            {
                for (name, value) in headers {
                    request = request.header(name.as_str(), value.as_str());
                }
            }
            if let Some(start) = range_start {
                request = request.header(RANGE, format!("bytes={start}-"));
            }
            if authorized && self.cfg.is_base_origin(&current) {
                if let Some(token) = &self.cfg.token {
                    request = request.bearer_auth(token.expose_secret());
                }
            }

            let response = request.send().await?;
            if !response.status().is_redirection() {
                return Ok(response);
            }

            hops += 1;
            if hops > self.cfg.max_redirects {
                return Err(MirrorError::TooManyRedirects {
                    url: url.to_string(),
                    limit: self.cfg.max_redirects,
                });
            }

            let location = response
                .headers()
                .get(LOCATION)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned);
            let Some(location) = location else {
                return Err(error_from_response(&current, response).await);
            };

            let next = current.join(&location).map_err(|err| MirrorError::Decode {
                message: format!("invalid redirect location {location:?}: {err}"),
            })?;
            self.check_target(&next).await?;
            current = next;
        }
    }

    /// SSRF gate for a request target: the initial URL of a download or any
    /// redirect hop.
    ///
    /// Allowlisted origins are taken at face value (the operator picked them).
    /// Everything else must be `https` and must resolve exclusively to public
    /// addresses.
    pub async fn check_target(&self, to: &Url) -> MirrorResult<()> {
        if self.cfg.allows(to) {
            return Ok(());
        }
        if to.scheme() != "https" {
            return Err(MirrorError::RedirectBlocked {
                url: to.to_string(),
                reason: format!("scheme {:?} is not https", to.scheme()),
            });
        }
        let port = to.port_or_known_default().unwrap_or(443);
        let host = match to.host() {
            Some(url::Host::Ipv4(ip)) => return check_ip(to, IpAddr::V4(ip)),
            Some(url::Host::Ipv6(ip)) => return check_ip(to, IpAddr::V6(ip)),
            Some(url::Host::Domain(domain)) => domain,
            None => {
                return Err(MirrorError::RedirectBlocked {
                    url: to.to_string(),
                    reason: "redirect target has no host".to_owned(),
                });
            }
        };

        let addrs =
            resolve_public(host, port)
                .await
                .map_err(|err| MirrorError::RedirectBlocked {
                    url: to.to_string(),
                    reason: err.to_string(),
                })?;
        debug_assert!(!addrs.is_empty());
        Ok(())
    }

    /// Decode a JSON body, mapping upstream statuses onto typed errors.
    async fn decode<T: DeserializeOwned>(&self, url: Url, response: Response) -> MirrorResult<T> {
        if !response.status().is_success() {
            return Err(error_from_response(&url, response).await);
        }
        let bytes = response.bytes().await?;
        serde_json::from_slice(&bytes).map_err(|err| MirrorError::Decode {
            message: format!("{url}: {err}"),
        })
    }
}

/// Resolve `host` and fail unless every address is public.
async fn resolve_public(host: &str, port: u16) -> std::io::Result<Vec<SocketAddr>> {
    let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host, port)).await?.collect();
    if addrs.is_empty() {
        return Err(std::io::Error::other(format!("{host} did not resolve")));
    }
    if let Some(bad) = addrs.iter().find(|addr| is_forbidden_ip(addr.ip())) {
        return Err(std::io::Error::other(format!(
            "{host} resolves to non-public address {}",
            bad.ip()
        )));
    }
    Ok(addrs)
}

/// DNS resolver used by the HTTP client: hosts that are not allowlisted must
/// resolve exclusively to public addresses, checked at connect time.
struct GuardedResolver {
    trusted_hosts: HashSet<String>,
}

impl Resolve for GuardedResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str().to_owned();
        let trusted = self.trusted_hosts.contains(&host.to_ascii_lowercase());
        Box::pin(async move {
            let addrs: Vec<SocketAddr> = if trusted {
                tokio::net::lookup_host((host.as_str(), 0)).await?.collect()
            } else {
                resolve_public(&host, 0).await?
            };
            let addrs: Addrs = Box::new(addrs.into_iter());
            Ok(addrs)
        })
    }
}

fn check_ip(url: &Url, ip: IpAddr) -> MirrorResult<()> {
    if is_forbidden_ip(ip) {
        Err(MirrorError::RedirectBlocked {
            url: url.to_string(),
            reason: format!("{ip} is a private, loopback, link-local, or reserved address"),
        })
    } else {
        Ok(())
    }
}

/// Build the typed error for a non-success upstream response.
pub(crate) async fn error_from_response(url: &Url, response: Response) -> MirrorError {
    let status = response.status();
    let retry_after = retry_after(response.headers());
    let body = response.text().await.unwrap_or_default();
    let target = url.to_string();
    match status {
        StatusCode::UNAUTHORIZED => MirrorError::Unauthorized { url: target },
        StatusCode::FORBIDDEN => MirrorError::Gated { url: target },
        StatusCode::NOT_FOUND => MirrorError::NotFound { url: target },
        StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE => {
            MirrorError::RateLimited {
                url: target,
                retry_after,
            }
        }
        _ => MirrorError::Status {
            url: target,
            status,
            body: truncate(&body, MAX_ERROR_BODY),
        },
    }
}

/// `Retry-After` in delta-seconds form. The HTTP-date form is ignored; callers
/// fall back to exponential backoff.
pub(crate) fn retry_after(headers: &HeaderMap) -> Option<Duration> {
    let raw = headers.get(RETRY_AFTER)?.to_str().ok()?.trim();
    let seconds: u64 = raw.parse().ok()?;
    Some(Duration::from_secs(seconds.min(3600)))
}

pub(crate) fn truncate(text: &str, max: usize) -> String {
    if text.len() <= max {
        return text.to_owned();
    }
    let mut end = max;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &text[..end])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn client() -> UpstreamClient {
        UpstreamClient::new(UpstreamConfig::huggingface()).expect("client")
    }

    #[test]
    fn builds_api_and_file_urls() {
        let client = client();
        let model = RepoId::parse("acme/tiny").expect("repo");
        let dataset = RepoId::parse("acme/data").expect("repo");
        let legacy = RepoId::parse("gpt2").expect("repo");

        assert_eq!(
            client
                .api_url(RepoType::Model, &model, &["revision", "main"])
                .expect("url")
                .as_str(),
            "https://huggingface.co/api/models/acme/tiny/revision/main"
        );
        assert_eq!(
            client
                .api_url(RepoType::Dataset, &dataset, &["revision", "main"])
                .expect("url")
                .as_str(),
            "https://huggingface.co/api/datasets/acme/data/revision/main"
        );
        assert_eq!(
            client
                .repo_url(RepoType::Model, &legacy)
                .expect("url")
                .as_str(),
            "https://huggingface.co/gpt2"
        );
        assert_eq!(
            client
                .git_url(RepoType::Dataset, &dataset)
                .expect("url")
                .as_str(),
            "https://huggingface.co/datasets/acme/data.git"
        );
        assert_eq!(
            client
                .lfs_batch_url(RepoType::Model, &model)
                .expect("url")
                .as_str(),
            "https://huggingface.co/acme/tiny.git/info/lfs/objects/batch"
        );
        assert_eq!(
            client
                .resolve_url(
                    RepoType::Model,
                    &model,
                    "0123456789abcdef0123456789abcdef01234567",
                    "sub dir/model.safetensors"
                )
                .expect("url")
                .as_str(),
            "https://huggingface.co/acme/tiny/resolve/\
             0123456789abcdef0123456789abcdef01234567/sub%20dir/model.safetensors"
        );
    }

    #[test]
    fn revision_slashes_are_encoded() {
        let client = client();
        let model = RepoId::parse("acme/tiny").expect("repo");
        let url = client
            .api_url(RepoType::Model, &model, &["revision", "refs/pr/1"])
            .expect("url");
        assert!(url.as_str().ends_with("revision/refs%2Fpr%2F1"), "{url}");
    }

    #[test]
    fn base_path_prefix_is_preserved() {
        let cfg = UpstreamConfig::with_allowlist(
            "https://hub.example.com/melt",
            &["https://hub.example.com"],
        )
        .expect("config");
        let client = UpstreamClient::new(cfg).expect("client");
        let model = RepoId::parse("acme/tiny").expect("repo");
        assert_eq!(
            client
                .api_url(RepoType::Model, &model, &["revision", "main"])
                .expect("url")
                .as_str(),
            "https://hub.example.com/melt/api/models/acme/tiny/revision/main"
        );
    }

    #[test]
    fn error_truncation_is_utf8_safe() {
        let text = "é".repeat(10);
        let truncated = truncate(&text, 3);
        assert!(truncated.ends_with('…'));
        assert_eq!(truncated.chars().count(), 2);
    }

    #[tokio::test]
    async fn repo_info_is_fetched_from_the_revision_endpoint() {
        use std::sync::Arc;

        use crate::testutil::{serve, Mock};

        let mock = Arc::new(Mock::new(vec![0u8; 4]));
        let addr = serve(mock.clone()).await;
        let endpoint = format!("http://{addr}");
        let cfg = UpstreamConfig::with_allowlist(&endpoint, &[endpoint.as_str()]).expect("config");
        let client = UpstreamClient::new(cfg).expect("client");
        let repo = RepoId::parse("acme/tiny").expect("repo");
        let revision = Revision::new("main").expect("revision");

        let info = client
            .repo_info(RepoType::Model, &repo, &revision)
            .await
            .expect("repo info");
        assert_eq!(
            info.commit_sha(),
            Some("0123456789abcdef0123456789abcdef01234567")
        );
        assert_eq!(info.siblings.len(), 1);
        assert_eq!(info.siblings[0].rfilename, "config.json");
        assert!(!info.gated.is_gated());

        let request = mock.requests().into_iter().next().expect("request");
        assert_eq!(
            request.path, "/api/models/acme/tiny/revision/main",
            "unexpected path"
        );
        assert_eq!(request.method, "GET");
    }

    #[tokio::test]
    async fn check_target_blocks_non_public_literals() {
        let client = client();
        for bad in [
            "https://127.0.0.1/x",
            "https://[::1]/x",
            "https://[::ffff:127.0.0.1]/x",
            "https://[::ffff:7f00:1]/x",
            "https://0.0.0.0/x",
            "https://224.0.0.1/x",
            "https://[ff02::1]/x",
            "https://100.64.0.1/x",
            "https://[fc00::1]/x",
            "https://[fe80::1]/x",
            "https://169.254.169.254/latest/meta-data",
            "https://2130706433/x",
            "https://0x7f.1/x",
            "http://8.8.8.8/x",
        ] {
            let url = Url::parse(bad).expect("url");
            let error = client.check_target(&url).await.expect_err(bad);
            assert!(
                matches!(error, MirrorError::RedirectBlocked { .. }),
                "{bad}: {error:?}"
            );
        }
        client
            .check_target(&Url::parse("https://8.8.8.8/x").expect("url"))
            .await
            .expect("public literal");
        client
            .check_target(&Url::parse("https://huggingface.co/x").expect("url"))
            .await
            .expect("allowlisted origin needs no DNS");
    }

    #[tokio::test]
    async fn names_resolving_to_loopback_are_blocked() {
        let client = client();
        let url = Url::parse("https://localhost/x").expect("url");
        let error = client.check_target(&url).await.expect_err("localhost");
        assert!(
            matches!(error, MirrorError::RedirectBlocked { .. }),
            "{error:?}"
        );
        assert!(resolve_public("localhost", 443).await.is_err());
    }

    #[tokio::test]
    async fn token_is_not_sent_across_a_redirect_to_another_origin() {
        use std::sync::Arc;

        use crate::testutil::{serve, Mock};

        let first = Arc::new(Mock::new(vec![1u8; 16]));
        let second = Arc::new(Mock::new(vec![1u8; 16]));
        let first_addr = serve(first.clone()).await;
        let second_addr = serve(second.clone()).await;
        first.set_redirect(format!("http://{second_addr}/cdn/x"));

        let endpoint = format!("http://{first_addr}");
        let other = format!("http://{second_addr}");
        let cfg = UpstreamConfig::with_allowlist(&endpoint, &[endpoint.as_str(), other.as_str()])
            .expect("config")
            .with_token(Some(secrecy::SecretString::from("hf_tok".to_owned())));
        let client = UpstreamClient::new(cfg).expect("client");
        let response = client
            .fetch(&first.url("/redirect"), &[], None, true)
            .await
            .expect("fetch");
        assert!(response.status().is_success());

        assert_eq!(
            first.requests()[0].authorization.as_deref(),
            Some("Bearer hf_tok")
        );
        assert_eq!(second.requests()[0].authorization, None);
    }
}
