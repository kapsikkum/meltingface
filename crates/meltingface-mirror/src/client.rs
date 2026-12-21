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
use crate::error::{redact_secret, redact_url, redact_url_text, MirrorError, MirrorResult};
use crate::net::{is_forbidden_ip, split_rel_path, Origin};
use crate::upstream::{LfsBatchItem, LfsBatchResponse, RepoInfo, UpstreamConfig};

/// Media type required by the Git LFS batch API.
pub const LFS_MIME: &str = "application/vnd.git-lfs+json";

/// Largest error body we keep when reporting an upstream failure.
pub const MAX_ERROR_BODY: usize = 2048;
/// Largest successful `repo_info` response body accepted.
pub const MAX_REPO_INFO_BODY: usize = 8 * 1024 * 1024;
/// Largest successful LFS batch response body accepted.
pub const MAX_LFS_BATCH_BODY: usize = 8 * 1024 * 1024;
/// Deadline for consuming an error response body (the metadata call itself has
/// its own total deadline).
const ERROR_BODY_TIMEOUT: Duration = Duration::from_secs(5);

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
    ///
    /// Bounded by the configured total metadata deadline and a response body
    /// cap, including error responses.
    pub async fn repo_info(
        &self,
        ty: RepoType,
        repo: &RepoId,
        revision: &Revision,
    ) -> MirrorResult<RepoInfo> {
        let url = self.api_url(ty, repo, &["revision", revision.as_str()])?;
        let deadline = self.cfg.metadata_timeout;
        let call = async {
            let response = self.fetch(&url, &[], None, true).await?;
            self.decode_bounded(&url, response, MAX_REPO_INFO_BODY)
                .await
        };
        tokio::time::timeout(deadline, call)
            .await
            .map_err(|_| MirrorError::Transient("upstream repo info request timed out".into()))?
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
        let deadline = self.cfg.metadata_timeout;
        let call = async {
            let response = request.send().await?;
            self.decode_bounded(&url, response, MAX_LFS_BATCH_BODY)
                .await
        };
        tokio::time::timeout(deadline, call)
            .await
            .map_err(|_| MirrorError::Transient("upstream LFS batch request timed out".into()))?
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
                message: redact_secret(
                    error.message.clone(),
                    self.cfg.token.as_ref().map(|token| token.expose_secret().as_str()),
                ),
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
            message: format!(
                "invalid LFS href {:?}: {err}",
                redact_url_text(&action.href)
            ),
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
                    url: redact_url(url),
                    limit: self.cfg.max_redirects,
                });
            }

            let location = response
                .headers()
                .get(LOCATION)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned);
            let Some(location) = location else {
                return Err(self.error_from_response(&current, response).await);
            };

            let next = current.join(&location).map_err(|err| MirrorError::Decode {
                message: format!(
                    "invalid redirect location {:?}: {err}",
                    redact_url_text(&location)
                ),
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
                url: redact_url(to),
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
                    url: redact_url(to),
                    reason: "redirect target has no host".to_owned(),
                });
            }
        };

        let addrs =
            resolve_public(host, port)
                .await
                .map_err(|err| MirrorError::RedirectBlocked {
                    url: redact_url(to),
                    reason: err.to_string(),
                })?;
        debug_assert!(!addrs.is_empty());
        Ok(())
    }

    /// Decode a bounded JSON body, mapping upstream statuses onto typed errors.
    async fn decode_bounded<T: DeserializeOwned>(
        &self,
        url: &Url,
        response: Response,
        limit: usize,
    ) -> MirrorResult<T> {
        if !response.status().is_success() {
            return Err(self.error_from_response(url, response).await);
        }
        let bytes = self.read_bounded_body(url, response, limit).await?;
        serde_json::from_slice(&bytes).map_err(|err| MirrorError::Decode {
            message: format!("{}: {err}", redact_url(url)),
        })
    }

    async fn read_bounded_body(
        &self,
        url: &Url,
        mut response: Response,
        limit: usize,
    ) -> MirrorResult<Vec<u8>> {
        let oversized = || MirrorError::Decode {
            message: format!("{}: response body exceeds {limit} bytes", redact_url(url)),
        };
        if response
            .content_length()
            .is_some_and(|length| length > limit as u64)
        {
            return Err(oversized());
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            if chunk.len() > limit.saturating_sub(bytes.len()) {
                return Err(oversized());
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }

    /// Build the typed error for a non-success response, reading at most
    /// [`MAX_ERROR_BODY`] bytes under a short deadline and redacting URLs,
    /// query strings, and the configured bearer token.
    pub(crate) async fn error_from_response(&self, url: &Url, response: Response) -> MirrorError {
        let status = response.status();
        let retry_after = retry_after(response.headers());
        let body = tokio::time::timeout(ERROR_BODY_TIMEOUT, read_error_body(response))
            .await
            .unwrap_or_default();
        let token = self.cfg.token.as_ref().map(|token| token.expose_secret().as_str());
        let body = redact_secret(body, token);
        let target = redact_url(url);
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
            url: redact_url(url),
            reason: format!("{ip} is a private, loopback, link-local, or reserved address"),
        })
    } else {
        Ok(())
    }
}

/// Read at most [`MAX_ERROR_BODY`] bytes of an error response; never wait for
/// the rest of an unbounded or never-ending body.
async fn read_error_body(mut response: Response) -> String {
    let mut kept = Vec::with_capacity(MAX_ERROR_BODY);
    while kept.len() < MAX_ERROR_BODY {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                let room = MAX_ERROR_BODY - kept.len();
                let take = chunk.len().min(room);
                kept.extend_from_slice(&chunk[..take]);
                if take < chunk.len() {
                    break;
                }
            }
            Ok(None) | Err(_) => break,
        }
    }
    String::from_utf8_lossy(&kept).into_owned()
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

    async fn serve_router(router: axum::Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        format!("http://{addr}")
    }

    fn test_config(endpoint: &str) -> UpstreamConfig {
        UpstreamConfig::with_allowlist(endpoint, &[endpoint]).expect("config")
    }

    #[tokio::test]
    async fn metadata_and_batch_reads_have_body_caps_and_redact_secrets() {
        use axum::body::Body;
        use axum::http::StatusCode;
        use axum::response::{IntoResponse, Response};
        use axum::routing::{get, post};

        let repo = RepoId::parse("acme/tiny").expect("repo");
        let revision = Revision::new("main").expect("revision");

        let oversized = format!(
            "{}/api/models/acme/tiny/revision/main",
            serve_router(axum::Router::new().route(
                "/api/models/acme/tiny/revision/main",
                get(|| async {
                    (StatusCode::OK, vec![b' '; MAX_REPO_INFO_BODY + 1]).into_response()
                }),
            ))
            .await
        );
        let client = UpstreamClient::new(test_config(&oversized)).expect("client");
        let error = client
            .repo_info(RepoType::Model, &repo, &revision)
            .await
            .expect_err("oversized repo info");
        assert!(matches!(error, MirrorError::Decode { .. }), "{error:?}");

        let oversized_batch = format!(
            "{}/acme/tiny.git/info/lfs/objects/batch",
            serve_router(axum::Router::new().route(
                "/acme/tiny.git/info/lfs/objects/batch",
                post(|| async {
                    use axum::body::Bytes;
                    use futures::stream;
                    let chunk = || {
                        Ok::<Bytes, std::io::Error>(Bytes::from(vec![b' '; 5 * 1024 * 1024]))
                    };
                    Response::builder()
                        .status(200)
                        .body(Body::from_stream(stream::iter([chunk(), chunk()])))
                        .expect("response")
                }),
            ))
            .await
        );
        let client = UpstreamClient::new(test_config(&oversized_batch)).expect("client");
        let oid = Oid::from_hex("a".repeat(64)).expect("oid");
        let error = client
            .lfs_batch_download(RepoType::Model, &repo, &[(oid, 1)])
            .await
            .expect_err("oversized batch");
        assert!(matches!(error, MirrorError::Decode { .. }), "{error:?}");

        const SECRET: &str = "hf_inline_error_secret";
        let echo = format!(
            "{}/api/models/acme/tiny/revision/main",
            serve_router(axum::Router::new().route(
                "/api/models/acme/tiny/revision/main",
                get(|| async {
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!("upstream echoed {SECRET} and query=secret"),
                    )
                        .into_response()
                }),
            ))
            .await
        );
        let cfg = test_config(&echo)
            .with_token(Some(secrecy::SecretString::from(SECRET.to_owned())));
        let client = UpstreamClient::new(cfg).expect("client");
        let error = client
            .repo_info(RepoType::Model, &repo, &revision)
            .await
            .expect_err("error status");
        let rendered = error.to_string();
        assert!(!rendered.contains(SECRET), "{rendered}");
        match error {
            MirrorError::Status { body, .. } => {
                assert!(body.len() <= MAX_ERROR_BODY + 4, "{body}");
            }
            other => panic!("unexpected {other:?}"),
        }

        // Query strings, userinfo, and fragments are stripped from URL-bearing errors.
        let blocked = client
            .check_target(
                &Url::parse("https://127.0.0.1/x?token=query_secret#frag").expect("url"),
            )
            .await
            .expect_err("blocked");
        let rendered = blocked.to_string();
        assert!(!rendered.contains("query_secret"), "{rendered}");
        assert!(!rendered.contains("token="), "{rendered}");
        let bad_item = crate::upstream::LfsBatchItem {
            oid: "b".repeat(64),
            size: 1,
            authenticated: false,
            actions: Some(crate::upstream::LfsActions {
                download: Some(crate::upstream::LfsDownloadAction {
                    href: "http://[bad?token=href_secret".into(),
                    header: Default::default(),
                    expires_in: None,
                    expires_at: None,
                }),
            }),
            error: None,
        };
        let rendered = client
            .batch_item_source(&bad_item, None)
            .expect_err("invalid href")
            .to_string();
        assert!(!rendered.contains("href_secret"), "{rendered}");
    }

    #[tokio::test]
    async fn metadata_and_batch_calls_honor_a_total_deadline() {
        use axum::body::{Body, Bytes};
        use axum::response::Response;
        use axum::routing::{get, post};
        use futures::{stream, StreamExt};
        use std::time::Instant;

        fn stalled() -> Response {
            let body = stream::once(async { Ok::<Bytes, std::io::Error>(Bytes::from_static(b"{")) })
                .chain(stream::pending::<Result<Bytes, std::io::Error>>());
            Response::builder()
                .status(200)
                .body(Body::from_stream(body))
                .expect("response")
        }

        let endpoint = serve_router(
            axum::Router::new()
                .route(
                    "/api/models/acme/tiny/revision/main",
                    get(|| async { stalled() }),
                )
                .route(
                    "/acme/tiny.git/info/lfs/objects/batch",
                    post(|| async { stalled() }),
                ),
        )
        .await;
        let cfg = test_config(&endpoint).with_metadata_timeout(Duration::from_millis(50));
        let client = UpstreamClient::new(cfg).expect("client");
        let repo = RepoId::parse("acme/tiny").expect("repo");
        let revision = Revision::new("main").expect("revision");

        let started = Instant::now();
        let info = tokio::time::timeout(
            Duration::from_secs(2),
            client.repo_info(RepoType::Model, &repo, &revision),
        )
        .await
        .expect("repo_info returned within outer bound");
        assert!(info.is_err(), "stalled repo_info must fail");
        assert!(started.elapsed() < Duration::from_secs(2));

        let oid = Oid::from_hex("a".repeat(64)).expect("oid");
        let started = Instant::now();
        let batch = tokio::time::timeout(
            Duration::from_secs(2),
            client.lfs_batch_download(RepoType::Model, &repo, &[(oid, 1)]),
        )
        .await
        .expect("batch returned within outer bound");
        assert!(batch.is_err(), "stalled batch must fail");
        assert!(started.elapsed() < Duration::from_secs(2));
    }
}
