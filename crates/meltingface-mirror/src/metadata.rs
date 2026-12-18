//! Bounded, direct metadata reads for discovery, watches, and publication.
//! Unlike file downloads, these do not follow redirects or contact other origins.

use std::time::Duration;

use meltingface_core::{RepoId, RepoType, Revision};
use reqwest::header::{HeaderMap, CONTENT_RANGE, LINK};
use reqwest::{StatusCode, Url};
use secrecy::ExposeSecret;
use serde::{de::DeserializeOwned, Deserialize};

use crate::client::retry_after;
use crate::{Gated, MirrorError, MirrorResult, RepoInfo, RepoSibling, UpstreamClient};

const BROWSE_TIMEOUT: Duration = Duration::from_secs(5);
/// Maximum number of results shown per repository type from the first page.
pub const SEARCH_LIMIT: usize = 20;
const SEARCH_BYTES: usize = 256 * 1024;
const FILE_METADATA_BYTES: usize = 4 * 1024 * 1024;
const VISIBILITY_BYTES: usize = 8 * 1024 * 1024;

#[derive(Deserialize)]
struct SearchHit {
    id: Option<String>,
    #[serde(rename = "modelId")]
    model_id: Option<String>,
    private: Option<bool>,
    gated: Option<serde_json::Value>,
    disabled: Option<bool>,
}

impl UpstreamClient {
    /// Search the public index without using any mirror or browser token.
    /// Unknown visibility and gated or disabled results are not returned.
    pub async fn search_public(
        &self,
        kind: RepoType,
        search: &str,
        tag: &str,
    ) -> MirrorResult<Vec<RepoId>> {
        let mut url = self.url_for(&["api".into(), kind.api_segment().into()])?;
        {
            let mut query = url.query_pairs_mut();
            query.append_pair("limit", &SEARCH_LIMIT.to_string());
            query.append_pair("gated", "false");
            if !search.is_empty() {
                query.append_pair("search", search);
            }
            if !tag.is_empty() {
                query.append_pair("filter", tag);
            }
            for field in ["private", "gated", "disabled"] {
                query.append_pair("expand", field);
            }
        }
        let hits: Vec<SearchHit> = self.get_metadata(url, false, SEARCH_BYTES, false).await?;
        let mut seen = std::collections::HashSet::new();
        Ok(hits
            .into_iter()
            .filter(|hit| {
                hit.private == Some(false)
                    && hit.gated == Some(serde_json::Value::Bool(false))
                    && hit.disabled == Some(false)
            })
            .filter_map(|hit| RepoId::parse(&hit.id.or(hit.model_id)?).ok())
            .filter(|id| seen.insert(id.to_string()))
            .take(SEARCH_LIMIT)
            .collect())
    }

    /// The upstream's current default-branch commit (even if HEAD changed branches).
    pub async fn default_tip(&self, kind: RepoType, repo: &RepoId) -> MirrorResult<String> {
        #[derive(Deserialize)]
        struct Tip {
            sha: String,
        }
        let mut url = self.api_url(kind, repo, &[])?;
        url.query_pairs_mut().append_pair("expand", "sha");
        let tip: Tip = self.get_metadata(url, true, SEARCH_BYTES, true).await?;
        if !valid_git_oid(&tip.sha) {
            return Err(invalid_metadata());
        }
        let sha = tip.sha.to_ascii_lowercase();
        if self.contains_token(&sha) {
            return Err(invalid_metadata());
        }
        Ok(sha)
    }

    /// Get publication metadata from the configured endpoint. Unlike general
    /// metadata, missing privacy or gating fields are errors.
    pub async fn repo_visibility(
        &self,
        kind: RepoType,
        repo: &RepoId,
        revision: &Revision,
    ) -> MirrorResult<RepoInfo> {
        #[derive(Deserialize)]
        struct Visibility {
            sha: String,
            private: bool,
            gated: Option<Gated>,
            #[serde(default)]
            disabled: bool,
        }

        let url = self.api_url(kind, repo, &["revision", revision.as_str()])?;
        let info: Visibility = self.get_metadata(url, true, VISIBILITY_BYTES, true).await?;
        if !valid_git_oid(&info.sha) || self.contains_token(&info.sha) {
            return Err(invalid_metadata());
        }
        Ok(RepoInfo {
            sha: Some(info.sha.to_ascii_lowercase()),
            private: info.private,
            gated: info.gated.ok_or_else(invalid_metadata)?,
            disabled: info.disabled,
            ..RepoInfo::default()
        })
    }

    /// File metadata for a pinned SHA. Missing metadata must not look like
    /// an empty tree or a removed file.
    pub async fn files_at_commit(
        &self,
        kind: RepoType,
        repo: &RepoId,
        commit: &str,
    ) -> MirrorResult<Vec<RepoSibling>> {
        #[derive(Deserialize)]
        struct Files {
            sha: String,
            siblings: Vec<RepoSibling>,
        }
        if !valid_git_oid(commit) {
            return Err(invalid_metadata());
        }
        let revision = Revision::new(commit).map_err(|_| invalid_metadata())?;
        let mut url = self.api_url(kind, repo, &["revision", revision.as_str()])?;
        url.query_pairs_mut().append_pair("blobs", "true");
        let files: Files = self
            .get_metadata(url, true, FILE_METADATA_BYTES, true)
            .await?;
        if !files.sha.eq_ignore_ascii_case(commit)
            || files.siblings.iter().any(|file| {
                !file.blob_id.as_deref().is_some_and(valid_git_oid)
                    || file.rfilename.chars().any(char::is_control)
                    || crate::net::split_rel_path(&file.rfilename).is_err()
                    || self.contains_token(&file.rfilename)
            })
        {
            return Err(invalid_metadata());
        }
        Ok(files.siblings)
    }

    fn contains_token(&self, text: &str) -> bool {
        self.config().token.as_ref().is_some_and(|token| {
            let secret = token.expose_secret();
            !secret.is_empty() && text.contains(secret)
        })
    }

    async fn get_metadata<T: DeserializeOwned>(
        &self,
        url: Url,
        authorized: bool,
        limit: usize,
        complete: bool,
    ) -> MirrorResult<T> {
        let cfg = self.config();
        if !cfg.is_base_origin(&url)
            || !cfg.allows(&url)
            || !matches!(url.scheme(), "http" | "https")
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
            || cfg.base_url.query().is_some()
        {
            return Err(MirrorError::Config("invalid metadata endpoint".into()));
        }
        let mut request = self.http.get(url).timeout(BROWSE_TIMEOUT);
        if authorized {
            if let Some(token) = &cfg.token {
                request = request.bearer_auth(token.expose_secret());
            }
        }
        let mut response = request.send().await.map_err(|err| err.without_url())?;
        let status = response.status();
        if !status.is_success() {
            // Never collect an upstream error body: it can echo credentials.
            let url = "configured upstream".to_owned();
            return Err(match status {
                StatusCode::UNAUTHORIZED => MirrorError::Unauthorized { url },
                StatusCode::FORBIDDEN => MirrorError::Gated { url },
                StatusCode::NOT_FOUND => MirrorError::NotFound { url },
                StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE => {
                    MirrorError::RateLimited {
                        url,
                        retry_after: retry_after(response.headers())
                            .or_else(|| hub_rate_limit_reset(response.headers())),
                    }
                }
                _ => MirrorError::Status {
                    url,
                    status,
                    body: String::new(),
                },
            });
        }
        // Repo info is not a paginated API. Never interpret a partial response
        // as a complete file list; discovery, in contrast, uses only page one.
        if status != StatusCode::OK
            || response.headers().contains_key(CONTENT_RANGE)
            || (complete && response.headers().contains_key(LINK))
        {
            return Err(invalid_metadata());
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|err| err.without_url())? {
            if chunk.len() > limit - bytes.len() {
                return Err(invalid_metadata());
            }
            bytes.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&bytes).map_err(|_| invalid_metadata())
    }
}

// The Hub sends `RateLimit: "api";r=0;t=<seconds>` on 429. This is only a
// display hint; interactive metadata requests do not retry or sleep.
fn hub_rate_limit_reset(headers: &HeaderMap) -> Option<Duration> {
    let mut parts = headers.get("ratelimit")?.to_str().ok()?.split(';');
    if parts.next()?.trim() != "\"api\"" {
        return None;
    }
    let mut remaining = None;
    let mut seconds = None;
    for part in parts {
        let (key, value) = part.split_once('=')?;
        match key.trim() {
            "r" => remaining = value.trim().parse::<u64>().ok(),
            "t" => seconds = value.trim().parse::<u64>().ok(),
            _ => {}
        }
    }
    (remaining == Some(0))
        .then_some(seconds?)
        .map(|secs| Duration::from_secs(secs.min(3600)))
}

fn valid_git_oid(oid: &str) -> bool {
    oid.len() == 40 && oid.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn invalid_metadata() -> MirrorError {
    MirrorError::Decode {
        message: "invalid or oversized repository metadata".into(),
    }
}

#[cfg(test)]
mod tests {
    use axum::extract::Request;
    use axum::response::{IntoResponse, Response};
    use axum::{Json, Router};
    use reqwest::header::{AUTHORIZATION, LOCATION};
    use secrecy::SecretString;
    use serde_json::json;

    use super::*;
    use crate::UpstreamConfig;

    const SECRET: &str = "hf_watch_test_secret";
    const COMMIT: &str = "0123456789abcdef0123456789abcdef01234567";

    async fn upstream(request: Request) -> Response {
        match request.uri().path() {
            "/api/models" => {
                assert!(request.headers().get(AUTHORIZATION).is_none());
                assert!(request
                    .uri()
                    .query()
                    .unwrap()
                    .contains("search=tiny%26extra"));
                Json(json!([{"id":"org/test","private":false,"gated":false,"disabled":false}]))
                    .into_response()
            }
            "/api/models/org/test" => {
                assert_eq!(
                    request.headers()[AUTHORIZATION],
                    format!("Bearer {SECRET}").as_str()
                );
                (StatusCode::FOUND, [(LOCATION, "/leak")]).into_response()
            }
            p if p.ends_with(COMMIT) => {
                assert_eq!(
                    request.headers()[AUTHORIZATION],
                    format!("Bearer {SECRET}").as_str()
                );
                Json(json!({
                    "sha": COMMIT,
                    "siblings": [{"rfilename": SECRET, "blobId": COMMIT}]
                }))
                .into_response()
            }
            _ => panic!("metadata request followed a redirect"),
        }
    }

    #[tokio::test]
    async fn browsing_does_not_use_mirror_credentials_or_follow_metadata_redirects() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            axum::serve(listener, Router::new().fallback(upstream))
                .await
                .unwrap()
        });
        let config = UpstreamConfig::with_allowlist(&endpoint, &[endpoint.as_str()])
            .unwrap()
            .with_token(Some(SecretString::from(SECRET.to_owned())));
        let client = UpstreamClient::new(config).unwrap();
        let hits = client
            .search_public(RepoType::Model, "tiny&extra", "")
            .await
            .unwrap();
        assert_eq!(hits.len(), 1);
        let id = &hits[0];
        let redirected = client.default_tip(RepoType::Model, id).await.unwrap_err();
        assert!(matches!(
            redirected,
            MirrorError::Status {
                status: StatusCode::FOUND,
                ..
            }
        ));
        let echoed = client
            .files_at_commit(RepoType::Model, id, COMMIT)
            .await
            .unwrap_err();
        assert!(matches!(echoed, MirrorError::Decode { .. }));
        assert!(!echoed.to_string().contains(SECRET));
        task.abort();
    }
}
