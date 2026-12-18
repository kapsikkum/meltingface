use meltingface_core::RepoType;
use meltingface_service::discovery::{self, Unavailable};

use crate::routes::segment;
use crate::{views::WebError, WebState};

pub(crate) struct RemoteGroup {
    pub kind: &'static str,
    pub rows: Vec<RemoteRow>,
    pub warning: Option<String>,
}

pub(crate) struct RemoteRow {
    pub repo: String,
    pub plan: String,
}

/// `browse::search` checks admin access before displaying endpoints or calling
/// this. An allowlisted server may be reachable only from the hub's network.
pub(crate) async fn search(
    state: &WebState,
    endpoint: &str,
    kind: Option<RepoType>,
    text: &str,
    tag: &str,
) -> Result<Vec<RemoteGroup>, WebError> {
    let Ok(_permit) = state.metadata_checks.try_acquire() else {
        return Ok(vec![RemoteGroup {
            kind: "Upstream search",
            rows: Vec::new(),
            warning: Some("Upstream checks are busy. Try again in a moment.".into()),
        }]);
    };
    Ok(
        discovery::search_public(&state.app.hub, endpoint, kind, text, tag)
            .await?
            .into_iter()
            .map(|group| {
                let (rows, warning) = match group.result {
                    Ok(repos) => (
                        repos
                            .into_iter()
                            .map(|repo| {
                                let repo = repo.to_string();
                                let plan = format!(
                                    "/admin/mirrors/new?repo={}&type={}&endpoint={}",
                                    segment(&repo),
                                    group.kind.as_str(),
                                    segment(endpoint),
                                );
                                RemoteRow { repo, plan }
                            })
                            .collect(),
                        None,
                    ),
                    Err(err) => (Vec::new(), Some(upstream_message(err))),
                };
                RemoteGroup {
                    kind: group.kind.api_segment(),
                    rows,
                    warning,
                }
            })
            .collect(),
    )
}

pub(crate) fn upstream_message(err: Unavailable) -> String {
    match err {
        Unavailable::Offline => "Upstream is unavailable. Try again later.".into(),
        Unavailable::RateLimited(Some(seconds)) => {
            format!("Upstream is rate limiting requests. Try again in {seconds} seconds.")
        }
        Unavailable::RateLimited(None) => {
            "Upstream is rate limiting requests. Try again later.".into()
        }
        Unavailable::AccessDenied => "Upstream denied access.".into(),
        Unavailable::Missing => "Upstream did not find the repository or endpoint.".into(),
        Unavailable::InvalidMetadata => {
            "Upstream metadata was incomplete, invalid or too large.".into()
        }
        Unavailable::InvalidEndpoint => "Upstream endpoint is not configured or is invalid.".into(),
    }
}
