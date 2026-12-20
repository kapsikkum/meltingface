use askama::Template;
use axum::extract::Request;
use axum::http::{Method, StatusCode};
use axum::response::Response;
use meltingface_core::RepoType;
use meltingface_db::{Repo, RepoFilter, RepoSort, RepoViewer};
use meltingface_service::db_error;
use serde::Deserialize;

use crate::discovery::{self, RemoteGroup};
use crate::routes::{repo_url, segment};
use crate::views::{date, query, render, Context, WebError};
use crate::WebState;

pub(crate) const PER_PAGE: usize = 30;

pub(crate) struct RepoRow {
    pub(crate) url: String,
    pub(crate) name: String,
    pub(crate) owner: Option<String>,
    pub(crate) kind: String,
    pub(crate) description: Option<String>,
    pub(crate) badges: Vec<String>,
    pub(crate) updated: String,
    pub(crate) private: bool,
    pub(crate) gated: bool,
    pub(crate) disabled: bool,
}

impl From<Repo> for RepoRow {
    fn from(repo: Repo) -> Self {
        let url = repo_url(&repo);
        let description = repo.card_json().and_then(|card| {
            card["description"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(|s| {
                    let mut chars = s.chars();
                    let mut text: String = chars.by_ref().take(160).collect();
                    if chars.next().is_some() {
                        text.push('…');
                    }
                    text
                })
        });
        let badges = repo
            .pipeline_tag
            .iter()
            .chain(repo.library_name.iter())
            .chain(repo.tag_list().iter())
            .take(3)
            .cloned()
            .collect();
        Self {
            url,
            description,
            badges,
            updated: date(repo.updated_at),
            name: repo.name,
            owner: repo.namespace,
            kind: repo.repo_type,
            private: repo.private,
            gated: repo.gated,
            disabled: repo.disabled,
        }
    }
}

pub(crate) fn viewer(ctx: &Context) -> RepoViewer {
    ctx.actor.id().map_or_else(RepoViewer::anonymous, |id| {
        RepoViewer::user(id, ctx.actor.is_admin())
    })
}

pub(crate) async fn listings(
    state: &WebState,
    ctx: &Context,
    filter: RepoFilter,
) -> Result<Vec<RepoRow>, WebError> {
    Ok(state
        .app
        .hub
        .db
        .list_repos(viewer(ctx), &filter)
        .await
        .map_err(db_error)?
        .into_iter()
        .map(RepoRow::from)
        .collect())
}

#[derive(Template)]
#[template(path = "home.html")]
struct Home {
    ctx: Context,
    trending: Vec<RepoRow>,
    models: Vec<RepoRow>,
    datasets: Vec<RepoRow>,
}

pub(crate) async fn home(state: &WebState, ctx: Context) -> Result<Response, WebError> {
    let recent = |kind| {
        listings(
            state,
            &ctx,
            RepoFilter {
                repo_type: Some(kind),
                sort: RepoSort::LastModified,
                limit: 6,
                ..RepoFilter::default()
            },
        )
    };
    let trending = listings(
        state,
        &ctx,
        RepoFilter {
            sort: RepoSort::Trending,
            limit: 6,
            ..RepoFilter::default()
        },
    );
    let (models, datasets, trending) =
        tokio::try_join!(recent(RepoType::Model), recent(RepoType::Dataset), trending)?;
    render(Home {
        ctx: ctx.titled("Repository hub"),
        trending,
        models,
        datasets,
    })
}

#[derive(Default, Deserialize)]
struct SearchQuery {
    #[serde(default)]
    q: String,
    #[serde(default)]
    kind: String,
    #[serde(default)]
    tag: String,
    #[serde(default)]
    page: u32,
    #[serde(default)]
    upstream: String,
}

#[derive(Template)]
#[template(path = "search.html")]
struct Search<'a> {
    ctx: Context,
    filters: SearchQuery,
    repos: Vec<RepoRow>,
    pager: Pager,
    endpoints: Vec<Endpoint<'a>>,
    remote: Vec<RemoteGroup>,
    remote_limit: usize,
}

struct Endpoint<'a> {
    value: &'a str,
    selected: bool,
}

pub(crate) async fn search(
    state: &WebState,
    ctx: Context,
    request: Request,
) -> Result<Response, WebError> {
    let mut filters: SearchQuery = query(&request)?;
    filters.q = filters.q.trim().chars().take(160).collect();
    filters.tag = filters.tag.trim().chars().take(128).collect();
    let kind = RepoType::parse(&filters.kind);
    filters.kind = kind.map(|k| k.as_str()).unwrap_or_default().to_owned();
    if !filters.upstream.is_empty() {
        ctx.require_admin()?;
        // SameSite=Lax still sends the session cookie on cross-site top-level
        // GETs. Do not let another site trigger an opt-in upstream request.
        if request
            .headers()
            .get("sec-fetch-site")
            .is_some_and(|site| matches!(site.as_bytes(), b"cross-site" | b"same-site"))
        {
            return Err(WebError(
                StatusCode::FORBIDDEN,
                "Open search from this hub to contact an upstream.".into(),
            ));
        }
    }
    let endpoints = if ctx.actor.is_admin() {
        meltingface_service::discovery::configured_endpoints(&state.app.hub)
            .into_iter()
            .map(|value| Endpoint {
                value,
                selected: value == filters.upstream.as_str(),
            })
            .collect()
    } else {
        Vec::new()
    };
    if !filters.upstream.is_empty() && !endpoints.iter().any(|endpoint| endpoint.selected) {
        return Err(meltingface_core::HfError::BadRequest(
            "Select a configured upstream endpoint.".into(),
        )
        .into());
    }
    let page = filters.page.clamp(1, 10_000);
    let mut repos = listings(
        state,
        &ctx,
        RepoFilter {
            repo_type: kind,
            search: Some(filters.q.clone()),
            tags: (!filters.tag.is_empty())
                .then(|| filters.tag.clone())
                .into_iter()
                .collect(),
            sort: RepoSort::Relevance,
            limit: PER_PAGE as i64 + 1,
            offset: (i64::from(page) - 1) * PER_PAGE as i64,
            ..RepoFilter::default()
        },
    )
    .await?;
    let mut page_url = format!(
        "/search?q={}&kind={}&tag={}",
        segment(&filters.q),
        segment(&filters.kind),
        segment(&filters.tag)
    );
    if !filters.upstream.is_empty() {
        page_url.push_str("&upstream=");
        page_url.push_str(&segment(&filters.upstream));
    }
    let pager = Pager::new(&page_url, page, repos.len() > PER_PAGE && page < 10_000);
    repos.truncate(PER_PAGE);
    let remote = if filters.upstream.is_empty() || request.method() == Method::HEAD {
        Vec::new()
    } else {
        discovery::search(state, &filters.upstream, kind, &filters.q, &filters.tag).await?
    };
    render(Search {
        ctx: ctx.titled("Search"),
        filters,
        repos,
        pager,
        endpoints,
        remote,
        remote_limit: meltingface_service::discovery::SEARCH_LIMIT,
    })
}

#[derive(Default, Deserialize)]
pub(crate) struct PageQuery {
    #[serde(default)]
    pub page: u32,
}

pub(crate) struct Pager {
    pub page: u32,
    pub next: Option<String>,
    pub prev: Option<String>,
}

impl Pager {
    pub fn new(url: &str, page: u32, has_more: bool) -> Self {
        let delimiter = if url.contains('?') { '&' } else { '?' };
        let link = |page| format!("{url}{delimiter}page={page}");
        Self {
            page,
            next: has_more.then(|| link(page + 1)),
            prev: (page > 1).then(|| link(page - 1)),
        }
    }
}
