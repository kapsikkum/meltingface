//! Models and Datasets browse catalogs.

use askama::Template;
use axum::extract::Request;
use axum::response::Response;
use meltingface_api::util::{query_pairs, query_value};
use meltingface_core::RepoType;
use meltingface_db::{
    CatalogFilter, CatalogPage, CatalogSort, FacetCount, Repo, RepoViewer,
};
use meltingface_service::db_error;

use crate::routes::{repo_url, segment};
use crate::views::{date, render, Context, WebError};
use crate::WebState;

pub(crate) const PER_PAGE: usize = 30;
const MAX_PAGE: u32 = 10_000;
const MAX_VALUES: usize = 32;
const MAX_VALUE_CHARS: usize = 128;
const MAX_QUERY_CHARS: usize = 160;

#[derive(Debug, Clone, PartialEq, Eq)]
struct CatalogQuery {
    q: String,
    tasks: Vec<String>,
    libraries: Vec<String>,
    licenses: Vec<String>,
    tags: Vec<String>,
    owners: Vec<String>,
    sort: CatalogSort,
    page: u32,
}

impl CatalogQuery {
    fn parse(raw: Option<&str>) -> Self {
        let pairs = query_pairs(raw);
        let q = query_value(&pairs, "q")
            .map(|value| {
                value
                    .trim()
                    .chars()
                    .take(MAX_QUERY_CHARS)
                    .collect::<String>()
            })
            .unwrap_or_default();
        let sort = match query_value(&pairs, "sort")
            .map(|value| value.trim().to_ascii_lowercase())
            .as_deref()
        {
            Some("name") => CatalogSort::Name,
            Some("updated" | "lastmodified" | "last_modified" | "modified") => CatalogSort::Updated,
            _ => CatalogSort::Updated,
        };
        let page = query_value(&pairs, "page")
            .and_then(|value| value.trim().parse::<u32>().ok())
            .unwrap_or(1)
            .clamp(1, MAX_PAGE);
        Self {
            q,
            tasks: values_for(&pairs, "task"),
            libraries: values_for(&pairs, "library"),
            licenses: values_for(&pairs, "license"),
            tags: values_for(&pairs, "tag"),
            owners: values_for(&pairs, "author"),
            sort,
            page,
        }
    }

    fn url(&self, kind: RepoType, page: Option<u32>) -> String {
        let mut params = Vec::new();
        if !self.q.is_empty() {
            params.push(format!("q={}", segment(&self.q)));
        }
        for value in &self.tasks {
            params.push(format!("task={}", segment(value)));
        }
        for value in &self.libraries {
            params.push(format!("library={}", segment(value)));
        }
        for value in &self.licenses {
            params.push(format!("license={}", segment(value)));
        }
        for value in &self.tags {
            params.push(format!("tag={}", segment(value)));
        }
        for value in &self.owners {
            params.push(format!("author={}", segment(value)));
        }
        if self.sort == CatalogSort::Name {
            params.push("sort=name".into());
        }
        if let Some(page) = page {
            params.push(format!("page={page}"));
        }
        let path = match kind {
            RepoType::Model => "/models",
            RepoType::Dataset => "/datasets",
        };
        if params.is_empty() {
            path.to_owned()
        } else {
            format!("{path}?{}", params.join("&"))
        }
    }

    fn toggled_url(&self, kind: RepoType, field: &str, value: &str) -> String {
        let mut next = self.clone();
        let values = match field {
            "task" => &mut next.tasks,
            "library" => &mut next.libraries,
            "license" => &mut next.licenses,
            "tag" => &mut next.tags,
            "author" => &mut next.owners,
            _ => return next.url(kind, None),
        };
        toggle_value(values, value);
        next.url(kind, None)
    }

    fn filter_url_without_all(&self, kind: RepoType) -> String {
        let mut next = self.clone();
        next.tasks.clear();
        next.libraries.clear();
        next.licenses.clear();
        next.tags.clear();
        next.owners.clear();
        next.url(kind, None)
    }

    fn clear_search_url(&self, kind: RepoType) -> Option<String> {
        if self.q.is_empty() {
            return None;
        }
        let mut next = self.clone();
        next.q.clear();
        Some(next.url(kind, None))
    }

    fn sort_url(&self, kind: RepoType, sort: CatalogSort) -> String {
        let mut next = self.clone();
        next.sort = sort;
        next.url(kind, None)
    }
}

fn values_for(pairs: &[(String, String)], key: &str) -> Vec<String> {
    let mut values: Vec<String> = Vec::new();
    for (name, raw) in pairs {
        if name != key {
            continue;
        }
        let value: String = raw
            .trim()
            .chars()
            .take(MAX_VALUE_CHARS)
            .collect::<String>();
        if value.is_empty() || values.iter().any(|item| item.eq_ignore_ascii_case(&value)) {
            continue;
        }
        values.push(value);
        if values.len() >= MAX_VALUES {
            break;
        }
    }
    values
}

fn toggle_value(values: &mut Vec<String>, value: &str) {
    if let Some(index) = values
        .iter()
        .position(|item| item.eq_ignore_ascii_case(value))
    {
        values.remove(index);
    } else if values.len() < MAX_VALUES {
        values.push(value.to_owned());
    }
}

fn viewer(ctx: &Context) -> RepoViewer {
    ctx.actor
        .id()
        .map_or_else(RepoViewer::anonymous, |id| {
            RepoViewer::user(id, ctx.actor.is_admin())
        })
}

struct CatalogCard {
    url: String,
    name: String,
    owner: Option<String>,
    description: Option<String>,
    task: Option<String>,
    library: Option<String>,
    license: Option<String>,
    tags: Vec<String>,
    updated: String,
    private: bool,
    gated: bool,
    disabled: bool,
}

impl CatalogCard {
    fn from_repo(repo: Repo) -> Self {
        let url = repo_url(&repo);
        let card = repo.card_json();
        let description = card
            .as_ref()
            .and_then(|card| card["description"].as_str())
            .map(str::trim)
            .filter(|text| !text.is_empty())
            .map(truncate);
        let license = card.as_ref().and_then(license_from_card);
        let task = clean_optional(repo.pipeline_tag.as_deref());
        let library = clean_optional(repo.library_name.as_deref());
        let owner = clean_optional(repo.namespace.as_deref());
        let tags = repo
            .tag_list()
            .into_iter()
            .map(|tag| tag.trim().to_owned())
            .filter(|tag| !tag.is_empty())
            .take(4)
            .collect();
        Self {
            url,
            description,
            task,
            library,
            license,
            tags,
            updated: date(repo.updated_at),
            name: repo.name,
            owner,
            private: repo.private,
            gated: repo.gated,
            disabled: repo.disabled,
        }
    }
}

fn clean_optional(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .map(str::to_owned)
}

fn truncate(text: &str) -> String {
    let mut chars = text.chars();
    let mut output: String = chars.by_ref().take(160).collect();
    if chars.next().is_some() {
        output.push('…');
    }
    output
}

fn license_from_card(card: &serde_json::Value) -> Option<String> {
    match card.get("license")? {
        serde_json::Value::String(value) => clean_optional(Some(value.as_str())),
        serde_json::Value::Array(values) => values
            .iter()
            .find_map(|value| clean_optional(value.as_str())),
        _ => None,
    }
}

struct FacetOption {
    value: String,
    count: i64,
    url: String,
    selected: bool,
}

struct FacetSection {
    field: &'static str,
    title: &'static str,
    options: Vec<FacetOption>,
}

struct ActiveFilter {
    label: &'static str,
    value: String,
    url: String,
}

struct CatalogPager {
    page: u32,
    pages: u32,
    prev: Option<String>,
    next: Option<String>,
}

#[derive(Template)]
#[template(path = "catalog.html")]
struct Catalog {
    ctx: Context,
    title: &'static str,
    singular: &'static str,
    action: &'static str,
    filters: CatalogQuery,
    repos: Vec<CatalogCard>,
    total: i64,
    pager: CatalogPager,
    sections: Vec<FacetSection>,
    active: Vec<ActiveFilter>,
    clear_filters_url: String,
    clear_search_url: Option<String>,
    sort_updated_url: String,
    sort_name_url: String,
    sort_name: bool,
}

pub(crate) async fn page(
    state: &WebState,
    ctx: Context,
    kind: RepoType,
    request: Request,
) -> Result<Response, WebError> {
    let query = CatalogQuery::parse(request.uri().query());
    let (title, singular, action) = match kind {
        RepoType::Model => ("Models", "model", "/models"),
        RepoType::Dataset => ("Datasets", "dataset", "/datasets"),
    };
    let filter = CatalogFilter {
        repo_type: Some(kind),
        search: (!query.q.is_empty()).then(|| query.q.clone()),
        tasks: query.tasks.clone(),
        libraries: query.libraries.clone(),
        licenses: query.licenses.clone(),
        tags: query.tags.clone(),
        owners: query.owners.clone(),
    };
    let offset = (i64::from(query.page) - 1) * PER_PAGE as i64;
    let viewer = viewer(&ctx);
    let (page_result, facets) = tokio::try_join!(
        state.app.hub.db.catalog_repos(
            viewer,
            &filter,
            query.sort,
            PER_PAGE as i64,
            offset,
        ),
        state.app.hub.db.catalog_facets(viewer, &filter),
    )
    .map_err(db_error)?;
    let CatalogPage { repos, total } = page_result;

    let sections = [
        facet_section(kind, "task", "Task", facets.tasks, &query),
        facet_section(kind, "library", "Library", facets.libraries, &query),
        facet_section(kind, "license", "License", facets.licenses, &query),
        facet_section(kind, "tag", "Tags", facets.tags, &query),
        facet_section(kind, "author", "Owner", facets.owners, &query),
    ]
    .into_iter()
    .filter(|section| !section.options.is_empty())
    .collect();
    let active = active_filters(kind, &query);
    let clear_filters_url = query.filter_url_without_all(kind);
    let clear_search_url = query.clear_search_url(kind);
    let sort_updated_url = query.sort_url(kind, CatalogSort::Updated);
    let sort_name_url = query.sort_url(kind, CatalogSort::Name);
    let sort_name = query.sort == CatalogSort::Name;

    let pages = if total > 0 {
        ((total as u64 + (PER_PAGE as u64 - 1)) / PER_PAGE as u64).min(u64::from(MAX_PAGE)) as u32
    } else {
        0
    };
    let prev = (query.page > 1).then(|| query.url(kind, Some(query.page - 1)));
    let next = (query.page < MAX_PAGE && i64::from(query.page) * PER_PAGE as i64 < total)
        .then(|| query.url(kind, Some(query.page + 1)));
    let pager = CatalogPager {
        page: query.page,
        pages,
        prev,
        next,
    };
    let cards = repos.into_iter().map(CatalogCard::from_repo).collect();

    render(Catalog {
        ctx: ctx.titled(title),
        title,
        singular,
        action,
        filters: query,
        repos: cards,
        total,
        pager,
        sections,
        active,
        clear_filters_url,
        clear_search_url,
        sort_updated_url,
        sort_name_url,
        sort_name,
    })
}

fn facet_section(
    kind: RepoType,
    field: &'static str,
    title: &'static str,
    counts: Vec<FacetCount>,
    query: &CatalogQuery,
) -> FacetSection {
    let selected_values = match field {
        "task" => &query.tasks,
        "library" => &query.libraries,
        "license" => &query.licenses,
        "tag" => &query.tags,
        "author" => &query.owners,
        _ => &query.tasks,
    };
    let options = counts
        .into_iter()
        .map(|facet| {
            let selected = selected_values
                .iter()
                .any(|value| value.eq_ignore_ascii_case(&facet.value));
            let url = query.toggled_url(kind, field, &facet.value);
            FacetOption {
                value: facet.value,
                count: facet.count,
                url,
                selected,
            }
        })
        .collect();
    FacetSection {
        field,
        title,
        options,
    }
}

fn active_filters(kind: RepoType, query: &CatalogQuery) -> Vec<ActiveFilter> {
    let mut active = Vec::new();
    for value in &query.tasks {
        active.push(ActiveFilter {
            label: "Task",
            value: value.clone(),
            url: query.toggled_url(kind, "task", value),
        });
    }
    for value in &query.libraries {
        active.push(ActiveFilter {
            label: "Library",
            value: value.clone(),
            url: query.toggled_url(kind, "library", value),
        });
    }
    for value in &query.licenses {
        active.push(ActiveFilter {
            label: "License",
            value: value.clone(),
            url: query.toggled_url(kind, "license", value),
        });
    }
    for value in &query.tags {
        active.push(ActiveFilter {
            label: "Tag",
            value: value.clone(),
            url: query.toggled_url(kind, "tag", value),
        });
    }
    for value in &query.owners {
        active.push(ActiveFilter {
            label: "Owner",
            value: value.clone(),
            url: query.toggled_url(kind, "author", value),
        });
    }
    active
}
