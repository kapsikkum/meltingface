//! `list_models` / `list_datasets`: `GET /api/models`, `GET /api/datasets`.
//!
//! Wire contract: `docs/api-compat.md` §6. The response is a bare JSON array of
//! `ModelInfo`/`DatasetInfo`-shaped objects (`id` is the only mandatory key) and
//! pagination is a **absolute** `Link: <...>; rel="next"` that the client
//! requests verbatim, so the cursor has to be re-encoded into a full URL.
//!
//! Query parameters handled here:
//!
//! * `search` (repeatable) — free text, escaped before it reaches FTS5 by the
//!   database layer.
//! * `author` — namespace filter.
//! * `filter` (repeatable) — tags; all of them must be present.
//! * `sort` — `downloads`, `likes`, `lastModified`/`last_modified`,
//!   `createdAt`/`created_at`, `trendingScore`/`trending_score`, `relevance`.
//! * `direction` — `asc`/`desc` (only 0.x sends it).
//! * `limit`, `full`, `cardData`, `expand`/`expand[]`, `cursor`.
//!
//! Visibility is applied server-side through [`RepoViewer`], so private repos
//! only appear for callers allowed to read them.
//!
//! Cost note: `sha` and `siblings` need the git repository, so they are only
//! resolved when `full=true` or `expand` asks for them. A plain listing is one
//! SQL query and touches no git.

use axum::response::{IntoResponse, Response};
use axum::Json;
use http::header::{HeaderName, HeaderValue};
use meltingface_auth::Actor;
use meltingface_core::{HfError, RepoType};
use meltingface_db::{Repo, RepoFilter, RepoSort, RepoViewer, DEFAULT_LIMIT, MAX_LIMIT};
use meltingface_git::EntryKind;
use serde_json::{Map, Value};

use crate::error::ApiError;
use crate::state::AppState;
use crate::util::{iso8601, query_pairs, query_value, query_values, truthy};

/// Listing order direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Direction {
    /// Newest / largest first (the HF default).
    #[default]
    Desc,
    /// Oldest / smallest first.
    Asc,
}

impl Direction {
    /// Parse `asc`/`desc` case-insensitively; anything else is the default.
    pub fn parse(value: &str) -> Self {
        if value.trim().eq_ignore_ascii_case("asc") {
            Self::Asc
        } else {
            Self::Desc
        }
    }
}

/// Everything `GET /api/{models,datasets}` accepts from the query string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListQuery {
    /// Free-text search terms, joined with spaces.
    pub search: Option<String>,
    /// Namespace filter.
    pub author: Option<String>,
    /// Tags that must all be present, lower-cased.
    pub tags: Vec<String>,
    /// Ordering.
    pub sort: RepoSort,
    /// Direction.
    pub direction: Direction,
    /// Page size (clamped to [`MAX_LIMIT`]).
    pub limit: i64,
    /// Offset cursor (decimal; produced by our own `Link` headers).
    pub cursor: i64,
    /// Include full repo info (needs git).
    pub full: bool,
    /// Include `cardData`.
    pub card_data: bool,
    /// `expand`/`expand[]` fields the client asked for, lower-cased.
    pub expand: Vec<String>,
}

impl Default for ListQuery {
    fn default() -> Self {
        Self {
            search: None,
            author: None,
            tags: Vec::new(),
            sort: RepoSort::default(),
            direction: Direction::Desc,
            limit: DEFAULT_LIMIT,
            cursor: 0,
            full: false,
            card_data: false,
            expand: Vec::new(),
        }
    }
}

impl ListQuery {
    /// Parse the query string. Unknown or malformed values fall back to the
    /// defaults rather than erroring: the client always sends valid ones, and a
    /// `400` here would break a listing that could have worked.
    pub fn parse(query: Option<&str>) -> Self {
        let pairs = query_pairs(query);
        let mut parsed = Self::default();

        let search = query_values(&pairs, "search");
        if !search.is_empty() {
            let terms: Vec<String> = search
                .iter()
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
                .collect();
            if !terms.is_empty() {
                parsed.search = Some(terms.join(" "));
            }
        }

        parsed.author = query_value(&pairs, "author")
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned);

        parsed.tags = query_values(&pairs, "filter")
            .into_iter()
            .flat_map(|value| value.split(','))
            .map(|value| value.trim().to_ascii_lowercase())
            .filter(|value| !value.is_empty())
            .collect();

        if let Some(value) = query_value(&pairs, "sort") {
            if let Some(sort) = parse_sort(value) {
                parsed.sort = sort;
            }
        }

        if let Some(value) = query_value(&pairs, "direction") {
            parsed.direction = Direction::parse(value);
        }

        if let Some(value) = query_value(&pairs, "limit") {
            if let Ok(limit) = value.trim().parse::<i64>() {
                parsed.limit = limit.clamp(1, MAX_LIMIT);
            }
        }

        if let Some(value) = query_value(&pairs, "cursor") {
            if let Ok(cursor) = value.trim().parse::<i64>() {
                parsed.cursor = cursor.max(0);
            }
        }

        parsed.full = query_value(&pairs, "full").is_some_and(truthy);
        parsed.card_data = query_value(&pairs, "cardData").is_some_and(truthy)
            || query_value(&pairs, "card_data").is_some_and(truthy);

        parsed.expand = query_values(&pairs, "expand")
            .into_iter()
            .chain(query_values(&pairs, "expand[]"))
            .flat_map(|value| value.split(','))
            .map(|value| value.trim().to_ascii_lowercase())
            .filter(|value| !value.is_empty())
            .collect();

        parsed
    }

    /// Page size clamped to a usable range.
    pub fn effective_limit(&self) -> i64 {
        self.limit.clamp(1, MAX_LIMIT)
    }

    /// `true` when the client asked for a field that needs git.
    pub fn wants_sha(&self) -> bool {
        self.full || self.expand.iter().any(|field| field == "sha")
    }

    /// `true` when the client asked for `siblings`.
    pub fn wants_siblings(&self) -> bool {
        self.full
            || self
                .expand
                .iter()
                .any(|field| field == "siblings" || field == "siblings.rfilename")
    }

    /// `true` when the client asked for `cardData` by any of its spellings.
    pub fn wants_card_data(&self) -> bool {
        self.card_data || self.expand.iter().any(|field| field == "cardData")
    }

    /// Does `repo` satisfy the tag filters? Matching is case-insensitive and
    /// requires every requested tag.
    pub fn matches_tags(&self, repo: &Repo) -> bool {
        matches_tags(repo, &self.tags)
    }
}

/// Remap the client's `sort` spelling onto [`RepoSort`].
///
/// The client already remaps `last_modified → lastModified`, but 0.x and hand
/// written URLs still send the snake_case form, so both are accepted. Unknown
/// values return `None` and the caller keeps its default.
pub fn parse_sort(value: &str) -> Option<RepoSort> {
    match value.trim() {
        "downloads" => Some(RepoSort::Downloads),
        "likes" => Some(RepoSort::Likes),
        "lastModified" | "last_modified" => Some(RepoSort::LastModified),
        "createdAt" | "created_at" => Some(RepoSort::CreatedAt),
        "trendingScore" | "trending_score" | "trending" => Some(RepoSort::Trending),
        "relevance" => Some(RepoSort::Relevance),
        _ => None,
    }
}

/// Does `repo` carry every tag in `tags` (case-insensitive)?
pub fn matches_tags(repo: &Repo, tags: &[String]) -> bool {
    if tags.is_empty() {
        return true;
    }
    let present: Vec<String> = repo
        .tag_list()
        .iter()
        .map(|tag| tag.to_ascii_lowercase())
        .collect();
    tags.iter()
        .all(|wanted| present.iter().any(|tag| tag == wanted))
}

/// Build one `ModelInfo`/`DatasetInfo` item for the listing.
///
/// `sha` and `siblings` are `None` unless the caller resolved git: a plain
/// listing must not open a repository per row.
pub fn repo_list_item(
    repo: &Repo,
    query: &ListQuery,
    sha: Option<&str>,
    files: Option<&[String]>,
) -> Value {
    let mut map = Map::new();
    let full_id = repo.full_id();
    map.insert("id".into(), full_id.clone().into());
    if repo.kind() == RepoType::Model {
        map.insert("modelId".into(), full_id.into());
    }
    if let Some(author) = repo.namespace.as_deref().filter(|ns| !ns.is_empty()) {
        map.insert("author".into(), author.into());
    }
    if let Some(sha) = sha {
        map.insert("sha".into(), sha.into());
    }
    map.insert("private".into(), repo.private.into());
    map.insert("disabled".into(), repo.disabled.into());
    map.insert(
        "gated".into(),
        if repo.gated {
            Value::String("auto".into())
        } else {
            Value::Bool(false)
        },
    );
    map.insert("downloads".into(), repo.downloads.into());
    map.insert("likes".into(), repo.likes.into());
    map.insert("lastModified".into(), iso8601(repo.updated_at).into());
    map.insert("createdAt".into(), iso8601(repo.created_at).into());
    map.insert("tags".into(), repo.tag_list().into());
    if let Some(tag) = &repo.pipeline_tag {
        map.insert("pipeline_tag".into(), tag.as_str().into());
    }
    if let Some(name) = &repo.library_name {
        map.insert("library_name".into(), name.as_str().into());
    }
    if query.wants_card_data() {
        if let Some(card) = repo.card_json() {
            map.insert("cardData".into(), card);
        }
    }
    if let Some(files) = files {
        let siblings: Vec<Value> = files
            .iter()
            .map(|path| serde_json::json!({ "rfilename": path }))
            .collect();
        map.insert("siblings".into(), Value::Array(siblings));
    }
    Value::Object(map)
}

/// Percent-encode one query value: unreserved characters stay literal.
fn encode_value(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.as_bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(*byte as char);
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// Absolute `Link: rel="next"` target for the page after `cursor`.
///
/// Every original query pair is preserved (so `search`/`filter`/`sort` survive
/// the walk) except `cursor`, which is replaced.
pub fn next_page_url(
    public_url: &str,
    path: &str,
    pairs: &[(String, String)],
    cursor: i64,
) -> String {
    let mut query = String::new();
    for (key, value) in pairs {
        if key == "cursor" {
            continue;
        }
        if !query.is_empty() {
            query.push('&');
        }
        query.push_str(&encode_value(key));
        if !value.is_empty() {
            query.push('=');
            query.push_str(&encode_value(value));
        }
    }
    if !query.is_empty() {
        query.push('&');
    }
    query.push_str("cursor=");
    query.push_str(&cursor.to_string());
    format!("{}{}?{}", public_url.trim_end_matches('/'), path, query)
}

/// Handle a listing request; failures become [`ApiError`] responses.
pub async fn handle(
    state: &AppState,
    actor: &Actor,
    repo_type: RepoType,
    query: Option<&str>,
) -> Response {
    match list(state, actor, repo_type, query).await {
        Ok(response) => response,
        Err(error) => error.into_response(),
    }
}

async fn list(
    state: &AppState,
    actor: &Actor,
    repo_type: RepoType,
    query: Option<&str>,
) -> Result<Response, ApiError> {
    let parsed = ListQuery::parse(query);
    let pairs = query_pairs(query);
    let filter = RepoFilter {
        repo_type: Some(repo_type),
        search: parsed.search.clone(),
        author: parsed.author.clone(),
        sort: parsed.sort,
        limit: parsed.effective_limit(),
        offset: parsed.cursor,
    };
    let viewer = match actor.id() {
        Some(user_id) => RepoViewer::user(user_id, actor.is_admin()),
        None => RepoViewer::anonymous(),
    };

    let repos = state
        .hub
        .db
        .list_repos(viewer, &filter)
        .await
        .map_err(|err| ApiError::new(HfError::Internal(anyhow::anyhow!(err))))?;

    // Tag filtering happens here because the database filter has no tag clause;
    // it therefore filters the current page only, which keeps pagination
    // consistent with the absolute `cursor` links we hand out.
    let mut repos: Vec<Repo> = repos
        .into_iter()
        .filter(|repo| parsed.matches_tags(repo))
        .collect();

    if parsed.direction == Direction::Asc {
        repos.reverse();
    }

    let mut items = Vec::with_capacity(repos.len());
    for repo in &repos {
        let mut sha = None;
        let mut files = None;
        if parsed.wants_sha() || parsed.wants_siblings() {
            if let Ok(git) = state.hub.open_git(repo) {
                if let Ok(resolved) = git.resolve_rev(&repo.default_branch).await {
                    if parsed.wants_sha() {
                        sha = Some(resolved.commit.clone());
                    }
                    if parsed.wants_siblings() {
                        if let Ok(entries) = git.list_tree(&resolved.commit, "", true).await {
                            files = Some(
                                entries
                                    .into_iter()
                                    .filter(|entry| entry.kind == EntryKind::File)
                                    .map(|entry| entry.path)
                                    .collect::<Vec<_>>(),
                            );
                        }
                    }
                }
            }
        }
        items.push(repo_list_item(
            repo,
            &parsed,
            sha.as_deref(),
            files.as_deref(),
        ));
    }

    let mut response = Json(Value::Array(items)).into_response();
    if repos.len() as i64 >= parsed.effective_limit() {
        let path = format!("/api/{}", repo_type.api_segment());
        let next = next_page_url(
            &state.public_url,
            &path,
            &pairs,
            parsed.cursor + parsed.effective_limit(),
        );
        if let Ok(value) = HeaderValue::from_str(&format!("<{next}>; rel=\"next\"")) {
            response
                .headers_mut()
                .insert(HeaderName::from_static("link"), value);
        }
    }

    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn repo(tags: &str) -> Repo {
        Repo {
            id: "11111111-1111-1111-1111-111111111111".into(),
            repo_type: "model".into(),
            namespace: Some("acme".into()),
            name: "tiny-model".into(),
            private: false,
            gated: false,
            disabled: false,
            created_at: 0,
            updated_at: 1_767_225_600,
            default_branch: "main".into(),
            mirror_id: None,
            card_data: Some(r#"{"license":"mit"}"#.into()),
            tags: tags.into(),
            pipeline_tag: Some("text-generation".into()),
            library_name: Some("transformers".into()),
            downloads: 7,
            likes: 2,
        }
    }

    #[test]
    fn parses_defaults() {
        let query = ListQuery::parse(None);
        assert_eq!(query.search, None);
        assert_eq!(query.author, None);
        assert!(query.tags.is_empty());
        assert_eq!(query.sort, RepoSort::Downloads);
        assert_eq!(query.direction, Direction::Desc);
        assert_eq!(query.limit, DEFAULT_LIMIT);
        assert_eq!(query.cursor, 0);
        assert!(!query.full);
        assert!(!query.card_data);
        assert!(query.expand.is_empty());
    }

    #[test]
    fn parses_full_query() {
        let query = ListQuery::parse(Some(
            "search=bert&search=gpt2&author=acme&filter=safetensors&filter=text-generation\
             &sort=last_modified&direction=asc&limit=5000&cursor=60&full=true&cardData=true\
             &expand=sha&expand[]=siblings",
        ));
        assert_eq!(query.search.as_deref(), Some("bert gpt2"));
        assert_eq!(query.author.as_deref(), Some("acme"));
        assert_eq!(query.tags, vec!["safetensors", "text-generation"]);
        assert_eq!(query.sort, RepoSort::LastModified);
        assert_eq!(query.direction, Direction::Asc);
        assert_eq!(query.limit, MAX_LIMIT);
        assert_eq!(query.cursor, 60);
        assert!(query.full);
        assert!(query.wants_card_data());
        assert!(query.wants_sha());
        assert!(query.wants_siblings());
    }

    #[test]
    fn sort_remaps_both_spellings() {
        assert_eq!(parse_sort("lastModified"), Some(RepoSort::LastModified));
        assert_eq!(parse_sort("last_modified"), Some(RepoSort::LastModified));
        assert_eq!(parse_sort("createdAt"), Some(RepoSort::CreatedAt));
        assert_eq!(parse_sort("created_at"), Some(RepoSort::CreatedAt));
        assert_eq!(parse_sort("trending_score"), Some(RepoSort::Trending));
        assert_eq!(parse_sort("trendingScore"), Some(RepoSort::Trending));
        assert_eq!(parse_sort("likes"), Some(RepoSort::Likes));
        assert_eq!(parse_sort("downloads"), Some(RepoSort::Downloads));
        assert_eq!(parse_sort("nonsense"), None);
    }

    #[test]
    fn ignores_bad_numbers() {
        let query = ListQuery::parse(Some("limit=zero&cursor=-4"));
        assert_eq!(query.limit, DEFAULT_LIMIT);
        assert_eq!(query.cursor, 0);
    }

    #[test]
    fn tag_filters_are_case_insensitive_and_all_required() {
        let repo = repo(r#"["safetensors","text-generation"]"#);
        assert!(matches_tags(&repo, &[]));
        assert!(matches_tags(&repo, &["safetensors".to_owned()]));
        assert!(matches_tags(
            &repo,
            &["SAFETENSORS".to_owned(), "text-generation".to_owned()]
        ));
        assert!(!matches_tags(&repo, &["diffusers".to_owned()]));
    }

    #[test]
    fn shapes_a_plain_item() {
        let query = ListQuery::default();
        let value = repo_list_item(&repo(r#"["safetensors"]"#), &query, None, None);
        assert_eq!(value["id"], "acme/tiny-model");
        assert_eq!(value["modelId"], "acme/tiny-model");
        assert_eq!(value["author"], "acme");
        assert_eq!(value["private"], false);
        assert_eq!(value["gated"], false);
        assert_eq!(value["disabled"], false);
        assert_eq!(value["downloads"], 7);
        assert_eq!(value["likes"], 2);
        assert_eq!(value["tags"][0], "safetensors");
        assert_eq!(value["pipeline_tag"], "text-generation");
        assert_eq!(value["library_name"], "transformers");
        assert_eq!(value["createdAt"], "1970-01-01T00:00:00.000Z");
        assert_eq!(value["lastModified"], "2026-01-01T00:00:00.000Z");
        assert!(value.get("sha").is_none(), "sha needs git, so it is opt-in");
        assert!(value.get("siblings").is_none());
        assert!(value.get("cardData").is_none(), "cardData is opt-in");
    }

    #[test]
    fn shapes_a_full_item() {
        let mut query = ListQuery::default();
        query.card_data = true;
        let files = vec!["config.json".to_owned()];
        let value = repo_list_item(
            &repo(r#"["safetensors"]"#),
            &query,
            Some("abc123"),
            Some(&files),
        );
        assert_eq!(value["sha"], "abc123");
        assert_eq!(value["siblings"][0]["rfilename"], "config.json");
        assert_eq!(value["cardData"]["license"], "mit");
    }

    #[test]
    fn datasets_have_no_model_id() {
        let mut repo = repo("[]");
        repo.repo_type = "dataset".into();
        let value = repo_list_item(&repo, &ListQuery::default(), None, None);
        assert_eq!(value["id"], "acme/tiny-model");
        assert!(value.get("modelId").is_none());
    }

    #[test]
    fn next_link_is_absolute_and_keeps_filters() {
        let pairs = query_pairs(Some("search=a%20b&filter=x&cursor=30&limit=30"));
        let url = next_page_url("http://hf.example", "/api/models", &pairs, 60);
        assert_eq!(
            url,
            "http://hf.example/api/models?search=a%20b&filter=x&limit=30&cursor=60"
        );
        let url = next_page_url("http://hf.example/", "/api/datasets", &[], 30);
        assert_eq!(url, "http://hf.example/api/datasets?cursor=30");
    }
}
