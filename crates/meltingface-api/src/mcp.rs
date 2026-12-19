//! Read-only MCP Streamable HTTP, in stateless JSON response mode.

use std::net::Ipv6Addr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::to_bytes;
use axum::extract::{Request, State};
use axum::response::{IntoResponse, Response};
use axum::Json;
use http::{header, uri::Authority, HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use meltingface_auth::{authenticate_bearer_without_touch, Action, Actor, AuthDenied, Scope};
use meltingface_core::{HfError, RepoId, RepoType};
use meltingface_db::{has_search_terms, Repo, RepoViewer};
use meltingface_git::GitRepo;
use serde_json::{json, Map, Value};
use tokio::sync::Semaphore;
use tokio::time::timeout;

use crate::state::AppState;

/// Exact MCP endpoint path shared by API and web routing.
pub const MCP_PATH: &str = "/mcp";
const VERSIONS: [&str; 3] = ["2025-11-25", "2025-06-18", "2025-03-26"];
const BODY_LIMIT: usize = 16 * 1024;
const QUERY_LIMIT: usize = 256;
const RESULT_LIMIT: i64 = 25;
const WORK_TIMEOUT: Duration = Duration::from_secs(5);
const RATE_WINDOW: Duration = Duration::from_secs(1);
const REQUESTS_PER_WINDOW: u32 = 60;
const MAX_IN_FLIGHT: usize = 8;

pub(crate) struct Limits {
    in_flight: Semaphore,
    git_reads: Arc<Semaphore>,
    window: Mutex<RateWindow>,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            in_flight: Semaphore::new(MAX_IN_FLIGHT),
            git_reads: Arc::new(Semaphore::new(MAX_IN_FLIGHT)),
            window: Mutex::new(RateWindow {
                start: Instant::now(),
                count: 0,
            }),
        }
    }
}

struct RateWindow {
    start: Instant,
    count: u32,
}

impl RateWindow {
    fn admit(&mut self, now: Instant) -> bool {
        if now.duration_since(self.start) >= RATE_WINDOW {
            self.start = now;
            self.count = 0;
        }
        if self.count >= REQUESTS_PER_WINDOW {
            return false;
        }
        self.count += 1;
        true
    }
}

#[derive(Default)]
struct Audit {
    actor_id: Option<i64>,
    // These come from constants, never a header, RPC method, or tool argument.
    operation: Option<&'static str>,
}

type Reply = (&'static str, Response);

pub(crate) async fn handle(State(state): State<Arc<AppState>>, request: Request) -> Response {
    let Ok(_permit) = state.mcp_limits.in_flight.try_acquire() else {
        // Do not queue database writes behind an already exhausted budget.
        tracing::info!(operation = "transport", outcome = "busy", "MCP request");
        return uncached(StatusCode::SERVICE_UNAVAILABLE.into_response());
    };
    if !state
        .mcp_limits
        .window
        .lock()
        .is_ok_and(|mut window| window.admit(Instant::now()))
    {
        tracing::info!(
            operation = "transport",
            outcome = "rate_limited",
            "MCP request"
        );
        return uncached(
            (StatusCode::TOO_MANY_REQUESTS, [(header::RETRY_AFTER, "1")]).into_response(),
        );
    }
    let mut audit = Audit::default();
    let (outcome, mut response) = timeout(WORK_TIMEOUT, process(&state, request, &mut audit))
        .await
        .unwrap_or_else(|_| ("timeout", StatusCode::REQUEST_TIMEOUT.into_response()));
    let operation = audit.operation.unwrap_or("transport");
    let status = response.status().as_u16();
    let actor = audit.actor_id.map(|id| format!("user-id:{id}"));
    let details = json!({"operation": operation, "outcome": outcome, "http_status": status});
    let details = details.to_string();
    let recorded = timeout(
        WORK_TIMEOUT,
        state.hub.db.record_audit(
            actor.as_deref(),
            "mcp.request",
            Some(MCP_PATH),
            Some(&details),
        ),
    )
    .await;
    if !matches!(recorded, Ok(Ok(_))) {
        tracing::warn!(operation, outcome, status, actor_id = ?audit.actor_id, "MCP audit write failed");
        if response.status().is_success() {
            response = StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
    }
    uncached(response)
}

fn uncached(mut response: Response) -> Response {
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-store"),
    );
    response
}

async fn process(state: &AppState, request: Request, audit: &mut Audit) -> Reply {
    let (parts, body) = request.into_parts();
    let headers = &parts.headers;
    if !allowed_origin(headers, &state.hub.cfg.mcp_allowed_origins) {
        return ("origin_denied", StatusCode::FORBIDDEN.into_response());
    }

    // Bearer only. Browser sessions, HTTP Basic, and tokens in the URL are not MCP credentials.
    let authorization = single_header(headers, header::AUTHORIZATION)
        .ok()
        .flatten()
        .filter(|value| value.len() <= 256);
    let actor = match authenticate_bearer_without_touch(&state.hub.db, authorization).await {
        Ok(actor) => actor,
        Err(AuthDenied::Internal) => {
            return ("internal", StatusCode::SERVICE_UNAVAILABLE.into_response());
        }
        Err(_) => {
            return (
                "unauthorized",
                (
                    StatusCode::UNAUTHORIZED,
                    [(header::WWW_AUTHENTICATE, "Bearer")],
                )
                    .into_response(),
            );
        }
    };
    audit.actor_id = actor.id();
    // Do not let clients accidentally hand an MCP integration a push credential.
    if actor.scope() != Scope::Read {
        return ("scope_denied", StatusCode::FORBIDDEN.into_response());
    }

    match single_header(headers, HeaderName::from_static("mcp-protocol-version")) {
        Ok(None) => {} // 2025-03-26 baseline; the tool result format is common to all versions.
        Ok(Some(version)) if VERSIONS.contains(&version) => {}
        _ => return ("protocol_version", StatusCode::BAD_REQUEST.into_response()),
    }
    if parts.method != Method::POST {
        return (
            "method_not_allowed",
            (StatusCode::METHOD_NOT_ALLOWED, [(header::ALLOW, "POST")]).into_response(),
        );
    }
    if parts.uri.query().is_some() {
        return ("query_not_allowed", StatusCode::BAD_REQUEST.into_response());
    }
    if !single_header(headers, header::CONTENT_TYPE)
        .ok()
        .flatten()
        .and_then(|value| value.split(';').next())
        .is_some_and(|media| media.trim().eq_ignore_ascii_case("application/json"))
    {
        return (
            "media_type",
            StatusCode::UNSUPPORTED_MEDIA_TYPE.into_response(),
        );
    }
    if !accepts(headers, "application/json") || !accepts(headers, "text/event-stream") {
        return ("not_acceptable", StatusCode::NOT_ACCEPTABLE.into_response());
    }

    let Ok(bytes) = to_bytes(body, BODY_LIMIT).await else {
        return ("body_limit", StatusCode::PAYLOAD_TOO_LARGE.into_response());
    };
    let Ok(message) = serde_json::from_slice::<Value>(&bytes) else {
        return (
            "parse_error",
            (
                StatusCode::BAD_REQUEST,
                rpc_error(&Value::Null, -32700, "Parse error"),
            )
                .into_response(),
        );
    };
    dispatch(state, &actor, &message, audit).await
}

async fn dispatch(state: &AppState, actor: &Actor, message: &Value, audit: &mut Audit) -> Reply {
    let invalid = || {
        (
            "invalid_request",
            (
                StatusCode::BAD_REQUEST,
                rpc_error(&Value::Null, -32600, "Invalid request"),
            )
                .into_response(),
        )
    };
    let Some(message) = message.as_object() else {
        return invalid();
    };
    if message.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return invalid();
    }
    let Some(method) = message.get("method").and_then(Value::as_str) else {
        // This server never sends a request, so no client response is expected.
        if message.contains_key("result") || message.contains_key("error") {
            return (
                "unexpected_response",
                StatusCode::BAD_REQUEST.into_response(),
            );
        }
        return invalid();
    };
    if message.contains_key("result") || message.contains_key("error") {
        return invalid();
    }
    let params = message.get("params");
    let Some(id) = message.get("id") else {
        // Stateless transport: there is nothing to initialize or cancel server-side.
        if matches!(
            method,
            "notifications/initialized" | "notifications/cancelled"
        ) && params.is_none_or(Value::is_object)
        {
            audit.operation = Some("notification");
            return ("accepted", StatusCode::ACCEPTED.into_response());
        }
        return (
            "invalid_notification",
            StatusCode::BAD_REQUEST.into_response(),
        );
    };
    if !(id.is_i64() || id.is_u64() || id.as_str().is_some_and(|s| s.len() <= 128)) {
        return invalid();
    }
    if params.is_some_and(|value| !value.is_object()) {
        return invalid_params(id);
    }

    let result = match method {
        "initialize" => {
            audit.operation = Some("initialize");
            let Some(result) = params.and_then(initialize) else {
                return invalid_params(id);
            };
            result
        }
        "ping" => {
            audit.operation = Some("ping");
            json!({})
        }
        "tools/list" => {
            audit.operation = Some("tools.list");
            if params.is_some_and(|value| value.get("cursor").is_some()) {
                return invalid_params(id);
            }
            list_tools()
        }
        "tools/call" => {
            audit.operation = Some("tools.call");
            return call_tool(state, actor, id, params, audit).await;
        }
        _ => {
            audit.operation = Some("unknown_method");
            return (
                "method_not_found",
                rpc_error(id, -32601, "Method not found").into_response(),
            );
        }
    };
    ("ok", rpc_result(id, result).into_response())
}

fn initialize(params: &Value) -> Option<Value> {
    let version = params.get("protocolVersion")?.as_str()?;
    if version.is_empty() || version.len() > 32 {
        return None;
    }
    params.get("capabilities")?.as_object()?;
    let client = params.get("clientInfo")?.as_object()?;
    client.get("name")?.as_str()?;
    client.get("version")?.as_str()?;
    let version = if VERSIONS.contains(&version) {
        version
    } else {
        VERSIONS[0]
    };
    Some(json!({
        "protocolVersion": version,
        "capabilities": {"tools": {}},
        "serverInfo": {"name": "meltingface", "version": env!("CARGO_PKG_VERSION")}
    }))
}

const SEARCH: &str = "local_search";
const INSPECT: &str = "repo_inspect";
const MIRROR: &str = "mirror_status";

fn list_tools() -> Value {
    let repo_type = json!({"type":"string", "enum":["model","dataset"]});
    let repo_args = json!({
        "type":"object", "additionalProperties":false, "required":["repo_type","repo_id"],
        "properties": {"repo_type":repo_type, "repo_id":{"type":"string","minLength":1,"maxLength":193}}
    });
    let tool = |name, description, schema| {
        json!({
            "name":name, "description":description, "inputSchema":schema,
            "annotations":{"readOnlyHint":true,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false}
        })
    };
    json!({"tools":[
        tool(SEARCH, "Search readable local repository IDs by word prefix. Never searches upstream.", json!({
            "type":"object", "additionalProperties":false, "required":["query"],
            "properties": {
                "query":{"type":"string","minLength":1,"maxLength":QUERY_LIMIT},
                "repo_type":repo_type,
                "limit":{"type":"integer","minimum":1,"maximum":RESULT_LIMIT,"default":10}
            }
        })),
        tool(INSPECT, "Read local repository metadata and its default branch commit, without opening files.", repo_args.clone()),
        tool(MIRROR, "Read the local mirror state and last successful sync time for one readable repository.", repo_args)
    ]})
}

async fn call_tool(
    state: &AppState,
    actor: &Actor,
    id: &Value,
    params: Option<&Value>,
    audit: &mut Audit,
) -> Reply {
    let Some(params) = params.and_then(Value::as_object) else {
        return invalid_params(id);
    };
    if params.contains_key("task") {
        return invalid_params(id);
    }
    let Some(name) = params.get("name").and_then(Value::as_str) else {
        return invalid_params(id);
    };
    audit.operation = Some(match name {
        SEARCH => SEARCH,
        INSPECT => INSPECT,
        MIRROR => MIRROR,
        _ => {
            return (
                "unknown_tool",
                rpc_error(id, -32602, "Unknown tool").into_response(),
            )
        }
    });
    let Some(args) = params.get("arguments").and_then(Value::as_object) else {
        return invalid_params(id);
    };
    match run_tool(state, actor, name, args).await {
        Ok(result) => (
            "ok",
            tool_result(id, false, result.to_string()).into_response(),
        ),
        Err(error) => {
            let (outcome, message) = match error {
                ToolError::Missing => ("not_found", "Repository not found."),
                ToolError::Denied => ("repo_denied", "Repository access denied."),
                ToolError::Internal => ("internal", "Local metadata unavailable."),
                ToolError::Busy => ("busy", "Local repository inspection is busy."),
                ToolError::Invalid => (
                    "invalid_arguments",
                    "Tool arguments do not match its input schema or limits.",
                ),
            };
            (outcome, tool_result(id, true, message).into_response())
        }
    }
}

#[derive(Debug)]
enum ToolError {
    Invalid,
    Missing,
    Denied,
    Internal,
    Busy,
}

impl From<HfError> for ToolError {
    fn from(error: HfError) -> Self {
        match error {
            HfError::RepoNotFound | HfError::RepoNotFoundAnonymous => Self::Missing,
            HfError::GatedRepo | HfError::Disabled | HfError::Forbidden => Self::Denied,
            _ => Self::Internal,
        }
    }
}

async fn run_tool(
    state: &AppState,
    actor: &Actor,
    name: &str,
    args: &Map<String, Value>,
) -> Result<Value, ToolError> {
    if name == SEARCH {
        return search(state, actor, args).await;
    }
    if !args
        .keys()
        .all(|key| matches!(key.as_str(), "repo_type" | "repo_id"))
    {
        return Err(ToolError::Invalid);
    }
    let kind = args
        .get("repo_type")
        .and_then(repo_type)
        .ok_or(ToolError::Invalid)?;
    let id = args
        .get("repo_id")
        .and_then(Value::as_str)
        .ok_or(ToolError::Invalid)?;
    let id = RepoId::parse(id).map_err(|_| ToolError::Invalid)?;
    let repo = state
        .hub
        .db
        .repo_by_full_id_without_card(kind, &id)
        .await
        .map_err(|_| ToolError::Internal)?
        .ok_or(ToolError::Missing)?;
    state.hub.authorize(actor, &repo, Action::Read).await?;

    if name == MIRROR {
        let status = state
            .hub
            .db
            .mirror_status_by_repo(&repo.id)
            .await
            .map_err(|_| ToolError::Internal)?;
        let mirror = status.map(|(state, last_sync_at)| {
            let state = match state.as_str() {
                "pending" => "pending",
                "syncing" => "syncing",
                "ready" => "ready",
                "error" => "error",
                "paused" => "paused",
                _ => "unknown",
            };
            json!({"state":state, "last_sync_at":last_sync_at})
        });
        return Ok(json!({"repo_id":id.to_string(), "repo_type":kind.as_str(), "mirror":mirror}));
    }

    let path = state.hub.repo_path(&repo);
    let branch = repo.default_branch.clone();
    let permit = Arc::clone(&state.mcp_limits.git_reads)
        .try_acquire_owned()
        .map_err(|_| ToolError::Busy)?;
    let sha = tokio::task::spawn_blocking(move || {
        // A timed-out request cannot cancel blocking I/O. Hold its Git slot until the work exits.
        let _permit = permit;
        GitRepo::read_branch_commit(&path, &branch)
    })
    .await
    .map_err(|_| ToolError::Internal)??;
    let mut result = summary(&repo, &id);
    result["sha"] = json!(sha);
    Ok(result)
}

async fn search(
    state: &AppState,
    actor: &Actor,
    args: &Map<String, Value>,
) -> Result<Value, ToolError> {
    if !args
        .keys()
        .all(|key| matches!(key.as_str(), "query" | "repo_type" | "limit"))
    {
        return Err(ToolError::Invalid);
    }
    let query = args
        .get("query")
        .and_then(Value::as_str)
        .filter(|s| s.len() <= QUERY_LIMIT && has_search_terms(s))
        .ok_or(ToolError::Invalid)?;
    let kind = match args.get("repo_type") {
        Some(value) => Some(repo_type(value).ok_or(ToolError::Invalid)?),
        None => None,
    };
    let limit = match args.get("limit") {
        Some(value) => value
            .as_i64()
            .filter(|n| (1..=RESULT_LIMIT).contains(n))
            .ok_or(ToolError::Invalid)?,
        None => 10,
    };
    let viewer = RepoViewer::user(actor.id().ok_or(ToolError::Denied)?, actor.is_admin());
    let repos = state
        .hub
        .db
        .search_readable_repo_ids(viewer, kind, query, limit)
        .await
        .map_err(|_| ToolError::Internal)?;
    let mut results = Vec::with_capacity(repos.len());
    for repo in repos {
        let Ok(id) = repo.repo_id() else { continue };
        // A matching SQL row is only a candidate; the shared gate controls disclosure.
        match state
            .hub
            .authorize(actor, &repo, Action::Read)
            .await
            .map_err(ToolError::from)
        {
            Ok(()) => results.push(summary(&repo, &id)),
            Err(ToolError::Missing | ToolError::Denied) => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(json!({"repositories":results}))
}

fn repo_type(value: &Value) -> Option<RepoType> {
    match value.as_str()? {
        "model" => Some(RepoType::Model),
        "dataset" => Some(RepoType::Dataset),
        _ => None,
    }
}

fn summary(repo: &Repo, id: &RepoId) -> Value {
    json!({
        "repo_id":id.to_string(), "repo_type":repo.kind().as_str(),
        "private":repo.private, "gated":repo.gated, "disabled":repo.disabled,
        "created_at":repo.created_at, "updated_at":repo.updated_at
    })
}

fn tool_result(id: &Value, is_error: bool, text: impl Into<String>) -> Json<Value> {
    let text: String = text.into();
    rpc_result(
        id,
        json!({"isError":is_error, "content":[{"type":"text", "text":text}]}),
    )
}

fn rpc_result(id: &Value, result: Value) -> Json<Value> {
    Json(json!({"jsonrpc":"2.0", "id":id, "result":result}))
}

fn rpc_error(id: &Value, code: i32, message: &str) -> Json<Value> {
    Json(json!({"jsonrpc":"2.0", "id":id, "error":{"code":code, "message":message}}))
}

fn invalid_params(id: &Value) -> Reply {
    (
        "invalid_params",
        rpc_error(id, -32602, "Invalid params").into_response(),
    )
}

fn single_header(headers: &HeaderMap, name: HeaderName) -> Result<Option<&str>, ()> {
    let all = headers.get_all(name);
    let mut values = all.iter();
    let value = values
        .next()
        .map(HeaderValue::to_str)
        .transpose()
        .map_err(|_| ())?;
    if values.next().is_some() {
        Err(())
    } else {
        Ok(value)
    }
}

fn accepts(headers: &HeaderMap, media_type: &str) -> bool {
    headers
        .get_all(header::ACCEPT)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|range| {
            let mut parts = range.split(';').map(str::trim);
            parts
                .next()
                .is_some_and(|part| part.eq_ignore_ascii_case(media_type))
                && parts.all(|part| match part.split_once('=') {
                    Some((name, value)) if name.trim().eq_ignore_ascii_case("q") => value
                        .trim()
                        .parse::<f32>()
                        .is_ok_and(|q| q > 0.0 && q <= 1.0),
                    _ => true,
                })
        })
}

fn allowed_origin(headers: &HeaderMap, allowlist: &[String]) -> bool {
    match single_header(headers, header::ORIGIN) {
        Ok(None) => true,
        Ok(Some(origin)) => valid_origin(origin) && allowlist.iter().any(|entry| entry == origin),
        Err(()) => false,
    }
}

fn valid_origin(value: &str) -> bool {
    if value.len() > 512 {
        return false;
    }
    let Some((scheme, rest)) = value.split_once("://") else {
        return false;
    };
    if !matches!(scheme, "http" | "https") {
        return false;
    }
    let Ok(authority) = rest.parse::<Authority>() else {
        return false;
    };
    let host = authority.host();
    let valid_host = if let Some(ip) = host.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
        ip.parse::<Ipv6Addr>().is_ok()
    } else {
        !host.is_empty()
            && host
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'))
    };
    // Exclude user info, paths, and invalid/overflowing ports, even if configured.
    valid_host
        && rest.strip_prefix(host).is_some_and(|suffix| {
            suffix.is_empty()
                || suffix.strip_prefix(':').is_some_and(|port| {
                    !port.is_empty()
                        && port.bytes().all(|b| b.is_ascii_digit())
                        && authority.port_u16().is_some()
                })
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn origins_are_exact_and_must_be_http_origins() {
        for origin in [
            "https://hub.example",
            "http://127.0.0.1:8080",
            "http://[::1]:8080",
        ] {
            assert!(valid_origin(origin), "{origin}");
        }
        for invalid in [
            "null",
            "*",
            "https://hub.example/",
            "https://user@hub.example",
            "https://hub.example@hub.example:443",
            "https://hub.example:65536",
            "https://hub.example?secret",
            "https://hub.example#secret",
            "https://hub.example,https://evil.example",
            "https://hub.example:foo",
        ] {
            assert!(!valid_origin(invalid), "{invalid}");
        }
        let mut headers = HeaderMap::new();
        let allowlist = ["https://hub.example".to_owned()];
        assert!(allowed_origin(&headers, &[]));
        headers.insert(
            header::ORIGIN,
            HeaderValue::from_static("https://hub.example"),
        );
        assert!(allowed_origin(&headers, &allowlist));
        assert!(!allowed_origin(&headers, &[]));
        headers.append(
            header::ORIGIN,
            HeaderValue::from_static("https://hub.example"),
        );
        assert!(!allowed_origin(&headers, &allowlist));
    }

    #[test]
    fn accept_ranges_are_case_insensitive_and_exclude_q_zero() {
        let mut headers = HeaderMap::new();
        headers.append(
            header::ACCEPT,
            HeaderValue::from_static("Application/JSON; q=0.9"),
        );
        headers.append(
            header::ACCEPT,
            HeaderValue::from_static("text/plain, Text/Event-Stream;q=0"),
        );
        assert!(accepts(&headers, "application/json"));
        assert!(!accepts(&headers, "text/event-stream"));
    }

    #[test]
    fn rate_budget_renews_without_a_queue() {
        let start = Instant::now();
        let mut window = RateWindow { start, count: 0 };
        for _ in 0..REQUESTS_PER_WINDOW {
            assert!(window.admit(start));
        }
        assert!(!window.admit(start + Duration::from_millis(999)));
        assert!(window.admit(start + RATE_WINDOW));
        assert_eq!(window.count, 1);
    }
}
