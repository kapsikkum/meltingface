//! Server-rendered Hub pages with a separate browser session boundary.

mod account;
mod browse;
mod cards;
mod catalog;
mod discovery;
mod git_storage;
mod jobs;
mod mirrors;
mod overview;
mod profile;
mod repo_stats;
mod repos;
mod routes;
mod settings;
mod viewer;
mod views;
mod watches;

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{header, HeaderValue, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::Router;
use meltingface_api::{app::ResolveSessionActor, route::Route, AppState};
use rust_embed::RustEmbed;
use tokio::sync::Semaphore;
use tower::ServiceExt;
use tower_sessions::{
    cookie::SameSite, session::Expiry, ExpiredDeletion, Session, SessionManagerLayer,
};
use tower_sessions_sqlx_store::SqliteStore;

use crate::account::{session_actor, LoginLimits};
use crate::routes::Page;
use crate::views::{Context, WebError};

const COOKIE: &str = "melt_session";
const FORM_LIMIT: usize = 8 * 1024;
const METADATA_CONCURRENCY: usize = 4;
const VIEWER_CONCURRENCY: usize = 2;

#[derive(Clone)]
pub(crate) struct WebState {
    pub app: Arc<AppState>,
    pub login: Arc<LoginLimits>,
    pub metadata_checks: Arc<Semaphore>,
    pub mirror_plans: Arc<Semaphore>,
    pub git_measurements: Arc<Semaphore>,
    pub parquet_previews: Arc<Semaphore>,
}

#[derive(Clone)]
struct Lanes {
    ui: Router,
    api: Router,
    resolve_with_session: Router,
    mcp_enabled: bool,
}

/// Serve the browser and Hub API on one origin. Only matched browser paths
/// or cookie-authenticated GET/HEAD resolve requests get session middleware.
pub async fn router(app: Arc<AppState>) -> anyhow::Result<Router> {
    let store = SqliteStore::new(app.hub.db.write_pool().clone());
    store.migrate().await?;
    let gc_store = store.clone();
    // Stop when the database closes. Keep retrying transient SQLite errors.
    let pool = app.hub.db.write_pool().clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(3600));
        loop {
            tokio::select! {
                _ = pool.close_event() => break,
                _ = interval.tick() => {
                    if let Err(err) = gc_store.delete_expired().await {
                        tracing::warn!(error = %err, "failed to clean up expired web sessions");
                    }
                }
            }
        }
    });
    let sessions = SessionManagerLayer::new(store)
        .with_name(COOKIE)
        .with_http_only(true)
        .with_secure(app.public_url.to_ascii_lowercase().starts_with("https://"))
        .with_same_site(SameSite::Lax)
        .with_expiry(Expiry::OnInactivity(time::Duration::hours(24)));
    let state = WebState {
        app: Arc::clone(&app),
        login: Arc::new(LoginLimits::default()),
        metadata_checks: Arc::new(Semaphore::new(METADATA_CONCURRENCY)),
        mirror_plans: Arc::new(Semaphore::new(2)),
        git_measurements: Arc::new(Semaphore::new(2)),
        parquet_previews: Arc::new(Semaphore::new(VIEWER_CONCURRENCY)),
    };
    let mcp_enabled = app.hub.cfg.mcp_enabled;
    let api = meltingface_api::router(app);
    let ui = Router::new()
        .fallback(dispatch)
        .layer(DefaultBodyLimit::max(FORM_LIMIT))
        .layer(sessions.clone())
        .with_state(state.clone());
    let resolve_with_session = api
        .clone()
        .layer(middleware::from_fn_with_state(state, resolve_identity))
        .layer(sessions);
    Ok(Router::new().fallback(select_lane).with_state(Lanes {
        ui,
        api,
        resolve_with_session,
        mcp_enabled,
    }))
}

async fn select_lane(State(lanes): State<Lanes>, mut request: Request) -> Response {
    let path = request.uri().path();
    let head = request.method() == Method::HEAD;
    // `/mcp` would otherwise look like a legacy model card to the browser lane.
    let page = if lanes.mcp_enabled && path == meltingface_api::MCP_PATH {
        None
    } else {
        routes::page(request.method(), path)
    };
    if let Some(page) = page {
        let mut response = if page == Page::Static {
            static_asset(path)
        } else {
            request.extensions_mut().insert(Arc::new(page));
            let mut response = lanes
                .ui
                .oneshot(request)
                .await
                .unwrap_or_else(|err| match err {});
            page_headers(&mut response);
            response
        };
        if head {
            *response.body_mut() = Body::empty();
        }
        return response;
    }

    // Leave token-authenticated and cookieless API/Git traffic untouched.
    let cookie_download = !request.headers().contains_key(header::AUTHORIZATION)
        && request
            .headers()
            .get_all(header::COOKIE)
            .iter()
            .any(|value| {
                value.to_str().is_ok_and(|v| {
                    v.split(';')
                        .any(|s| s.trim_start().starts_with("melt_session="))
                })
            })
        && (head || request.method() == Method::GET)
        && path.split('/').take(5).any(|part| part == "resolve")
        && matches!(meltingface_api::route::parse(path), Route::Resolve { .. });
    let router = if cookie_download {
        lanes.resolve_with_session
    } else {
        lanes.api
    };
    router
        .oneshot(request)
        .await
        .unwrap_or_else(|err| match err {})
}

async fn resolve_identity(
    State(state): State<WebState>,
    session: Session,
    mut request: Request,
    next: Next,
) -> Result<Response, WebError> {
    let actor = session_actor(&state, &session).await?;
    if !actor.is_anonymous() {
        request.extensions_mut().insert(ResolveSessionActor(actor));
    }
    let mut response = next.run(request).await;
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-store"),
    );
    response
        .headers_mut()
        .append(header::VARY, HeaderValue::from_static("Cookie"));
    Ok(response)
}

async fn dispatch(
    State(state): State<WebState>,
    session: Session,
    request: Request,
) -> Result<Response, WebError> {
    let page = request
        .extensions()
        .get::<Arc<Page>>()
        .cloned()
        .ok_or_else(WebError::not_found)?;
    let actor = session_actor(&state, &session).await?;
    let ctx = Context::new(actor, &session).await?;
    let post = request.method() == Method::POST;
    match page.as_ref() {
        Page::Home => browse::home(&state, ctx).await,
        Page::Search => browse::search(&state, ctx, request).await,
        Page::Catalog(kind) => catalog::page(&state, ctx, *kind, request).await,
        Page::Profile(name, tab) => profile::page(&state, ctx, name, *tab, request).await,
        Page::ProfileSettings => profile::own_edit(&state, ctx, request).await,
        Page::Follow(name) | Page::Unfollow(name) => {
            let following = matches!(page.as_ref(), Page::Follow(_));
            profile::set_following(&state, ctx, name, following, request).await
        }
        Page::Login if !post => account::login_form(ctx, &session).await,
        Page::Login => account::login(&state, ctx, session, request).await,
        Page::Logout => account::logout(ctx, session, request).await,
        Page::New if !post => account::new_form(&state, ctx).await,
        Page::New => account::new_repo(&state, ctx, request).await,
        Page::Tokens if !post => account::tokens(&state, ctx).await,
        Page::Tokens => account::create_token(&state, ctx, request).await,
        Page::RevokeToken => account::revoke_token(&state, ctx, request).await,
        Page::AdminOverview => overview::page(&state, ctx).await,
        Page::AdminUsers => account::admin_users(&state, ctx).await,
        Page::AdminJobs => jobs::page(&state, ctx, request).await,
        Page::AdminMirrors => mirrors::dashboard(&state, ctx, false).await,
        Page::AdminMirrorStatus => mirrors::dashboard(&state, ctx, true).await,
        Page::AdminMirrorNew => mirrors::new_form(&state, ctx, &request),
        Page::AdminMirrorPreview => mirrors::preview(&state, ctx, &session, request).await,
        Page::AdminMirrorSelect => mirrors::select(&state, ctx, &session, request).await,
        Page::AdminMirrorEnqueue => mirrors::enqueue(&state, ctx, &session, request).await,
        Page::AdminMirrorRetry => mirrors::retry(&state, ctx, request).await,
        Page::AdminWatches => watches::page(&state, ctx, request).await,
        Page::Repo(kind, id, tab) => repos::page(&state, ctx, *kind, id, tab, request).await,
        Page::Static => Err(WebError::not_found()),
    }
}

fn page_headers(response: &mut Response) {
    let headers = response.headers_mut();
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-store"),
    );
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("same-origin"),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(header::CONTENT_SECURITY_POLICY, HeaderValue::from_static(
        "default-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'",
    ));
}

#[derive(RustEmbed)]
#[folder = "assets/"]
struct Assets;

fn static_asset(path: &str) -> Response {
    let name = path.strip_prefix("/static/").unwrap_or_default();
    let mime = match name {
        "app.css" | "admin.css" => "text/css; charset=utf-8",
        "htmx.min.js" | "header.js" | "catalog.js" => "text/javascript; charset=utf-8",
        "favicon.svg" => "image/svg+xml",
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    let Some(file) = Assets::get(name) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    (
        [
            (header::CONTENT_TYPE, mime),
            (header::CACHE_CONTROL, "public, max-age=3600"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        file.data.into_owned(),
    )
        .into_response()
}
