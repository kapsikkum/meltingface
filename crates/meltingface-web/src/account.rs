use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use askama::Template;
use axum::extract::{ConnectInfo, Request};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Redirect, Response};
use meltingface_auth::{can_create_in, generate_token, password_actor, Actor, Scope};
use meltingface_core::{HfError, RepoId, RepoType};
use meltingface_db::{Mirror, Token, User};
use meltingface_service::{db_error, users};
use serde::Deserialize;
use tokio::sync::Semaphore;
use tower_sessions::{Expiry, Session};

use crate::routes::repo_url;
use crate::views::{date, form, render, Context, WebError, CSRF_KEY};
use crate::WebState;

const USER_ID: &str = "user_id";

pub(crate) struct LoginLimits {
    attempts: Mutex<HashMap<IpAddr, (Instant, u8)>>,
    workers: Semaphore,
}

impl Default for LoginLimits {
    fn default() -> Self {
        Self {
            attempts: Mutex::default(),
            workers: Semaphore::new(4),
        }
    }
}

impl LoginLimits {
    fn allow(&self, source: IpAddr) -> bool {
        const WINDOW: Duration = Duration::from_secs(60);
        const MAX_SOURCES: usize = 4096;
        let Ok(mut attempts) = self.attempts.lock() else {
            return false;
        };
        let now = Instant::now();
        if attempts.len() >= MAX_SOURCES && !attempts.contains_key(&source) {
            attempts.retain(|_, (start, _)| now.duration_since(*start) < WINDOW);
            if attempts.len() >= MAX_SOURCES {
                return false;
            }
        }
        let (start, count) = attempts.entry(source).or_insert((now, 0));
        if now.duration_since(*start) >= WINDOW {
            (*start, *count) = (now, 0);
        }
        if *count >= 12 {
            return false;
        }
        *count += 1;
        true
    }
}

pub(crate) async fn session_actor(state: &WebState, session: &Session) -> Result<Actor, WebError> {
    let Some(id) = session
        .get::<i64>(USER_ID)
        .await
        .map_err(WebError::internal)?
    else {
        return Ok(Actor::Anonymous);
    };
    let user = state.app.hub.db.user_by_id(id).await.map_err(db_error)?;
    match user.filter(User::is_active) {
        Some(user) => Ok(Actor::user(
            user.id,
            user.username,
            user.is_admin,
            Scope::Full,
        )),
        None => {
            session.flush().await.map_err(WebError::internal)?;
            Ok(Actor::Anonymous)
        }
    }
}

#[derive(Template)]
#[template(path = "login.html")]
struct Login {
    ctx: Context,
    error: Option<&'static str>,
}

pub(crate) async fn login_form(mut ctx: Context, session: &Session) -> Result<Response, WebError> {
    if !ctx.actor.is_anonymous() {
        return Ok(Redirect::to("/").into_response());
    }
    ctx.csrf = match session.get(CSRF_KEY).await.map_err(WebError::internal)? {
        Some(csrf) => csrf,
        None => {
            let csrf = generate_token();
            session.set_expiry(Some(Expiry::OnInactivity(time::Duration::minutes(20))));
            session
                .insert(CSRF_KEY, &csrf)
                .await
                .map_err(WebError::internal)?;
            csrf
        }
    };
    render(Login {
        ctx: ctx.titled("Sign in"),
        error: None,
    })
}

#[derive(Deserialize)]
struct LoginForm {
    csrf: String,
    username: String,
    password: String,
}

pub(crate) async fn login(
    state: &WebState,
    mut ctx: Context,
    session: Session,
    request: Request,
) -> Result<Response, WebError> {
    if !ctx.actor.is_anonymous() {
        return Ok(Redirect::to("/").into_response());
    }
    let addr = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map_or(IpAddr::V4(Ipv4Addr::UNSPECIFIED), |info| info.0.ip());
    let input = form::<LoginForm>(request).await?;
    ctx.csrf = session
        .get(CSRF_KEY)
        .await
        .map_err(WebError::internal)?
        .unwrap_or_default();
    ctx.check_csrf(&input.csrf)?;
    let limited = || {
        WebError(
            StatusCode::TOO_MANY_REQUESTS,
            "Too many sign-in attempts. Try again in a minute.".into(),
        )
    };
    if !state.login.allow(addr) {
        return Err(limited());
    }
    let _worker = state.login.workers.try_acquire().map_err(|_| limited())?;
    let actor = password_actor(&state.app.hub.db, input.username.trim(), &input.password)
        .await
        .map_err(|e| WebError::from(e.into_hf_error()))?;
    let Some(id) = actor.and_then(|a| a.id()) else {
        let mut response = render(Login {
            ctx: ctx.titled("Sign in"),
            error: Some("Username or password is incorrect."),
        })?;
        *response.status_mut() = StatusCode::UNAUTHORIZED;
        return Ok(response);
    };
    session.cycle_id().await.map_err(WebError::internal)?;
    session
        .insert(USER_ID, id)
        .await
        .map_err(WebError::internal)?;
    session
        .insert(CSRF_KEY, generate_token())
        .await
        .map_err(WebError::internal)?;
    session.set_expiry(Some(Expiry::AtDateTime(
        time::OffsetDateTime::now_utc() + time::Duration::hours(24),
    )));
    Ok(Redirect::to("/").into_response())
}

#[derive(Deserialize)]
struct CsrfForm {
    csrf: String,
}

pub(crate) async fn logout(
    ctx: Context,
    session: Session,
    request: Request,
) -> Result<Response, WebError> {
    let input = form::<CsrfForm>(request).await?;
    ctx.check_csrf(&input.csrf)?;
    session.flush().await.map_err(WebError::internal)?;
    Ok(Redirect::to("/").into_response())
}

#[derive(Template)]
#[template(path = "tokens.html")]
struct Tokens {
    ctx: Context,
    tokens: Vec<TokenRow>,
    created: Option<String>,
}

struct TokenRow {
    id: i64,
    name: String,
    scope: String,
    created: String,
    used: String,
}

impl From<Token> for TokenRow {
    fn from(t: Token) -> Self {
        Self {
            id: t.id,
            name: t.name,
            scope: t.scope,
            created: date(t.created_at),
            used: t.last_used_at.map(date).unwrap_or_else(|| "Never".into()),
        }
    }
}

pub(crate) async fn tokens(
    state: &WebState,
    ctx: Context,
    created: Option<String>,
) -> Result<Response, WebError> {
    let Some(username) = ctx.actor.name() else {
        return Ok(Redirect::to("/login").into_response());
    };
    let tokens = users::list_tokens(&state.app.hub, username)
        .await?
        .into_iter()
        .map(TokenRow::from)
        .collect();
    render(Tokens {
        ctx: ctx.titled("Access tokens"),
        tokens,
        created,
    })
}

#[derive(Deserialize)]
struct CreateTokenForm {
    csrf: String,
    name: String,
    scope: String,
}

pub(crate) async fn create_token(
    state: &WebState,
    ctx: Context,
    request: Request,
) -> Result<Response, WebError> {
    let input = form::<CreateTokenForm>(request).await?;
    ctx.check_csrf(&input.csrf)?;
    let username = ctx.actor.name().ok_or(HfError::Forbidden)?;
    let name = input.name.trim();
    if name.chars().count() > 80 || name.chars().any(char::is_control) {
        return Err(HfError::BadRequest(
            "Token name must be at most 80 characters, with no control characters.".into(),
        )
        .into());
    }
    let secret = users::create_token(&state.app.hub, username, name, &input.scope).await?;
    // Do not put plaintext in the URL, session store or any subsequent GET.
    tokens(state, ctx, Some(secret)).await
}

#[derive(Deserialize)]
struct RevokeTokenForm {
    csrf: String,
    id: i64,
}

pub(crate) async fn revoke_token(
    state: &WebState,
    ctx: Context,
    request: Request,
) -> Result<Response, WebError> {
    let input = form::<RevokeTokenForm>(request).await?;
    ctx.check_csrf(&input.csrf)?;
    let id = ctx.actor.id().ok_or(HfError::Forbidden)?;
    users::revoke_token_by_id(&state.app.hub, id, input.id).await?;
    Ok(Redirect::to("/settings/tokens").into_response())
}

#[derive(Template)]
#[template(path = "new.html")]
struct NewRepo {
    ctx: Context,
    owners: Vec<String>,
}

pub(crate) async fn new_form(state: &WebState, ctx: Context) -> Result<Response, WebError> {
    let (Some(id), Some(username)) = (ctx.actor.id(), ctx.actor.name()) else {
        return Ok(Redirect::to("/login").into_response());
    };
    let mut owners = vec![username.to_owned()];
    let db = &state.app.hub.db;
    for org in db.list_user_orgs(id).await.map_err(db_error)? {
        if let Some(namespace) = db.resolve_namespace(&org.name).await.map_err(db_error)? {
            if can_create_in(db, &ctx.actor, &namespace).await.is_ok() {
                owners.push(org.name);
            }
        }
    }
    render(NewRepo {
        ctx: ctx.titled("New repository"),
        owners,
    })
}

#[derive(Deserialize)]
pub(crate) struct VisibilityForm {
    pub csrf: String,
    pub visibility: Visibility,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Visibility {
    Public,
    Private,
}

impl Visibility {
    pub fn private(&self) -> bool {
        matches!(self, Self::Private)
    }
}

#[derive(Deserialize)]
struct NewRepoForm {
    csrf: String,
    owner: String,
    name: String,
    kind: RepoType,
    visibility: Visibility,
}

pub(crate) async fn new_repo(
    state: &WebState,
    ctx: Context,
    request: Request,
) -> Result<Response, WebError> {
    let input = form::<NewRepoForm>(request).await?;
    ctx.check_csrf(&input.csrf)?;
    let id = RepoId::new(Some(input.owner), input.name.trim())
        .map_err(|e| HfError::BadRequest(e.to_string()))?;
    let repo = state
        .app
        .hub
        .create_repo(
            Some(&ctx.actor),
            input.kind,
            &id,
            input.visibility.private(),
            "main",
        )
        .await?;
    Ok(Redirect::to(&repo_url(&repo)).into_response())
}

#[derive(Template)]
#[template(path = "admin-users.html")]
struct AdminUsers {
    ctx: Context,
    users: Vec<UserRow>,
}

struct UserRow {
    name: String,
    date: String,
    admin: bool,
    disabled: bool,
}

pub(crate) async fn admin_users(state: &WebState, ctx: Context) -> Result<Response, WebError> {
    ctx.require_admin()?;
    let users = users::list_users(&state.app.hub)
        .await?
        .into_iter()
        .map(|user| UserRow {
            name: user.username,
            date: date(user.created_at),
            admin: user.is_admin,
            disabled: user.disabled,
        })
        .collect();
    render(AdminUsers {
        ctx: ctx.titled("Admin: Users"),
        users,
    })
}

#[derive(Template)]
#[template(path = "admin-mirrors.html")]
struct AdminMirrors {
    ctx: Context,
    mirrors: Vec<MirrorRow>,
    queued: i64,
}

struct MirrorRow {
    repo: String,
    kind: String,
    state: String,
    synced: String,
}

impl From<Mirror> for MirrorRow {
    fn from(mirror: Mirror) -> Self {
        Self {
            repo: mirror.upstream_repo,
            kind: mirror.upstream_type,
            state: mirror.state,
            synced: mirror
                .last_sync_at
                .map(date)
                .unwrap_or_else(|| "Never".into()),
        }
    }
}

pub(crate) async fn admin_mirrors(state: &WebState, ctx: Context) -> Result<Response, WebError> {
    ctx.require_admin()?;
    let db = &state.app.hub.db;
    let (mirrors, queued) =
        tokio::try_join!(db.list_mirrors(), db.queued_job_count(None)).map_err(db_error)?;
    render(AdminMirrors {
        ctx: ctx.titled("Admin: Mirrors"),
        mirrors: mirrors.into_iter().map(MirrorRow::from).collect(),
        queued,
    })
}
