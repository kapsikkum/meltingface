use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use askama::Template;
use axum::extract::{ConnectInfo, Request};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Redirect, Response};
use meltingface_auth::{can_create_in, generate_token, password_actor, Actor, Scope};
use meltingface_core::{HfError, RepoId, RepoType};
use meltingface_db::{Token, User};
use meltingface_service::{db_error, users};
use serde::Deserialize;
use tokio::sync::Semaphore;
use tower_sessions::{Expiry, Session};

use crate::routes::repo_url;
use crate::views::{date, form, render, render_with_status, Context, WebError, CSRF_KEY};
use crate::WebState;

const USER_ID: &str = "user_id";

pub(crate) struct LoginLimits {
    attempts: Mutex<HashMap<IpAddr, (Instant, u8)>>,
    workers: Arc<Semaphore>,
}

impl Default for LoginLimits {
    fn default() -> Self {
        Self {
            attempts: Mutex::default(),
            workers: Arc::new(Semaphore::new(4)),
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

fn login_source(request: &Request, trusted_proxies: &[IpAddr]) -> IpAddr {
    let Some(peer) = request.extensions().get::<ConnectInfo<SocketAddr>>() else {
        return IpAddr::V4(Ipv4Addr::UNSPECIFIED);
    };
    let peer = peer.0.ip().to_canonical();
    if !trusted_proxies.iter().any(|ip| ip.to_canonical() == peer) {
        return peer;
    }
    let values = request.headers().get_all("x-real-ip");
    let mut values = values.iter();
    match (values.next(), values.next()) {
        (Some(value), None) => value
            .to_str()
            .ok()
            .and_then(|value| value.parse::<IpAddr>().ok())
            .map_or(peer, |ip| ip.to_canonical()),
        _ => peer,
    }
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
    let addr = login_source(&request, &state.app.hub.cfg.trusted_login_proxies);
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
    let worker = state
        .login
        .workers
        .clone()
        .try_acquire_owned()
        .map_err(|_| limited())?;
    let db = state.app.hub.db.clone();
    // A disconnected HTTP client must not release the global permit while the
    // blocking password verification is still running.
    let actor = tokio::spawn(async move {
        let _worker = worker;
        password_actor(&db, input.username.trim(), &input.password).await
    })
    .await
    .map_err(WebError::internal)?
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
    error: Option<&'static str>,
    form: TokenFields,
}

#[derive(Default)]
struct TokenFields {
    name: String,
    write: bool,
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

pub(crate) async fn tokens(state: &WebState, ctx: Context) -> Result<Response, WebError> {
    token_page(state, ctx, None, TokenFields::default(), None).await
}

async fn token_page(
    state: &WebState,
    ctx: Context,
    created: Option<String>,
    form: TokenFields,
    error: Option<&'static str>,
) -> Result<Response, WebError> {
    let Some(username) = ctx.actor.name() else {
        return Ok(Redirect::to("/login").into_response());
    };
    let tokens = users::list_tokens(&state.app.hub, username)
        .await?
        .into_iter()
        .map(TokenRow::from)
        .collect();
    render_with_status(
        Tokens {
            ctx: ctx.titled("Access tokens"),
            tokens,
            created,
            error,
            form,
        },
        if error.is_some() {
            StatusCode::BAD_REQUEST
        } else {
            StatusCode::OK
        },
    )
}

#[derive(Deserialize)]
struct CreateTokenForm {
    #[serde(default)]
    csrf: String,
    #[serde(default)]
    name: String,
    #[serde(default)]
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
    let error = if name.is_empty() {
        Some("Enter a token name.")
    } else if name.chars().count() > 80 || name.chars().any(char::is_control) {
        Some("Token name must be at most 80 characters, with no control characters.")
    } else if !users::TOKEN_SCOPES.contains(&input.scope.as_str()) {
        Some("Choose read or write for the token scope.")
    } else {
        None
    };
    if error.is_some() {
        return token_page(
            state,
            ctx,
            None,
            TokenFields {
                name: input.name,
                write: input.scope == "write",
            },
            error,
        )
        .await;
    }
    let secret = users::create_token(&state.app.hub, username, name, &input.scope).await?;
    // Do not put plaintext in the URL, session store or any subsequent GET.
    token_page(state, ctx, Some(secret), TokenFields::default(), None).await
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
    error: Option<&'static str>,
    form: NewRepoFields,
}

struct NewRepoFields {
    owner: String,
    name: String,
    kind: &'static str,
    visibility: &'static str,
}

async fn available_owners(
    state: &WebState,
    actor: &Actor,
) -> Result<Option<Vec<String>>, WebError> {
    let Some((id, username)) = actor.id().zip(actor.name()) else {
        return Ok(None);
    };
    let mut owners = vec![username.to_owned()];
    let db = &state.app.hub.db;
    for org in db.list_user_orgs(id).await.map_err(db_error)? {
        if let Some(namespace) = db.resolve_namespace(&org.name).await.map_err(db_error)? {
            if can_create_in(db, actor, &namespace).await.is_ok() {
                owners.push(org.name);
            }
        }
    }
    Ok(Some(owners))
}

fn new_repo_error(
    ctx: Context,
    owners: Vec<String>,
    form: NewRepoFields,
    message: &'static str,
    status: StatusCode,
) -> Result<Response, WebError> {
    render_with_status(
        NewRepo {
            ctx: ctx.titled("New repository"),
            owners,
            error: Some(message),
            form,
        },
        status,
    )
}

pub(crate) async fn new_form(state: &WebState, ctx: Context) -> Result<Response, WebError> {
    let Some(owners) = available_owners(state, &ctx.actor).await? else {
        return Ok(Redirect::to("/login").into_response());
    };
    render(NewRepo {
        ctx: ctx.titled("New repository"),
        form: NewRepoFields {
            owner: String::new(),
            name: String::new(),
            kind: "model",
            visibility: "public",
        },
        owners,
        error: None,
    })
}

fn parse_visibility(value: &str) -> Option<bool> {
    match value {
        "public" => Some(false),
        "private" => Some(true),
        _ => None,
    }
}

#[derive(Deserialize)]
struct NewRepoForm {
    #[serde(default)]
    csrf: String,
    #[serde(default)]
    owner: String,
    #[serde(default)]
    name: String,
    #[serde(default)]
    kind: String,
    #[serde(default)]
    visibility: String,
}

impl NewRepoForm {
    fn kind(&self) -> Option<RepoType> {
        match self.kind.as_str() {
            "model" => Some(RepoType::Model),
            "dataset" => Some(RepoType::Dataset),
            _ => None,
        }
    }

    fn validate(&self) -> Result<(RepoId, RepoType, bool), &'static str> {
        if self.owner.is_empty() {
            return Err("Choose an owner.");
        }
        if self.name.trim().is_empty() {
            return Err("Enter a repository name.");
        }
        let id = RepoId::new(Some(self.owner.clone()), self.name.trim()).map_err(|_| {
            "Use 1–96 letters, digits, dots, underscores or hyphens for the repository name. Start with a letter or digit and do not end with .git."
        })?;
        let kind = self.kind().ok_or("Choose model or dataset.")?;
        let private = parse_visibility(&self.visibility).ok_or("Choose public or private.")?;
        Ok((id, kind, private))
    }

    fn into_fields(self) -> NewRepoFields {
        NewRepoFields {
            kind: self.kind().map_or("", RepoType::as_str),
            visibility: match parse_visibility(&self.visibility) {
                Some(true) => "private",
                Some(false) => "public",
                None => "",
            },
            owner: self.owner,
            name: self.name,
        }
    }
}

pub(crate) async fn new_repo(
    state: &WebState,
    ctx: Context,
    request: Request,
) -> Result<Response, WebError> {
    let input = form::<NewRepoForm>(request).await?;
    ctx.check_csrf(&input.csrf)?;
    let owners = available_owners(state, &ctx.actor)
        .await?
        .ok_or(HfError::Forbidden)?;
    // For non-admins, unlisted owners are forbidden whether they exist or not.
    if !ctx.actor.is_admin() && !input.owner.is_empty() && !owners.contains(&input.owner) {
        return Err(HfError::Forbidden.into());
    }
    let (id, kind, private) = match input.validate() {
        Ok(fields) => fields,
        Err(message) => {
            return new_repo_error(
                ctx,
                owners,
                input.into_fields(),
                message,
                StatusCode::BAD_REQUEST,
            )
        }
    };
    match state
        .app
        .hub
        .create_repo(Some(&ctx.actor), kind, &id, private, "main")
        .await
    {
        Ok(repo) => Ok(Redirect::to(&repo_url(&repo)).into_response()),
        Err(HfError::Conflict(_)) => new_repo_error(
            ctx,
            owners,
            input.into_fields(),
            "A repository of this type already exists with that name and owner.",
            StatusCode::CONFLICT,
        ),
        Err(err) => Err(err.into()),
    }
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

#[cfg(test)]
mod login_tests {
    use super::*;
    use axum::body::Body;

    fn source(peer: Option<&str>, real: &[&str], trusted: &[IpAddr]) -> IpAddr {
        let mut request = Request::new(Body::empty());
        if let Some(peer) = peer {
            request
                .extensions_mut()
                .insert(ConnectInfo(peer.parse::<SocketAddr>().unwrap()));
        }
        let headers = request.headers_mut();
        headers.insert("forwarded", "for=192.0.2.99".parse().unwrap());
        headers.insert("x-forwarded-for", "192.0.2.99".parse().unwrap());
        for value in real {
            headers.append("x-real-ip", value.parse().unwrap());
        }
        login_source(&request, trusted)
    }

    #[test]
    fn only_an_exact_trusted_peer_can_supply_one_bare_client_ip() {
        let proxy = "127.0.0.1".parse::<IpAddr>().unwrap();
        let truth = "192.0.2.7".parse::<IpAddr>().unwrap();
        let direct = "192.0.2.8".parse::<IpAddr>().unwrap();
        let trusted = &[proxy];
        assert_eq!(
            source(Some("192.0.2.8:123"), &["192.0.2.7"], trusted),
            direct
        );
        assert_eq!(source(Some("127.0.0.1:123"), &["192.0.2.7"], &[]), proxy);
        assert_eq!(
            source(Some("127.0.0.1:123"), &["192.0.2.7"], trusted),
            truth
        );
        assert_eq!(
            source(
                Some("[::ffff:127.0.0.1]:123"),
                &["::ffff:192.0.2.7"],
                trusted
            ),
            truth
        );
        for bad in [
            vec![],
            vec!["192.0.2.7", "192.0.2.7"],
            vec!["192.0.2.7,192.0.2.8"],
            vec!["192.0.2.7:443"],
        ] {
            assert_eq!(source(Some("127.0.0.1:123"), &bad, trusted), proxy);
        }
        assert_eq!(
            source(None, &["192.0.2.7"], trusted),
            IpAddr::V4(Ipv4Addr::UNSPECIFIED)
        );
    }

    #[test]
    fn rate_budget_follows_resolved_client_but_worker_cap_is_global() {
        let limits = LoginLimits::default();
        let trusted = &["127.0.0.1".parse().unwrap()];
        for last in 1..=12 {
            let direct = source(
                Some("192.0.2.8:123"),
                &[&format!("198.51.100.{last}")],
                trusted,
            );
            assert!(limits.allow(direct));
        }
        assert!(!limits.allow(source(Some("192.0.2.8:456"), &["198.51.100.50"], trusted)));
        let via_proxy = |ip| source(Some("127.0.0.1:123"), &[ip], trusted);
        for _ in 0..12 {
            assert!(limits.allow(via_proxy("198.51.100.5")));
        }
        assert!(!limits.allow(via_proxy("198.51.100.5")));
        assert!(limits.allow(via_proxy("198.51.100.6")));
        let permits: Vec<_> = (0..4)
            .map(|_| limits.workers.try_acquire().unwrap())
            .collect();
        assert!(limits.allow(via_proxy("198.51.100.7")));
        assert!(limits.workers.try_acquire().is_err());
        drop(permits);
        assert!(limits.workers.try_acquire().is_ok());
    }
}
