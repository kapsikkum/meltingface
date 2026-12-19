use askama::Template;
use axum::extract::{Form, FromRequest, Query, Request};
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse, Response};
use meltingface_auth::Actor;
use meltingface_core::HfError;
use serde::de::DeserializeOwned;
use subtle::ConstantTimeEq;
use time::OffsetDateTime;
use tower_sessions::Session;

pub(crate) const CSRF_KEY: &str = "csrf";

#[derive(Clone)]
pub(crate) struct Context {
    pub title: String,
    pub actor: Actor,
    pub csrf: String,
}

impl Context {
    pub async fn new(actor: Actor, session: &Session) -> Result<Self, WebError> {
        let csrf = if actor.is_anonymous() {
            String::new()
        } else {
            session
                .get(CSRF_KEY)
                .await
                .map_err(WebError::internal)?
                .unwrap_or_default()
        };
        Ok(Self {
            title: String::new(),
            actor,
            csrf,
        })
    }

    pub fn titled(mut self, title: impl Into<String>) -> Self {
        self.title = title.into();
        self
    }

    pub fn check_csrf(&self, provided: &str) -> Result<(), WebError> {
        if self.csrf.is_empty() || !bool::from(self.csrf.as_bytes().ct_eq(provided.as_bytes())) {
            return Err(WebError(
                StatusCode::FORBIDDEN,
                "This form has expired. Reload the page and try again.".into(),
            ));
        }
        Ok(())
    }

    pub fn require_admin(&self) -> Result<(), WebError> {
        if self.actor.is_admin() {
            Ok(())
        } else {
            Err(HfError::Forbidden.into())
        }
    }
}

pub(crate) struct WebError(pub StatusCode, pub String);

impl WebError {
    pub fn not_found() -> Self {
        Self(
            StatusCode::NOT_FOUND,
            "That page does not exist or isn't visible to you.".into(),
        )
    }

    pub fn internal(err: impl std::fmt::Display) -> Self {
        tracing::error!(error = %err, "web request failed");
        Self(
            StatusCode::INTERNAL_SERVER_ERROR,
            "The hub could not complete this request.".into(),
        )
    }
}

impl From<HfError> for WebError {
    fn from(err: HfError) -> Self {
        match err {
            HfError::Internal(_) => Self::internal(err),
            HfError::RepoNotFound | HfError::RepoNotFoundAnonymous => Self::not_found(),
            _ => Self(err.status(), err.to_string()),
        }
    }
}

#[derive(Template)]
#[template(path = "error.html")]
struct ErrorPage {
    ctx: Context,
    status: u16,
    message: String,
}

impl IntoResponse for WebError {
    fn into_response(self) -> Response {
        let page = ErrorPage {
            ctx: Context {
                title: "Request failed".into(),
                actor: Actor::Anonymous,
                csrf: String::new(),
            },
            status: self.0.as_u16(),
            message: self.1,
        };
        match page.render() {
            Ok(html) => (self.0, Html(html)).into_response(),
            Err(_) => self.0.into_response(),
        }
    }
}

pub(crate) fn render(template: impl Template) -> Result<Response, WebError> {
    Ok(Html(template.render().map_err(WebError::internal)?).into_response())
}

pub(crate) fn render_with_status(
    template: impl Template,
    status: StatusCode,
) -> Result<Response, WebError> {
    let mut response = render(template)?;
    *response.status_mut() = status;
    Ok(response)
}

pub(crate) async fn form<T: DeserializeOwned>(request: Request) -> Result<T, WebError> {
    let Form(data) = Form::<T>::from_request(request, &()).await.map_err(|err| {
        WebError(
            err.status(),
            "Submit the form again with valid values.".into(),
        )
    })?;
    Ok(data)
}

pub(crate) fn query<T: DeserializeOwned>(request: &Request) -> Result<T, WebError> {
    Query::<T>::try_from_uri(request.uri())
        .map(|q| q.0)
        .map_err(|_| {
            WebError(
                StatusCode::BAD_REQUEST,
                "Invalid search or page parameters.".into(),
            )
        })
}

pub(crate) fn date(seconds: i64) -> String {
    let Ok(at) = OffsetDateTime::from_unix_timestamp(seconds) else {
        return "—".into();
    };
    format!("{}", at.date())
}

pub(crate) fn size(bytes: u64) -> String {
    let mut scaled = bytes as f64;
    for unit in ["KiB", "MiB", "GiB", "TiB", "PiB", "EiB"] {
        if scaled < 1024.0 {
            break;
        }
        scaled /= 1024.0;
        if scaled < 1024.0 || unit == "EiB" {
            return format!("{scaled:.1} {unit}");
        }
    }
    format!("{bytes} B")
}
