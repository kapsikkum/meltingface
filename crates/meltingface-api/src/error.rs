//! [`ApiError`]: the one place where [`HfError`] becomes an HTTP response.
//!
//! huggingface_hub keys off the status code *and* `X-Error-Code`, and puts
//! `X-Error-Message` (single line) into the exception text. The JSON body is
//! cosmetic but included for humans and for the `{"error": ...}` convention.

use axum::response::{IntoResponse, Response};
use axum::Json;
use http::header::{self, HeaderName, HeaderValue};
use http::{HeaderMap, StatusCode};
use meltingface_core::HfError;
use serde_json::json;

/// `X-Repo-Commit`: the resolved 40-character commit for a resolve request.
pub const X_REPO_COMMIT: &str = "x-repo-commit";
/// `X-Error-Code`: the stable Hugging Face error code.
pub const X_ERROR_CODE: &str = "x-error-code";
/// `X-Error-Message`: human readable, single line.
pub const X_ERROR_MESSAGE: &str = "x-error-message";
/// `X-Request-Id`: surfaces as `HfHubHTTPError.request_id`.
pub const X_REQUEST_ID: &str = "x-request-id";

/// An [`HfError`] plus optional response metadata.
#[derive(Debug)]
pub struct ApiError {
    /// The error itself; decides status and `X-Error-Code`.
    pub error: HfError,
    /// Commit sha to advertise in `X-Repo-Commit` (resolve 404s).
    pub commit: Option<String>,
    /// Overrides [`HfError::message`] (for example "not mirrored").
    pub message: Option<String>,
}

impl ApiError {
    /// Wrap an error without extra metadata.
    pub fn new(error: HfError) -> Self {
        Self {
            error,
            commit: None,
            message: None,
        }
    }

    /// Attach the resolved commit sha.
    pub fn with_commit(mut self, commit: impl Into<String>) -> Self {
        self.commit = Some(commit.into());
        self
    }

    /// Override the client-visible message.
    pub fn with_message(mut self, message: impl Into<String>) -> Self {
        self.message = Some(message.into());
        self
    }
}

impl From<HfError> for ApiError {
    fn from(error: HfError) -> Self {
        Self::new(error)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        if let HfError::Internal(err) = &self.error {
            tracing::error!(error = %err, "internal error");
        }

        let status = self.error.status();
        let message = self.message.unwrap_or_else(|| self.error.message());
        let mut headers = HeaderMap::new();

        if let Some(code) = self.error.code() {
            headers.insert(
                HeaderName::from_static(X_ERROR_CODE),
                HeaderValue::from_static(code),
            );
        }
        if let Some(value) = header_value(&message) {
            headers.insert(HeaderName::from_static(X_ERROR_MESSAGE), value);
        }
        if let Some(commit) = self.commit {
            if let Some(value) = header_value(&commit) {
                headers.insert(HeaderName::from_static(X_REPO_COMMIT), value);
            }
        }
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );

        (status, headers, Json(json!({ "error": message }))).into_response()
    }
}

/// Build a header value from untrusted-ish text: single line, ASCII only.
pub fn header_value(text: &str) -> Option<HeaderValue> {
    let sanitized: String = text
        .chars()
        .map(|ch| match ch {
            '\r' | '\n' | '\t' => ' ',
            ch if ch.is_ascii() && !ch.is_ascii_control() => ch,
            _ => '?',
        })
        .collect();
    HeaderValue::from_str(&sanitized).ok()
}

/// A plain JSON error response with no HF error code.
pub fn json_error(status: StatusCode, message: &str) -> Response {
    let mut headers = HeaderMap::new();
    if let Some(value) = header_value(message) {
        headers.insert(HeaderName::from_static(X_ERROR_MESSAGE), value);
    }
    (status, headers, Json(json!({ "error": message }))).into_response()
}

/// A `501 Not Implemented` stub with a TODO message.
pub fn not_implemented(todo: &str) -> Response {
    json_error(
        StatusCode::NOT_IMPLEMENTED,
        &format!("not implemented: {todo} (TODO: follow-up M1 wave)"),
    )
}

/// A `405 Method Not Allowed` response advertising `allowed`.
pub fn method_not_allowed(allowed: &'static [http::Method]) -> Response {
    use http::header::ALLOW;
    let allow = allowed
        .iter()
        .map(http::Method::as_str)
        .collect::<Vec<_>>()
        .join(", ");
    let mut response = json_error(StatusCode::METHOD_NOT_ALLOWED, "Method Not Allowed");
    if let Some(value) = header_value(&allow) {
        response.headers_mut().insert(ALLOW, value);
    }
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitizes_messages() {
        assert_eq!(header_value("ok").expect("value").to_str().unwrap(), "ok");
        let value = header_value("line1\nline2").expect("value");
        assert_eq!(value.to_str().unwrap(), "line1 line2");
        let value = header_value("caf\u{e9}").expect("value");
        assert_eq!(value.to_str().unwrap(), "caf?");
    }
}
