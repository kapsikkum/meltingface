//! `Actor` extractor: turns the `Authorization` header into credentials.
//!
//! Both `Bearer <token>` and `Basic <username>:<token>` are accepted through
//! [`meltingface_auth::authenticate`]. A malformed or unknown credential is a
//! `401` with `X-Error-Message: Invalid credentials in Authorization header`
//! (the exact string HF clients use to suppress the 401→RepoNotFound remap).

use std::sync::Arc;

use axum::extract::FromRequestParts;
use http::header;
use http::request::Parts;
use meltingface_auth::{authenticate_with_credential, Actor, LiveCredential};
use meltingface_core::HfError;

use crate::error::ApiError;
use crate::state::AppState;

/// An authenticated (or explicitly anonymous) caller.
pub struct AuthActor(pub Actor, pub Option<LiveCredential>);

impl FromRequestParts<Arc<AppState>> for AuthActor {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &Arc<AppState>,
    ) -> Result<Self, Self::Rejection> {
        // The CAS surface authenticates with its own `mfx1.` bearer token,
        // verified by the handler; parsing it here would turn every CAS request
        // into a 401. The router serves `/xet` on a dedicated route, so this is
        // a second line of defence rather than the primary path.
        if crate::xet::is_cas_path(parts.uri.path()) {
            return Ok(AuthActor(Actor::anonymous(), None));
        }
        let header = match parts.headers.get(header::AUTHORIZATION) {
            None => None,
            Some(value) => Some(
                value
                    .to_str()
                    .map_err(|_| ApiError::new(HfError::Unauthorized))?,
            ),
        };
        match authenticate_with_credential(&state.hub.db, header, &state.auth).await {
            Ok(Some((actor, credential))) => Ok(AuthActor(actor, Some(credential))),
            Ok(None) => Ok(AuthActor(Actor::anonymous(), None)),
            Err(denied) => Err(ApiError::new(denied.into_hf_error())),
        }
    }
}
