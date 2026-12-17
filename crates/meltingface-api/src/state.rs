//! Shared HTTP server state.

use std::sync::Arc;

use meltingface_auth::AuthConfig;
use meltingface_service::Hub;

/// Everything a handler needs that is not derived from the request.
#[derive(Clone)]
pub struct AppState {
    /// Domain layer: database, blob store, git repos.
    pub hub: Arc<Hub>,
    /// Public base URL used for absolute links (no trailing slash).
    pub public_url: String,
    /// Credential policy (Basic-vs-Bearer knobs).
    pub auth: AuthConfig,
}

impl AppState {
    /// Build state from its parts.
    pub fn new(hub: Arc<Hub>, public_url: impl Into<String>, auth: AuthConfig) -> Self {
        let mut public_url = public_url.into();
        while public_url.ends_with('/') {
            public_url.pop();
        }
        Self {
            hub,
            public_url,
            auth,
        }
    }
}
