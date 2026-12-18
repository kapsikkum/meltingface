//! Shared HTTP server state.

use std::sync::Arc;

use meltingface_auth::AuthConfig;
use meltingface_service::push_check::PushHook;
use meltingface_service::Hub;

use crate::mcp::Limits;

/// Everything a handler needs that is not derived from the request.
#[derive(Clone)]
pub struct AppState {
    /// Domain layer: database, blob store, git repos.
    pub hub: Arc<Hub>,
    /// Public base URL used for absolute links (no trailing slash).
    pub public_url: String,
    /// Credential policy (Basic-vs-Bearer knobs).
    pub auth: AuthConfig,
    /// Server-owned pre-receive hook. Without one, Git writes are disabled.
    pub push_hook: Option<Arc<PushHook>>,
    /// Shared budget for MCP requests, including slow or unauthenticated clients.
    pub(crate) mcp_limits: Arc<Limits>,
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
            push_hook: None,
            mcp_limits: Arc::new(Limits::default()),
        }
    }

    /// Enable Git writes using a verified, server-owned hook directory.
    pub fn with_push_hook(mut self, hook: PushHook) -> Self {
        self.push_hook = Some(Arc::new(hook));
        self
    }
}
