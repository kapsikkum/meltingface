//! axum routers and handlers for the Hugging Face compatible Hub API.
//!
//! Milestone M1 wiring: [`router`] serves `/healthz`, the `resolve` download
//! endpoint (HEAD/GET with exact HF headers and Range support), `repo_info`
//! (`/api/{models,datasets}/{repo}[/revision/{rev}]`), and the read-only
//! listings `tree`, `paths-info`, `refs` and `commits`. Every other HF route is
//! parsed into a typed [`route::Route`] and answered with `501 Not Implemented`
//! plus a TODO, so a follow-up wave can fill them in without touching the
//! dispatcher.

pub mod app;
pub mod auth;
pub mod branches;
pub mod commit;
pub mod commits;
pub mod error;
pub mod git_http;
pub mod lfs;
pub mod list;
mod mcp;
pub mod paths_info;
pub mod preupload;
pub mod refs;
pub mod repo_info;
pub mod repos;
pub mod resolve;
pub mod route;
pub mod state;
pub mod tree;
pub mod util;
pub mod whoami;
pub mod xet;
mod xet_read;

pub use app::router;
pub use error::ApiError;
pub use mcp::MCP_PATH;
pub use state::AppState;
