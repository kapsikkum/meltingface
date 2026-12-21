//! axum routers and handlers for the Hugging Face compatible Hub API.
//!
//! [`router`] serves `/healthz`, the Hub API, Git/LFS, and Xet routes.
//! Unsupported Hugging Face routes parsed into a typed [`route::Route`] are
//! answered with `501 Not Implemented`.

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
mod upload;
pub mod util;
pub mod whoami;
pub mod xet;
mod xet_read;

pub use app::router;
pub use error::ApiError;
pub use mcp::MCP_PATH;
pub use state::AppState;
