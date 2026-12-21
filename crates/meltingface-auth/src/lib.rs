//! Users, organizations, tokens, and the single `authorize()` permission gate.
//!
//! Layering: this crate owns *policy* and credential handling, while
//! `meltingface-db` owns storage. HTTP status mapping is exposed through
//! [`AuthDenied::into_hf_error`] so the API and web crates never need to match
//! on individual variants.

mod actor;
mod authenticate;
mod authorized;
mod denied;
mod password;
mod reserved;
mod token;

pub use actor::{Action, Actor, Scope};
pub use authenticate::{
    authenticate, authenticate_bearer_without_touch, authenticate_required,
    authenticate_with_credential, password_actor, AuthConfig, LiveCredential,
};
pub use authorized::{authorize, authorize_or_hf, can_create_in};
pub use denied::{AuthDenied, AuthResult};
pub use password::{hash_password, verify_password, PasswordError};
pub use reserved::{is_reserved, RESERVED_NAMES};
pub use token::{
    base62_encode, generate_token, hash_token, is_token_shaped, parse_authorization, token_scope,
    AuthHeaderError, Credentials, TOKEN_BYTES, TOKEN_ENCODED_LEN, TOKEN_PREFIX,
};
