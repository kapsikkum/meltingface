//! Names that cannot be used as usernames, organization names, or repos because
//! they collide with a route or with the git transport.
//!
//! Route layout (see the plan): `/{type}/{repo}/resolve/...` means a
//! single-segment id such as `api` would shadow the API. Anything starting with
//! `.` is rejected as well, so `.git`, `.well-known`, and dotfiles never reach
//! the repo machinery.

/// Names reserved by routes, static assets, or the git transport.
///
/// Matched case-insensitively.
pub const RESERVED_NAMES: &[&str] = &[
    "api",
    "datasets",
    "models",
    "spaces",
    "settings",
    "login",
    "logout",
    "join",
    "new",
    "admin",
    "organizations",
    "docs",
    "static",
    "assets",
    "healthz",
    "metrics",
    "lfs",
    "blobs",
    "xet",
    "-",
];

/// `true` when `name` must not become a namespace or repo id.
///
/// Rules: empty names, names starting with `.`, and anything in
/// [`RESERVED_NAMES`]. The comparison is case-insensitive, matching the
/// namespace table's `COLLATE NOCASE` uniqueness.
pub fn is_reserved(name: &str) -> bool {
    if name.is_empty() || name.starts_with('.') {
        return true;
    }
    RESERVED_NAMES
        .iter()
        .any(|reserved| name.eq_ignore_ascii_case(reserved))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_route_collisions() {
        for name in [
            "api",
            "API",
            "datasets",
            "models",
            "spaces",
            "settings",
            "login",
            "logout",
            "join",
            "new",
            "admin",
            "organizations",
            "docs",
            "static",
            "assets",
            "healthz",
            "metrics",
            "lfs",
            "blobs",
            "xet",
            "-",
        ] {
            assert!(is_reserved(name), "{name} must be reserved");
        }
    }

    #[test]
    fn rejects_dot_prefixed() {
        assert!(is_reserved(".git"));
        assert!(is_reserved(".well-known"));
        assert!(is_reserved(""));
        assert!(!is_reserved("git"));
        assert!(!is_reserved("gpt2"));
    }

    #[test]
    fn allows_ordinary_names() {
        for name in ["alice", "acme-corp", "bert_base", "v1.2", "model2"] {
            assert!(!is_reserved(name), "{name} must be allowed");
        }
    }
}
