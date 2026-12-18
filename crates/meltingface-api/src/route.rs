//! Hand-written URL routing.
//!
//! axum cannot express these paths directly: a repo id is one *or* two path
//! segments (`gpt2` vs `acme/model`), a revision is a single percent-encoded
//! segment (`refs%2Fpr%2F1`), and a file path keeps literal `/`. So the
//! fallback handler calls [`parse`], which produces a typed [`Route`].
//!
//! Disambiguation rule (plan §4): a keyword segment at index 2 means a
//! two-segment repo id, else a keyword at index 1 means a legacy one-segment
//! id. Keywords are `resolve|blob|tree|raw` for downloads, `info` (git and LFS)
//! and the git RPC names.
//!
//! The parser never touches the filesystem or git: it only validates ids, so
//! path traversal cannot reach the disk from here.

use meltingface_core::{RepoId, RepoType, Revision};

use crate::util::{decode_path, percent_decode};

/// First path segments that can never be a model repo id.
pub const RESERVED_FIRST_SEGMENTS: &[&str] = &[
    "api",
    "assets",
    "datasets",
    "spaces",
    "kernels",
    "healthz",
    "xet",
    "static",
    "login",
    "logout",
    "join",
    "oauth",
    "settings",
    "admin",
    "organizations",
    "users",
    "docs",
    "blog",
    "pricing",
    "new",
    "repos",
    "buckets",
    "favicon.ico",
    "robots.txt",
    ".well-known",
];

/// Git smart-HTTP service requested by a path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GitService {
    /// Read-only fetch/clone.
    UploadPack,
    /// Push.
    ReceivePack,
}

/// A fully parsed request path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Route {
    /// `GET|HEAD /{repo}/resolve/{rev}/{path...}` and the dataset-prefixed form.
    Resolve {
        /// Model or dataset.
        repo_type: RepoType,
        /// Validated repo id.
        id: RepoId,
        /// Revision segment, percent-decoded (`refs/pr/1`, `dev/feature`).
        revision: Revision,
        /// File path inside the repo (`/`-separated, decoded).
        path: String,
    },
    /// `GET /api/{t}/{repo}[/revision/{rev}]`.
    RepoInfo {
        /// Model or dataset.
        repo_type: RepoType,
        /// Validated repo id.
        id: RepoId,
        /// `None` means the default branch.
        revision: Option<Revision>,
    },
    /// `GET /api/{t}/{repo}/tree/{rev}[/{path...}]` (M1 wave 2).
    Tree {
        /// Model or dataset.
        repo_type: RepoType,
        /// Validated repo id.
        id: RepoId,
        /// Revision.
        revision: Revision,
        /// Subdirectory, decoded.
        path: String,
    },
    /// `POST /api/{t}/{repo}/paths-info/{rev}` (M1 wave 2).
    PathsInfo {
        /// Model or dataset.
        repo_type: RepoType,
        /// Validated repo id.
        id: RepoId,
        /// Revision.
        revision: Revision,
    },
    /// `GET /api/{t}/{repo}/refs` (M1 wave 2).
    Refs {
        /// Model or dataset.
        repo_type: RepoType,
        /// Validated repo id.
        id: RepoId,
    },
    /// `GET /api/{t}/{repo}/commits/{rev}` (M1 wave 2).
    Commits {
        /// Model or dataset.
        repo_type: RepoType,
        /// Validated repo id.
        id: RepoId,
        /// Revision.
        revision: Revision,
    },
    /// `GET /api/{models,datasets}` — repo listing (M1 wave 2).
    RepoList {
        /// Model or dataset.
        repo_type: RepoType,
    },
    /// `GET /{repo}[.git]/info/refs?service=...`.
    GitInfoRefs {
        /// Model or dataset.
        repo_type: RepoType,
        /// Validated repo id.
        id: RepoId,
    },
    /// `POST /{repo}[.git]/{git-upload-pack,git-receive-pack}`.
    GitRpc {
        /// Model or dataset.
        repo_type: RepoType,
        /// Validated repo id.
        id: RepoId,
        /// Which pack service.
        service: GitService,
    },
    /// `POST /{repo}[.git]/info/lfs/objects/batch`.
    LfsBatch {
        /// Model or dataset.
        repo_type: RepoType,
        /// Validated repo id.
        id: RepoId,
    },
    /// `POST /{repo}[.git]/info/lfs/locks/verify` and
    /// `GET /{repo}[.git]/info/lfs/locks`.
    LfsLocksVerify {
        /// Model or dataset.
        repo_type: RepoType,
        /// Validated repo id.
        id: RepoId,
    },
    /// `GET|HEAD /{repo}[.git]/lfs/objects/{oid}` — the download action URL
    /// handed out by the batch API.
    LfsObject {
        /// Model or dataset.
        repo_type: RepoType,
        /// Validated repo id.
        id: RepoId,
        /// Raw (percent-decoded) sha256 oid, validated by the handler.
        oid: String,
    },
    /// `PUT /lfs/upload/{oid}` — the signed upload action URL.
    LfsUpload {
        /// Raw (percent-decoded) sha256 oid, validated by the handler.
        oid: String,
    },
    /// `POST /lfs/verify/{oid}` — the signed verification action URL.
    LfsVerify {
        /// Raw (percent-decoded) sha256 oid, validated by the handler.
        oid: String,
    },
    /// `GET /api/{t}/{repo}/xet-write-token/{rev}` and `.../xet-read-token/{rev}`.
    /// `write` selects between them; the CAS token itself is minted by
    /// `crate::xet`.
    XetToken {
        /// Model or dataset.
        repo_type: RepoType,
        /// Validated repo id.
        id: RepoId,
        /// Revision segment; the literal `None` when the client asked for a PR.
        revision: Revision,
        /// `true` for `xet-write-token`, `false` for `xet-read-token`.
        write: bool,
    },
    /// `/xet/...` — the Xet CAS surface (`docs/xet-ingest.md` §6). Only the
    /// prefix is reserved here; the segments after it are parsed by
    /// `crate::xet::parse_cas`.
    Xet {
        /// Path segments after the leading `xet`.
        tail: Vec<String>,
    },
    /// `POST /api/repos/create`.
    ReposCreate,
    /// `DELETE /api/repos/delete`.
    ReposDelete,
    /// `POST /api/repos/move`.
    ReposMove,
    /// `PUT /api/{t}/{repo}/settings`.
    Settings {
        /// Model or dataset.
        repo_type: RepoType,
        /// Validated repo id.
        id: RepoId,
    },
    /// `POST /api/{t}/{repo}/preupload/{rev}`.
    Preupload {
        /// Model or dataset.
        repo_type: RepoType,
        /// Validated repo id.
        id: RepoId,
        /// Target revision.
        revision: Revision,
    },
    /// `POST /api/{t}/{repo}/commit/{rev}`.
    Commit {
        /// Model or dataset.
        repo_type: RepoType,
        /// Validated repo id.
        id: RepoId,
        /// Target revision (a branch name in practice).
        revision: Revision,
    },
    /// `POST|DELETE /api/{t}/{repo}/branch/{branch}`.
    Branch {
        /// Model or dataset.
        repo_type: RepoType,
        /// Validated repo id.
        id: RepoId,
        /// Percent-decoded branch name.
        name: String,
    },
    /// `POST /api/{t}/{repo}/tag/{rev}` and `DELETE .../tag/{tag}`: the same
    /// segment is a revision on create and a tag name on delete.
    Tag {
        /// Model or dataset.
        repo_type: RepoType,
        /// Validated repo id.
        id: RepoId,
        /// Percent-decoded revision or tag name.
        name: String,
    },
    /// An API endpoint without a repo id whose handler lands in a later wave.
    UnsupportedApi {
        /// Endpoint name for the TODO message.
        action: String,
    },
    /// A recognized path whose handler lands in a later wave (settings,
    /// preupload, commit, branch, tag, Xet tokens, ...).
    Unsupported {
        /// Model or dataset.
        repo_type: RepoType,
        /// Validated repo id.
        id: RepoId,
        /// First segment after the repo id, for the TODO message.
        action: String,
    },
    /// No route matched.
    Unknown,
}

/// Parse a request path (percent-encoded, with a leading `/`).
pub fn parse(path: &str) -> Route {
    let path = path.trim_start_matches('/');
    let mut segments: Vec<&str> = path.split('/').collect();
    while segments.last() == Some(&"") {
        segments.pop();
    }
    if segments.is_empty() || segments.iter().any(|segment| segment.is_empty()) {
        return Route::Unknown;
    }

    if segments[0] == "api" {
        return parse_api(&segments);
    }
    if segments[0] == "lfs" {
        return parse_lfs(&segments);
    }

    // The CAS surface lives under `/xet`, outside the Hub repo namespace.
    if segments[0] == "xet" {
        return Route::Xet {
            tail: segments[1..]
                .iter()
                .map(|segment| (*segment).to_owned())
                .collect(),
        };
    }

    let (repo_type, body) = if segments[0] == "datasets" && segments.len() > 1 {
        (RepoType::Dataset, &segments[1..])
    } else {
        (RepoType::Model, &segments[..])
    };
    if repo_type == RepoType::Model && RESERVED_FIRST_SEGMENTS.contains(&segments[0]) {
        return Route::Unknown;
    }

    parse_file(repo_type, body)
}

fn parse_file(repo_type: RepoType, body: &[&str]) -> Route {
    if let Some(index) = keyword_index(body, is_file_keyword) {
        let Some(id) = body
            .get(..index)
            .and_then(|segments| repo_id_from(segments, false))
        else {
            return Route::Unknown;
        };
        let rest = body.get(index + 1..).unwrap_or(&[]);
        let Some(revision) = rest.first().and_then(|segment| revision(segment)) else {
            return Route::Unknown;
        };
        let path = decode_path(rest.get(1..).unwrap_or(&[]));
        return Route::Resolve {
            repo_type,
            id,
            revision,
            path,
        };
    }

    if let Some(index) = keyword_index(body, |segment| segment == "lfs") {
        let Some(id) = body
            .get(..index)
            .and_then(|segments| repo_id_from(segments, true))
        else {
            return Route::Unknown;
        };
        let rest = body.get(index + 1..).unwrap_or(&[]);
        if rest.len() == 2 && rest[0] == "objects" {
            let oid = percent_decode(rest[1]);
            if !oid.is_empty() {
                return Route::LfsObject { repo_type, id, oid };
            }
        }
        return Route::Unknown;
    }

    if let Some(index) = keyword_index(body, |segment| segment == "info") {
        let Some(id) = body
            .get(..index)
            .and_then(|segments| repo_id_from(segments, true))
        else {
            return Route::Unknown;
        };
        let rest = body.get(index + 1..).unwrap_or(&[]);
        if rest.first() == Some(&"refs") {
            return Route::GitInfoRefs { repo_type, id };
        }
        if rest.starts_with(&["lfs", "objects", "batch"]) {
            return Route::LfsBatch { repo_type, id };
        }
        if rest.first() == Some(&"lfs") && rest.get(1) == Some(&"locks") {
            let tail = rest.get(2..).unwrap_or(&[]);
            if tail.is_empty() || (tail.len() == 1 && tail[0] == "verify") {
                return Route::LfsLocksVerify { repo_type, id };
            }
            return Route::Unknown;
        }
        return Route::Unknown;
    }

    for (service, keyword) in [
        (GitService::UploadPack, "git-upload-pack"),
        (GitService::ReceivePack, "git-receive-pack"),
    ] {
        if let Some(index) = keyword_index(body, |segment| segment == keyword) {
            let Some(id) = body
                .get(..index)
                .and_then(|segments| repo_id_from(segments, true))
            else {
                return Route::Unknown;
            };
            return Route::GitRpc {
                repo_type,
                id,
                service,
            };
        }
    }

    Route::Unknown
}

fn parse_api(segments: &[&str]) -> Route {
    let Some(kind) = segments.get(1) else {
        return Route::Unknown;
    };
    let repo_type = match *kind {
        "models" => RepoType::Model,
        "datasets" => RepoType::Dataset,
        "whoami" | "whoami-v2" => {
            return Route::UnsupportedApi {
                action: (*kind).to_owned(),
            }
        }
        "repos" => {
            return match (segments.get(2), segments.len()) {
                (Some(&"create"), 3) => Route::ReposCreate,
                (Some(&"delete"), 3) => Route::ReposDelete,
                (Some(&"move"), 3) => Route::ReposMove,
                (Some(action), _) => Route::UnsupportedApi {
                    action: format!("repos/{action}"),
                },
                (None, _) => Route::UnsupportedApi {
                    action: "repos".to_owned(),
                },
            };
        }
        _ => return Route::Unknown,
    };

    let tokens = &segments[2..];
    if tokens.is_empty() {
        return Route::RepoList { repo_type };
    }
    let repo_len = api_repo_len(tokens);
    let Some(id) = tokens
        .get(..repo_len)
        .and_then(|segments| repo_id_from(segments, false))
    else {
        return Route::Unknown;
    };
    let rest = &tokens[repo_len..];

    if rest.is_empty() {
        return Route::RepoInfo {
            repo_type,
            id,
            revision: None,
        };
    }

    match rest[0] {
        "revision" => match rest.get(1).and_then(|segment| revision(segment)) {
            Some(revision) if rest.len() == 2 => Route::RepoInfo {
                repo_type,
                id,
                revision: Some(revision),
            },
            _ => Route::Unknown,
        },
        "tree" => match rest.get(1).and_then(|segment| revision(segment)) {
            Some(revision) => Route::Tree {
                repo_type,
                id,
                revision,
                path: decode_path(rest.get(2..).unwrap_or(&[])),
            },
            None => Route::Unknown,
        },
        "paths-info" => match rest.get(1).and_then(|segment| revision(segment)) {
            Some(revision) if rest.len() == 2 => Route::PathsInfo {
                repo_type,
                id,
                revision,
            },
            _ => Route::Unknown,
        },
        "refs" if rest.len() == 1 => Route::Refs { repo_type, id },
        "commits" => match rest.get(1).and_then(|segment| revision(segment)) {
            Some(revision) if rest.len() == 2 => Route::Commits {
                repo_type,
                id,
                revision,
            },
            _ => Route::Unknown,
        },
        "settings" if rest.len() == 1 => Route::Settings { repo_type, id },
        "preupload" => match rest.get(1).and_then(|segment| revision(segment)) {
            Some(revision) if rest.len() == 2 => Route::Preupload {
                repo_type,
                id,
                revision,
            },
            _ => Route::Unknown,
        },
        "commit" => match rest.get(1).and_then(|segment| revision(segment)) {
            Some(revision) if rest.len() == 2 => Route::Commit {
                repo_type,
                id,
                revision,
            },
            _ => Route::Unknown,
        },
        "branch" => match rest.get(1) {
            Some(segment) if rest.len() == 2 && !segment.is_empty() => Route::Branch {
                repo_type,
                id,
                name: percent_decode(segment),
            },
            _ => Route::Unknown,
        },
        "tag" => match rest.get(1) {
            Some(segment) if rest.len() == 2 && !segment.is_empty() => Route::Tag {
                repo_type,
                id,
                name: percent_decode(segment),
            },
            _ => Route::Unknown,
        },
        action @ ("xet-write-token" | "xet-read-token") => {
            match rest.get(1).and_then(|segment| revision(segment)) {
                Some(revision) if rest.len() == 2 => Route::XetToken {
                    repo_type,
                    id,
                    revision,
                    write: action == "xet-write-token",
                },
                _ => Route::Unknown,
            }
        }
        action @ ("safetensors-metadata" | "lfs") => Route::Unsupported {
            repo_type,
            id,
            action: action.to_owned(),
        },
        _ => Route::Unknown,
    }
}

/// `PUT /lfs/upload/{oid}` and `POST /lfs/verify/{oid}`.
///
/// These are the signed action URLs handed out by the batch API, so they live
/// outside `/api`: the client treats them as opaque hrefs.
fn parse_lfs(segments: &[&str]) -> Route {
    let (Some(action), Some(oid), 3) = (segments.get(1), segments.get(2), segments.len()) else {
        return Route::Unknown;
    };
    if oid.is_empty() {
        return Route::Unknown;
    }
    match *action {
        "upload" => Route::LfsUpload {
            oid: percent_decode(oid),
        },
        "verify" => Route::LfsVerify {
            oid: percent_decode(oid),
        },
        _ => Route::Unknown,
    }
}

/// How many segments the repo id occupies in an `/api/{t}/...` path.
fn api_repo_len(tokens: &[&str]) -> usize {
    if tokens.len() >= 3 && tokens.get(2).is_some_and(|segment| is_api_keyword(segment)) {
        2
    } else if tokens.len() == 1
        || (tokens.len() >= 2 && tokens.get(1).is_some_and(|segment| is_api_keyword(segment)))
    {
        1
    } else {
        2
    }
}

/// Percent-decode repo segments and validate them as a [`RepoId`].
///
/// `strip_git_suffix` removes a trailing `.git` from the last segment (git and
/// git-lfs clone URLs). Repo ids are never percent-encoded by HF clients, so
/// decoding only helps hand-written URLs.
fn repo_id_from(segments: &[&str], strip_git_suffix: bool) -> Option<RepoId> {
    if segments.is_empty() || segments.len() > 2 {
        return None;
    }
    let decoded: Vec<String> = segments
        .iter()
        .enumerate()
        .map(|(index, segment)| {
            let mut segment = percent_decode(segment);
            if strip_git_suffix && index + 1 == segments.len() {
                if let Some(stripped) = segment.strip_suffix(".git") {
                    segment = stripped.to_owned();
                }
            }
            segment
        })
        .collect();
    RepoId::parse(&decoded.join("/")).ok()
}

fn revision(segment: &str) -> Option<Revision> {
    Revision::new(percent_decode(segment)).ok()
}

/// Index 1 or 2 where `matches` is true; index 2 wins (two-segment repo id).
fn keyword_index(body: &[&str], matches: impl Fn(&str) -> bool) -> Option<usize> {
    if body.len() >= 3 && matches(body[2]) {
        Some(2)
    } else if body.len() >= 2 && matches(body[1]) {
        Some(1)
    } else {
        None
    }
}

fn is_file_keyword(segment: &str) -> bool {
    matches!(segment, "resolve" | "blob" | "raw" | "tree")
}

fn is_api_keyword(segment: &str) -> bool {
    matches!(
        segment,
        "revision"
            | "tree"
            | "paths-info"
            | "refs"
            | "commits"
            | "settings"
            | "preupload"
            | "commit"
            | "branch"
            | "tag"
            | "xet-write-token"
            | "xet-read-token"
            | "safetensors-metadata"
            | "lfs"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn model(id: &str) -> RepoId {
        RepoId::parse(id).expect("model id")
    }

    fn revision(rev: &str) -> Revision {
        Revision::new(rev).expect("revision")
    }

    fn resolve(repo_type: RepoType, id: &str, rev: &str, path: &str) -> Route {
        Route::Resolve {
            repo_type,
            id: model(id),
            revision: revision(rev),
            path: path.to_owned(),
        }
    }

    fn repo_info(repo_type: RepoType, id: &str, rev: Option<&str>) -> Route {
        Route::RepoInfo {
            repo_type,
            id: model(id),
            revision: rev.map(revision),
        }
    }

    #[test]
    fn resolve_shapes() {
        let model_id = RepoType::Model;
        let dataset = RepoType::Dataset;
        let cases = [
            (
                "/acme/tiny-model/resolve/main/config.json",
                resolve(model_id, "acme/tiny-model", "main", "config.json"),
            ),
            (
                "/acme/tiny-model/resolve/main/nested/dir/file.txt",
                resolve(model_id, "acme/tiny-model", "main", "nested/dir/file.txt"),
            ),
            (
                "/gpt2/resolve/main/config.json",
                resolve(model_id, "gpt2", "main", "config.json"),
            ),
            (
                "/acme/tiny-model/resolve/dev%2Ffeature/feature_notes.md",
                resolve(
                    model_id,
                    "acme/tiny-model",
                    "dev/feature",
                    "feature_notes.md",
                ),
            ),
            (
                "/acme/tiny-model/resolve/refs%2Fpr%2F1/x.txt",
                resolve(model_id, "acme/tiny-model", "refs/pr/1", "x.txt"),
            ),
            (
                "/acme/tiny-model/resolve/0123456789abcdef0123456789abcdef01234567/README.md",
                resolve(
                    model_id,
                    "acme/tiny-model",
                    "0123456789abcdef0123456789abcdef01234567",
                    "README.md",
                ),
            ),
            (
                "/datasets/acme/tiny-data/resolve/main/data/train.csv",
                resolve(dataset, "acme/tiny-data", "main", "data/train.csv"),
            ),
            (
                "/datasets/acme/tiny-data/resolve/main/data%2Ftrain.csv",
                resolve(dataset, "acme/tiny-data", "main", "data/train.csv"),
            ),
            (
                "/acme/tiny-model/resolve/main/a%20b.txt",
                resolve(model_id, "acme/tiny-model", "main", "a b.txt"),
            ),
            (
                "/acme/tiny-model/blob/main/config.json",
                resolve(model_id, "acme/tiny-model", "main", "config.json"),
            ),
            (
                "/acme/tiny-model/raw/main/config.json",
                resolve(model_id, "acme/tiny-model", "main", "config.json"),
            ),
            (
                "/acme/tiny-model/tree/main/config.json",
                resolve(model_id, "acme/tiny-model", "main", "config.json"),
            ),
            (
                "/acme/tiny-model/resolve/main/",
                resolve(model_id, "acme/tiny-model", "main", ""),
            ),
        ];
        for (path, expected) in cases {
            assert_eq!(parse(path), expected, "{path}");
        }
    }

    #[test]
    fn git_shapes() {
        let cases = [
            (
                "/acme/tiny-model.git/info/refs",
                Route::GitInfoRefs {
                    repo_type: RepoType::Model,
                    id: model("acme/tiny-model"),
                },
            ),
            (
                "/acme/tiny-model/info/refs",
                Route::GitInfoRefs {
                    repo_type: RepoType::Model,
                    id: model("acme/tiny-model"),
                },
            ),
            (
                "/acme/tiny-model.git/info/refs/",
                Route::GitInfoRefs {
                    repo_type: RepoType::Model,
                    id: model("acme/tiny-model"),
                },
            ),
            (
                "/gpt2.git/info/refs",
                Route::GitInfoRefs {
                    repo_type: RepoType::Model,
                    id: model("gpt2"),
                },
            ),
            (
                "/acme/tiny-model.git/git-upload-pack",
                Route::GitRpc {
                    repo_type: RepoType::Model,
                    id: model("acme/tiny-model"),
                    service: GitService::UploadPack,
                },
            ),
            (
                "/acme/tiny-model/git-upload-pack",
                Route::GitRpc {
                    repo_type: RepoType::Model,
                    id: model("acme/tiny-model"),
                    service: GitService::UploadPack,
                },
            ),
            (
                "/acme/tiny-model.git/git-receive-pack",
                Route::GitRpc {
                    repo_type: RepoType::Model,
                    id: model("acme/tiny-model"),
                    service: GitService::ReceivePack,
                },
            ),
            (
                "/acme/tiny-model.git/info/lfs/objects/batch",
                Route::LfsBatch {
                    repo_type: RepoType::Model,
                    id: model("acme/tiny-model"),
                },
            ),
            (
                "/acme/tiny-model/info/lfs/objects/batch",
                Route::LfsBatch {
                    repo_type: RepoType::Model,
                    id: model("acme/tiny-model"),
                },
            ),
            (
                "/datasets/acme/tiny-data.git/info/lfs/objects/batch",
                Route::LfsBatch {
                    repo_type: RepoType::Dataset,
                    id: model("acme/tiny-data"),
                },
            ),
            (
                "/acme/tiny-model.git/info/lfs/locks/verify",
                Route::LfsLocksVerify {
                    repo_type: RepoType::Model,
                    id: model("acme/tiny-model"),
                },
            ),
            (
                "/acme/tiny-model.git/info/lfs/locks",
                Route::LfsLocksVerify {
                    repo_type: RepoType::Model,
                    id: model("acme/tiny-model"),
                },
            ),
            (
                "/acme/tiny-model.git/lfs/objects/aa11",
                Route::LfsObject {
                    repo_type: RepoType::Model,
                    id: model("acme/tiny-model"),
                    oid: "aa11".to_owned(),
                },
            ),
            (
                "/datasets/acme/tiny-data/lfs/objects/bb22",
                Route::LfsObject {
                    repo_type: RepoType::Dataset,
                    id: model("acme/tiny-data"),
                    oid: "bb22".to_owned(),
                },
            ),
        ];
        for (path, expected) in cases {
            assert_eq!(parse(path), expected, "{path}");
        }
    }

    #[test]
    fn api_shapes() {
        let cases = [
            (
                "/api/models/acme/tiny-model",
                repo_info(RepoType::Model, "acme/tiny-model", None),
            ),
            ("/api/models/gpt2", repo_info(RepoType::Model, "gpt2", None)),
            (
                "/api/models/acme/tiny-model/revision/main",
                repo_info(RepoType::Model, "acme/tiny-model", Some("main")),
            ),
            (
                "/api/models/acme/tiny-model/revision/dev%2Ffeature",
                repo_info(RepoType::Model, "acme/tiny-model", Some("dev/feature")),
            ),
            (
                "/api/datasets/acme/tiny-data",
                repo_info(RepoType::Dataset, "acme/tiny-data", None),
            ),
            (
                "/api/datasets/acme/tiny-data/revision/main",
                repo_info(RepoType::Dataset, "acme/tiny-data", Some("main")),
            ),
            (
                "/api/models/acme/tiny-model/tree/main",
                Route::Tree {
                    repo_type: RepoType::Model,
                    id: model("acme/tiny-model"),
                    revision: revision("main"),
                    path: String::new(),
                },
            ),
            (
                "/api/models/acme/tiny-model/tree/main/nested%2Fdir",
                Route::Tree {
                    repo_type: RepoType::Model,
                    id: model("acme/tiny-model"),
                    revision: revision("main"),
                    path: "nested/dir".to_owned(),
                },
            ),
            (
                "/api/models/acme/tiny-model/tree/main/nested/dir",
                Route::Tree {
                    repo_type: RepoType::Model,
                    id: model("acme/tiny-model"),
                    revision: revision("main"),
                    path: "nested/dir".to_owned(),
                },
            ),
            (
                "/api/models/acme/tiny-model/paths-info/main",
                Route::PathsInfo {
                    repo_type: RepoType::Model,
                    id: model("acme/tiny-model"),
                    revision: revision("main"),
                },
            ),
            (
                "/api/models/acme/tiny-model/refs",
                Route::Refs {
                    repo_type: RepoType::Model,
                    id: model("acme/tiny-model"),
                },
            ),
            (
                "/api/models/gpt2/refs",
                Route::Refs {
                    repo_type: RepoType::Model,
                    id: model("gpt2"),
                },
            ),
            (
                "/api/models/acme/tiny-model/commits/main",
                Route::Commits {
                    repo_type: RepoType::Model,
                    id: model("acme/tiny-model"),
                    revision: revision("main"),
                },
            ),
            (
                "/api/models",
                Route::RepoList {
                    repo_type: RepoType::Model,
                },
            ),
            (
                "/api/datasets",
                Route::RepoList {
                    repo_type: RepoType::Dataset,
                },
            ),
            (
                "/api/models/acme/tiny-model/settings",
                Route::Settings {
                    repo_type: RepoType::Model,
                    id: model("acme/tiny-model"),
                },
            ),
            (
                "/api/models/acme/tiny-model/preupload/main",
                Route::Preupload {
                    repo_type: RepoType::Model,
                    id: model("acme/tiny-model"),
                    revision: revision("main"),
                },
            ),
            (
                "/api/models/acme/tiny-model/preupload/refs%2Fpr%2F1",
                Route::Preupload {
                    repo_type: RepoType::Model,
                    id: model("acme/tiny-model"),
                    revision: revision("refs/pr/1"),
                },
            ),
            (
                "/api/models/acme/tiny-model/commit/main",
                Route::Commit {
                    repo_type: RepoType::Model,
                    id: model("acme/tiny-model"),
                    revision: revision("main"),
                },
            ),
            (
                "/api/datasets/acme/tiny-data/commit/dev%2Fx",
                Route::Commit {
                    repo_type: RepoType::Dataset,
                    id: model("acme/tiny-data"),
                    revision: revision("dev/x"),
                },
            ),
            (
                "/api/models/acme/tiny-model/branch/dev%2Fx",
                Route::Branch {
                    repo_type: RepoType::Model,
                    id: model("acme/tiny-model"),
                    name: "dev/x".to_owned(),
                },
            ),
            (
                "/api/models/acme/tiny-model/tag/v1",
                Route::Tag {
                    repo_type: RepoType::Model,
                    id: model("acme/tiny-model"),
                    name: "v1".to_owned(),
                },
            ),
            (
                "/api/models/acme/tiny-model/xet-write-token/main",
                Route::XetToken {
                    repo_type: RepoType::Model,
                    id: model("acme/tiny-model"),
                    revision: revision("main"),
                    write: true,
                },
            ),
            (
                "/api/datasets/acme/tiny-data/xet-write-token/None",
                Route::XetToken {
                    repo_type: RepoType::Dataset,
                    id: model("acme/tiny-data"),
                    revision: revision("None"),
                    write: true,
                },
            ),
            (
                "/api/models/acme/tiny-model/xet-read-token/main",
                Route::XetToken {
                    repo_type: RepoType::Model,
                    id: model("acme/tiny-model"),
                    revision: revision("main"),
                    write: false,
                },
            ),
            (
                "/api/whoami-v2",
                Route::UnsupportedApi {
                    action: "whoami-v2".to_owned(),
                },
            ),
            ("/api/repos/create", Route::ReposCreate),
            ("/api/repos/delete", Route::ReposDelete),
            ("/api/repos/move", Route::ReposMove),
            (
                "/lfs/upload/abc",
                Route::LfsUpload {
                    oid: "abc".to_owned(),
                },
            ),
            (
                "/lfs/verify/abc",
                Route::LfsVerify {
                    oid: "abc".to_owned(),
                },
            ),
        ];
        for (path, expected) in cases {
            assert_eq!(parse(path), expected, "{path}");
        }
    }

    #[test]
    fn xet_shapes() {
        // `/xet` is reserved: it is the CAS surface, never a repo called "xet".
        assert_eq!(
            parse("/xet/11111111-2222-4333-8444-555555555555/v1/xorbs/default/abc"),
            Route::Xet {
                tail: vec![
                    "11111111-2222-4333-8444-555555555555".to_owned(),
                    "v1".to_owned(),
                    "xorbs".to_owned(),
                    "default".to_owned(),
                    "abc".to_owned(),
                ],
            }
        );
        assert_eq!(
            parse("/xet/11111111-2222-4333-8444-555555555555/v1/shards"),
            Route::Xet {
                tail: vec![
                    "11111111-2222-4333-8444-555555555555".to_owned(),
                    "v1".to_owned(),
                    "shards".to_owned(),
                ],
            }
        );
        assert_eq!(parse("/xet"), Route::Xet { tail: Vec::new() });
        assert!(matches!(parse("/xet/resolve/main/x"), Route::Xet { .. }));
        // Malformed token routes stay unparsed rather than reaching a handler.
        assert_eq!(
            parse("/api/models/acme/tiny-model/xet-write-token"),
            Route::Unknown
        );
        assert_eq!(
            parse("/api/models/acme/tiny-model/xet-write-token/main/extra"),
            Route::Unknown
        );
        assert_eq!(
            parse("/api/models/acme/tiny-model/xet-read-token/"),
            Route::Unknown
        );
    }

    #[test]
    fn unknown_shapes() {
        for path in [
            "/",
            "/healthz",
            "/acme/tiny-model",
            "/acme/tiny-model/resolve",
            "/acme/tiny-model/.git/resolve/main/config.json",
            "/acme/tiny-model.git/resolve/main/config.json",
            "/api",
            "/api/spaces/acme/space",
            "/api/models/acme/tiny-model/revision",
            "/api/models/acme/tiny-model/revision/main/extra",
            "/api/models/acme/tiny-model/nope",
            "/api/models//tiny-model",
            "/datasets",
            "/datasets/acme/tiny-data",
            "/api/models/acme/tiny-model.git",
            "/acme/tiny-model/info/nope",
            "/lfs/upload",
            "/lfs/verify",
            "/lfs/upload/",
            "/lfs/nope/abc",
            "/api/models/acme/tiny-model/settings/extra",
            "/api/models/acme/tiny-model/branch",
            "/api/models/acme/tiny-model/tag",
        ] {
            assert_eq!(parse(path), Route::Unknown, "{path}");
        }
    }

    #[test]
    fn legacy_vs_namespaced_disambiguation() {
        // `org/repo/resolve/...` and `repo/resolve/...` must not collide.
        let namespaced = parse("/acme/tiny-model/resolve/main/x");
        let legacy = parse("/tinygpt/resolve/main/x");
        assert!(matches!(
            namespaced,
            Route::Resolve { id, .. } if id.to_string() == "acme/tiny-model"
        ));
        assert!(matches!(
            legacy,
            Route::Resolve { id, .. } if id.to_string() == "tinygpt"
        ));
        // A repo literally called `resolve` is still reachable as the namespace
        // segment of a two-segment id.
        assert!(matches!(
            parse("/resolve/repo/resolve/main/x"),
            Route::Resolve { id, .. } if id.to_string() == "resolve/repo"
        ));
    }
}
