//! Match only browser URLs. The API router handles all other paths/methods.

use axum::http::Method;
use meltingface_api::{route, util::percent_decode};
use meltingface_core::{RepoId, RepoType, Revision};
use meltingface_db::Repo;
use percent_encoding::{utf8_percent_encode, NON_ALPHANUMERIC};

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Page {
    Home,
    Search,
    Catalog(RepoType),
    Login,
    Logout,
    Tokens,
    RevokeToken,
    New,
    AdminOverview,
    AdminUsers,
    AdminJobs,
    AdminMirrors,
    AdminMirrorStatus,
    AdminMirrorNew,
    AdminMirrorPreview,
    AdminMirrorSelect,
    AdminMirrorEnqueue,
    AdminMirrorRetry,
    AdminWatches,
    Profile(String, ProfileTab),
    ProfileSettings,
    Follow(String),
    Unfollow(String),
    Static,
    Repo(RepoType, RepoId, RepoPage),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProfileTab {
    Overview,
    Repositories,
    Followers,
    Following,
    Edit,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RepoPage {
    Card,
    Tree(String, String),
    Blob(String, String),
    Commits(String),
    Commit(String),
    Refs,
    Settings,
    SettingsFiles,
}

pub(crate) fn page(method: &Method, path: &str) -> Option<Page> {
    let page = parse(path)?;
    match (&page, method) {
        (
            Page::Logout
            | Page::RevokeToken
            | Page::AdminMirrorPreview
            | Page::AdminMirrorSelect
            | Page::AdminMirrorEnqueue
            | Page::AdminMirrorRetry
            | Page::Follow(_)
            | Page::Unfollow(_),
            &Method::POST,
        )
        | (
            Page::Login
            | Page::New
            | Page::Tokens
            | Page::Repo(_, _, RepoPage::Settings)
            | Page::Profile(_, ProfileTab::Edit)
            | Page::ProfileSettings,
            &Method::POST,
        ) => Some(page),
        (Page::AdminWatches, &Method::POST) => Some(page),
        (
            Page::Logout
            | Page::RevokeToken
            | Page::AdminMirrorPreview
            | Page::AdminMirrorSelect
            | Page::AdminMirrorEnqueue
            | Page::AdminMirrorRetry
            | Page::Follow(_)
            | Page::Unfollow(_),
            _,
        ) => None,
        (_, &Method::GET | &Method::HEAD) => Some(page),
        _ => None,
    }
}

fn parse(path: &str) -> Option<Page> {
    let path = path.strip_prefix('/')?.trim_end_matches('/');
    let parts: Vec<_> = path.split('/').collect();
    Some(match parts.as_slice() {
        [""] => Page::Home,
        ["search"] => Page::Search,
        ["models"] => Page::Catalog(RepoType::Model),
        ["datasets"] => Page::Catalog(RepoType::Dataset),
        ["login"] => Page::Login,
        ["logout"] => Page::Logout,
        ["settings", "tokens"] | ["settings"] => Page::Tokens,
        ["settings", "profile"] => Page::ProfileSettings,
        ["settings", "tokens", "revoke"] => Page::RevokeToken,
        ["new"] => Page::New,
        ["admin"] => Page::AdminOverview,
        ["admin", "users"] => Page::AdminUsers,
        ["admin", "jobs"] => Page::AdminJobs,
        ["admin", "mirrors"] => Page::AdminMirrors,
        ["admin", "mirrors", "status"] => Page::AdminMirrorStatus,
        ["admin", "mirrors", "new"] => Page::AdminMirrorNew,
        ["admin", "mirrors", "preview"] => Page::AdminMirrorPreview,
        ["admin", "mirrors", "select"] => Page::AdminMirrorSelect,
        ["admin", "mirrors", "enqueue"] => Page::AdminMirrorEnqueue,
        ["admin", "mirrors", "retry"] => Page::AdminMirrorRetry,
        ["admin", "watches"] => Page::AdminWatches,
        ["users" | "organizations", name] if !name.is_empty() => {
            Page::Profile(percent_decode(name), ProfileTab::Overview)
        }
        ["users" | "organizations", name, "repositories"] if !name.is_empty() => {
            Page::Profile(percent_decode(name), ProfileTab::Repositories)
        }
        ["users" | "organizations", name, "followers"] if !name.is_empty() => {
            Page::Profile(percent_decode(name), ProfileTab::Followers)
        }
        ["users" | "organizations", name, "following"] if !name.is_empty() => {
            Page::Profile(percent_decode(name), ProfileTab::Following)
        }
        ["users", name, "edit"] if !name.is_empty() => {
            Page::Profile(percent_decode(name), ProfileTab::Edit)
        }
        ["users", name, "follow"] if !name.is_empty() => Page::Follow(percent_decode(name)),
        ["users", name, "unfollow"] if !name.is_empty() => Page::Unfollow(percent_decode(name)),
        ["static", _] => Page::Static,
        ["repos", kind, rest @ ..] => repo(RepoType::parse(kind)?, rest, true)?,
        ["datasets", rest @ ..] => repo(RepoType::Dataset, rest, false)?,
        [first, ..] if !route::RESERVED_FIRST_SEGMENTS.contains(first) => {
            repo(RepoType::Model, &parts, false)?
        }
        _ => return None,
    })
}

// A legacy id can be followed by a transport keyword where a namespaced id
// would have its name. For example /gpt2/resolve/tree/README.md is a download
// at the revision "tree", never /gpt2/resolve's UI. We encode that name in
// generated URLs when a namespaced repo actually is named "resolve".
fn legacy_transport(parts: &[&str]) -> bool {
    matches!(
        parts,
        [_, "resolve" | "raw", _, ..]
            | [_, "info", "refs" | "lfs", ..]
            | [_, "lfs", "objects", ..]
            | [_, "git-upload-pack" | "git-receive-pack", ..]
    )
}

fn repo(kind: RepoType, parts: &[&str], force_legacy: bool) -> Option<Page> {
    if parts.iter().any(|segment| segment.is_empty())
        || (!force_legacy
            && (legacy_transport(parts) || legacy_transport(parts.get(1..).unwrap_or_default())))
    {
        return None;
    }
    let is_action = |part: &str| {
        matches!(
            part,
            "tree" | "blob" | "commits" | "commit" | "refs" | "settings"
        )
    };
    let one = force_legacy
        || parts.len() == 1
        || (parts.get(1).is_some_and(|p| is_action(p))
            && !parts.get(2).is_some_and(|p| is_action(p)));
    let first = percent_decode(parts.first()?);
    let (id, tail) = if one {
        (RepoId::new(None, first).ok()?, &parts[1..])
    } else {
        (
            RepoId::new(Some(first), percent_decode(parts.get(1)?)).ok()?,
            &parts[2..],
        )
    };
    let rev = |raw| {
        Revision::new(percent_decode(raw))
            .ok()
            .map(|r| r.as_str().to_owned())
    };
    let file_path = |raw: &[&str]| {
        raw.iter()
            .map(|s| percent_decode(s))
            .collect::<Vec<_>>()
            .join("/")
    };
    let tab = match tail {
        [] => RepoPage::Card,
        ["tree", r, path @ ..] => RepoPage::Tree(rev(r)?, file_path(path)),
        ["blob", r, path @ ..] if !path.is_empty() => RepoPage::Blob(rev(r)?, file_path(path)),
        ["commits", r] => RepoPage::Commits(rev(r)?),
        ["commit", sha] if sha.len() == 40 && sha.bytes().all(|b| b.is_ascii_hexdigit()) => {
            RepoPage::Commit((*sha).into())
        }
        ["refs"] => RepoPage::Refs,
        ["settings"] => RepoPage::Settings,
        ["settings", "files"] => RepoPage::SettingsFiles,
        _ => return None,
    };
    Some(Page::Repo(kind, id, tab))
}

pub(crate) fn segment(text: &str) -> String {
    use percent_encoding::AsciiSet;
    const ENCODE: &AsciiSet = &NON_ALPHANUMERIC
        .remove(b'-')
        .remove(b'_')
        .remove(b'.')
        .remove(b'~');
    utf8_percent_encode(text, ENCODE).to_string()
}

fn escaped_name(name: &str) -> String {
    if matches!(
        name,
        "resolve"
            | "raw"
            | "info"
            | "lfs"
            | "git-upload-pack"
            | "git-receive-pack"
            | "tree"
            | "blob"
            | "commits"
            | "commit"
            | "refs"
            | "settings"
    ) {
        format!("%{:02X}{}", name.as_bytes()[0], &name[1..])
    } else {
        segment(name)
    }
}

pub(crate) fn repo_url(repo: &Repo) -> String {
    repo_url_parts(repo.kind(), repo.namespace.as_deref(), &repo.name)
}

pub(crate) fn repo_url_parts(kind: RepoType, namespace: Option<&str>, name: &str) -> String {
    if let Some(owner) = namespace {
        format!(
            "/{}{}/{}",
            kind.url_prefix(),
            segment(owner),
            escaped_name(name)
        )
    } else {
        // Avoid ambiguity with namespaced repos and top-level pages.
        format!("/repos/{}/{}", kind, segment(name))
    }
}

pub(crate) fn transport_url(repo: &Repo) -> String {
    match repo.namespace.as_deref() {
        Some(owner) => format!(
            "/{}{}/{}",
            repo.kind().url_prefix(),
            segment(owner),
            escaped_name(&repo.name)
        ),
        None => format!("/{}{}", repo.kind().url_prefix(), segment(&repo.name)),
    }
}

pub(crate) fn file_url(base: &str, action: &str, rev: &str, path: &str) -> String {
    let mut url = format!("{base}/{action}/{}", segment(rev));
    for part in path.split('/').filter(|p| !p.is_empty()) {
        url.push('/');
        url.push_str(&segment(part));
    }
    url
}
