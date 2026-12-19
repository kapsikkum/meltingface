use std::collections::HashMap;

use askama::Template;
use axum::extract::Request;
use axum::response::{IntoResponse, Redirect, Response};
use meltingface_auth::Action;
use meltingface_core::{HfError, RepoId, RepoType};
use meltingface_db::Repo;
use meltingface_git::{CommitInfo, EntryKind, FileChange, GitRepo, Refs, TreeEntry};
use meltingface_service::db_error;
use meltingface_store::StoreError;
use tokio::io::AsyncReadExt;

use crate::account::VisibilityForm;
use crate::browse::{PageQuery, Pager, PER_PAGE};
use crate::cards::render_card;
use crate::routes::{file_url, repo_url, segment, transport_url, RepoPage};
use crate::views::{date, form, query, render, size, Context, WebError};
use crate::WebState;

const CARD_CAP: usize = 512 * 1024;
const PREVIEW_CAP: usize = 256 * 1024;
const TREE_PAGE_SIZE: usize = 200;
const CHANGES_CAP: usize = 500;

struct Header {
    name: String,
    owner: Option<String>,
    id: String,
    kind: &'static str,
    base: String,
    transport: String,
    files: String,
    commits: String,
    private: bool,
    gated: bool,
    disabled: bool,
    can_admin: bool,
    tab: &'static str,
}

impl Header {
    fn new(repo: &Repo, tab: &RepoPage, can_admin: bool) -> Self {
        let base = repo_url(repo);
        let rev = match tab {
            RepoPage::Tree(rev, _) | RepoPage::Blob(rev, _) | RepoPage::Commits(rev) => rev,
            _ => &repo.default_branch,
        };
        Self {
            files: file_url(&base, "tree", rev, ""),
            commits: file_url(&base, "commits", rev, ""),
            base,
            name: repo.name.clone(),
            owner: repo.namespace.clone(),
            id: repo.full_id(),
            kind: if repo.kind() == RepoType::Model {
                "Model"
            } else {
                "Dataset"
            },
            transport: transport_url(repo),
            private: repo.private,
            gated: repo.gated,
            disabled: repo.disabled,
            can_admin,
            tab: match tab {
                RepoPage::Card => "card",
                RepoPage::Tree(..) | RepoPage::Blob(..) => "files",
                RepoPage::Commit(_) | RepoPage::Commits(_) => "commits",
                RepoPage::Refs => "refs",
                RepoPage::Settings => "settings",
            },
        }
    }
}

pub(crate) async fn page(
    state: &WebState,
    ctx: Context,
    kind: RepoType,
    id: &RepoId,
    tab: &RepoPage,
    request: Request,
) -> Result<Response, WebError> {
    let hub = &state.app.hub;
    let row = hub
        .find_repo(kind, id)
        .await?
        .ok_or_else(WebError::not_found)?;
    hub.authorize(&ctx.actor, &row, Action::Read).await?;
    let can_admin = if ctx.actor.is_anonymous() {
        false
    } else {
        match hub.authorize(&ctx.actor, &row, Action::Admin).await {
            Ok(()) => true,
            Err(err @ HfError::Internal(_)) => return Err(err.into()),
            Err(_) => false,
        }
    };
    let repo = Header::new(&row, tab, can_admin);
    let ctx = ctx.titled(&repo.id);
    if matches!(tab, RepoPage::Settings) {
        if !can_admin {
            return Err(HfError::Forbidden.into());
        }
        if request.method() == axum::http::Method::POST {
            let input = form::<VisibilityForm>(request).await?;
            ctx.check_csrf(&input.csrf)?;
            hub.set_visibility(&ctx.actor, &row, input.visibility.private())
                .await?;
            return Ok(Redirect::to(&format!("{}/settings", repo.base)).into_response());
        }
        return render(Settings { ctx, repo });
    }
    let git = hub.open_git(&row)?;
    match tab {
        RepoPage::Card => card(state, ctx, repo, &row, &git).await,
        RepoPage::Tree(rev, path) => tree(state, ctx, repo, &row, &git, rev, path, request).await,
        RepoPage::Blob(rev, path) => blob(state, ctx, repo, &row.id, &git, rev, path).await,
        RepoPage::Commits(rev) => commits(ctx, repo, &row, &git, rev, request).await,
        RepoPage::Commit(sha) => commit(ctx, repo, &git, sha).await,
        RepoPage::Refs => refs(ctx, repo, &git).await,
        RepoPage::Settings => unreachable!("handled before opening Git"),
    }
}

#[derive(Template)]
#[template(path = "repo-card.html")]
struct Card {
    ctx: Context,
    repo: Header,
    html: Option<String>,
    empty: &'static str,
    tags: Vec<Tag>,
    license: Option<String>,
    pipeline: Option<String>,
    library: Option<String>,
    downloads: i64,
    updated: String,
    cli: String,
    xet: String,
    legacy: String,
    python: String,
    clone: String,
}

struct Tag {
    label: String,
    url: String,
}

async fn card(
    state: &WebState,
    ctx: Context,
    repo: Header,
    row: &Repo,
    git: &GitRepo,
) -> Result<Response, WebError> {
    let (html, empty) = match git.resolve_rev(&row.default_branch).await {
        Ok(rev) => match git.get_entry(&rev.commit, "README.md").await {
            Ok(entry)
                if entry.kind == EntryKind::File
                    && entry.size <= CARD_CAP as u64
                    && entry.lfs.is_none() =>
            {
                let bytes = git.read_blob(&entry.blob_oid, Some(CARD_CAP)).await?;
                match String::from_utf8(bytes) {
                    Ok(text) => {
                        let html =
                            render_card(&text, &repo.base, &repo.transport, &row.default_branch);
                        (
                            (!html.trim().is_empty()).then_some(html),
                            "README.md is empty.",
                        )
                    }
                    Err(_) => (None, "README.md isn't valid UTF-8."),
                }
            }
            Ok(_) => (None, "No preview for this README. Find it under Files."),
            Err(HfError::EntryNotFound) => (
                None,
                "Add a README.md to tell visitors what this repository contains.",
            ),
            Err(err) => return Err(err.into()),
        },
        Err(HfError::RevisionNotFound) => (
            None,
            "No commits yet. Push a README.md to get this repository started.",
        ),
        Err(err) => return Err(err.into()),
    };
    let ty = if row.kind() == RepoType::Dataset {
        " --repo-type dataset"
    } else {
        ""
    };
    let endpoint = &state.app.public_url;
    let (quoted_url, quoted_id, quoted_type) = (
        json_string(endpoint),
        json_string(&repo.id),
        json_string(row.kind().as_str()),
    );
    let clone = format!(
        "git clone {}",
        shell_word(&format!("{endpoint}{}", repo.transport))
    );
    let cli = format!(
        "HF_ENDPOINT={} hf download {}{ty}",
        shell_word(endpoint),
        shell_word(&repo.id)
    );
    let xet = format!(
        "HF_ENDPOINT={} HF_HUB_DISABLE_XET=1 hf download {}{ty}",
        shell_word(endpoint),
        shell_word(&repo.id),
    );
    let legacy = format!(
        "HF_ENDPOINT={} huggingface-cli download {}{ty}",
        shell_word(endpoint),
        shell_word(&repo.id),
    );
    let python = format!("from huggingface_hub import snapshot_download\n\nsnapshot_download(\n    repo_id={quoted_id},\n    repo_type={quoted_type},\n    endpoint={quoted_url},\n)");
    let tags = row
        .tag_list()
        .into_iter()
        .map(|label| Tag {
            url: format!("/search?tag={}", segment(&label)),
            label,
        })
        .collect();
    let license = row
        .card_json()
        .and_then(|card| {
            card["license"].as_str().map(str::to_owned).or_else(|| {
                card["license"].as_array().map(|items| {
                    items
                        .iter()
                        .filter_map(|value| value.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                })
            })
        })
        .filter(|value| !value.is_empty());
    render(Card {
        ctx,
        repo,
        html,
        empty,
        tags,
        license,
        cli,
        xet,
        legacy,
        python,
        clone,
        downloads: row.downloads,
        updated: date(row.updated_at),
        pipeline: row.pipeline_tag.clone(),
        library: row.library_name.clone(),
    })
}

fn json_string(s: &str) -> String {
    serde_json::Value::String(s.to_owned()).to_string()
}

fn shell_word(s: &str) -> String {
    if !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-._:/@%".contains(&b))
    {
        s.to_owned()
    } else {
        format!("'{}'", s.replace('\'', "'\"'\"'"))
    }
}

struct Link {
    label: String,
    url: String,
}

struct RevisionPicker {
    current: String,
    branches: Vec<Link>,
    tags: Vec<Link>,
}

fn revision_name(rev: &str) -> &str {
    rev.strip_prefix("refs/heads/")
        .or_else(|| rev.strip_prefix("refs/tags/"))
        .unwrap_or(rev)
}

impl RevisionPicker {
    fn new(refs: Refs, repo: &Header, rev: &str, action: &str) -> Self {
        let links = |list: Vec<(String, String)>, prefix: &str| {
            list.into_iter()
                .map(|(label, _)| Link {
                    url: file_url(&repo.base, action, &format!("{prefix}{label}"), ""),
                    label,
                })
                .collect()
        };
        Self {
            current: revision_name(rev).into(),
            branches: links(refs.branches, "refs/heads/"),
            tags: links(refs.tags, "refs/tags/"),
        }
    }
}

fn breadcrumbs(repo: &Header, rev: &str, path: &str) -> Vec<Link> {
    let root = Link {
        label: "Root".into(),
        url: file_url(&repo.base, "tree", rev, ""),
    };
    let mut accumulated = String::new();
    std::iter::once(root)
        .chain(path.split('/').filter(|s| !s.is_empty()).map(|part| {
            if !accumulated.is_empty() {
                accumulated.push('/');
            }
            accumulated.push_str(part);
            Link {
                label: part.into(),
                url: file_url(&repo.base, "tree", rev, &accumulated),
            }
        }))
        .collect()
}

struct FileRow {
    label: String,
    url: Option<String>,
    kind: &'static str,
    size: String,
    lfs: bool,
    lfs_missing: bool,
}

impl FileRow {
    fn from_entry(
        entry: TreeEntry,
        repo: &Header,
        rev: &str,
        lfs_sizes: &HashMap<String, i64>,
    ) -> Self {
        let (kind, action) = match entry.kind {
            EntryKind::Directory => ("folder", Some("tree")),
            EntryKind::File => ("file", Some("blob")),
            EntryKind::Symlink => ("symlink", None),
            EntryKind::Submodule => ("submodule", None),
        };
        let bytes = entry.lfs.as_ref().map(|p| p.size()).unwrap_or(entry.size);
        let lfs_missing = entry.lfs.as_ref().is_some_and(|pointer| {
            let expected = i64::try_from(pointer.size()).ok();
            expected.is_none()
                || lfs_sizes.get(pointer.oid().as_str()).copied() != expected
        });
        Self {
            url: action.map(|action| file_url(&repo.base, action, rev, &entry.path)),
            kind,
            label: entry.path.rsplit('/').next().unwrap_or_default().into(),
            size: if entry.kind == EntryKind::File {
                size(bytes)
            } else {
                "—".into()
            },
            lfs: entry.lfs.is_some(),
            lfs_missing,
        }
    }
}

#[derive(Template)]
#[template(path = "repo-tree.html")]
struct Tree {
    ctx: Context,
    repo: Header,
    picker: RevisionPicker,
    crumbs: Vec<Link>,
    files: Vec<FileRow>,
    empty: bool,
    parent: Option<String>,
    oid: Option<Link>,
    pager: Pager,
}

async fn tree(
    state: &WebState,
    ctx: Context,
    repo: Header,
    row: &Repo,
    git: &GitRepo,
    rev: &str,
    path: &str,
    request: Request,
) -> Result<Response, WebError> {
    let page = query::<PageQuery>(&request)?.page.clamp(1, 10_000);
    let (resolved, refs) = tokio::join!(git.resolve_rev(rev), git.list_refs());
    let refs = refs?;
    let picker = RevisionPicker::new(refs.clone(), &repo, rev, "tree");
    let (mut entries, oid) = match resolved {
        Ok(resolved) => {
            let entries = git.list_tree(&resolved.commit, path, false).await?;
            if entries
                .first()
                .is_some_and(|entry| entry.path == path && entry.kind == EntryKind::File)
            {
                return Ok(Redirect::to(&file_url(&repo.base, "blob", rev, path)).into_response());
            }
            let link = Link {
                label: short_sha(&resolved.commit),
                url: format!("{}/commit/{}", repo.base, resolved.commit),
            };
            (entries, Some(link))
        }
        Err(HfError::RevisionNotFound)
            if rev == row.default_branch && path.is_empty() && refs.branches.is_empty() =>
        {
            (vec![], None)
        }
        Err(err) => return Err(err.into()),
    };
    let empty = entries.is_empty();
    entries.sort_by(|a, b| {
        (a.kind != EntryKind::Directory, &a.path).cmp(&(b.kind != EntryKind::Directory, &b.path))
    });
    let offset = (page as usize - 1) * TREE_PAGE_SIZE;
    let pager = Pager::new(
        &file_url(&repo.base, "tree", rev, path),
        page,
        entries.len() > offset + TREE_PAGE_SIZE,
    );
    let page_entries: Vec<_> = entries
        .into_iter()
        .skip(offset)
        .take(TREE_PAGE_SIZE)
        .collect();
    let mut lfs_sizes = HashMap::new();
    if page_entries.iter().any(|entry| entry.lfs.is_some()) {
        for object in state
            .app
            .hub
            .db
            .list_repo_lfs_objects(&row.id)
            .await
            .map_err(db_error)?
        {
            lfs_sizes.insert(object.oid, object.size);
        }
    }
    let files = page_entries
        .into_iter()
        .map(|e| FileRow::from_entry(e, &repo, rev, &lfs_sizes))
        .collect();
    let parent = (!path.is_empty()).then(|| {
        file_url(
            &repo.base,
            "tree",
            rev,
            path.rsplit_once('/').map_or("", |parts| parts.0),
        )
    });
    let crumbs = breadcrumbs(&repo, rev, path);
    render(Tree {
        ctx,
        repo,
        picker,
        crumbs,
        files,
        empty,
        parent,
        oid,
        pager,
    })
}

#[derive(Template)]
#[template(path = "repo-blob.html")]
struct Blob {
    ctx: Context,
    repo: Header,
    rev: String,
    crumbs: Vec<Link>,
    name: String,
    text: Option<String>,
    empty: &'static str,
    size: String,
    lfs: bool,
    status: Option<&'static str>,
    raw: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LfsState {
    Available,
    NotDownloaded,
    StorageFailure,
}

const LFS_NOT_DOWNLOADED: &str =
    "This LFS file is not downloaded and is unavailable in this repository.";
const LFS_STORAGE_FAILURE: &str =
    "LFS storage is unavailable: the blob store could not be reached. Try again later.";

/// Check repo-scoped access and the configured store metadata for one object.
///
/// Metadata is consulted only after the repository-scoped claim check, so the
/// shared blob store never reveals whether some other repository has the bytes.
async fn lfs_state(
    hub: &meltingface_service::Hub,
    repo_id: &str,
    pointer: &meltingface_store::LfsPointer,
) -> Result<LfsState, WebError> {
    if !hub.blob_claimable(repo_id, pointer.oid()).await? {
        return Ok(LfsState::NotDownloaded);
    }
    match hub.store.size(pointer.oid()).await {
        Ok(size) if size == pointer.size() => Ok(LfsState::Available),
        Ok(_) => Ok(LfsState::StorageFailure),
        Err(StoreError::NotFound(_)) => Ok(LfsState::NotDownloaded),
        Err(_) => Ok(LfsState::StorageFailure),
    }
}

async fn blob(
    state: &WebState,
    ctx: Context,
    repo: Header,
    repo_id: &str,
    git: &GitRepo,
    rev: &str,
    path: &str,
) -> Result<Response, WebError> {
    let sha = git.resolve_rev(rev).await?.commit;
    let entry = git.get_entry(&sha, path).await?;
    if entry.kind != EntryKind::File {
        return Err(HfError::EntryNotFound.into());
    }
    let bytes = entry.lfs.as_ref().map(|p| p.size()).unwrap_or(entry.size);
    let parent = path.rsplit_once('/').map_or("", |parts| parts.0);
    let name = path.rsplit('/').next().unwrap_or_default().to_owned();
    let raw_url = file_url(&repo.transport, "resolve", &sha, path);
    let mut status: Option<&'static str> = None;
    let (text, empty, raw) = match &entry.lfs {
        Some(pointer) => match lfs_state(&state.app.hub, repo_id, pointer).await? {
            LfsState::NotDownloaded => {
                status = Some("Not downloaded");
                (None, LFS_NOT_DOWNLOADED, None)
            }
            LfsState::StorageFailure => {
                status = Some("Storage unavailable");
                (None, LFS_STORAGE_FAILURE, None)
            }
            LfsState::Available if bytes > PREVIEW_CAP as u64 => (
                None,
                "This file exceeds the 256 KiB preview limit.",
                Some(raw_url),
            ),
            LfsState::Available => {
                // A mirror may not have downloaded this object yet.
                let mut data = Vec::new();
                match state
                    .app
                    .hub
                    .store
                    .open_range(pointer.oid(), 0, Some(PREVIEW_CAP as u64 + 1))
                    .await
                {
                    Ok(mut reader) => match reader.read_to_end(&mut data).await {
                        Ok(_) if data.len() > PREVIEW_CAP => (
                            None,
                            "This file exceeds the 256 KiB preview limit.",
                            Some(raw_url),
                        ),
                        Ok(_) => (
                            String::from_utf8(data).ok().filter(|s| !s.contains('\0')),
                            "Binary or non-UTF-8 file. Download it to view the contents.",
                            Some(raw_url),
                        ),
                        Err(err) => {
                            tracing::warn!(error = %err, "failed to read LFS preview");
                            status = Some("Storage unavailable");
                            (None, LFS_STORAGE_FAILURE, None)
                        }
                    },
                    Err(StoreError::NotFound(_)) => {
                        status = Some("Not downloaded");
                        (None, LFS_NOT_DOWNLOADED, None)
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "failed to open LFS preview");
                        status = Some("Storage unavailable");
                        (None, LFS_STORAGE_FAILURE, None)
                    }
                }
            }
        },
        None if bytes > PREVIEW_CAP as u64 => (
            None,
            "This file exceeds the 256 KiB preview limit.",
            Some(raw_url),
        ),
        None => {
            let data = git.read_blob(&entry.blob_oid, Some(PREVIEW_CAP)).await?;
            (
                String::from_utf8(data).ok().filter(|s| !s.contains('\0')),
                "Binary or non-UTF-8 file. Download it to view the contents.",
                Some(raw_url),
            )
        }
    };
    let crumbs = breadcrumbs(&repo, rev, parent);
    render(Blob {
        ctx,
        repo,
        rev: revision_name(rev).into(),
        crumbs,
        name,
        text,
        empty,
        size: size(bytes),
        lfs: entry.lfs.is_some(),
        status,
        raw,
    })
}

struct LogRow {
    title: String,
    url: String,
    sha: String,
    author: String,
    date: String,
}

impl LogRow {
    fn new(repo: &Header, commit: &CommitInfo) -> Self {
        Self {
            title: if commit.title.is_empty() {
                "(No commit message)".into()
            } else {
                commit.title.clone()
            },
            url: format!("{}/commit/{}", repo.base, commit.sha),
            sha: short_sha(&commit.sha),
            author: commit.author_name.clone(),
            date: date(commit.time),
        }
    }
}

fn short_sha(sha: &str) -> String {
    sha.chars().take(7).collect()
}

#[derive(Template)]
#[template(path = "repo-commits.html")]
struct Commits {
    ctx: Context,
    repo: Header,
    commits: Vec<LogRow>,
    picker: RevisionPicker,
    pager: Pager,
}

async fn commits(
    ctx: Context,
    repo: Header,
    row: &Repo,
    git: &GitRepo,
    rev: &str,
    request: Request,
) -> Result<Response, WebError> {
    let page = query::<PageQuery>(&request)?.page.clamp(1, 10_000);
    let (resolved, refs) = tokio::join!(git.resolve_rev(rev), git.list_refs());
    let refs = refs?;
    let mut items = match resolved {
        Ok(resolved) => {
            git.log(
                &resolved.commit,
                (page as usize - 1) * PER_PAGE,
                PER_PAGE + 1,
            )
            .await?
        }
        Err(HfError::RevisionNotFound) if rev == row.default_branch && refs.branches.is_empty() => {
            vec![]
        }
        Err(err) => return Err(err.into()),
    };
    let pager = Pager::new(&repo.commits, page, items.len() > PER_PAGE);
    items.truncate(PER_PAGE);
    let commits = items.iter().map(|c| LogRow::new(&repo, c)).collect();
    let picker = RevisionPicker::new(refs, &repo, rev, "commits");
    render(Commits {
        ctx,
        repo,
        commits,
        picker,
        pager,
    })
}

#[derive(Template)]
#[template(path = "repo-commit.html")]
struct Commit {
    ctx: Context,
    repo: Header,
    commit: LogRow,
    message: String,
    sha: String,
    parents: Vec<Link>,
    files: Vec<ChangedRow>,
    more: bool,
    snapshot: String,
}

struct ChangedRow {
    path: String,
    status: &'static str,
    url: Option<String>,
}

async fn commit(
    ctx: Context,
    repo: Header,
    git: &GitRepo,
    sha: &str,
) -> Result<Response, WebError> {
    let (log, files) =
        tokio::try_join!(git.log(sha, 0, 1), git.changed_files(sha, CHANGES_CAP + 1))?;
    let commit = log.into_iter().next().ok_or(HfError::RevisionNotFound)?;
    let mut files: Vec<_> = files
        .into_iter()
        .map(|change| {
            let (status, path, rev) = match change {
                FileChange::Added(path) => ("Added", path, Some(sha)),
                FileChange::Modified(path) => ("Modified", path, Some(sha)),
                FileChange::Deleted(path) => {
                    ("Deleted", path, commit.parents.first().map(String::as_str))
                }
            };
            ChangedRow {
                url: rev.map(|rev| file_url(&repo.base, "blob", rev, &path)),
                path,
                status,
            }
        })
        .collect();
    let more = files.len() > CHANGES_CAP;
    files.truncate(CHANGES_CAP);
    files.sort_by(|a, b| a.path.cmp(&b.path));
    let snapshot = file_url(&repo.base, "tree", sha, "");
    let parents = commit
        .parents
        .iter()
        .map(|parent| Link {
            label: short_sha(parent),
            url: format!("{}/commit/{parent}", repo.base),
        })
        .collect();
    let details = commit
        .message
        .split_once('\n')
        .map_or("", |(_, details)| details)
        .trim()
        .into();
    render(Commit {
        ctx,
        commit: LogRow::new(&repo, &commit),
        repo,
        message: details,
        sha: commit.sha,
        parents,
        files,
        more,
        snapshot,
    })
}

struct RefRow {
    name: String,
    browse: String,
    sha: String,
    commit: String,
}

#[derive(Template)]
#[template(path = "repo-refs.html")]
struct RepoRefs {
    ctx: Context,
    repo: Header,
    branches: Vec<RefRow>,
    tags: Vec<RefRow>,
}

async fn refs(ctx: Context, repo: Header, git: &GitRepo) -> Result<Response, WebError> {
    let refs = git.list_refs().await?;
    let rows = |list: Vec<(String, String)>, prefix: &str| {
        list.into_iter()
            .map(|(name, oid)| RefRow {
                browse: file_url(&repo.base, "tree", &format!("{prefix}{name}"), ""),
                sha: short_sha(&oid),
                commit: format!("{}/commit/{oid}", repo.base),
                name,
            })
            .collect()
    };
    let (branches, tags) = (
        rows(refs.branches, "refs/heads/"),
        rows(refs.tags, "refs/tags/"),
    );
    render(RepoRefs {
        ctx,
        repo,
        branches,
        tags,
    })
}

#[derive(Template)]
#[template(path = "repo-settings.html")]
struct Settings {
    ctx: Context,
    repo: Header,
}
