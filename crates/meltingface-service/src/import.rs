//! Importing an existing git + LFS repository into the hub.
//!
//! The source may be a working tree (with `.git/lfs/objects`) or a bare repo
//! (with `lfs/objects`). The bare repository is a `git clone --mirror`, so every
//! commit sha, branch, and tag survives untouched. LFS objects are streamed
//! into the content-addressed blob store with their declared sha256 verified,
//! then every ref tip is scanned so the database knows which blobs are live.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use meltingface_core::{HfError, RepoId, RepoType};
use meltingface_db::{NewRepo, Repo};
use meltingface_git::GitRepo;
use meltingface_store::{ByteStream, Oid, StoreError};
use tokio::process::Command;
use tokio_util::io::ReaderStream;

use crate::error::{db_error, store_error};
use crate::hub::Hub;

/// Read/write buffer for LFS ingest and resolve streaming.
pub const STREAM_BUFFER: usize = 64 * 1024;

/// Repository settings every server-owned bare repo gets.
const REPO_CONFIG: &[(&str, &str)] = &[
    ("receive.fsckObjects", "true"),
    ("uploadpack.allowFilter", "true"),
    ("http.receivepack", "true"),
];

impl Hub {
    /// Import `src` as `(repo_type, id)` and index its card.
    ///
    /// The import is atomic in the sense that a failure removes the row and the
    /// on-disk repository again; the blob store keeps any verified objects,
    /// which is harmless (GC reclaims unreferenced blobs).
    pub async fn import_repo(
        &self,
        repo_type: RepoType,
        id: &RepoId,
        src: &Path,
    ) -> Result<Repo, HfError> {
        let src = tokio::fs::canonicalize(src)
            .await
            .map_err(|err| HfError::BadRequest(format!("source {}: {err}", src.display())))?;
        if !is_git_repo(&src).await? {
            return Err(HfError::BadRequest(format!(
                "{} is not a git repository",
                src.display()
            )));
        }
        if let Some(namespace) = id.namespace() {
            self.ensure_namespace(namespace).await?;
        }

        let default_branch = detect_default_branch(&src)
            .await
            .unwrap_or_else(|| "main".to_owned());
        let mut new = NewRepo::new(repo_type, id, false);
        new.default_branch = default_branch;
        let repo = self.insert_repo(&new).await?;

        match self.import_worktree(&repo, &src).await {
            Ok(()) => match self.reindex_card(&repo).await {
                Ok(repo) => Ok(repo),
                Err(err) => {
                    tracing::warn!(repo = %repo.id, error = %err, "card indexing failed");
                    Ok(repo)
                }
            },
            Err(err) => {
                self.rollback(&repo).await;
                Err(err)
            }
        }
    }

    async fn import_worktree(&self, repo: &Repo, src: &Path) -> Result<(), HfError> {
        let dest = self.repo_path(repo);
        let staging = self.repos_root.join(format!(".import-{}", repo.id));
        let _ = tokio::fs::remove_dir_all(&staging).await;

        if let Err(err) = mirror_clone(src, &staging).await {
            let _ = tokio::fs::remove_dir_all(&staging).await;
            return Err(err);
        }
        if let Err(err) = configure_repo(&staging).await {
            let _ = tokio::fs::remove_dir_all(&staging).await;
            return Err(err);
        }
        if let Err(err) = tokio::fs::rename(&staging, &dest).await {
            let _ = tokio::fs::remove_dir_all(&staging).await;
            return Err(HfError::Internal(anyhow::anyhow!(
                "moving imported repo into {}: {err}",
                dest.display()
            )));
        }
        self.index_imported(repo, src).await
    }

    /// Ingest the source's LFS objects, then index every ref tip.
    async fn index_imported(&self, repo: &Repo, src: &Path) -> Result<(), HfError> {
        let git = GitRepo::open(self.repo_path(repo))?;
        self.ingest_lfs_objects(src).await?;

        let tips = ref_tips(git.path()).await?;
        let mut live: BTreeMap<Oid, (u64, String)> = BTreeMap::new();
        for tip in &tips {
            for (path, pointer) in git.lfs_pointers_at(tip).await? {
                live.entry(pointer.oid().clone())
                    .or_insert_with(|| (pointer.size(), path));
            }
        }

        let mut missing = Vec::new();
        for (oid, (size, path)) in &live {
            match self.store.size(oid).await {
                Ok(stored) if stored == *size => {}
                Ok(stored) => {
                    return Err(HfError::BadRequest(format!(
                        "LFS object {oid} ({path}) has {stored} stored bytes, expected {size}"
                    )))
                }
                Err(StoreError::NotFound(_)) => {
                    missing.push(format!("{oid} ({path}, {size} bytes)"))
                }
                Err(err) => return Err(store_error(err)),
            }
        }
        if !missing.is_empty() {
            missing.sort();
            return Err(HfError::BadRequest(format!(
                "{} LFS object(s) referenced by ref tips are missing from {}: {}",
                missing.len(),
                src.display(),
                missing.join(", ")
            )));
        }

        for (oid, (size, _path)) in &live {
            let size = i64::try_from(*size).map_err(|_| {
                HfError::BadRequest(format!("LFS object {oid} is too large to record"))
            })?;
            self.db
                .upsert_lfs_object(oid.as_str(), size)
                .await
                .map_err(db_error)?;
            self.db
                .mark_lfs_ref(&repo.id, oid.as_str())
                .await
                .map_err(db_error)?;
        }
        Ok(())
    }

    /// Copy every object under `<src>/.git/lfs/objects` and `<src>/lfs/objects`
    /// into the blob store, verifying its sha256. Existing blobs are skipped.
    async fn ingest_lfs_objects(&self, src: &Path) -> Result<usize, HfError> {
        let src = src.to_owned();
        let files = tokio::task::spawn_blocking(move || collect_lfs_files(&src))
            .await
            .map_err(|err| HfError::Internal(anyhow::anyhow!("scanning LFS objects: {err}")))?;

        let mut ingested = 0usize;
        for (path, oid) in files {
            if self.blob_exists(&oid).await? {
                continue;
            }
            let metadata = tokio::fs::metadata(&path)
                .await
                .map_err(|err| HfError::Internal(anyhow::anyhow!("{}: {err}", path.display())))?;
            if !metadata.is_file() {
                continue;
            }
            let file = tokio::fs::File::open(&path)
                .await
                .map_err(|err| HfError::Internal(anyhow::anyhow!("{}: {err}", path.display())))?;
            let stream: ByteStream = Box::pin(ReaderStream::with_capacity(file, STREAM_BUFFER));
            self.store
                .put_stream(Some((oid.clone(), metadata.len())), stream)
                .await
                .map_err(|err| {
                    HfError::BadRequest(format!(
                        "ingesting LFS object {oid} from {}: {err}",
                        path.display()
                    ))
                })?;
            ingested += 1;
        }
        Ok(ingested)
    }
}

/// List every plausible LFS object file under a source repository.
fn collect_lfs_files(src: &Path) -> Vec<(PathBuf, Oid)> {
    let mut roots = Vec::new();
    for relative in [".git/lfs/objects", "lfs/objects"] {
        let dir = src.join(relative);
        if dir.is_dir() && !roots.contains(&dir) {
            roots.push(dir);
        }
    }

    let mut out = Vec::new();
    for root in roots {
        walk(&root, &mut out);
    }
    out
}

fn walk(dir: &Path, out: &mut Vec<(PathBuf, Oid)>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        match entry.file_type() {
            Ok(kind) if kind.is_dir() => walk(&path, out),
            Ok(kind) if kind.is_file() => {
                let name = path.file_name().and_then(OsStr::to_str).unwrap_or_default();
                if let Ok(oid) = Oid::from_hex(name) {
                    out.push((path, oid));
                }
            }
            _ => {}
        }
    }
}

async fn is_git_repo(src: &Path) -> Result<bool, HfError> {
    let output = Command::new("git")
        .arg("-C")
        .arg(src)
        .args(["rev-parse", "--git-dir"])
        .stdin(Stdio::null())
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .await
        .map_err(|err| HfError::Internal(anyhow::anyhow!("running git: {err}")))?;
    Ok(output.status.success())
}

async fn detect_default_branch(src: &Path) -> Option<String> {
    let output = Command::new("git")
        .arg("-C")
        .arg(src)
        .args(["symbolic-ref", "--short", "HEAD"])
        .stdin(Stdio::null())
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .await
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let branch = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    (!branch.is_empty()).then_some(branch)
}

async fn mirror_clone(src: &Path, dest: &Path) -> Result<(), HfError> {
    let output = Command::new("git")
        .args(["clone", "--mirror", "--quiet"])
        .arg(src)
        .arg(dest)
        .stdin(Stdio::null())
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .await
        .map_err(|err| HfError::Internal(anyhow::anyhow!("running git clone: {err}")))?;
    if output.status.success() {
        return Ok(());
    }
    Err(HfError::BadRequest(format!(
        "git clone --mirror {} failed: {}",
        src.display(),
        String::from_utf8_lossy(&output.stderr).trim()
    )))
}

async fn configure_repo(path: &Path) -> Result<(), HfError> {
    for (key, value) in REPO_CONFIG {
        let output = Command::new("git")
            .arg("-C")
            .arg(path)
            .arg("config")
            .arg(key)
            .arg(value)
            .stdin(Stdio::null())
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .output()
            .await
            .map_err(|err| HfError::Internal(anyhow::anyhow!("running git config: {err}")))?;
        if !output.status.success() {
            return Err(HfError::Internal(anyhow::anyhow!(
                "git config {key}={value} failed: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            )));
        }
    }
    Ok(())
}

/// Every commit a ref points at: branch and tag tips, peeled for annotated
/// tags, plus a detached `HEAD`.
async fn ref_tips(repo: &Path) -> Result<Vec<String>, HfError> {
    let output = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args([
            "for-each-ref",
            "--format=%(if)%(*objectname)%(then)%(*objectname)%(else)%(objectname)%(end)",
        ])
        .stdin(Stdio::null())
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .await
        .map_err(|err| HfError::Internal(anyhow::anyhow!("running git for-each-ref: {err}")))?;
    if !output.status.success() {
        return Err(HfError::BadRequest(format!(
            "git for-each-ref failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }

    let mut tips = BTreeSet::new();
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        let sha = line.trim();
        if is_sha(sha) {
            tips.insert(sha.to_owned());
        }
    }

    if let Ok(head) = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(["rev-parse", "--verify", "HEAD"])
        .stdin(Stdio::null())
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .await
    {
        if head.status.success() {
            let sha = String::from_utf8_lossy(&head.stdout).trim().to_owned();
            if is_sha(&sha) {
                tips.insert(sha);
            }
        }
    }

    Ok(tips.into_iter().collect())
}

fn is_sha(value: &str) -> bool {
    value.len() == 40 && value.bytes().all(|b| b.is_ascii_hexdigit())
}
