//! Validate a push before its refs move.
//!
//! `git receive-pack` runs a server-owned `pre-receive` hook
//! ([`install_push_hooks`]) while the pushed objects sit in receive-pack's
//! quarantine directory. The hook ([`PushValidator`]) scans every commit the
//! push introduces and requires that each LFS pointer it finds
//!
//! 1. has its bytes in the blob store, with the size the pointer declares, and
//! 2. is claimable by *this* repository: either the repository already
//!    references the object (`repo_lfs_refs`) or it uploaded the object itself
//!    through a signed LFS URL (an unexpired `lfs_upload_grants` row).
//!
//! The second rule is the same repo-scoped claim the commit API enforces
//! ([`Hub::blob_claimable`](crate::Hub::blob_claimable)): the blob store is
//! shared by every repository, so existing bytes prove nothing about ownership.
//! A push that fails either rule exits non-zero, `receive-pack` discards the
//! quarantine and no reference in the repository changes.
//!
//! The hook runs as a separate process (`melt hook pre-receive`), so it opens a
//! read-only database connection and reads the blob store directly. It is
//! stateless; the post-push indexing in [`crate::push`] still owns the database
//! writes that follow a successful push.

use std::fmt;
use std::path::{Path, PathBuf};

use meltingface_core::HfError;
use meltingface_db::{now, Db, Repo};
use meltingface_git::smart_http::{PushGuardSpec, PRE_RECEIVE_HOOK};
use meltingface_git::{introduced_pointers, CommitTip, GitRepo, PointerHit};
use meltingface_store::Oid;

use crate::hub::Hub;

/// Environment variable holding the executable the hook script runs.
pub const HOOK_EXE_ENV: &str = "MELT_PUSH_HOOK_EXE";
/// Environment variable holding the repository UUID the push targets.
pub const REPO_ID_ENV: &str = "MELT_PUSH_REPO_ID";
/// Environment variable holding the bare repository path.
pub const REPO_PATH_ENV: &str = "MELT_PUSH_REPO_PATH";
/// Environment variable holding the data directory.
pub const DATA_DIR_ENV: &str = "MELT_PUSH_DATA_DIR";
/// Environment variable holding the database URL.
pub const DB_URL_ENV: &str = "MELT_PUSH_DB_URL";

/// Directory (inside the data directory) with the server-owned git hooks.
pub const HOOKS_DIR: &str = "git-hooks";

/// Most problems reported for one rejected push before the list is cut short.
const MAX_REPORTED_PROBLEMS: usize = 12;

/// One reference update exactly as a pre-receive hook receives it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PushUpdate {
    /// Previous tip; `None` when the reference is being created.
    pub old: Option<String>,
    /// New tip; `None` when the reference is being deleted.
    pub new: Option<String>,
    /// Full reference name (`refs/heads/main`).
    pub reference: String,
}

impl PushUpdate {
    /// Parse one `<old-oid> <new-oid> <ref-name>` line.
    ///
    /// Every object id must be 40 hex characters; an all-zero id means "no
    /// object" (creation or deletion). Malformed input rejects the push rather
    /// than being skipped, so a parser gap can never turn into a bypass.
    pub fn parse_line(line: &str) -> Result<Self, String> {
        let mut fields = line.split_whitespace();
        let old = fields.next().ok_or("line is missing the old object id")?;
        let new = fields.next().ok_or("line is missing the new object id")?;
        let reference = fields.next().ok_or("line is missing the reference name")?;
        if fields.next().is_some() {
            return Err(format!("unexpected extra fields after {reference:?}"));
        }
        Ok(Self {
            old: parse_object_id(old)?,
            new: parse_object_id(new)?,
            reference: reference.to_owned(),
        })
    }
}

fn parse_object_id(value: &str) -> Result<Option<String>, String> {
    if value.len() != 40 || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(format!("invalid object id {value:?}"));
    }
    if value.bytes().all(|byte| byte == b'0') {
        Ok(None)
    } else {
        Ok(Some(value.to_ascii_lowercase()))
    }
}

/// Why a push was refused (or why the check could not run at all).
#[derive(Debug)]
pub enum PushCheckError {
    /// The push is invalid; the message is meant for the pushing user.
    Rejected(String),
    /// The server could not complete the check; the push must not proceed.
    Internal(String),
}

impl fmt::Display for PushCheckError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected(message) => formatter.write_str(message),
            Self::Internal(message) => write!(formatter, "push validation failed: {message}"),
        }
    }
}

impl std::error::Error for PushCheckError {}

impl From<HfError> for PushCheckError {
    fn from(err: HfError) -> Self {
        match err {
            HfError::BadRequest(message) => Self::Rejected(message),
            other => Self::Internal(other.to_string()),
        }
    }
}

/// Read-only view of the state a push is validated against.
pub struct PushValidator {
    /// UUID of the repository the push targets.
    pub repo_id: String,
    data_dir: PathBuf,
    db: Db,
}

impl PushValidator {
    /// Open the validator for `repo_id`.
    ///
    /// The database is opened read-only and without migrations: this runs from
    /// a hook, in parallel with a live server.
    pub async fn open(
        data_dir: &Path,
        db_url: &str,
        repo_id: &str,
    ) -> Result<Self, PushCheckError> {
        let db = Db::connect_read_only(db_url).await.map_err(|err| {
            PushCheckError::Internal(format!("cannot read the database at {db_url}: {err}"))
        })?;
        Ok(Self {
            repo_id: repo_id.to_owned(),
            data_dir: data_dir.to_owned(),
            db,
        })
    }

    /// Check every object `updates` introduces.
    ///
    /// Deletions are allowed (they introduce nothing). An empty update list is
    /// a no-op, as is a push that only moves a reference to an object it
    /// already had.
    pub async fn validate(
        &self,
        repo_path: &Path,
        updates: &[PushUpdate],
    ) -> Result<(), PushCheckError> {
        let tips: Vec<CommitTip> = updates
            .iter()
            .filter_map(|update| {
                update.new.as_ref().map(|new| CommitTip {
                    old: update.old.clone(),
                    new: new.clone(),
                })
            })
            .collect();
        if tips.is_empty() {
            return Ok(());
        }

        let hits = introduced_pointers(repo_path, &tips)
            .await
            .map_err(PushCheckError::from)?;

        let mut problems = Vec::new();
        for hit in &hits {
            if let Some(problem) = self.inspect(hit).await? {
                problems.push(problem);
                if problems.len() >= MAX_REPORTED_PROBLEMS {
                    problems.push(
                        "(further problems are not listed; fix these and push again)".to_owned(),
                    );
                    break;
                }
            }
        }

        if problems.is_empty() {
            return Ok(());
        }
        Err(PushCheckError::Rejected(format!(
            "push rejected: the pushed history needs LFS objects that this repository \
             cannot serve:\n  {}\nRun `git lfs push` for this remote before `git push`.",
            problems.join("\n  ")
        )))
    }

    /// Check one pointer; `Some(reason)` when it may not be pushed.
    async fn inspect(&self, hit: &PointerHit) -> Result<Option<String>, PushCheckError> {
        let oid = hit.pointer.oid();
        let expected = hit.pointer.size();
        let where_ = if hit.path.is_empty() {
            oid.to_string()
        } else {
            format!("{}: {oid}", hit.path)
        };

        let path = blob_file(&self.data_dir, oid);
        match tokio::fs::metadata(&path).await {
            Ok(metadata) if metadata.len() == expected => {}
            Ok(metadata) => {
                return Ok(Some(format!(
                    "{where_}: the stored object is {} bytes but the pointer declares {expected}",
                    metadata.len()
                )))
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Some(format!(
                    "{where_}: the {expected} byte object has not been uploaded to this repository"
                )))
            }
            Err(err) => {
                return Err(PushCheckError::Internal(format!(
                    "reading {}: {err}",
                    path.display()
                )))
            }
        }

        if self.claimable(oid).await? {
            return Ok(None);
        }
        Ok(Some(format!(
            "{where_}: the object is stored, but this repository did not upload it \
             (the blob store is shared between repositories)"
        )))
    }

    /// Whether this repository may reference `oid`.
    ///
    /// Exactly the rule of [`Hub::blob_claimable`](crate::Hub::blob_claimable):
    /// already referenced, or uploaded here and not expired.
    async fn claimable(&self, oid: &Oid) -> Result<bool, PushCheckError> {
        let referenced = self
            .db
            .repo_references_lfs_oid(&self.repo_id, oid.as_str())
            .await
            .map_err(|err| PushCheckError::Internal(format!("claim lookup: {err}")))?;
        if referenced {
            return Ok(true);
        }
        self.db
            .upload_granted(&self.repo_id, oid.as_str(), now())
            .await
            .map_err(|err| PushCheckError::Internal(format!("upload grant lookup: {err}")))
    }
}

/// On-disk path of an LFS object, mirroring the filesystem blob store layout.
pub fn blob_file(data_dir: &Path, oid: &Oid) -> PathBuf {
    let (ab, cd) = oid.fanout();
    data_dir
        .join("blobs")
        .join("sha256")
        .join(ab)
        .join(cd)
        .join(oid.as_str())
}

/// Build the push guard for `repo`.
///
/// The guard runs the executable this server was started as (or
/// `MELT_PUSH_HOOK_EXE`, used by tests), with the repository and data directory
/// in its environment. No user configuration, token or secret is passed.
pub fn guard_spec(hub: &Hub, repo: &Repo, git: &GitRepo) -> PushGuardSpec {
    PushGuardSpec {
        hooks_path: hub.hooks_path.clone(),
        env: vec![
            (HOOK_EXE_ENV.to_owned(), path_text(&hub.hook_exe)),
            (REPO_ID_ENV.to_owned(), repo.id.clone()),
            (REPO_PATH_ENV.to_owned(), path_text(git.path())),
            (DATA_DIR_ENV.to_owned(), path_text(hub.data_dir())),
            (DB_URL_ENV.to_owned(), hub.cfg.database_url()),
        ],
    }
}

fn path_text(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

/// Executable the hook script runs.
///
/// Production uses the running binary (`melt`); tests point
/// [`HOOK_EXE_ENV`] at the built `melt` binary so the hook is exercised for
/// real. Without a binary the hub cannot validate pushes, so this fails closed.
pub fn hook_executable() -> Result<PathBuf, HfError> {
    match std::env::var_os(HOOK_EXE_ENV) {
        Some(value) if !value.is_empty() => Ok(PathBuf::from(value)),
        _ => std::env::current_exe().map_err(|err| {
            HfError::Internal(anyhow::anyhow!(
                "resolving the push hook executable (set {HOOK_EXE_ENV}): {err}"
            ))
        }),
    }
}

/// Write the server-owned `pre-receive` hook and return its directory.
///
/// The hook script is a fixed two-line shell wrapper: it runs the executable in
/// `MELT_PUSH_HOOK_EXE` with `hook pre-receive`, inheriting the quarantine
/// environment receive-pack exports. It contains no paths, tokens or secrets,
/// and it is replaced atomically on every start, so an old copy can never keep
/// running.
pub async fn install_push_hooks(data_dir: &Path) -> Result<PathBuf, HfError> {
    let hooks_path = data_dir.join(HOOKS_DIR);
    tokio::fs::create_dir_all(&hooks_path)
        .await
        .map_err(|err| {
            HfError::Internal(anyhow::anyhow!(
                "creating the push hook directory {}: {err}",
                hooks_path.display()
            ))
        })?;

    let script = format!(
        "#!/bin/sh\n\
         # Installed by meltingface: validate pushed LFS objects before refs move.\n\
         # The environment (including the quarantine object directory) comes\n\
         # from `git receive-pack`.\n\
         exec \"${{{HOOK_EXE_ENV}}}\" hook pre-receive\n"
    );
    let target = hooks_path.join(PRE_RECEIVE_HOOK);
    let temporary = hooks_path.join(".pre-receive.new");
    tokio::fs::write(&temporary, script.as_bytes())
        .await
        .map_err(|err| {
            HfError::Internal(anyhow::anyhow!(
                "writing the push hook {}: {err}",
                temporary.display()
            ))
        })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        tokio::fs::set_permissions(&temporary, std::fs::Permissions::from_mode(0o755))
            .await
            .map_err(|err| {
                HfError::Internal(anyhow::anyhow!(
                    "making the push hook executable {}: {err}",
                    temporary.display()
                ))
            })?;
    }
    tokio::fs::rename(&temporary, &target)
        .await
        .map_err(|err| {
            HfError::Internal(anyhow::anyhow!(
                "installing the push hook {}: {err}",
                target.display()
            ))
        })?;
    Ok(hooks_path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_pre_receive_lines() {
        let creation = PushUpdate::parse_line(
            "0000000000000000000000000000000000000000 aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa refs/heads/main",
        )
        .expect("creation");
        assert_eq!(creation.old, None);
        assert_eq!(
            creation.new.as_deref(),
            Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
        );
        assert_eq!(creation.reference, "refs/heads/main");

        let deletion = PushUpdate::parse_line(
            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb 0000000000000000000000000000000000000000 refs/heads/old",
        )
        .expect("deletion");
        assert_eq!(
            deletion.old.as_deref(),
            Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
        );
        assert_eq!(deletion.new, None);
    }

    #[test]
    fn refuses_malformed_lines() {
        for bad in [
            "",
            "abc",
            "0000000000000000000000000000000000000000 refs/heads/main",
            "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz 0000000000000000000000000000000000000000 refs/heads/main",
            "0000000000000000000000000000000000000000 0000000000000000000000000000000000000000 refs/heads/main extra",
        ] {
            assert!(PushUpdate::parse_line(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn deletes_introduce_nothing() {
        let deletion = PushUpdate::parse_line(
            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb 0000000000000000000000000000000000000000 refs/heads/old",
        )
        .expect("deletion");
        let tips: Vec<CommitTip> = [(deletion.old.clone(), deletion.new.clone())]
            .iter()
            .filter_map(|(old, new)| {
                new.as_ref().map(|new| CommitTip {
                    old: old.clone(),
                    new: new.clone(),
                })
            })
            .collect();
        assert!(tips.is_empty());
    }

    #[test]
    fn blob_paths_match_the_store_layout() {
        let oid = Oid::from_hex("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
            .expect("oid");
        let path = blob_file(Path::new("/data"), &oid);
        assert_eq!(
            path.as_path(),
            Path::new(
                "/data/blobs/sha256/01/23/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
            )
        );
    }
}
