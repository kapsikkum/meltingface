//! Server-owned pre-receive hook and repo-scoped LFS validation.

use std::collections::HashMap;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use meltingface_core::HfError;
use meltingface_db::{Db, Repo};
use meltingface_git::scan::{self, Baseline, ObjectEnvironment};
use meltingface_git::smart_http::{PushGuardSpec, PRE_RECEIVE_HOOK};
use meltingface_git::GitRepo;
use meltingface_store::{BlobStore, DynBlobStore, LfsPointer, Oid, StoreError};
use tokio::io::AsyncReadExt as _;
#[cfg(unix)]
use tokio::{
    io::AsyncWriteExt as _,
    net::{UnixListener, UnixStream},
    task::JoinHandle,
};
use uuid::Uuid;

use crate::error::{db_error, store_error};
use crate::quota::{quota_error, quota_objects};
use crate::write_fence::WriteFence;
use crate::Hub;

const HOOK_EXE_ENV: &str = "MELT_PUSH_HOOK_EXE";
const SERVER_CWD_ENV: &str = "MELT_PUSH_SERVER_CWD";
const REPO_ID_ENV: &str = "MELT_PUSH_REPO_ID";
const SOCKET_ENV: &str = "MELT_PUSH_STORE_SOCKET";
const SOCKET: &str = "blob-meta";
const DB_URL_ENV: &str = "MELT_PUSH_DB_URL";
const PUBLICATION_ENV: &str = "MELT_PUSH_PUBLICATION";
const ZERO: &str = "0000000000000000000000000000000000000000";
const MAX_UPDATES: usize = 4096;
const MAX_UPDATE_BYTES: usize = 2 * 1024 * 1024;
#[cfg(unix)]
const AUTHORIZE_PREFIX: &[u8; 4] = b"pub:";
pub(crate) const SCAN_TIMEOUT: Duration = Duration::from_secs(60);
#[cfg(unix)]
const HOOK_SHELL: &str = match option_env!("MELT_HOOK_SHELL") {
    Some(shell) => shell,
    None => "/bin/sh",
};

/// A private hook directory owned by the serving process, never by a repo.
pub struct PushHook {
    dir: PathBuf,
    executable: PathBuf,
    server_cwd: PathBuf,
    pending: PendingPushes,
    #[cfg(unix)]
    metadata_task: JoinHandle<()>,
}

type PendingPushes = Arc<Mutex<HashMap<Uuid, WriteFence>>>;

/// Clears a publication that never reached the hook (spawn failure, invalid
/// pack, cancellation). The HTTP reaper keeps it alive through child exit.
pub struct PushAdmission {
    pending: PendingPushes,
    publication: Uuid,
}

impl Drop for PushAdmission {
    fn drop(&mut self) {
        if let Ok(mut pending) = self.pending.lock() {
            pending.remove(&self.publication);
        }
    }
}

impl PushHook {
    /// Install and probe the fixed hook. Git otherwise silently skips absent or
    /// non-executable hooks, including hooks on a noexec mount.
    #[cfg(unix)]
    pub async fn install(executable: PathBuf, store: DynBlobStore) -> Result<Self, HfError> {
        use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _};

        let server_cwd = std::env::current_dir()?;
        let executable = server_cwd.join(executable);
        let dir = hook_directory(&server_cwd.join(std::env::temp_dir()))?;
        std::fs::DirBuilder::new().mode(0o700).create(&dir)?;
        let listener = match UnixListener::bind(dir.join(SOCKET)) {
            Ok(listener) => listener,
            Err(err) => {
                let _ = std::fs::remove_dir(&dir);
                return Err(err.into());
            }
        };
        let pending = PendingPushes::default();
        let hook = Self {
            dir,
            executable,
            server_cwd,
            pending: pending.clone(),
            metadata_task: tokio::spawn(serve_metadata(listener, store, pending)),
        };
        let path = hook.dir.join(PRE_RECEIVE_HOOK);
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o700)
            .open(&path)?
            .write_all(
                format!("#!{HOOK_SHELL}\nexec \"$MELT_PUSH_HOOK_EXE\" hook pre-receive\n")
                    .as_bytes(),
            )?;
        let mut command = tokio::process::Command::new(&path);
        command
            .env_clear()
            .env(HOOK_EXE_ENV, &hook.executable)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        // Probe the actual script, not just its mode bits. The empty input
        // exercises the CLI entry point without reading any Hub state.
        let status = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match command.status().await {
                    // A concurrent fork can briefly retain the script's write
                    // descriptor, even though it was closed here and is CLOEXEC.
                    Err(err) if err.kind() == std::io::ErrorKind::ExecutableFileBusy => {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    result => break result,
                }
            }
        })
        .await
        .map_err(|err| HfError::Internal(err.into()))??;
        if !status.success() {
            return Err(HfError::Internal(anyhow::anyhow!(
                "pre-receive hook probe failed"
            )));
        }
        Ok(hook)
    }

    #[cfg(not(unix))]
    pub async fn install(_executable: PathBuf, _store: DynBlobStore) -> Result<Self, HfError> {
        Err(HfError::Internal(anyhow::anyhow!(
            "Git push validation requires Unix"
        )))
    }

    /// Pass only trusted repository/storage locators, not request credentials
    /// or the server's environment/secret keys.
    pub fn spec(&self, hub: &Hub, repo: &Repo, publication: &str) -> PushGuardSpec {
        PushGuardSpec {
            hooks_path: self.dir.clone(),
            env: vec![
                (HOOK_EXE_ENV, self.executable.clone().into_os_string()),
                (SERVER_CWD_ENV, self.server_cwd.clone().into_os_string()),
                (REPO_ID_ENV, repo.id.clone().into()),
                (SOCKET_ENV, self.dir.join(SOCKET).into_os_string()),
                (DB_URL_ENV, hub.cfg.database_url().into()),
                (PUBLICATION_ENV, publication.into()),
            ],
        }
    }

    /// Register a one-shot callback. The hook receives only the existing opaque
    /// publication UUID, not the proof or actor that it references here.
    pub fn admit(&self, publication: Uuid, fence: WriteFence) -> Result<PushAdmission, HfError> {
        let mut pending = self.pending.lock().map_err(|_| invalid_input())?;
        match pending.entry(publication) {
            std::collections::hash_map::Entry::Vacant(entry) => entry.insert(fence),
            std::collections::hash_map::Entry::Occupied(_) => return Err(invalid_input()),
        };
        Ok(PushAdmission {
            pending: self.pending.clone(),
            publication,
        })
    }
}

#[cfg(unix)]
fn hook_directory(tmp_dir: &Path) -> std::io::Result<PathBuf> {
    use std::os::unix::net::SocketAddr;

    let name = format!("melt-hooks-{}", uuid::Uuid::new_v4());
    let mut dir = tmp_dir.join(&name);
    // A valid TMPDIR can be too long for sockaddr_un, including the socket
    // name. Use the normal system temp mount in that case; install still
    // creates an exclusive 0700 directory before binding the socket.
    if SocketAddr::from_pathname(dir.join(SOCKET)).is_err() {
        dir = Path::new("/tmp").join(name);
        SocketAddr::from_pathname(dir.join(SOCKET))?;
    }
    Ok(dir)
}

impl Drop for PushHook {
    fn drop(&mut self) {
        #[cfg(unix)]
        self.metadata_task.abort();
        let _ = std::fs::remove_file(self.dir.join(SOCKET));
        let _ = std::fs::remove_file(self.dir.join(PRE_RECEIVE_HOOK));
        let _ = std::fs::remove_dir(&self.dir);
    }
}

/// Run in the isolated CLI process started by Git, never in the HTTP process.
/// Only safe rejection messages may cross the hook's stderr into Git's reply.
pub async fn pre_receive() -> anyhow::Result<()> {
    match tokio::time::timeout(SCAN_TIMEOUT, check_push()).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(HfError::BadRequest(message))) => Err(anyhow::anyhow!(message)),
        Ok(Err(HfError::QuotaExceeded)) => Err(anyhow::anyhow!(HfError::QuotaExceeded.message())),
        Ok(Err(HfError::Forbidden)) => {
            Err(anyhow::anyhow!("Git push authorization no longer valid"))
        }
        Ok(Err(_)) => Err(anyhow::anyhow!("Could not validate Git push LFS objects")),
        Err(_) => Err(anyhow::anyhow!(
            "Git push LFS validation timed out; try smaller pushes"
        )),
    }
}

async fn check_push() -> Result<(), HfError> {
    let mut input = Vec::new();
    tokio::io::stdin()
        .take((MAX_UPDATE_BYTES + 1) as u64)
        .read_to_end(&mut input)
        .await?;
    if input.is_empty() {
        return Ok(()); // installation probe or no ref updates
    }
    let tips = parse_updates(&input)?;
    let socket = PathBuf::from(env(SOCKET_ENV)?);
    let publication = env(PUBLICATION_ENV)?
        .into_string()
        .map_err(|_| invalid_input())?;
    if !tips.is_empty() {
        check_push_lfs(&tips, &socket, &publication).await?;
    }

    // Always revalidate, including deletion-only pushes and pushes without
    // LFS pointers. Ask after scanning/reserving, while Git is still in
    // pre-receive and cannot publish refs. Denial triggers normal recovery.
    hook_authorize(&socket, &publication).await
}

async fn check_push_lfs(tips: &[String], socket: &Path, publication: &str) -> Result<(), HfError> {
    // Git executes pre-receive in the bare repo. Quarantine paths are relative
    // to that dir if Git did not make them absolute. The DB URL may instead be
    // relative to the server's working directory; restore it in this process.
    let repo = std::env::current_dir()?;
    let objects = ObjectEnvironment::from_receive_pack();
    std::env::set_current_dir(PathBuf::from(env(SERVER_CWD_ENV)?))?;
    let before = GitRepo::open(&repo)?.snapshot_refs().await?;
    let pointers =
        scan::introduced_pointers(&repo, tips, Baseline::Snapshot(&before), &objects).await?;
    if pointers.is_empty() {
        return Ok(());
    }

    let repo_id = env(REPO_ID_ENV)?
        .into_string()
        .map_err(|_| invalid_input())?;
    let url = env(DB_URL_ENV)?
        .into_string()
        .map_err(|_| invalid_input())?;
    let db = Db::connect_live_for_push(&url).await.map_err(db_error)?;
    let now = meltingface_db::now();
    for pointer in &pointers {
        if !has_claim(&db, &repo_id, pointer, now).await?
            || hook_size(socket, pointer.oid()).await? != Some(pointer.size())
        {
            return Err(HfError::BadRequest(format!(
                "LFS object {} has not been uploaded for this repository at the declared size ({} bytes), \
                 or its stored bytes are unavailable. Check the pointer size and run `git lfs push` for this remote.",
                pointer.oid(), pointer.size(),
            )));
        }
    }
    let quota = quota_objects(
        pointers
            .iter()
            .map(|pointer| (pointer.oid(), pointer.size())),
    )?;
    db.reserve_git_publication(publication, &repo_id, &quota, &before)
        .await
        .map_err(quota_error)?;
    Ok(())
}

pub(crate) async fn valid_pointer(
    db: &Db,
    store: &dyn BlobStore,
    repo_id: &str,
    pointer: &LfsPointer,
    now: i64,
) -> Result<bool, HfError> {
    if !has_claim(db, repo_id, pointer, now).await? {
        return Ok(false);
    }
    Ok(blob_size(store, pointer.oid()).await? == Some(pointer.size()))
}

async fn has_claim(
    db: &Db,
    repo_id: &str,
    pointer: &LfsPointer,
    now: i64,
) -> Result<bool, HfError> {
    let Ok(size) = i64::try_from(pointer.size()) else {
        return Ok(false);
    };
    let oid = pointer.oid();
    // Make a missing object and an object owned by another repo indistinguishable.
    db.push_lfs_claim(repo_id, oid.as_str(), size, now)
        .await
        .map_err(db_error)
}

async fn blob_size(store: &dyn BlobStore, oid: &Oid) -> Result<Option<u64>, HfError> {
    match store.size(oid).await {
        Ok(size) => Ok(Some(size)),
        Err(StoreError::NotFound(_)) => Ok(None),
        Err(err) => Err(store_error(err)),
    }
}

// The socket is in the private 0700 hook directory. The hook checks its repo
// claim before asking for metadata and consumes a one-time push admission.
// One fixed-size request and reply per connection; no paths or secrets.
#[cfg(unix)]
async fn serve_metadata(listener: UnixListener, store: DynBlobStore, pending: PendingPushes) {
    let permits = std::sync::Arc::new(tokio::sync::Semaphore::new(64));
    while let Ok(permit) = permits.clone().acquire_owned().await {
        let Ok((mut client, _)) = listener.accept().await else {
            break;
        };
        let store = store.clone();
        let pending = pending.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let _ = tokio::time::timeout(SCAN_TIMEOUT, async {
                let mut request = [0_u8; 64];
                client.read_exact(&mut request).await?;
                if request.starts_with(AUTHORIZE_PREFIX) {
                    let fence = std::str::from_utf8(&request[4..40])
                        .ok()
                        .and_then(|id| Uuid::parse_str(id).ok())
                        .and_then(|id| pending.lock().ok()?.remove(&id));
                    let mut reply = [0_u8; 9];
                    if let Some(fence) = fence {
                        reply[0] = u8::from(fence.check().await.is_ok());
                    }
                    return client.write_all(&reply).await;
                }
                let oid = std::str::from_utf8(&request)
                    .ok()
                    .and_then(|s| Oid::from_hex(s).ok());
                let mut reply = [0_u8; 9];
                match oid {
                    Some(oid) => match blob_size(store.as_ref(), &oid).await {
                        Ok(Some(size)) => {
                            reply[0] = 1;
                            reply[1..].copy_from_slice(&size.to_be_bytes());
                        }
                        Ok(None) => {}
                        Err(_) => reply[0] = 2,
                    },
                    None => reply[0] = 2,
                }
                client.write_all(&reply).await
            })
            .await;
        });
    }
}

#[cfg(unix)]
async fn hook_authorize(socket: &Path, publication: &str) -> Result<(), HfError> {
    let mut request = [0_u8; 64];
    request[..4].copy_from_slice(AUTHORIZE_PREFIX);
    if publication.len() != 36 {
        return Err(invalid_input());
    }
    request[4..40].copy_from_slice(publication.as_bytes());
    let mut client = UnixStream::connect(socket).await?;
    client.write_all(&request).await?;
    let mut reply = [0_u8; 9];
    client.read_exact(&mut reply).await?;
    if reply[0] != 1 {
        return Err(HfError::Forbidden);
    }
    Ok(())
}

#[cfg(not(unix))]
async fn hook_authorize(_socket: &Path, _publication: &str) -> Result<(), HfError> {
    Err(invalid_input())
}

#[cfg(unix)]
async fn hook_size(socket: &Path, oid: &Oid) -> Result<Option<u64>, HfError> {
    let mut client = UnixStream::connect(socket).await?;
    client.write_all(oid.as_str().as_bytes()).await?;
    let mut status = [0_u8; 1];
    let mut len = [0_u8; 8];
    client.read_exact(&mut status).await?;
    client.read_exact(&mut len).await?;
    match status[0] {
        0 => Ok(None),
        1 => Ok(Some(u64::from_be_bytes(len))),
        _ => Err(invalid_input()),
    }
}

#[cfg(not(unix))]
async fn hook_size(_socket: &Path, _oid: &Oid) -> Result<Option<u64>, HfError> {
    Err(invalid_input())
}

fn parse_updates(input: &[u8]) -> Result<Vec<String>, HfError> {
    if input.is_empty() {
        return Ok(Vec::new());
    }
    let Some(records) = input.strip_suffix(b"\n") else {
        return Err(invalid_input());
    };
    let mut tips = Vec::new();
    for (index, record) in records.split(|byte| *byte == b'\n').enumerate() {
        if input.len() > MAX_UPDATE_BYTES || index >= MAX_UPDATES {
            return Err(HfError::BadRequest(
                "Too many Git ref updates in one push".to_owned(),
            ));
        }
        let mut fields = record.splitn(3, |byte| *byte == b' ');
        let mut id = || {
            fields
                .next()
                .and_then(|bytes| std::str::from_utf8(bytes).ok())
                .filter(|id| scan::object_id(id))
                .ok_or_else(invalid_input)
        };
        let old = id()?;
        let new = id()?;
        let reference = fields.next().ok_or_else(invalid_input)?;
        if reference.is_empty()
            || reference.iter().any(|b| *b <= b' ' || *b == 0x7f)
            || (old == ZERO && new == ZERO)
        {
            return Err(invalid_input());
        }
        if new != ZERO && new != old {
            tips.push(new.to_owned());
        }
    }
    Ok(tips)
}

fn env(name: &str) -> Result<std::ffi::OsString, HfError> {
    std::env::var_os(name)
        .filter(|value| !value.is_empty())
        .ok_or_else(invalid_input)
}

fn invalid_input() -> HfError {
    HfError::Internal(anyhow::anyhow!("invalid Git pre-receive input"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn hook_socket_path_fits_when_tmpdir_is_deeply_nested() {
        use std::os::unix::net::SocketAddr;

        let short = Path::new("/tmp/preferred");
        assert!(hook_directory(short).unwrap().starts_with(short));
        let long = short.join("nested/".repeat(30));
        let fallback = hook_directory(&long).unwrap();
        assert_eq!(fallback.parent(), Some(Path::new("/tmp")));
        assert!(SocketAddr::from_pathname(fallback.join(SOCKET)).is_ok());
    }

    #[test]
    fn parses_ref_updates_and_ignores_deletions() {
        let id = "a".repeat(40);
        let input = format!("{ZERO} {id} refs/heads/main\n{id} {ZERO} refs/tags/old\n");
        assert_eq!(parse_updates(input.as_bytes()).unwrap(), vec![id]);
        assert!(parse_updates(b"broken\n").is_err());
        assert!(parse_updates(format!("{ZERO} {ZERO} refs/heads/main\n").as_bytes()).is_err());
    }
}
