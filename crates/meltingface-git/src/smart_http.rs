//! Smart-HTTP plumbing: spawn `git upload-pack` / `git receive-pack`.
//!
//! Everything here runs the `git` binary with a cleared environment and fixed
//! arguments, streaming the request body into the child and the child's stdout
//! back to the HTTP layer.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use meltingface_core::HfError;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWriteExt as _};
use tokio::process::{Child, ChildStdout, Command};
use tokio::task::JoinHandle;

use crate::error::internal;

/// File name of the server-owned push guard inside [`PushGuardSpec::hooks_path`].
pub const PRE_RECEIVE_HOOK: &str = "pre-receive";

/// Server-side push validation wiring for `git receive-pack`.
///
/// The guard is a `pre-receive` hook from a directory the server owns, mounted
/// with `-c core.hooksPath=<hooks_path>`. That command-line setting wins over
/// any repository configuration, so a repository can never supply (or suppress)
/// the hook that decides whether its own refs move.
///
/// `env` is handed to the receive-pack process (and therefore to the hook and
/// everything the hook runs). It is never inherited from the parent process.
pub struct PushGuardSpec {
    /// Directory holding the server's `pre-receive` executable.
    pub hooks_path: PathBuf,
    /// Extra environment: where the hook finds its data directory and database.
    pub env: Vec<(&'static str, OsString)>,
}

impl PushGuardSpec {
    /// Check that the guarded hook is installed and executable.
    ///
    /// `git` happily proceeds when a configured hook file is missing, so a
    /// missing guard would silently skip validation. Fail closed instead.
    pub fn verify(&self) -> Result<(), HfError> {
        if !self.hooks_path.is_absolute() {
            return Err(internal("push guard", "expected an absolute hook path"));
        }
        let hook = self.hooks_path.join(PRE_RECEIVE_HOOK);
        let metadata = std::fs::symlink_metadata(&hook).map_err(|err| {
            internal(
                "push guard is not installed",
                format!("{}: {err}", hook.display()),
            )
        })?;
        if !metadata.is_file() {
            return Err(internal(
                "push guard is not installed",
                format!("{}: not a regular file", hook.display()),
            ));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            if metadata.permissions().mode() & 0o100 == 0 {
                return Err(internal(
                    "push guard is not executable",
                    hook.display().to_string(),
                ));
            }
        }
        Ok(())
    }
}

/// The two smart-HTTP services.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Service {
    /// `git upload-pack`, used for fetch and clone.
    UploadPack,
    /// `git receive-pack`, used for push.
    ReceivePack,
}

impl Service {
    /// Subcommand name passed to `git`.
    pub fn cli_name(self) -> &'static str {
        match self {
            Self::UploadPack => "upload-pack",
            Self::ReceivePack => "receive-pack",
        }
    }

    /// Service name used in the `# service=` pkt-line and the query string.
    pub fn header_name(self) -> &'static str {
        match self {
            Self::UploadPack => "git-upload-pack",
            Self::ReceivePack => "git-receive-pack",
        }
    }

    /// Parse a `?service=` query value, accepting the `git-` prefix or not.
    pub fn from_query(value: &str) -> Option<Self> {
        match value {
            "git-upload-pack" | "upload-pack" => Some(Self::UploadPack),
            "git-receive-pack" | "receive-pack" => Some(Self::ReceivePack),
            _ => None,
        }
    }
}

/// Git protocol flush packet.
const FLUSH_PKT: &[u8] = b"0000";

/// Encode one pkt-line.
fn pkt_line(data: &str) -> Vec<u8> {
    let mut out = format!("{:04x}", data.len() + 4).into_bytes();
    out.extend_from_slice(data.as_bytes());
    out
}

/// Reference advertisement for `GET /info/refs?service=...`.
///
/// The response is the pkt-line service header, a flush packet, and the
/// advertisement produced by `git <service> --stateless-rpc --advertise-refs`.
pub async fn advertise_refs(repo_path: &Path, service: Service) -> Result<Vec<u8>, HfError> {
    advertise_refs_with(repo_path, service, None).await
}

/// Like [`advertise_refs`], but also validates the requested Git protocol.
/// Upload-pack advertises protocol v0 so its object-want policy is enforced.
pub async fn advertise_refs_with(
    repo_path: &Path,
    service: Service,
    git_protocol: Option<&str>,
) -> Result<Vec<u8>, HfError> {
    let mut cmd = Command::new("git");
    apply_server_config(&mut cmd, None);
    cmd.arg(service.cli_name())
        .arg("--stateless-rpc")
        .arg("--advertise-refs")
        .arg("--")
        .arg(repo_path)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    apply_env(&mut cmd, served_protocol(service, git_protocol)?, None)?;

    let output = cmd
        .output()
        .await
        .map_err(|err| internal("spawn git advertise-refs", err))?;
    if !output.status.success() {
        return Err(internal(
            "git advertise-refs failed",
            String::from_utf8_lossy(&output.stderr).trim(),
        ));
    }

    let mut body = pkt_line(&format!("# service={}\n", service.header_name()));
    body.extend_from_slice(FLUSH_PKT);
    body.extend_from_slice(&output.stdout);
    Ok(body)
}

/// A running `git <service> --stateless-rpc` process.
///
/// Split it with a destructuring `let`: stream [`stdout`](Self::stdout) to the
/// HTTP client, then await [`RpcExit::wait`] to reap the child. Dropping the
/// child without waiting kills it.
pub struct RpcProcess {
    /// Child stdout, to be streamed back to the HTTP client.
    pub stdout: ChildStdout,
    /// Handle to wait for the child and collect its diagnostics.
    pub exit: RpcExit,
}

/// Completion handle of an [`RpcProcess`].
pub struct RpcExit {
    child: Child,
    stdin_task: JoinHandle<Option<String>>,
    stderr_task: JoinHandle<String>,
}

impl RpcExit {
    /// Wait for the child.
    ///
    /// A non-zero exit, or a request body that could not be decoded, is
    /// returned as an internal error carrying git's stderr (at most
    /// [`STDERR_LIMIT`] bytes).
    pub async fn wait(mut self) -> Result<(), HfError> {
        let status = self
            .child
            .wait()
            .await
            .map_err(|err| internal("wait git", err))?;
        let stderr = self.stderr_task.await.unwrap_or_default();
        let body_error = if self.stdin_task.is_finished() {
            self.stdin_task.await.ok().flatten()
        } else {
            self.stdin_task.abort();
            None
        };
        if let Some(err) = body_error {
            return Err(HfError::BadRequest(format!("request body: {err}")));
        }
        if !status.success() {
            return Err(HfError::Internal(anyhow::anyhow!(
                "git exited with {status}: {}",
                stderr.trim()
            )));
        }
        Ok(())
    }
}

/// Start `git <service> --stateless-rpc` and stream `body` into its stdin.
///
/// The body is written by a separate task while the caller reads stdout, so
/// requests and responses of any size flow without deadlock. `gzip` decodes a
/// `Content-Encoding: gzip` request body on the fly. `git_protocol` is
/// validated (only `version=<digit>` is accepted). Upload-pack runs protocol v0.
///
/// `guard` is required for every `receive-pack` RPC: it
/// installs the server-owned `pre-receive` hook (`core.hooksPath`) and hands the
/// hook its environment. Upload-pack never receives a guard.
///
/// The caller must read [`RpcProcess::stdout`] to the end (or drop it) and
/// await [`RpcExit::wait`].
pub async fn service_rpc<R>(
    repo_path: &Path,
    service: Service,
    body: R,
    gzip: bool,
    git_protocol: Option<String>,
    guard: Option<&PushGuardSpec>,
) -> Result<RpcProcess, HfError>
where
    R: AsyncRead + Unpin + Send + 'static,
{
    match (service, guard) {
        (Service::ReceivePack, Some(guard)) => guard.verify()?,
        (Service::ReceivePack, None) => {
            return Err(internal("push guard", "receive-pack requires a push guard"));
        }
        (Service::UploadPack, Some(_)) => {
            return Err(internal(
                "push guard",
                "a push guard may only be attached to receive-pack",
            ));
        }
        (Service::UploadPack, None) => {}
    }

    let mut cmd = Command::new("git");
    apply_server_config(&mut cmd, guard);
    cmd.arg(service.cli_name())
        .arg("--stateless-rpc")
        .arg("--")
        .arg(repo_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    apply_env(
        &mut cmd,
        served_protocol(service, git_protocol.as_deref())?,
        guard,
    )?;

    let mut child = cmd
        .spawn()
        .map_err(|err| internal("spawn git service", err))?;
    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| internal("git service", "stdin pipe missing"))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| internal("git service", "stdout pipe missing"))?;
    let mut stderr = child
        .stderr
        .take()
        .ok_or_else(|| internal("git service", "stderr pipe missing"))?;

    let stdin_task = tokio::spawn(async move {
        let mut body = body;
        let result = if gzip {
            let mut decoder = async_compression::tokio::bufread::GzipDecoder::new(
                tokio::io::BufReader::new(body),
            );
            tokio::io::copy(&mut decoder, &mut stdin).await
        } else {
            tokio::io::copy(&mut body, &mut stdin).await
        };
        // Closing stdin tells git the request is complete. A broken pipe means
        // git already stopped reading, which its exit status reports.
        let _ = stdin.shutdown().await;
        match result {
            Ok(_) => None,
            Err(err) if err.kind() == std::io::ErrorKind::BrokenPipe => None,
            Err(err) => Some(err.to_string()),
        }
    });

    // Always drain stderr so git never blocks on a full pipe; keep the head.
    let stderr_task = tokio::spawn(async move {
        let mut kept = Vec::new();
        let mut buf = [0u8; 4096];
        loop {
            match stderr.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    let room = STDERR_LIMIT.saturating_sub(kept.len());
                    kept.extend_from_slice(&buf[..n.min(room)]);
                }
            }
        }
        String::from_utf8_lossy(&kept).into_owned()
    });

    Ok(RpcProcess {
        stdout,
        exit: RpcExit {
            child,
            stdin_task,
            stderr_task,
        },
    })
}

/// Most stderr bytes kept for error reports.
pub const STDERR_LIMIT: usize = 16 * 1024;

/// Server policy that must hold for every spawned service.
///
/// `credential.helper=` (empty) disables every credential helper, so a push or
/// fetch served by this process can never read or write credentials in a global
/// store. Together with the cleared environment and the nulled global/system
/// config in [`apply_env`], no user credential is ever consulted.
///
/// A push guard adds `core.hooksPath` as a command-line setting: it beats the
/// repository's own config, so only the server's hook directory is consulted.
fn apply_server_config(cmd: &mut Command, guard: Option<&PushGuardSpec>) {
    cmd.arg("-c")
        .arg("uploadpack.allowFilter=true")
        .arg("-c")
        .arg("uploadpack.allowAnySHA1InWant=false")
        .arg("-c")
        .arg("uploadpack.allowReachableSHA1InWant=false")
        .arg("-c")
        .arg("uploadpack.allowTipSHA1InWant=false")
        .arg("-c")
        .arg("uploadpack.allowRefInWant=false")
        .arg("-c")
        .arg("receive.fsckObjects=true")
        .arg("-c")
        .arg("receive.shallowUpdate=false")
        .arg("-c")
        .arg("credential.helper=");
    // Match API revision discovery: only the public namespaces are served.
    // Later Git patterns take precedence, including over local repo settings.
    for key in ["uploadpack.hideRefs", "receive.hideRefs"] {
        for pattern in ["refs", "!refs/heads", "!refs/tags", "!refs/pr"] {
            cmd.arg("-c").arg(format!("{key}={pattern}"));
        }
    }
    let mut hooks_config = OsString::from("core.hooksPath=");
    hooks_config.push(guard.map_or(Path::new("/dev/null"), |guard| guard.hooks_path.as_path()));
    cmd.arg("-c").arg(hooks_config);
}

/// Clear the environment except what `git` needs to run, and validate the
/// forwarded protocol version.
///
/// No user or system configuration is read: a shared, predictable `HOME` would
/// let another local user plant a config that runs commands. A push guard's
/// variables are added after the clear, so the spawned `receive-pack` (and the
/// hook it runs) sees exactly those and nothing else.
pub(crate) fn apply_env(
    cmd: &mut Command,
    git_protocol: Option<&str>,
    guard: Option<&PushGuardSpec>,
) -> Result<(), HfError> {
    cmd.env_clear();
    if let Some(path) = std::env::var_os("PATH") {
        cmd.env("PATH", path);
    }
    cmd.env("HOME", "/nonexistent");
    cmd.env("GIT_CONFIG_NOSYSTEM", "1");
    cmd.env("GIT_CONFIG_GLOBAL", "/dev/null");
    cmd.env("GIT_CONFIG_SYSTEM", "/dev/null");
    cmd.env("GIT_TERMINAL_PROMPT", "0");
    cmd.env("GIT_NO_REPLACE_OBJECTS", "1");
    cmd.env("GIT_NO_LAZY_FETCH", "1");
    cmd.env("GIT_GRAFT_FILE", "/dev/null");
    if let Some(guard) = guard {
        for (name, value) in &guard.env {
            cmd.env(name, value);
        }
    }

    if let Some(protocol) = git_protocol {
        if !valid_git_protocol(protocol) {
            return Err(HfError::BadRequest(format!(
                "unsupported GIT_PROTOCOL value {protocol:?}"
            )));
        }
        cmd.env("GIT_PROTOCOL", protocol);
    }
    Ok(())
}

/// `GIT_PROTOCOL` must be exactly `version=<one digit>`.
fn valid_git_protocol(value: &str) -> bool {
    value.len() == 9 && value.starts_with("version=") && value.as_bytes()[8].is_ascii_digit()
}

fn served_protocol(service: Service, requested: Option<&str>) -> Result<Option<&str>, HfError> {
    if let Some(value) = requested.filter(|value| !valid_git_protocol(value)) {
        return Err(HfError::BadRequest(format!(
            "unsupported GIT_PROTOCOL value {value:?}"
        )));
    }
    // Ref hiding alone does not make the v2 service enforce the object-want
    // restrictions. Use the legacy upload protocol until Git can enforce this
    // policy in v2. Clients requesting v2 negotiate the advertised version.
    Ok(match service {
        Service::UploadPack => None,
        Service::ReceivePack => requested,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_policy_never_reads_stored_credentials() {
        let mut command = Command::new("git");
        apply_server_config(&mut command, None);
        let rendered = format!("{command:?}");
        assert!(
            rendered.contains("credential.helper="),
            "a credential helper could leak into a served request: {rendered}"
        );
        assert!(rendered.contains("receive.fsckObjects=true"), "{rendered}");
        assert!(
            rendered.contains("uploadpack.allowFilter=true"),
            "{rendered}"
        );
        for policy in [
            "uploadpack.allowAnySHA1InWant=false",
            "uploadpack.allowReachableSHA1InWant=false",
            "uploadpack.allowTipSHA1InWant=false",
            "uploadpack.allowRefInWant=false",
            "uploadpack.hideRefs=refs",
            "uploadpack.hideRefs=!refs/heads",
            "uploadpack.hideRefs=!refs/tags",
            "uploadpack.hideRefs=!refs/pr",
            "receive.hideRefs=refs",
            "receive.hideRefs=!refs/heads",
            "receive.hideRefs=!refs/tags",
            "receive.hideRefs=!refs/pr",
        ] {
            assert!(rendered.contains(policy), "missing {policy}: {rendered}");
        }
        assert!(
            rendered.contains("core.hooksPath=/dev/null"),
            "unguarded services must not run repository hooks: {rendered}"
        );
    }

    #[test]
    fn a_missing_or_unexecutable_push_guard_fails_closed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let spec = PushGuardSpec {
            hooks_path: dir.path().to_path_buf(),
            env: Vec::new(),
        };
        assert!(spec.verify().is_err(), "missing hook must not pass");

        let hook = dir.path().join(PRE_RECEIVE_HOOK);
        std::fs::write(&hook, b"#!/bin/sh\nexit 0\n").expect("write hook");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o644)).expect("chmod");
            assert!(
                spec.verify().is_err(),
                "a non-executable hook must not pass"
            );
            std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).expect("chmod");
        }
        spec.verify().expect("an installed hook passes");
    }

    #[test]
    fn a_push_guard_mounts_its_own_hook_directory() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut command = Command::new("git");
        apply_server_config(
            &mut command,
            Some(&PushGuardSpec {
                hooks_path: dir.path().to_path_buf(),
                env: Vec::new(),
            }),
        );
        let rendered = format!("{command:?}");
        assert!(
            rendered.contains(&format!("core.hooksPath={}", dir.path().display())),
            "the guard hook directory must win over repository config: {rendered}"
        );
    }
}
