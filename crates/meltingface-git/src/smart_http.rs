//! Smart-HTTP plumbing: spawn `git upload-pack` / `git receive-pack`.
//!
//! Everything here runs the `git` binary with a cleared environment and fixed
//! arguments, streaming the request body into the child and the child's stdout
//! back to the HTTP layer.

use std::path::Path;
use std::process::Stdio;

use meltingface_core::HfError;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWriteExt as _};
use tokio::process::{Child, ChildStdout, Command};
use tokio::task::JoinHandle;

use crate::error::internal;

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

/// Git protocol v2 flush packet.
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

/// Like [`advertise_refs`], but forwards a validated `GIT_PROTOCOL` value so
/// protocol v2 clients get a v2 advertisement.
pub async fn advertise_refs_with(
    repo_path: &Path,
    service: Service,
    git_protocol: Option<&str>,
) -> Result<Vec<u8>, HfError> {
    let mut cmd = Command::new("git");
    apply_server_config(&mut cmd);
    cmd.arg(service.cli_name())
        .arg("--stateless-rpc")
        .arg("--advertise-refs")
        .arg("--")
        .arg(repo_path)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    apply_env(&mut cmd, git_protocol)?;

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
/// forwarded as `GIT_PROTOCOL` after validation (only `version=<digit>` is
/// accepted).
///
/// The caller must read [`RpcProcess::stdout`] to the end (or drop it) and
/// await [`RpcExit::wait`].
pub async fn service_rpc<R>(
    repo_path: &Path,
    service: Service,
    body: R,
    gzip: bool,
    git_protocol: Option<String>,
) -> Result<RpcProcess, HfError>
where
    R: AsyncRead + Unpin + Send + 'static,
{
    let mut cmd = Command::new("git");
    apply_server_config(&mut cmd);
    cmd.arg(service.cli_name())
        .arg("--stateless-rpc")
        .arg("--")
        .arg(repo_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    apply_env(&mut cmd, git_protocol.as_deref())?;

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
fn apply_server_config(cmd: &mut Command) {
    cmd.arg("-c")
        .arg("uploadpack.allowFilter=true")
        .arg("-c")
        .arg("receive.fsckObjects=true")
        // Mirror bookkeeping refs must never be advertised. The sync engine no
        // longer writes them into a served repository; this is the defence for
        // repositories created by older builds and for crashed imports.
        .arg("-c")
        .arg("transfer.hideRefs=refs/mirror-staging")
        .arg("-c")
        .arg("transfer.hideRefs=refs/mirror-import")
        .arg("-c")
        .arg("credential.helper=");
}

/// Clear the environment except what `git` needs to run, and validate the
/// forwarded protocol version.
///
/// No user or system configuration is read: a shared, predictable `HOME` would
/// let another local user plant a config that runs commands.
fn apply_env(cmd: &mut Command, git_protocol: Option<&str>) -> Result<(), HfError> {
    cmd.env_clear();
    if let Some(path) = std::env::var_os("PATH") {
        cmd.env("PATH", path);
    }
    cmd.env("HOME", "/nonexistent");
    cmd.env("GIT_CONFIG_NOSYSTEM", "1");
    cmd.env("GIT_CONFIG_GLOBAL", "/dev/null");
    cmd.env("GIT_CONFIG_SYSTEM", "/dev/null");
    cmd.env("GIT_TERMINAL_PROMPT", "0");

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_policy_never_reads_stored_credentials() {
        let mut command = Command::new("git");
        apply_server_config(&mut command);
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
    }
}
