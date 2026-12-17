//! Smart-HTTP plumbing: spawn `git upload-pack` / `git receive-pack`.
//!
//! Everything here runs the `git` binary with a cleared environment and fixed
//! arguments, streaming the request body into the child and the child's stdout
//! back to the HTTP layer.

use std::path::Path;
use std::process::Stdio;

use meltingface_core::HfError;
use tokio::io::{AsyncRead, AsyncWriteExt as _};
use tokio::process::{Child, ChildStdout, Command};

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
        .arg(repo_path)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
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

/// A running `git <service> --stateless-rpc` process and its stdout stream.
pub struct RpcProcess {
    /// Child stdout, to be streamed back to the HTTP client.
    pub stdout: ChildStdout,
    /// The child process, for reaping.
    pub child: Child,
}

impl RpcProcess {
    /// Wait for the child and map a non-zero exit to an internal error.
    pub async fn wait(mut self) -> Result<(), HfError> {
        let status = self
            .child
            .wait()
            .await
            .map_err(|err| internal("wait git", err))?;
        if !status.success() {
            return Err(HfError::Internal(anyhow::anyhow!(
                "git exited with {}",
                status
            )));
        }
        Ok(())
    }
}

/// Start `git <service> --stateless-rpc` and stream `body` into its stdin.
///
/// `gzip` decodes a `Content-Encoding: gzip` request body on the fly.
/// `git_protocol` is forwarded as `GIT_PROTOCOL` after validation (only
/// `version=<digit>` is accepted).
///
/// The caller owns [`RpcProcess::stdout`] and must await
/// [`RpcProcess::wait`] (or otherwise reap the child) afterwards.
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
        .arg(repo_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    apply_env(&mut cmd, git_protocol.as_deref())?;

    let mut child = cmd
        .spawn()
        .map_err(|err| internal("spawn git service", err))?;
    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| internal("git service", "stdin pipe missing"))?;

    tokio::spawn(async move {
        let mut body = body;
        if gzip {
            let mut decoder = async_compression::tokio::bufread::GzipDecoder::new(
                tokio::io::BufReader::new(body),
            );
            let _ = tokio::io::copy(&mut decoder, &mut stdin).await;
        } else {
            let _ = tokio::io::copy(&mut body, &mut stdin).await;
        }
        let _ = stdin.shutdown().await;
    });

    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| internal("git service", "stdout pipe missing"))?;
    Ok(RpcProcess { stdout, child })
}

/// Server policy that must hold for every spawned service.
fn apply_server_config(cmd: &mut Command) {
    cmd.arg("-c")
        .arg("uploadpack.allowFilter=true")
        .arg("-c")
        .arg("receive.fsckObjects=true");
}

/// Clear the environment except what `git` needs to run, and validate the
/// forwarded protocol version.
fn apply_env(cmd: &mut Command, git_protocol: Option<&str>) -> Result<(), HfError> {
    cmd.env_clear();
    if let Some(path) = std::env::var_os("PATH") {
        cmd.env("PATH", path);
    }
    let home = std::env::temp_dir().join("meltingface-git-home");
    let _ = std::fs::create_dir_all(&home);
    cmd.env("HOME", &home);
    cmd.env("GIT_CONFIG_NOSYSTEM", "1");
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
