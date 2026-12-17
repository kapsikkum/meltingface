//! `git` subprocess helpers for mirroring.
//!
//! Two operations, both on a bare repo owned by meltingface:
//!
//! * [`git_mirror_fetch`] initialises the bare repo if needed and fetches the
//!   upstream refs into a staging namespace
//!   (`refs/mirror-staging/{heads,tags}/*`). Fetching into staging is what
//!   guarantees clients never see a commit whose LFS objects are not local yet.
//! * [`promote_staging`] atomically moves the staging refs onto the real
//!   `refs/heads/*` and `refs/tags/*` and points `HEAD` at the upstream default
//!   branch.
//!
//! Credentials never appear in `argv` (readable via `ps`/`/proc/<pid>/cmdline`).
//! The token is injected as `http.extraHeader` through git's
//! `GIT_CONFIG_COUNT`/`GIT_CONFIG_KEY_n`/`GIT_CONFIG_VALUE_n` environment
//! mechanism, which keeps it in `environ` (same-uid only) instead.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use secrecy::{ExposeSecret, SecretString};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

use crate::error::{MirrorError, MirrorResult};

/// Namespace that fetched refs land in.
pub const STAGING_PREFIX: &str = "refs/mirror-staging/";

/// Where branch names live inside the staging namespace.
pub const STAGING_HEADS: &str = "refs/mirror-staging/heads/";

/// Where tag names live inside the staging namespace.
pub const STAGING_TAGS: &str = "refs/mirror-staging/tags/";

/// Default refspecs: every branch and every tag, into staging.
pub const DEFAULT_REFSPECS: [&str; 2] = [
    "+refs/heads/*:refs/mirror-staging/heads/*",
    "+refs/tags/*:refs/mirror-staging/tags/*",
];

/// Default timeout for a single git invocation (a big first mirror is slow).
pub const DEFAULT_GIT_TIMEOUT: Duration = Duration::from_secs(3600);

/// Options for the git helpers.
#[derive(Clone)]
pub struct GitFetchOptions {
    /// Upstream token, injected as a config entry and never as an argument.
    pub token: Option<SecretString>,
    /// Refspecs to fetch.
    pub refspecs: Vec<String>,
    /// Allow `file://` remotes (tests only; disabled by default).
    pub allow_file_transport: bool,
    /// Per-command timeout.
    pub timeout: Duration,
    /// `git` executable. Usually just `git` from `PATH`.
    pub git_bin: PathBuf,
    /// Extra `key=value` git config entries (for example `core.compression`).
    pub extra_config: Vec<(String, String)>,
}

impl Default for GitFetchOptions {
    fn default() -> Self {
        Self {
            token: None,
            refspecs: DEFAULT_REFSPECS
                .iter()
                .map(|spec| (*spec).to_owned())
                .collect(),
            allow_file_transport: false,
            timeout: DEFAULT_GIT_TIMEOUT,
            git_bin: PathBuf::from("git"),
            extra_config: Vec::new(),
        }
    }
}

impl GitFetchOptions {
    /// Default options.
    pub fn new() -> Self {
        Self::default()
    }

    /// Attach an upstream token.
    #[must_use]
    pub fn with_token(mut self, token: Option<SecretString>) -> Self {
        self.token = token;
        self
    }

    /// Replace the refspec list.
    #[must_use]
    pub fn with_refspecs(mut self, refspecs: Vec<String>) -> Self {
        self.refspecs = refspecs;
        self
    }

    /// Allow `file://` remotes (test-only switch).
    #[must_use]
    pub fn with_file_transport(mut self, allow: bool) -> Self {
        self.allow_file_transport = allow;
        self
    }

    /// Override the per-command timeout.
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }
}

impl std::fmt::Debug for GitFetchOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GitFetchOptions")
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("refspecs", &self.refspecs)
            .field("allow_file_transport", &self.allow_file_transport)
            .field("timeout", &self.timeout)
            .field("git_bin", &self.git_bin)
            .field("extra_config", &self.extra_config)
            .finish()
    }
}

/// Result of a fetch.
#[derive(Debug, Clone)]
pub struct GitFetchReport {
    /// Bare repo that was fetched into.
    pub local: PathBuf,
    /// Whether `git init --bare` had to run.
    pub initialized: bool,
    /// Captured stdout/stderr summary.
    pub output: String,
}

/// Result of a staging promotion.
#[derive(Debug, Clone, Default)]
pub struct PromoteReport {
    /// Branch names promoted to `refs/heads/*`, sorted.
    pub branches: Vec<String>,
    /// Tag names promoted to `refs/tags/*`, sorted.
    pub tags: Vec<String>,
    /// The branch `HEAD` now points at.
    pub head: String,
}

/// Fetch every ref into the staging namespace, initialising the bare repo when
/// `local_bare_path` has no `HEAD` yet.
pub async fn git_mirror_fetch(
    local_bare_path: &Path,
    remote_url: &reqwest::Url,
    token: Option<&SecretString>,
    refspecs: &[String],
) -> MirrorResult<GitFetchReport> {
    let options = GitFetchOptions::new()
        .with_token(token.cloned())
        .with_refspecs(refspecs.to_vec());
    git_mirror_fetch_with(local_bare_path, remote_url, &options).await
}

/// [`git_mirror_fetch`] with explicit options.
pub async fn git_mirror_fetch_with(
    local_bare_path: &Path,
    remote_url: &reqwest::Url,
    options: &GitFetchOptions,
) -> MirrorResult<GitFetchReport> {
    tokio::fs::create_dir_all(local_bare_path).await?;
    let initialized = !local_bare_path.join("HEAD").exists();
    if initialized {
        let mut command = base_command(options);
        command
            .arg("init")
            .arg("--bare")
            .arg("--quiet")
            .arg(local_bare_path);
        run(command, "init", options).await?;
    }

    let refspecs = if options.refspecs.is_empty() {
        GitFetchOptions::default().refspecs
    } else {
        options.refspecs.clone()
    };
    let mut command = base_command(options);
    command
        .arg("--git-dir")
        .arg(local_bare_path)
        .arg("fetch")
        .arg("--prune")
        .arg("--force")
        .arg("--no-recurse-submodules")
        .arg(remote_url.as_str());
    for refspec in &refspecs {
        command.arg(refspec);
    }
    let output = run(command, "fetch", options).await?;

    Ok(GitFetchReport {
        local: local_bare_path.to_path_buf(),
        initialized,
        output,
    })
}

/// Move `refs/mirror-staging/*` onto `refs/heads/*` and `refs/tags/*` in one
/// `git update-ref --stdin` transaction, then point `HEAD` at
/// `default_branch`.
pub async fn promote_staging(
    local_bare_path: &Path,
    default_branch: &str,
) -> MirrorResult<PromoteReport> {
    promote_staging_with(local_bare_path, default_branch, &GitFetchOptions::default()).await
}

/// [`promote_staging`] with explicit options.
pub async fn promote_staging_with(
    local_bare_path: &Path,
    default_branch: &str,
    options: &GitFetchOptions,
) -> MirrorResult<PromoteReport> {
    validate_branch_name(default_branch)?;

    let mut command = base_command(options);
    command
        .arg("--git-dir")
        .arg(local_bare_path)
        .arg("for-each-ref")
        .arg("--format=%(refname) %(objectname)")
        .arg(STAGING_PREFIX);
    let listing = run(command, "for-each-ref", options).await?;

    let mut branches = Vec::new();
    let mut tags = Vec::new();
    let mut updates = String::new();
    for line in listing.lines() {
        let mut parts = line.split_whitespace();
        let (Some(refname), Some(sha)) = (parts.next(), parts.next()) else {
            continue;
        };
        if !is_full_sha(sha) {
            continue;
        }
        if let Some(name) = refname.strip_prefix(STAGING_HEADS) {
            branches.push(name.to_owned());
            updates.push_str(&format!("update refs/heads/{name} {sha}\n"));
        } else if let Some(name) = refname.strip_prefix(STAGING_TAGS) {
            tags.push(name.to_owned());
            updates.push_str(&format!("update refs/tags/{name} {sha}\n"));
        }
    }

    if updates.is_empty() {
        return Err(MirrorError::Git {
            op: "promote",
            message: "no staging refs found; run git_mirror_fetch first".to_owned(),
        });
    }
    branches.sort();
    tags.sort();

    let mut command = base_command(options);
    command
        .arg("--git-dir")
        .arg(local_bare_path)
        .arg("update-ref")
        .arg("--stdin");
    run_with_stdin(command, updates, "update-ref", options).await?;

    if !branches.iter().any(|branch| branch == default_branch) {
        return Err(MirrorError::Git {
            op: "promote",
            message: format!(
                "default branch {default_branch:?} was not fetched; available: {:?}",
                branches
            ),
        });
    }

    let mut command = base_command(options);
    command
        .arg("--git-dir")
        .arg(local_bare_path)
        .arg("symbolic-ref")
        .arg("HEAD")
        .arg(format!("refs/heads/{default_branch}"));
    run(command, "symbolic-ref", options).await?;

    Ok(PromoteReport {
        branches,
        tags,
        head: default_branch.to_owned(),
    })
}

/// Resolve `revision` in `local_bare_path` to its raw git sha.
pub async fn rev_parse(
    local_bare_path: &Path,
    revision: &str,
    options: &GitFetchOptions,
) -> MirrorResult<String> {
    let mut command = base_command(options);
    command
        .arg("--git-dir")
        .arg(local_bare_path)
        .arg("rev-parse")
        .arg("--verify")
        .arg("--quiet")
        .arg(revision);
    let output = run(command, "rev-parse", options).await?;
    let sha = output.lines().next().unwrap_or_default().trim().to_owned();
    if !is_full_sha(&sha) {
        return Err(MirrorError::Git {
            op: "rev-parse",
            message: format!("{revision:?} did not resolve ({output:?})"),
        });
    }
    Ok(sha)
}

/// Build the git command with a scrubbed environment and the token passed as
/// env-provided config.
fn base_command(options: &GitFetchOptions) -> Command {
    let mut command = Command::new(&options.git_bin);
    command.env_clear();
    command.env("GIT_TERMINAL_PROMPT", "0");
    command.env("GIT_CONFIG_NOSYSTEM", "1");
    command.env("GIT_CONFIG_GLOBAL", null_device());
    command.env("GIT_LFS_SKIP_SMUDGE", "1");
    command.env("LC_ALL", "C");
    command.kill_on_drop(true);
    for passthrough in ["PATH", "HOME"] {
        if let Some(value) = std::env::var_os(passthrough) {
            command.env(passthrough, value);
        }
    }

    let mut config: Vec<(String, String)> = options.extra_config.clone();
    if let Some(token) = &options.token {
        config.push((
            "http.extraHeader".to_owned(),
            format!("Authorization: Bearer {}", token.expose_secret()),
        ));
        // Reset any credential helper inherited from the environment; we never
        // want git to fall back to a stored credential for a different host.
        config.push(("credential.helper".to_owned(), String::new()));
    }
    if options.allow_file_transport {
        config.push(("protocol.file.allow".to_owned(), "always".to_owned()));
    }
    if !config.is_empty() {
        command.env("GIT_CONFIG_COUNT", config.len().to_string());
        for (index, (key, value)) in config.iter().enumerate() {
            command.env(format!("GIT_CONFIG_KEY_{index}"), key);
            command.env(format!("GIT_CONFIG_VALUE_{index}"), value);
        }
    }
    command
}

async fn run(
    mut command: Command,
    op: &'static str,
    options: &GitFetchOptions,
) -> MirrorResult<String> {
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let output = tokio::time::timeout(options.timeout, command.output())
        .await
        .map_err(|_| MirrorError::Git {
            op,
            message: format!("timed out after {:?}", options.timeout),
        })??;
    finish(op, output)
}

async fn run_with_stdin(
    mut command: Command,
    input: String,
    op: &'static str,
    options: &GitFetchOptions,
) -> MirrorResult<String> {
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn()?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(input.as_bytes()).await?;
        stdin.shutdown().await?;
    }
    let output = tokio::time::timeout(options.timeout, child.wait_with_output())
        .await
        .map_err(|_| MirrorError::Git {
            op,
            message: format!("timed out after {:?}", options.timeout),
        })??;
    finish(op, output)
}

fn finish(op: &'static str, output: std::process::Output) -> MirrorResult<String> {
    let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&output.stderr);
    if !stderr.trim().is_empty() {
        if !text.is_empty() && !text.ends_with('\n') {
            text.push('\n');
        }
        text.push_str(stderr.trim_end());
        text.push('\n');
    }
    if !output.status.success() {
        return Err(MirrorError::Git {
            op,
            message: format!(
                "exit {}: {}",
                output.status.code().unwrap_or(-1),
                crate::client::truncate(text.trim(), 4096)
            ),
        });
    }
    Ok(text)
}

fn validate_branch_name(branch: &str) -> MirrorResult<()> {
    let invalid = branch.is_empty()
        || branch.starts_with('/')
        || branch.ends_with('/')
        || branch.starts_with('.')
        || branch.contains("..")
        || branch.contains("//")
        || branch.contains(char::is_whitespace)
        || branch.contains('\\')
        || branch.contains('~')
        || branch.contains('^')
        || branch.contains(':')
        || branch.contains('?')
        || branch.contains('*')
        || branch.contains('[')
        || branch.contains("@{")
        || branch.ends_with(".lock");
    if invalid {
        return Err(MirrorError::Config(format!(
            "invalid branch name {branch:?}"
        )));
    }
    Ok(())
}

fn is_full_sha(value: &str) -> bool {
    value.len() == 40 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn null_device() -> &'static str {
    if cfg!(windows) {
        "NUL"
    } else {
        "/dev/null"
    }
}

#[cfg(test)]
mod tests {
    use std::process::Command as StdCommand;

    use super::*;

    fn git_available() -> bool {
        StdCommand::new("git")
            .arg("--version")
            .output()
            .map(|output| output.status.success())
            .unwrap_or(false)
    }

    fn git(args: &[&str], cwd: &Path) {
        let status = StdCommand::new("git")
            .args(args)
            .current_dir(cwd)
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .status()
            .expect("run git");
        assert!(status.success(), "git {args:?} failed");
    }

    #[test]
    fn token_never_appears_in_argv() {
        let options = GitFetchOptions::new()
            .with_token(Some(SecretString::from("hf_super_secret".to_owned())));
        let command = base_command(&options);
        let argv: Vec<String> = command
            .as_std()
            .get_args()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect();
        assert!(
            argv.is_empty(),
            "no arguments before the subcommand: {argv:?}"
        );

        let debug = format!("{options:?}");
        assert!(!debug.contains("hf_super_secret"), "{debug}");
    }

    #[test]
    fn env_carries_the_bearer_config() {
        let options =
            GitFetchOptions::new().with_token(Some(SecretString::from("hf_token".to_owned())));
        let command = base_command(&options);
        let envs = command.as_std().get_envs().collect::<Vec<_>>();
        let value = |key: &str| -> Option<String> {
            envs.iter()
                .find(|(name, _)| name.to_string_lossy() == key)
                .and_then(|(_, value)| *value)
                .map(|value| value.to_string_lossy().into_owned())
        };
        assert_eq!(value("GIT_CONFIG_COUNT"), Some("2".to_owned()));
        assert_eq!(
            value("GIT_CONFIG_KEY_0"),
            Some("http.extraHeader".to_owned())
        );
        assert_eq!(
            value("GIT_CONFIG_VALUE_0"),
            Some("Authorization: Bearer hf_token".to_owned())
        );
        assert_eq!(value("GIT_TERMINAL_PROMPT"), Some("0".to_owned()));
        assert_eq!(value("GIT_CONFIG_NOSYSTEM"), Some("1".to_owned()));
        assert_eq!(value("GIT_LFS_SKIP_SMUDGE"), Some("1".to_owned()));
    }

    #[test]
    fn branch_names_are_validated() {
        for good in ["main", "feature/x", "v1.0", "release-1_2"] {
            validate_branch_name(good).expect(good);
        }
        for bad in [
            "", "/main", "main/", ".hidden", "a..b", "a//b", "a b", "a\\b", "a:b", "x.lock",
            "a@{b}",
        ] {
            assert!(validate_branch_name(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn sha_detection() {
        assert!(is_full_sha("0123456789abcdef0123456789abcdef01234567"));
        assert!(!is_full_sha("0123"));
        assert!(!is_full_sha("0123456789abcdef0123456789abcdef0123456g"));
    }

    #[tokio::test]
    async fn fetch_and_promote_against_a_local_bare_repo() {
        if !git_available() {
            eprintln!("skipping: git is not installed");
            return;
        }
        let dir = tempfile::tempdir().expect("tempdir");
        let work = dir.path().join("work");
        std::fs::create_dir_all(&work).expect("work dir");
        git(&["init", "--quiet", "--initial-branch=main"], &work);
        std::fs::write(work.join("README.md"), "hello\n").expect("write file");
        git(&["add", "."], &work);
        git(&["commit", "--quiet", "-m", "initial"], &work);
        git(&["tag", "v1"], &work);

        let upstream = dir.path().join("upstream.git");
        git(
            &[
                "clone",
                "--quiet",
                "--bare",
                work.to_str().expect("utf8 path"),
                upstream.to_str().expect("utf8 path"),
            ],
            dir.path(),
        );
        let remote =
            reqwest::Url::parse(&format!("file://{}", upstream.display())).expect("file url");

        let local = dir.path().join("mirror.git");
        let options = GitFetchOptions::new()
            .with_file_transport(true)
            .with_timeout(Duration::from_secs(60));
        let report = git_mirror_fetch_with(&local, &remote, &options)
            .await
            .expect("fetch");
        assert!(report.initialized);

        let upstream_main = rev_parse(&upstream, "refs/heads/main", &options)
            .await
            .expect("upstream sha");
        let staged = rev_parse(&local, "refs/mirror-staging/heads/main", &options)
            .await
            .expect("staged sha");
        assert_eq!(staged, upstream_main);
        let staged_tag = rev_parse(&local, "refs/mirror-staging/tags/v1", &options)
            .await
            .expect("staged tag");
        let upstream_tag = rev_parse(&upstream, "refs/tags/v1", &options)
            .await
            .expect("upstream tag");
        assert_eq!(staged_tag, upstream_tag);

        let promote = promote_staging_with(&local, "main", &options)
            .await
            .expect("promote");
        assert_eq!(promote.head, "main");
        assert_eq!(promote.branches, vec!["main".to_owned()]);
        assert_eq!(promote.tags, vec!["v1".to_owned()]);

        let promoted = rev_parse(&local, "refs/heads/main", &options)
            .await
            .expect("promoted sha");
        assert_eq!(promoted, upstream_main);
        let head = rev_parse(&local, "HEAD", &options).await.expect("head sha");
        assert_eq!(head, upstream_main);
        let tag = rev_parse(&local, "refs/tags/v1", &options)
            .await
            .expect("tag sha");
        assert_eq!(tag, upstream_tag);

        // A second fetch must reuse the existing repo.
        let report = git_mirror_fetch_with(&local, &remote, &options)
            .await
            .expect("refetch");
        assert!(!report.initialized);
    }

    #[tokio::test]
    async fn promote_without_staging_refs_fails() {
        if !git_available() {
            eprintln!("skipping: git is not installed");
            return;
        }
        let dir = tempfile::tempdir().expect("tempdir");
        let local = dir.path().join("empty.git");
        let options = GitFetchOptions::new();
        let mut command = base_command(&options);
        command.arg("init").arg("--bare").arg("--quiet").arg(&local);
        run(command, "init", &options).await.expect("init");
        let error = promote_staging_with(&local, "main", &options)
            .await
            .expect_err("nothing to promote");
        assert!(matches!(error, MirrorError::Git { op: "promote", .. }));
    }
}
