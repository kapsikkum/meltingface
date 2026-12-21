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
//! mechanism, which keeps it in `environ` (same-uid only) instead. The header
//! is scoped to the remote's origin (`http.<origin>/.extraHeader`) so a redirect
//! to another host never receives it, it is only configured for the `fetch`
//! invocation, and any occurrence in captured output is redacted. The child
//! environment is cleared (no proxy, askpass, or config variables leak in) and
//! only `http`/`https` transports are allowed (plus `file` in tests).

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
    check_remote(remote_url, options)?;
    tokio::fs::create_dir_all(local_bare_path).await?;
    let initialized = !local_bare_path.join("HEAD").exists();
    if initialized {
        let mut command = base_command(options, None);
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
    let mut command = base_command(options, Some(remote_url));
    command
        .arg("--git-dir")
        .arg(local_bare_path)
        .arg("fetch")
        .arg("--prune")
        .arg("--no-tags")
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

/// Symbolic default branch and commit advertised by the upstream Git service.
pub async fn upstream_head(
    remote: &reqwest::Url,
    options: &GitFetchOptions,
) -> MirrorResult<(String, String)> {
    check_remote(remote, options)?;
    let mut command = base_command(options, Some(remote));
    command.args(["ls-remote", "--symref", "--", remote.as_str(), "HEAD"]);
    let output = run(command, "ls-remote", options).await?;
    let branch = output.lines().find_map(|line| {
        line.strip_prefix("ref: refs/heads/")?
            .strip_suffix("\tHEAD")
    });
    let sha = output.lines().find_map(|line| {
        let sha = line.strip_suffix("\tHEAD")?;
        is_full_sha(sha).then_some(sha)
    });
    match (branch, sha) {
        (Some(branch), Some(sha)) => Ok((branch.to_owned(), sha.to_owned())),
        _ => Err(MirrorError::Config(
            "upstream HEAD is not a branch with a commit".into(),
        )),
    }
}

/// Import objects for selected refs from an isolated staging repository.
///
/// Each pair is `(staging ref, ignored legacy label)`. Objects are transferred
/// with source-only refspecs and `--no-write-fetch-head`, so the served
/// repository gets no temporary ref and no `FETCH_HEAD`: an interrupted import
/// leaves only unreachable objects, never a ref. The caller publishes the
/// selected tips atomically after checking visibility and LFS completeness.
pub async fn import_selected_objects(
    live: &Path,
    staging: &Path,
    refs: &[(String, String)],
    options: &GitFetchOptions,
) -> MirrorResult<()> {
    if refs.is_empty() {
        return Err(MirrorError::Config(
            "no mirror refs selected for import".into(),
        ));
    }
    for (source, _) in refs {
        if !source.starts_with("refs/")
            || source.contains("..")
            || source
                .chars()
                .any(|ch| ch.is_whitespace() || ch.is_control() || ch == ':')
        {
            return Err(MirrorError::Config(
                "invalid staging ref for mirror import".into(),
            ));
        }
    }
    let staging = tokio::fs::canonicalize(staging).await?;
    let url = reqwest::Url::from_file_path(staging)
        .map_err(|_| MirrorError::Config("invalid local staging path".into()))?;
    let local = options.clone().with_file_transport(true);
    let mut command = base_command(&local, None);
    command.arg("--git-dir").arg(live).args([
        "fetch",
        "--no-tags",
        "--no-write-fetch-head",
        "--no-auto-maintenance",
        "--no-recurse-submodules",
        "--stdin",
        url.as_str(),
    ]);
    // Source-only refspecs update no local ref and write no FETCH_HEAD.
    let input: String = refs
        .iter()
        .map(|(source, _)| format!("+{source}\n"))
        .collect();
    run_with_stdin(command, input, "import selected mirror objects", &local).await?;
    Ok(())
}

/// Publish the selected branch/tag tips and point `HEAD` at `default_ref`.
///
/// Branches and tags that are no longer selected are deleted, so narrowing the
/// mirror's revision list cannot leave stale, incomplete tips behind. `HEAD` is
/// moved before the transaction: it may legitimately name an unborn branch.
pub async fn publish_selected_refs(
    live: &Path,
    updates: &std::collections::BTreeMap<String, String>,
    previous: &std::collections::BTreeMap<String, String>,
    default_ref: &str,
    default_commit: &str,
    options: &GitFetchOptions,
) -> MirrorResult<()> {
    let public = |name: &str| name.starts_with("refs/heads/") || name.starts_with("refs/tags/");
    if !updates.contains_key(default_ref)
        || !is_full_sha(default_commit)
        || updates.iter().any(|(name, oid)| {
            !public(name) || name.contains(char::is_whitespace) || !is_full_sha(oid)
        })
    {
        return Err(MirrorError::Config(
            "invalid mirror publication refs".into(),
        ));
    }
    if default_ref.starts_with("refs/heads/") {
        validate_branch_name(default_ref.trim_start_matches("refs/heads/"))?;
        let mut command = base_command(options, None);
        command
            .arg("--git-dir")
            .arg(live)
            .args(["symbolic-ref", "HEAD", default_ref]);
        run(command, "point HEAD at the mirror default branch", options).await?;
    }

    let mut input = String::new();
    for (name, oid) in updates {
        input.push_str(&format!("update {name} {oid}\n"));
    }
    let mut deletes = std::collections::BTreeSet::new();
    for name in previous.keys().filter(|name| !updates.contains_key(*name)) {
        if public(name) || name.starts_with("refs/mirror-import/") {
            deletes.insert(name.clone());
        }
    }
    // Repair repositories created by older builds or interrupted imports:
    // publication removes any remaining internal staging/import refs too.
    let mut command = base_command(options, None);
    command
        .arg("--git-dir")
        .arg(live)
        .arg("for-each-ref")
        .arg("--format=%(refname)")
        .arg(STAGING_PREFIX)
        .arg("refs/mirror-import/");
    let internal = run(command, "for-each-ref", options).await?;
    for name in internal.lines().map(str::trim) {
        if name.starts_with(STAGING_PREFIX) || name.starts_with("refs/mirror-import/") {
            deletes.insert(name.to_owned());
        }
    }
    for name in deletes {
        input.push_str(&format!("delete {name}\n"));
    }
    let mut command = base_command(options, None);
    command
        .arg("--git-dir")
        .arg(live)
        .args(["update-ref", "--stdin"]);
    run_with_stdin(command, input, "publish mirror refs", options).await?;

    if !default_ref.starts_with("refs/heads/") {
        let mut command = base_command(options, None);
        command.arg("--git-dir").arg(live).args([
            "update-ref",
            "--no-deref",
            "HEAD",
            default_commit,
        ]);
        run(command, "detach HEAD at the mirror default commit", options).await?;
    }
    Ok(())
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

    let mut command = base_command(options, None);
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

    // Check before touching any ref: a failed promotion must change nothing.
    if !branches.iter().any(|branch| branch == default_branch) {
        return Err(MirrorError::Git {
            op: "promote",
            message: format!(
                "default branch {default_branch:?} was not fetched; available: {branches:?}"
            ),
        });
    }

    // Branches and tags deleted upstream must disappear locally too.
    let mut command = base_command(options, None);
    command
        .arg("--git-dir")
        .arg(local_bare_path)
        .arg("for-each-ref")
        .arg("--format=%(refname)")
        .arg("refs/heads/")
        .arg("refs/tags/");
    let current = run(command, "for-each-ref", options).await?;
    for refname in current.lines().map(str::trim) {
        let kept = if let Some(name) = refname.strip_prefix("refs/heads/") {
            branches
                .binary_search_by(|branch| branch.as_str().cmp(name))
                .is_ok()
        } else if let Some(name) = refname.strip_prefix("refs/tags/") {
            tags.binary_search_by(|tag| tag.as_str().cmp(name)).is_ok()
        } else {
            continue;
        };
        if !kept {
            updates.push_str(&format!("delete {refname}\n"));
        }
    }

    // One `update-ref --stdin` without explicit transaction verbs applies every
    // line atomically when stdin closes.
    let mut command = base_command(options, None);
    command
        .arg("--git-dir")
        .arg(local_bare_path)
        .arg("update-ref")
        .arg("--stdin");
    run_with_stdin(command, updates, "update-ref", options).await?;

    let mut command = base_command(options, None);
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
    let mut command = base_command(options, None);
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

/// Build the git command with a scrubbed environment. The token is attached
/// only when `auth_scope` (the remote URL it is for) is given.
fn base_command(options: &GitFetchOptions, auth_scope: Option<&reqwest::Url>) -> Command {
    let mut command = Command::new(&options.git_bin);
    command.env_clear();
    command.env("GIT_TERMINAL_PROMPT", "0");
    command.env("GIT_CONFIG_NOSYSTEM", "1");
    command.env("GIT_CONFIG_GLOBAL", null_device());
    command.env("GIT_LFS_SKIP_SMUDGE", "1");
    command.env("LC_ALL", "C");
    command.env(
        "GIT_ALLOW_PROTOCOL",
        if options.allow_file_transport {
            "http:https:file"
        } else {
            "http:https"
        },
    );
    command.kill_on_drop(true);
    for passthrough in ["PATH", "HOME"] {
        if let Some(value) = std::env::var_os(passthrough) {
            command.env(passthrough, value);
        }
    }

    let mut config: Vec<(String, String)> = options.extra_config.clone();
    // The HTTP client validates redirect destinations asynchronously. Git's
    // transport cannot do that, so require a canonical allowlisted Git URL.
    config.push(("http.followRedirects".to_owned(), "false".to_owned()));
    if let (Some(token), Some(scope)) = (&options.token, auth_scope) {
        config.push((
            format!("http.{}.extraHeader", header_scope(scope)),
            format!("Authorization: Bearer {}", token.expose_secret()),
        ));
        // Never fall back to a stored credential for the remote.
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

/// `scheme://host[:port]/` prefix for a URL-scoped git config key.
fn header_scope(url: &reqwest::Url) -> String {
    let mut scope = format!("{}://{}", url.scheme(), url.host_str().unwrap_or_default());
    if let Some(port) = url.port() {
        scope.push_str(&format!(":{port}"));
    }
    scope.push('/');
    scope
}

/// Refuse remotes that would put credentials in argv or use a transport other
/// than http(s) (`ext::`, `ssh://`, `file://` unless enabled for tests).
fn check_remote(url: &reqwest::Url, options: &GitFetchOptions) -> MirrorResult<()> {
    let scheme_ok = match url.scheme() {
        "http" | "https" => true,
        "file" => options.allow_file_transport,
        _ => false,
    };
    if !scheme_ok {
        return Err(MirrorError::Config(format!(
            "git remote scheme {:?} is not allowed",
            url.scheme()
        )));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(MirrorError::Config(
            "git remote URL must not embed credentials".to_owned(),
        ));
    }
    Ok(())
}

fn redact(text: String, options: &GitFetchOptions) -> String {
    match &options.token {
        Some(token) if !token.expose_secret().is_empty() => {
            text.replace(token.expose_secret(), "<redacted>")
        }
        _ => text,
    }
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
    finish(op, output, options)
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
        // A write error means git exited early; its own message is more useful.
        if stdin.write_all(input.as_bytes()).await.is_ok() {
            let _ = stdin.shutdown().await;
        }
    }
    let output = tokio::time::timeout(options.timeout, child.wait_with_output())
        .await
        .map_err(|_| MirrorError::Git {
            op,
            message: format!("timed out after {:?}", options.timeout),
        })??;
    finish(op, output, options)
}

fn finish(
    op: &'static str,
    output: std::process::Output,
    options: &GitFetchOptions,
) -> MirrorResult<String> {
    let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&output.stderr);
    if !stderr.trim().is_empty() {
        if !text.is_empty() && !text.ends_with('\n') {
            text.push('\n');
        }
        text.push_str(stderr.trim_end());
        text.push('\n');
    }
    let text = redact(text, options);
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
        || branch.starts_with('-')
        || branch.contains(char::is_control)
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
        || branch.ends_with('.')
        || branch.contains("/.")
        || branch.contains(".lock/")
        || branch == "@"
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
        let _ = git_out(args, cwd);
    }

    fn git_out(args: &[&str], cwd: &Path) -> String {
        let status = StdCommand::new("git")
            .args(args)
            .current_dir(cwd)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .expect("run git");
        assert!(
            status.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&status.stderr)
        );
        String::from_utf8_lossy(&status.stdout).into_owned()
    }

    #[test]
    fn token_never_appears_in_argv() {
        let options = GitFetchOptions::new()
            .with_token(Some(SecretString::from("hf_super_secret".to_owned())));
        let remote = reqwest::Url::parse("https://huggingface.co/acme/tiny").expect("url");
        let command = base_command(&options, Some(&remote));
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
        let remote = reqwest::Url::parse("https://huggingface.co/acme/tiny").expect("url");
        let command = base_command(&options, Some(&remote));
        let envs = command.as_std().get_envs().collect::<Vec<_>>();
        let value = |key: &str| -> Option<String> {
            envs.iter()
                .find(|(name, _)| name.to_string_lossy() == key)
                .and_then(|(_, value)| *value)
                .map(|value| value.to_string_lossy().into_owned())
        };
        assert_eq!(value("GIT_CONFIG_COUNT"), Some("3".to_owned()));
        assert_eq!(
            value("GIT_CONFIG_KEY_1"),
            Some("http.https://huggingface.co/.extraHeader".to_owned())
        );
        assert_eq!(
            value("GIT_CONFIG_VALUE_1"),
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
        let mut command = base_command(&options, None);
        command.arg("init").arg("--bare").arg("--quiet").arg(&local);
        run(command, "init", &options).await.expect("init");
        let error = promote_staging_with(&local, "main", &options)
            .await
            .expect_err("nothing to promote");
        assert!(matches!(error, MirrorError::Git { op: "promote", .. }));
    }

    #[test]
    fn token_is_only_attached_to_the_scoped_fetch() {
        let options =
            GitFetchOptions::new().with_token(Some(SecretString::from("hf_token".to_owned())));
        let command = base_command(&options, None);
        let has_auth = command
            .as_std()
            .get_envs()
            .any(|(_, value)| value.is_some_and(|v| v.to_string_lossy().contains("hf_token")));
        assert!(
            !has_auth,
            "init/update-ref/for-each-ref must not see the token"
        );
    }

    #[test]
    fn remote_urls_are_restricted() {
        let options = GitFetchOptions::new();
        for ok in ["https://huggingface.co/a/b", "http://127.0.0.1:8080/a/b"] {
            check_remote(&reqwest::Url::parse(ok).expect("url"), &options).expect(ok);
        }
        for bad in [
            "ssh://git@example.com/a/b",
            "file:///tmp/x",
            "ext::sh -c id",
            "https://user:pw@huggingface.co/a/b",
            "https://user@huggingface.co/a/b",
        ] {
            if let Ok(url) = reqwest::Url::parse(bad) {
                assert!(check_remote(&url, &options).is_err(), "{bad}");
            }
        }
        let file = reqwest::Url::parse("file:///tmp/x").expect("url");
        check_remote(&file, &options.clone().with_file_transport(true)).expect("tests only");
    }

    #[test]
    fn token_is_redacted_from_output() {
        let options =
            GitFetchOptions::new().with_token(Some(SecretString::from("hf_leaky".to_owned())));
        let text = redact("fatal: Authorization: Bearer hf_leaky".to_owned(), &options);
        assert!(!text.contains("hf_leaky"), "{text}");
    }

    #[tokio::test]
    async fn promote_prunes_deleted_refs_and_is_all_or_nothing() {
        if !git_available() {
            eprintln!("skipping: git is not installed");
            return;
        }
        let dir = tempfile::tempdir().expect("tempdir");
        let work = dir.path().join("work");
        std::fs::create_dir_all(&work).expect("work dir");
        git(&["init", "--quiet", "--initial-branch=main"], &work);
        std::fs::write(work.join("a"), "a\n").expect("write");
        git(&["add", "."], &work);
        git(&["commit", "--quiet", "-m", "one"], &work);
        git(&["branch", "old"], &work);
        git(&["tag", "gone"], &work);

        let remote = reqwest::Url::parse(&format!("file://{}", work.join(".git").display()))
            .expect("file url");
        let local = dir.path().join("mirror.git");
        let options = GitFetchOptions::new()
            .with_file_transport(true)
            .with_timeout(Duration::from_secs(60));
        git_mirror_fetch_with(&local, &remote, &options)
            .await
            .expect("fetch");
        promote_staging_with(&local, "main", &options)
            .await
            .expect("promote");
        rev_parse(&local, "refs/heads/old", &options)
            .await
            .expect("old promoted");

        git(&["branch", "-D", "old"], &work);
        git(&["tag", "-d", "gone"], &work);
        git_mirror_fetch_with(&local, &remote, &options)
            .await
            .expect("refetch prunes staging");

        // A missing default branch must not change any ref.
        let error = promote_staging_with(&local, "nope", &options)
            .await
            .expect_err("missing default branch");
        assert!(matches!(error, MirrorError::Git { op: "promote", .. }));
        rev_parse(&local, "refs/heads/old", &options)
            .await
            .expect("failed promote changed nothing");

        let report = promote_staging_with(&local, "main", &options)
            .await
            .expect("promote");
        assert_eq!(report.branches, vec!["main".to_owned()]);
        assert!(report.tags.is_empty());
        assert!(rev_parse(&local, "refs/heads/old", &options).await.is_err());
        assert!(rev_parse(&local, "refs/tags/gone", &options).await.is_err());
        rev_parse(&local, "refs/heads/main", &options)
            .await
            .expect("main kept");
    }

    #[tokio::test]
    async fn import_transfers_objects_without_temporary_refs_or_fetch_head() {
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
        git(&["tag", "-a", "v1", "-m", "release"], &work);
        let commit = git_out(&["rev-parse", "HEAD"], &work).trim().to_owned();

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
        let options = GitFetchOptions::new()
            .with_file_transport(true)
            .with_timeout(Duration::from_secs(60));

        let staging = dir.path().join("staging.git");
        git_mirror_fetch_with(&staging, &remote, &options)
            .await
            .expect("stage");
        let live = dir.path().join("live.git");
        git(
            &[
                "init",
                "--bare",
                "--quiet",
                "--initial-branch=main",
                live.to_str().expect("utf8 path"),
            ],
            dir.path(),
        );
        let refs = vec![
            (
                "refs/mirror-staging/heads/main".to_owned(),
                "refs/mirror-import/0".to_owned(),
            ),
            (
                "refs/mirror-staging/tags/v1".to_owned(),
                "refs/mirror-import/1".to_owned(),
            ),
        ];
        import_selected_objects(&live, &staging, &refs, &options)
            .await
            .expect("import objects");

        let listing = git_out(
            &[
                "--git-dir",
                live.to_str().expect("utf8 path"),
                "for-each-ref",
                "--format=%(refname)",
            ],
            dir.path(),
        );
        assert!(listing.trim().is_empty(), "temporary refs leaked: {listing}");
        assert!(
            !live.join("FETCH_HEAD").exists(),
            "import must not write FETCH_HEAD"
        );
        git(
            &[
                "--git-dir",
                live.to_str().expect("utf8 path"),
                "cat-file",
                "-e",
                &commit,
            ],
            dir.path(),
        );

        let mut updates = std::collections::BTreeMap::new();
        updates.insert("refs/heads/main".to_owned(), commit.clone());
        let previous = std::collections::BTreeMap::new();
        publish_selected_refs(
            &live,
            &updates,
            &previous,
            "refs/heads/main",
            &commit,
            &options,
        )
        .await
        .expect("publish");
        assert_eq!(
            rev_parse(&live, "refs/heads/main", &options)
                .await
                .expect("published ref"),
            commit
        );
        let listing = git_out(
            &[
                "--git-dir",
                live.to_str().expect("utf8 path"),
                "for-each-ref",
                "--format=%(refname)",
            ],
            dir.path(),
        );
        assert!(!listing.contains("mirror-import"), "{listing}");
        assert!(!listing.contains("mirror-staging"), "{listing}");
    }
}
