//! Push-time LFS validation against a real `git` client and server.
//!
//! These tests drive the real smart-HTTP push path: an in-process axum server
//! (the same router `melt serve` mounts), a real `git push`, and the real
//! `melt hook pre-receive` executable (`CARGO_BIN_EXE_melt`) invoked by
//! `receive-pack` from the server-owned hook directory.
//!
//! The contract under test: a push whose history needs an LFS object that is
//! missing, the wrong size, or belonging to another repository is refused
//! **before** any reference moves and leaves the quarantine objects behind; a
//! push after a real LFS batch upload, including into an imported repository
//! that already references its blobs, succeeds.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::Arc;

use meltingface_api::AppState;
use meltingface_auth::AuthConfig;
use meltingface_core::{Config, RepoId, RepoType};
use meltingface_service::{users, Hub};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

// ---------------------------------------------------------------------------
// Fixture: a hub, its API router and a repository
// ---------------------------------------------------------------------------

struct Server {
    dir: tempfile::TempDir,
    hub: Arc<Hub>,
    addr: SocketAddr,
    token: String,
    base: String,
}

struct TestRepo {
    uuid: String,
    /// Bare repository path on the server.
    path: PathBuf,
    /// `namespace/name`.
    id: String,
}

impl Server {
    async fn start() -> Self {
        // The hook is the binary cargo builds for this package, which is exactly
        // what production installs (`current_exe`).
        static HOOK: std::sync::Once = std::sync::Once::new();
        HOOK.call_once(|| {
            std::env::set_var("MELT_PUSH_HOOK_EXE", env!("CARGO_BIN_EXE_melt"));
        });

        let dir = tempfile::tempdir().expect("tempdir");
        let config = Config {
            data_dir: dir.path().join("data"),
            ..Config::default()
        };
        let hub = Arc::new(Hub::open(&config).await.expect("open hub"));
        users::create_user(&hub, "alice", None, "correct horse battery", true)
            .await
            .expect("create user");
        let token = users::create_token(&hub, "alice", "push", "write")
            .await
            .expect("create token");

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let base = format!("http://{addr}");
        let state = Arc::new(AppState::new(
            Arc::clone(&hub),
            base.clone(),
            AuthConfig::default(),
        ));
        let app = meltingface_api::router(state);
        tokio::spawn(async move {
            let _ = axum::serve(listener, app.into_make_service()).await;
        });

        Self {
            dir,
            hub,
            addr,
            token,
            base,
        }
    }

    async fn create_repo(&self, id: &str) -> TestRepo {
        let repo = self
            .hub
            .create_repo(
                None,
                RepoType::Model,
                &RepoId::parse(id).expect("repo id"),
                false,
                "main",
            )
            .await
            .expect("create repo");
        TestRepo {
            path: self.hub.repo_path(&repo),
            uuid: repo.id.clone(),
            id: id.to_owned(),
        }
    }

    /// `http://user:token@host:port/namespace/name.git`
    fn remote(&self, repo: &TestRepo) -> String {
        format!("http://alice:{}@{}/{}.git", self.token, self.addr, repo.id)
    }

    /// Path for a small scratch repository owned by the test.
    fn scratch(&self, name: &str) -> PathBuf {
        let path = self.dir.path().join(name);
        std::fs::create_dir_all(&path).expect("scratch dir");
        path
    }
}

// ---------------------------------------------------------------------------
// git helpers
// ---------------------------------------------------------------------------

fn git_command(dir: &Path) -> Command {
    let mut command = Command::new("git");
    command
        .current_dir(dir)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("HOME", dir)
        .env("GIT_AUTHOR_NAME", "Test")
        .env("GIT_AUTHOR_EMAIL", "test@example.com")
        .env("GIT_COMMITTER_NAME", "Test")
        .env("GIT_COMMITTER_EMAIL", "test@example.com");
    command
}

fn run_git(dir: &Path, args: &[&str]) -> Output {
    git_command(dir).args(args).output().expect("run git")
}

fn git_ok(dir: &Path, args: &[&str]) -> String {
    let output = run_git(dir, args);
    assert!(
        output.status.success(),
        "git {args:?} failed in {}\nstdout: {}\nstderr: {}",
        dir.display(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn init_repo(dir: &Path) {
    git_ok(dir, &["init", "-q", "-b", "main"]);
}

fn commit_files(dir: &Path, files: &[(&str, &[u8])], message: &str) -> String {
    for (path, bytes) in files {
        let target = dir.join(path);
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent).expect("create file dir");
        }
        std::fs::write(&target, bytes).expect("write file");
    }
    git_ok(dir, &["add", "-A"]);
    git_ok(dir, &["commit", "-q", "-m", message]);
    git_ok(dir, &["rev-parse", "HEAD"]).trim().to_owned()
}

fn remove_files(dir: &Path, files: &[&str]) {
    let mut args = vec!["rm", "-q", "-r", "--"];
    args.extend_from_slice(files);
    git_ok(dir, &args);
}

fn push(dir: &Path, url: &str, args: &[&str]) -> Output {
    let mut full = vec!["push"];
    full.extend_from_slice(args);
    full.push(url);
    run_git(dir, &full)
}

fn server_ref(repo_path: &Path, name: &str) -> Option<String> {
    let output = run_git(repo_path, &["rev-parse", "--verify", "--quiet", name]);
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

fn server_has_object(repo_path: &Path, oid: &str) -> bool {
    run_git(repo_path, &["cat-file", "-e", oid])
        .status
        .success()
}

// ---------------------------------------------------------------------------
// LFS helpers (pointer files and the real batch/upload endpoints)
// ---------------------------------------------------------------------------

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn pointer_text(oid: &str, size: u64) -> Vec<u8> {
    format!("version https://git-lfs.github.com/spec/v1\noid sha256:{oid}\nsize {size}\n")
        .into_bytes()
}

/// Pointer bytes and declared size for `bytes`, plus the oid.
fn pointer_for(bytes: &[u8]) -> (String, u64, Vec<u8>) {
    let oid = sha256_hex(bytes);
    let size = bytes.len() as u64;
    (oid.clone(), size, pointer_text(&oid, size))
}

/// Upload `bytes` through the real LFS batch + signed PUT endpoints.
async fn upload_lfs(server: &Server, repo: &TestRepo, bytes: &[u8]) {
    let oid = sha256_hex(bytes);
    let body = serde_json::json!({
        "operation": "upload",
        "transfers": ["basic"],
        "hash_algo": "sha256",
        "objects": [{ "oid": oid, "size": bytes.len() }],
    })
    .to_string();
    let authorization = format!("Bearer {}", server.token);
    let target = format!("/{}.git/info/lfs/objects/batch", repo.id);
    let (status, response) = http(
        server.addr,
        &target,
        "POST",
        &[
            ("Authorization", authorization.as_str()),
            ("Content-Type", "application/vnd.git-lfs+json"),
        ],
        body.as_bytes(),
    )
    .await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&response));
    let value: serde_json::Value = serde_json::from_slice(&response).expect("batch JSON");
    let object = &value["objects"][0];
    assert!(
        object.get("error").is_none(),
        "batch refused the upload: {object}"
    );
    let Some(href) = object["actions"]["upload"]["href"].as_str() else {
        // No actions means the repository can already claim the object.
        return;
    };
    let target = href
        .strip_prefix(&server.base)
        .expect("upload href stays on this server");
    let (status, response) = http(server.addr, target, "PUT", &[], bytes).await;
    assert_eq!(
        status,
        200,
        "upload failed: {}",
        String::from_utf8_lossy(&response)
    );
}

/// Minimal HTTP/1.1 request over a fresh connection; `Connection: close` bounds
/// the response. No extra client dependency for the tests.
async fn http(
    addr: SocketAddr,
    target: &str,
    method: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> (u16, Vec<u8>) {
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    let mut request = format!(
        "{method} {target} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    for (name, value) in headers {
        request.push_str(&format!("{name}: {value}\r\n"));
    }
    request.push_str("\r\n");
    stream.write_all(request.as_bytes()).await.expect("write");
    stream.write_all(body).await.expect("write body");
    stream.shutdown().await.expect("finish request");

    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.expect("read");
    let split = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("response headers");
    let head = String::from_utf8_lossy(&response[..split]).into_owned();
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .expect("status line");
    (status, response[split + 4..].to_vec())
}

/// Incompressible bytes so the push cannot be compressed away.
fn noise(len: usize, mut state: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        out.extend_from_slice(&state.to_le_bytes());
    }
    out.truncate(len);
    out
}

fn assert_refused(output: &Output, needled: &str) {
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success(),
        "push should have been refused\nstderr: {stderr}"
    );
    assert!(
        stderr.contains(needled),
        "refusal should mention {needled:?}\nstderr: {stderr}"
    );
}

fn assert_accepted(output: &Output) {
    assert!(
        output.status.success(),
        "push should have succeeded\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn missing_lfs_object_is_refused_before_refs_move() {
    let server = Server::start().await;
    let repo = server.create_repo("acme/missing").await;
    let local = server.scratch("local-missing");
    init_repo(&local);

    let payload = b"weights that were never uploaded".to_vec();
    let (_oid, _size, pointer) = pointer_for(&payload);
    let head = commit_files(
        &local,
        &[("README.md", b"# tiny\n"), ("weights.bin", &pointer)],
        "add weights",
    );

    let output = push(&local, &server.remote(&repo), &["HEAD:refs/heads/main"]);
    assert_refused(&output, "has not been uploaded");

    assert_eq!(server_ref(&repo.path, "refs/heads/main"), None);
    assert_eq!(server_ref(&repo.path, "refs/tags/v1"), None);
    // The quarantine is discarded, so the commit never entered the repository.
    assert!(
        !server_has_object(&repo.path, &head),
        "a refused push must not keep the quarantined commit"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uploaded_lfs_object_is_accepted_and_indexed() {
    let server = Server::start().await;
    let repo = server.create_repo("acme/valid").await;
    let local = server.scratch("local-valid");
    init_repo(&local);

    let payload = noise(200_000, 7);
    upload_lfs(&server, &repo, &payload).await;

    let (oid, _size, pointer) = pointer_for(&payload);
    let head = commit_files(
        &local,
        &[
            ("weights.bin", &pointer),
            ("data/big.bin", &noise(300_000, 11)),
        ],
        "add an uploaded object",
    );

    let output = push(&local, &server.remote(&repo), &["HEAD:refs/heads/main"]);
    assert_accepted(&output);
    assert_eq!(
        server_ref(&repo.path, "refs/heads/main").as_deref(),
        Some(head.as_str())
    );
    assert!(
        server
            .hub
            .db
            .repo_references_lfs_oid(&repo.uuid, &oid)
            .await
            .expect("ref lookup"),
        "a successful push must record the LFS reference"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wrong_sized_pointer_is_refused() {
    let server = Server::start().await;
    let repo = server.create_repo("acme/wrong-size").await;
    let local = server.scratch("local-wrong-size");
    init_repo(&local);

    let payload = b"exactly these bytes".to_vec();
    upload_lfs(&server, &repo, &payload).await;

    // Same object id (so the blob exists and is claimable) but a lying size.
    let (oid, size, _correct) = pointer_for(&payload);
    let lying = pointer_text(&oid, size + 1);
    commit_files(&local, &[("weights.bin", &lying)], "wrong size");

    let output = push(&local, &server.remote(&repo), &["HEAD:refs/heads/main"]);
    assert_refused(&output, "pointer declares");
    assert_eq!(server_ref(&repo.path, "refs/heads/main"), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn intermediate_commits_are_validated_too() {
    let server = Server::start().await;
    let repo = server.create_repo("acme/intermediate").await;
    let local = server.scratch("local-intermediate");
    init_repo(&local);

    let payload = b"only present in an old commit".to_vec();
    let (_oid, _size, pointer) = pointer_for(&payload);
    // The tip no longer contains the pointer, but the pushed history does, so a
    // clone of the tip can still fetch the older commit.
    commit_files(&local, &[("weights.bin", &pointer)], "add weights");
    remove_files(&local, &["weights.bin"]);
    let head = commit_files(&local, &[("README.md", b"# done\n")], "drop weights");

    let output = push(&local, &server.remote(&repo), &["HEAD:refs/heads/main"]);
    assert_refused(&output, "has not been uploaded");
    assert_eq!(server_ref(&repo.path, "refs/heads/main"), None);
    assert!(!server_has_object(&repo.path, &head));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_blob_uploaded_by_another_repository_cannot_be_claimed() {
    let server = Server::start().await;
    let first = server.create_repo("acme/first").await;
    let second = server.create_repo("acme/second").await;

    let payload = noise(64 * 1024, 21);
    let (oid, _size, pointer) = pointer_for(&payload);
    upload_lfs(&server, &first, &payload).await;

    let owner = server.scratch("local-first");
    init_repo(&owner);
    commit_files(&owner, &[("weights.bin", &pointer)], "first owner");
    assert_accepted(&push(
        &owner,
        &server.remote(&first),
        &["HEAD:refs/heads/main"],
    ));

    // Second repository names the same sha256 without uploading it there.
    let thief = server.scratch("local-second");
    init_repo(&thief);
    commit_files(&thief, &[("weights.bin", &pointer)], "borrow the blob");
    let refused = push(&thief, &server.remote(&second), &["HEAD:refs/heads/main"]);
    assert_refused(&refused, "did not upload it");
    assert_eq!(server_ref(&second.path, "refs/heads/main"), None);

    // Uploading the same bytes through the second repository grants its claim
    // (the store already has the bytes, so the PUT is idempotent).
    upload_lfs(&server, &second, &payload).await;
    let accepted = push(&thief, &server.remote(&second), &["HEAD:refs/heads/main"]);
    assert_accepted(&accepted);
    assert!(server
        .hub
        .db
        .repo_references_lfs_oid(&second.uuid, &oid)
        .await
        .expect("ref lookup"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_ref_and_force_pushes_are_all_or_nothing() {
    let server = Server::start().await;
    let repo = server.create_repo("acme/atomic").await;
    let local = server.scratch("local-atomic");
    init_repo(&local);

    let base = commit_files(&local, &[("README.md", b"# base\n")], "base");
    assert_accepted(&push(
        &local,
        &server.remote(&repo),
        &["HEAD:refs/heads/main"],
    ));
    assert_eq!(
        server_ref(&repo.path, "refs/heads/main").as_deref(),
        Some(base.as_str())
    );

    // A good new commit on main plus an orphan branch with a missing object.
    let good = commit_files(&local, &[("notes.txt", b"new\n")], "good tip");
    git_ok(&local, &["checkout", "-q", "--orphan", "side"]);
    git_ok(&local, &["rm", "-q", "-r", "--cached", "."]);
    let (_oid, _size, pointer) = pointer_for(b"orphan weights");
    commit_files(&local, &[("weights.bin", &pointer)], "bad side");
    git_ok(&local, &["checkout", "-q", "main"]);
    // `good` is the tip of main; the orphan commit is only on `side`.
    assert_eq!(
        git_ok(&local, &["rev-parse", "main"]).trim(),
        good.as_str(),
        "main must stay on the good commit"
    );

    let output = push(
        &local,
        &server.remote(&repo),
        &["main:refs/heads/main", "side:refs/heads/side"],
    );
    assert_refused(&output, "has not been uploaded");
    // Both updates belong to one receive-pack transaction: neither moved.
    assert_eq!(
        server_ref(&repo.path, "refs/heads/main").as_deref(),
        Some(base.as_str())
    );
    assert_eq!(server_ref(&repo.path, "refs/heads/side"), None);

    // A force push to an unrelated history with a missing object is refused and
    // the old tip stays.
    let forced = push(
        &local,
        &server.remote(&repo),
        &["--force", "side:refs/heads/main"],
    );
    assert_refused(&forced, "has not been uploaded");
    assert_eq!(
        server_ref(&repo.path, "refs/heads/main").as_deref(),
        Some(base.as_str())
    );

    // Deletions stay allowed: a clean branch can be created and then removed.
    assert_accepted(&push(
        &local,
        &server.remote(&repo),
        &["main:refs/heads/temp"],
    ));
    assert!(server_ref(&repo.path, "refs/heads/temp").is_some());
    assert_accepted(&push(&local, &server.remote(&repo), &[":refs/heads/temp"]));
    assert_eq!(server_ref(&repo.path, "refs/heads/temp"), None);

    // Tags go through the same scan: a valid annotated tag is accepted, one
    // that reaches a missing object is refused without creating the tag.
    git_ok(
        &local,
        &["tag", "-a", "-m", "clean tag", "clean-tag", "main"],
    );
    assert_accepted(&push(
        &local,
        &server.remote(&repo),
        &["refs/tags/clean-tag"],
    ));
    assert!(server_ref(&repo.path, "refs/tags/clean-tag").is_some());

    git_ok(&local, &["tag", "-a", "-m", "bad tag", "bad-tag", "side"]);
    let tagged = push(&local, &server.remote(&repo), &["refs/tags/bad-tag"]);
    assert_refused(&tagged, "has not been uploaded");
    assert_eq!(server_ref(&repo.path, "refs/tags/bad-tag"), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn imported_repositories_can_push_existing_and_new_objects() {
    let server = Server::start().await;

    // A source repository with one pointer and its LFS object in the local LFS
    // cache, exactly what `melt import` expects.
    let source = server.scratch("import-source");
    init_repo(&source);
    let payload = noise(32 * 1024, 31);
    let (oid, _size, pointer) = pointer_for(&payload);
    let lfs_path = source
        .join(".git")
        .join("lfs")
        .join("objects")
        .join(&oid[..2])
        .join(&oid[2..4])
        .join(&oid);
    std::fs::create_dir_all(lfs_path.parent().expect("lfs dir")).expect("lfs dirs");
    std::fs::write(&lfs_path, &payload).expect("lfs object");
    commit_files(&source, &[("weights.bin", &pointer)], "seed import");

    let imported = server
        .hub
        .import_repo(
            RepoType::Model,
            &RepoId::parse("acme/imported").expect("id"),
            &source,
        )
        .await
        .expect("import");
    let repo = TestRepo {
        path: server.hub.repo_path(&imported),
        uuid: imported.id.clone(),
        id: "acme/imported".to_owned(),
    };
    assert!(
        server
            .hub
            .db
            .repo_references_lfs_oid(&repo.uuid, &oid)
            .await
            .expect("ref lookup"),
        "import records the objects its refs reference"
    );

    // Clone over HTTP and reuse the imported pointer in a new commit.
    let clone = server.scratch("import-clone");
    let url = server.remote(&repo);
    git_ok(&clone, &["clone", "-q", &url, "checkout"]);
    let checkout = clone.join("checkout");
    commit_files(
        &checkout,
        &[("notes.txt", b"still the same weights\n")],
        "reuse the object",
    );
    assert_accepted(&push(
        &checkout,
        &server.remote(&repo),
        &["HEAD:refs/heads/main"],
    ));

    // A brand new pointer that was never uploaded is still refused.
    let (_new_oid, _new_size, new_pointer) = pointer_for(b"never uploaded here");
    commit_files(&checkout, &[("extra.bin", &new_pointer)], "new object");
    let refused = push(&checkout, &server.remote(&repo), &["HEAD:refs/heads/main"]);
    assert_refused(&refused, "has not been uploaded");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repository_local_hooks_are_never_executed() {
    let server = Server::start().await;
    let repo = server.create_repo("acme/no-user-hooks").await;

    // A malicious or stray hook inside the served repository must not run: the
    // server mounts its own hooks directory with `core.hooksPath`.
    let hooks = repo.path.join("hooks");
    std::fs::create_dir_all(&hooks).expect("hooks dir");
    let marker = server.dir.path().join("user-hook-ran");
    let hook = hooks.join("pre-receive");
    std::fs::write(
        &hook,
        format!("#!/bin/sh\n: > {}\nexit 0\n", marker.display()),
    )
    .expect("write user hook");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755))
            .expect("chmod user hook");
    }

    let local = server.scratch("local-no-user-hooks");
    init_repo(&local);
    let head = commit_files(&local, &[("README.md", b"# clean\n")], "clean");
    assert_accepted(&push(
        &local,
        &server.remote(&repo),
        &["HEAD:refs/heads/main"],
    ));
    assert_eq!(
        server_ref(&repo.path, "refs/heads/main").as_deref(),
        Some(head.as_str())
    );
    assert!(
        !marker.exists(),
        "the repository's own hook directory must never be executed"
    );
}
