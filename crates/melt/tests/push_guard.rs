//! Push-time LFS validation against a real `git` client and server.
//!
//! These tests drive the real smart-HTTP push path: an in-process axum server
//! (the same router `melt serve` mounts), a real `git push`, and the real
//! `melt hook pre-receive` executable (`CARGO_BIN_EXE_melt`) invoked by
//! `receive-pack` from the server-owned hook directory.
//!
//! The contract under test: a push whose history needs an LFS object that is
//! missing, the wrong size, or belonging to another repository is refused
//! **before** any reference moves and discards the quarantine objects; a
//! push after a real LFS batch upload, including into an imported repository
//! that already references its blobs, succeeds.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::Arc;
use std::time::Duration;

use meltingface_api::AppState;
use meltingface_auth::AuthConfig;
use meltingface_core::{Config, HfError, RepoId, RepoType, S3Config};
use meltingface_service::{push_check::PushHook, users, Hub};
use sha2::{Digest, Sha256};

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
        Self::start_with_backend(None).await
    }

    async fn start_with_backend(s3_addr: Option<SocketAddr>) -> Self {
        Self::start_with(s3_addr, |_| PathBuf::from(env!("CARGO_BIN_EXE_melt"))).await
    }

    async fn start_with(
        s3_addr: Option<SocketAddr>,
        hook_exe: impl FnOnce(&Path) -> PathBuf,
    ) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let config = Config {
            data_dir: dir.path().join("data"),
            lfs_s3: s3_addr.map(|addr| S3Config {
                bucket: "melt-test".to_owned(),
                region: "us-east-1".to_owned(),
                prefix: format!("push/{}", dir.path().file_name().unwrap().to_str().unwrap()),
                endpoint: Some(format!("http://{addr}")),
                allow_http: true,
                virtual_hosted_style: false,
            }),
            ..Config::default()
        };
        let hub = Arc::new(Hub::open(&config).await.expect("open hub"));
        hub.db
            .create_user("alice", None, None, true)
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
        let hook = PushHook::install(hook_exe(dir.path()), hub.store.clone())
            .await
            .expect("install push hook");
        let state = Arc::new(
            AppState::new(Arc::clone(&hub), base.clone(), AuthConfig::default())
                .with_push_hook(hook),
        );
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
        .env_clear()
        .env("PATH", std::env::var_os("PATH").expect("PATH"))
        .env("LC_ALL", "C")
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
    let (opts, specs) = args.split_at(args.iter().take_while(|arg| arg.starts_with("--")).count());
    full.extend_from_slice(opts);
    full.push(url);
    full.extend_from_slice(specs);
    run_git(dir, &full)
}

fn push_with_token(dir: &Path, url: &str, token: &str, refs: &[&str]) -> Output {
    git_command(dir)
        .env("GIT_CONFIG_COUNT", "1")
        .env("GIT_CONFIG_KEY_0", "http.extraHeader")
        .env(
            "GIT_CONFIG_VALUE_0",
            format!("Authorization: Bearer {token}"),
        )
        .args(["push", url])
        .args(refs)
        .output()
        .unwrap()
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
    upload_lfs_with_precheck(server, repo, bytes, false).await;
}

async fn upload_lfs_with_precheck(server: &Server, repo: &TestRepo, bytes: &[u8], precheck: bool) {
    let oid = sha256_hex(bytes);
    let body = serde_json::json!({
        "operation": "upload",
        "transfers": ["basic"],
        "hash_algo": "sha256",
        "objects": [{ "oid": oid, "size": bytes.len() }],
    });
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(30))
        .build()
        .expect("HTTP client");
    let url = format!("{}/{}.git/info/lfs/objects/batch", server.base, repo.id);
    let value: serde_json::Value = client
        .post(url)
        .bearer_auth(&server.token)
        .json(&body)
        .header("content-type", "application/vnd.git-lfs+json")
        .send()
        .await
        .expect("batch request")
        .error_for_status()
        .expect("batch accepted")
        .json()
        .await
        .expect("batch JSON");
    let object = &value["objects"][0];
    let href = object["actions"]["upload"]["href"]
        .as_str()
        .expect("repo-scoped upload action");
    let verify_href = object["actions"]["verify"]["href"]
        .as_str()
        .expect("repo-scoped verify action");
    assert!(href.starts_with(&server.base));
    assert!(verify_href.starts_with(&server.base));
    let verify = || {
        client
            .post(verify_href)
            .json(&serde_json::json!({ "oid": oid, "size": bytes.len() }))
            .send()
    };
    if precheck {
        assert_eq!(
            verify()
                .await
                .expect("signed verify before upload")
                .status(),
            reqwest::StatusCode::NOT_FOUND,
            "another repo's upload must not satisfy verification"
        );
    }
    client
        .put(href)
        .body(bytes.to_vec())
        .send()
        .await
        .expect("signed PUT")
        .error_for_status()
        .expect("upload accepted");
    verify()
        .await
        .expect("signed verify after upload")
        .error_for_status()
        .expect("verification accepted");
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
    let (oid, size, correct) = pointer_for(&payload);
    let lying = pointer_text(&oid, size + 1);
    commit_files(&local, &[("weights.bin", &lying)], "wrong size");

    let output = push(&local, &server.remote(&repo), &["HEAD:refs/heads/main"]);
    assert_refused(&output, "declared size");
    assert_eq!(server_ref(&repo.path, "refs/heads/main"), None);

    // Even a correct grant and pointer cannot hide the wrong file size on disk.
    let object = server
        .hub
        .data_dir()
        .join("blobs/sha256")
        .join(&oid[..2])
        .join(&oid[2..4])
        .join(&oid);
    std::fs::remove_file(&object).expect("remove object in test store");
    std::fs::write(&object, b"short").expect("write wrong-sized object");
    git_ok(&local, &["checkout", "-q", "--orphan", "correct-pointer"]);
    commit_files(&local, &[("weights.bin", &correct)], "correct pointer");
    let output = push(&local, &server.remote(&repo), &["HEAD:refs/heads/main"]);
    assert_refused(&output, "declared size");
    assert_eq!(server_ref(&repo.path, "refs/heads/main"), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn intermediate_commits_are_validated_too() {
    let server = Server::start().await;
    let repo = server.create_repo("acme/intermediate").await;
    let local = server.scratch("local-intermediate");
    init_repo(&local);

    let base = commit_files(&local, &[("README.md", b"# base\n")], "base");
    assert_accepted(&push(
        &local,
        &server.remote(&repo),
        &["HEAD:refs/heads/main"],
    ));

    let payload = b"only present in an old commit";
    let (oid, _size, pointer) = pointer_for(payload);
    // The pointer is reachable only through a merge's second parent.
    git_ok(&local, &["checkout", "-q", "-b", "side"]);
    commit_files(&local, &[("weights.bin", &pointer)], "add weights");
    remove_files(&local, &["weights.bin"]);
    commit_files(&local, &[("notes.txt", b"side\n")], "drop weights");
    git_ok(&local, &["checkout", "-q", "main"]);
    git_ok(
        &local,
        &["merge", "-q", "--no-ff", "-m", "merge side", "side"],
    );
    let head = git_ok(&local, &["rev-parse", "HEAD"]).trim().to_owned();

    let output = push(&local, &server.remote(&repo), &["HEAD:refs/heads/main"]);
    assert_refused(&output, "has not been uploaded");
    assert_eq!(server_ref(&repo.path, "refs/heads/main"), Some(base));
    assert!(!server_has_object(&repo.path, &head));

    upload_lfs(&server, &repo, payload).await;
    assert_accepted(&push(
        &local,
        &server.remote(&repo),
        &["HEAD:refs/heads/main"],
    ));
    assert_eq!(server_ref(&repo.path, "refs/heads/main"), Some(head));
    assert!(server
        .hub
        .db
        .repo_references_lfs_oid(&repo.uuid, &oid)
        .await
        .unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_blob_uploaded_by_another_repository_cannot_be_claimed() {
    exercise_repo_isolation(Server::start().await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a disposable loopback S3-compatible service; see docs/storage.md"]
async fn s3_push_upload_download_and_repo_isolation() {
    let server = Server::start_with_backend(Some(s3_test_addr())).await;
    assert!(server.hub.data_dir().join(".lfs-s3").is_file());
    assert!(!server.hub.data_dir().join("blobs").exists());
    let mut wrong = server.hub.cfg.clone();
    wrong.lfs_s3.as_mut().unwrap().prefix.push_str("-other");
    assert!(Hub::open(&wrong).await.is_err());
    wrong.lfs_s3 = None;
    assert!(Hub::open(&wrong).await.is_err());
    exercise_repo_isolation(server).await;
}

fn s3_test_addr() -> SocketAddr {
    let addr: SocketAddr = std::env::var("MELTFACE_TEST_S3_ADDR")
        .unwrap()
        .parse()
        .unwrap();
    assert!(addr.ip().is_loopback());
    assert!(std::env::var("AWS_ACCESS_KEY_ID").is_ok_and(|s| s == "melt-test-key"));
    assert!(std::env::var("AWS_SECRET_ACCESS_KEY").is_ok_and(|s| s == "melt-test-secret"));
    assert!(std::env::var_os("AWS_SESSION_TOKEN").is_none());
    addr
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn git_lfs_quota_rejection_can_retry() {
    exercise_git_lfs_quota(&Server::start().await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiting_branch_creation_does_not_write_to_a_moved_repository() {
    let server = Server::start().await;
    let repo = server.create_repo("acme/before-move").await;
    let local = server.scratch("move-branch");
    init_repo(&local);
    commit_files(&local, &[("README.md", b"fixture")], "initial ref");
    assert_accepted(&push(
        &local,
        &server.remote(&repo),
        &["HEAD:refs/heads/main"],
    ));

    let guard = server.hub.lock_push(&repo.uuid).await;
    let req = reqwest::Client::new()
        .post(format!("{}/api/models/{}/branch/new", server.base, repo.id))
        .bearer_auth(&server.token)
        .json(&serde_json::json!({}))
        .send();
    tokio::pin!(req);
    assert!(tokio::time::timeout(Duration::from_millis(100), &mut req)
        .await
        .is_err());
    // The mover owns the same lock until the database rename commits.
    server
        .hub
        .db
        .rename_repo(&repo.uuid, Some("acme"), "after-move")
        .await
        .unwrap();
    drop(guard);
    assert_eq!(req.await.unwrap().status(), reqwest::StatusCode::NOT_FOUND);
    assert_eq!(server_ref(&repo.path, "refs/heads/new"), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn write_requests_recheck_the_exact_token_after_the_repo_lock() {
    let server = Server::start().await;
    let repo = server.create_repo("alice/fenced").await;
    let local = server.scratch("fenced");
    init_repo(&local);
    let head = commit_files(&local, &[("README.md", b"fixture")], "initial ref");
    let url = format!("{}/{}.git", server.base, repo.id);
    assert_accepted(&push_with_token(
        &local,
        &url,
        &server.token,
        &["HEAD:refs/heads/main", "HEAD:refs/tags/old"],
    ));

    let client = reqwest::Client::new();
    let cases = [
        (
            reqwest::Method::POST,
            format!("/api/models/{}/commit/main", repo.id),
            r#"{"summary":"Test commit","files":[{"path":"new.txt","content":"bmV3"}]}"#,
        ),
        (
            reqwest::Method::POST,
            format!("/api/models/{}/branch/new", repo.id),
            "{}",
        ),
        (
            reqwest::Method::POST,
            format!("/api/models/{}/tag/main", repo.id),
            r#"{"tag":"new"}"#,
        ),
        (
            reqwest::Method::DELETE,
            format!("/api/models/{}/tag/old", repo.id),
            "",
        ),
        (
            reqwest::Method::DELETE,
            format!("/api/models/{}/branch/main", repo.id),
            "",
        ),
        (
            reqwest::Method::POST,
            format!("/{}.git/git-receive-pack", repo.id),
            "",
        ),
    ];
    for (index, (method, path, body)) in cases.into_iter().enumerate() {
        let name = format!("request-{index}");
        let token = users::create_token(&server.hub, "alice", &name, "write")
            .await
            .unwrap();
        let hash = meltingface_auth::hash_token(&token);
        let hold = server.hub.lock_push(&repo.uuid).await;
        let request = client
            .request(method, format!("{}{}", server.base, path))
            .bearer_auth(token)
            .header("content-type", "application/json")
            .body(body);
        let response = tokio::spawn(request.send());
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if server
                    .hub
                    .db
                    .token_by_hash(&hash)
                    .await
                    .unwrap()
                    .unwrap()
                    .last_used_at
                    .is_some()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("request authenticated");
        assert!(!response.is_finished());
        assert!(users::revoke_token(&server.hub, "alice", &name)
            .await
            .unwrap());
        drop(hold);
        let response = response.await.unwrap().unwrap();
        assert_eq!(
            response.status(),
            reqwest::StatusCode::UNAUTHORIZED,
            "{path}"
        );
        assert_eq!(
            server_ref(&repo.path, "refs/heads/main"),
            Some(head.clone())
        );
        assert_eq!(server_ref(&repo.path, "refs/tags/old"), Some(head.clone()));
        assert_eq!(server_ref(&repo.path, "refs/heads/new"), None);
        assert_eq!(server_ref(&repo.path, "refs/tags/new"), None);
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn receive_pack_rechecks_a_deletion_at_the_pre_receive_fence() {
    use std::os::unix::fs::PermissionsExt;

    let server = Server::start_with(None, |dir| {
        let wrapper = dir.join("pre-receive-fixture");
        // Pause only a live hook, never the installation probe. The bounded
        // wait keeps the fixture from hanging if a preceding assertion fails.
        std::fs::write(
            &wrapper,
            format!(
                "#!{}\nset -eu\nfixture=${{0%/*}}\n\
             if [ -n \"${{MELT_PUSH_PUBLICATION:-}}\" ] && [ -f \"$fixture/armed\" ]; then\n\
               : > \"$fixture/ready\"\n\
               n=0\n\
               while [ ! -f \"$fixture/proceed\" ]; do\n\
                 n=$((n + 1)); [ \"$n\" -lt 100 ] || exit 1; sleep .05\n\
               done\n\
             fi\nexec '{}' \"$@\"\n",
                option_env!("MELT_HOOK_SHELL").unwrap_or("/bin/sh"),
                env!("CARGO_BIN_EXE_melt"),
            ),
        )
        .unwrap();
        std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o700)).unwrap();
        wrapper
    })
    .await;
    let repo = server.create_repo("alice/delete-fence").await;
    let local = server.scratch("delete-fence");
    init_repo(&local);
    let head = commit_files(&local, &[("README.md", b"fixture")], "initial ref");
    let url = format!("{}/{}.git", server.base, repo.id);
    assert_accepted(&push_with_token(
        &local,
        &url,
        &server.token,
        &["HEAD:refs/heads/main", "HEAD:refs/tags/keep"],
    ));
    let token = users::create_token(&server.hub, "alice", "pending-deletion", "write")
        .await
        .unwrap();
    std::fs::write(server.dir.path().join("armed"), []).unwrap();
    let request = tokio::task::spawn_blocking(move || {
        push_with_token(&local, &url, &token, &[":refs/tags/keep"])
    });
    tokio::time::timeout(Duration::from_secs(4), async {
        while !server.dir.path().join("ready").exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("arrived at pre-receive");
    assert!(
        users::revoke_token(&server.hub, "alice", "pending-deletion")
            .await
            .unwrap()
    );
    std::fs::write(server.dir.path().join("proceed"), []).unwrap();
    assert_refused(
        &request.await.unwrap(),
        "Git push authorization no longer valid",
    );
    assert_eq!(server_ref(&repo.path, "refs/tags/keep"), Some(head));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gated_list_expansion_keeps_summary_but_requires_read_for_git_metadata() {
    let server = Server::start().await;
    let repo = server.create_repo("alice/list-gate").await;
    let local = server.scratch("list-gate");
    init_repo(&local);
    let head = commit_files(&local, &[("weights.txt", b"fixture")], "initial ref");
    let url = format!("{}/{}.git", server.base, repo.id);
    assert_accepted(&push_with_token(
        &local,
        &url,
        &server.token,
        &["HEAD:refs/heads/main"],
    ));
    server
        .hub
        .db
        .update_repo_settings(&repo.uuid, None, Some(true), None)
        .await
        .unwrap();
    server
        .hub
        .db
        .create_user("bob", None, None, false)
        .await
        .unwrap();
    let bob = users::create_token(&server.hub, "bob", "reader", "read")
        .await
        .unwrap();
    let owner = users::create_token(&server.hub, "alice", "reader", "read")
        .await
        .unwrap();
    let client = reqwest::Client::new();
    for query in ["full=true", "expand[]=sha&expand[]=siblings"] {
        for (token, can_read) in [(None, false), (Some(&bob), false), (Some(&owner), true)] {
            let req = client.get(format!("{}/api/models?{query}", server.base));
            let req = match token {
                Some(token) => req.bearer_auth(token),
                None => req,
            };
            let entries: Vec<serde_json::Value> = req
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            let item = entries
                .iter()
                .find(|item| item["id"] == repo.id)
                .expect("discoverable");
            assert_eq!(item["gated"], "auto");
            if can_read {
                assert_eq!(item["sha"], head);
                assert_eq!(item["siblings"][0]["rfilename"], "weights.txt");
            } else {
                assert!(item.get("sha").is_none());
                assert!(item.get("siblings").is_none());
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a disposable loopback S3-compatible service; see docs/storage.md"]
async fn s3_git_lfs_quota_and_import_can_retry() {
    let server = Server::start_with_backend(Some(s3_test_addr())).await;
    exercise_git_lfs_quota(&server).await;
    exercise_import(&server).await;
}

async fn exercise_git_lfs_quota(server: &Server) {
    let repo = server.create_repo("gitquota/lfs").await;
    let local = server.scratch("git-lfs-quota");
    init_repo(&local);
    git_ok(&local, &["lfs", "install", "--local"]);
    git_ok(&local, &["config", "lfs.transfer.maxretries", "1"]);
    git_ok(&local, &["config", "lfs.locksverify", "false"]);
    git_ok(&local, &["lfs", "track", "*.bin"]);
    let payload = noise(64 * 1024, 72);
    let oid = sha256_hex(&payload);
    git_ok(&local, &["add", ".gitattributes"]);
    let head = commit_files(&local, &[("weights.bin", &payload)], "quota fixture");
    let remote = server.remote(&repo);
    git_ok(&local, &["remote", "add", "origin", &remote]);
    let send = || push(&local, "origin", &["HEAD:refs/heads/main"]);
    let usage = || server.hub.db.quota_usage(Some("gitquota"));
    server
        .hub
        .db
        .set_quota_limit(Some("gitquota"), Some(0))
        .await
        .unwrap();
    assert_refused(&send(), &HfError::QuotaExceeded.message());
    assert_eq!(server_ref(&repo.path, "refs/heads/main"), None);
    assert_eq!(usage().await.unwrap().reserved_bytes, 0);
    assert!(server.hub.db.lfs_object(&oid).await.unwrap().is_none());
    server
        .hub
        .db
        .set_quota_limit(Some("gitquota"), Some(payload.len() as i64))
        .await
        .unwrap();
    assert_accepted(&send());
    assert_eq!(server_ref(&repo.path, "refs/heads/main"), Some(head));
    assert!(server
        .hub
        .db
        .repo_references_lfs_oid(&repo.uuid, &oid)
        .await
        .unwrap());
    let usage = usage().await.unwrap();
    assert_eq!(
        (usage.used_bytes, usage.reserved_bytes),
        (payload.len() as i64, 0)
    );
}

async fn exercise_repo_isolation(server: Server) {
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
    assert_refused(&refused, "has not been uploaded");
    assert_eq!(server_ref(&second.path, "refs/heads/main"), None);

    // Uploading the same bytes through the second repository grants its claim
    // (the store already has the bytes, so the PUT is idempotent).
    upload_lfs_with_precheck(&server, &second, &payload, true).await;
    let accepted = push(&thief, &server.remote(&second), &["HEAD:refs/heads/main"]);
    assert_accepted(&accepted);
    assert!(server
        .hub
        .db
        .repo_references_lfs_oid(&second.uuid, &oid)
        .await
        .expect("ref lookup"));

    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap();
    let resolve = format!("{}/acme/second/resolve/main/weights.bin", server.base);
    let response = client
        .head(&resolve)
        .bearer_auth(&server.token)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.headers()["content-length"].to_str().unwrap(),
        payload.len().to_string()
    );
    assert_eq!(
        response.headers()["etag"].to_str().unwrap(),
        format!("\"{oid}\"")
    );
    let response = client
        .get(&resolve)
        .bearer_auth(&server.token)
        .header("Range", "bytes=-19")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 206);
    assert_eq!(
        response.bytes().await.unwrap().as_ref(),
        &payload[payload.len() - 19..]
    );
    let response = client
        .get(&resolve)
        .bearer_auth(&server.token)
        .header("Range", "bytes=999999-")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 416);
    let download = format!("{}/acme/second.git/lfs/objects/{oid}", server.base);
    let response = client
        .get(download)
        .bearer_auth(&server.token)
        .header("Range", "bytes=2-5")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 206);
    assert_eq!(response.bytes().await.unwrap().as_ref(), &payload[2..6]);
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
async fn direct_blob_tags_are_validated_and_do_not_break_later_pushes() {
    let server = Server::start().await;
    let repo = server.create_repo("acme/blob-tags").await;
    let local = server.scratch("local-blob-tags");
    init_repo(&local);
    let payload = b"object referenced by a blob tag";
    let (oid, _, pointer) = pointer_for(payload);
    commit_files(&local, &[("weights.bin", &pointer)], "pointer");
    git_ok(&local, &["tag", "weights", "HEAD:weights.bin"]);
    let spec = "refs/tags/weights";

    assert_refused(
        &push(&local, &server.remote(&repo), &[spec]),
        "has not been uploaded",
    );
    assert_eq!(server_ref(&repo.path, spec), None);

    upload_lfs(&server, &repo, payload).await;
    assert_accepted(&push(&local, &server.remote(&repo), &[spec]));
    assert!(server_ref(&repo.path, spec).is_some());
    assert!(server
        .hub
        .db
        .repo_references_lfs_oid(&repo.uuid, &oid)
        .await
        .unwrap());

    assert_accepted(&push(
        &local,
        &server.remote(&repo),
        &["HEAD:refs/heads/main"],
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn imported_repositories_can_push_existing_and_new_objects() {
    exercise_import(&Server::start().await).await;
}

async fn exercise_import(server: &Server) {
    // A source repository with one pointer and its LFS object in the local LFS
    // cache, exactly what `melt import` expects.
    let source = tempfile::tempdir().expect("import source");
    init_repo(source.path());
    let payload = noise(32 * 1024, 31);
    let (oid, _size, pointer) = pointer_for(&payload);
    let lfs_path = source
        .path()
        .join(".git")
        .join("lfs")
        .join("objects")
        .join(&oid[..2])
        .join(&oid[2..4])
        .join(&oid);
    std::fs::create_dir_all(lfs_path.parent().expect("lfs dir")).expect("lfs dirs");
    std::fs::write(&lfs_path, &payload).expect("lfs object");
    commit_files(source.path(), &[("weights.bin", &pointer)], "seed import");
    remove_files(source.path(), &["weights.bin"]);
    commit_files(
        source.path(),
        &[("README.md", b"history only")],
        "remove from tip",
    );

    let id = RepoId::parse("acme/imported").unwrap();
    let import = || server.hub.import_repo(RepoType::Model, &id, source.path());
    let quota = |limit| server.hub.db.set_quota_limit(Some("acme"), Some(limit));
    quota(payload.len() as i64 - 1).await.unwrap();
    assert!(matches!(import().await, Err(HfError::QuotaExceeded)));
    assert!(server
        .hub
        .find_repo(RepoType::Model, &id)
        .await
        .unwrap()
        .is_none());
    quota(payload.len() as i64).await.unwrap();
    std::fs::write(&lfs_path, vec![0; payload.len()]).unwrap();
    assert!(matches!(import().await, Err(HfError::BadRequest(_))));
    assert_eq!(
        server
            .hub
            .db
            .quota_usage(Some("acme"))
            .await
            .unwrap()
            .reserved_bytes,
        0
    );
    std::fs::write(&lfs_path, &payload).unwrap();
    let imported = import().await.expect("import after retry");
    assert_eq!(
        server
            .hub
            .db
            .quota_usage(Some("acme"))
            .await
            .unwrap()
            .used_bytes,
        payload.len() as i64
    );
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
    let accepted = commit_files(&checkout, &[("weights.bin", &pointer)], "reuse the object");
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
    assert_eq!(server_ref(&repo.path, "refs/heads/main"), Some(accepted));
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
    git_ok(
        &repo.path,
        &["config", "core.hooksPath", hooks.to_str().unwrap()],
    );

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
    let (_, _, pointer) = pointer_for(b"unavailable");
    commit_files(&local, &[("weights.bin", &pointer)], "missing object");
    assert_refused(
        &push(&local, &server.remote(&repo), &["HEAD:refs/heads/main"]),
        "has not been uploaded",
    );
    assert_eq!(server_ref(&repo.path, "refs/heads/main"), Some(head));
    assert!(
        !marker.exists(),
        "the repository's own hook directory must never be executed"
    );
}
