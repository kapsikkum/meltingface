//! Smart-HTTP plumbing against the real `git` client over a loopback server.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use meltingface_core::HfError;
use meltingface_git::smart_http::{PushGuardSpec, PRE_RECEIVE_HOOK};
use meltingface_git::{advertise_refs_with, service_rpc, GitRepo, RefExpect, Service, Signature};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::{TcpListener, TcpStream};

async fn serve_one(stream: TcpStream, repo: PathBuf, guard: Arc<PushGuardSpec>) {
    let (read, mut write) = stream.into_split();
    let mut reader = BufReader::new(read);
    let mut request_line = String::new();
    reader.read_line(&mut request_line).await.expect("request");
    let mut parts = request_line.split_whitespace();
    let method = parts.next().expect("method").to_owned();
    let target = parts.next().expect("target").to_owned();

    let (mut length, mut gzip, mut protocol, mut expect) = (None, false, None, false);
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).await.expect("header");
        let line = line.trim_end();
        if line.is_empty() {
            break;
        }
        let (name, value) = line.split_once(':').expect("header colon");
        let value = value.trim();
        match name.to_ascii_lowercase().as_str() {
            "content-length" => length = Some(value.parse::<u64>().expect("length")),
            "content-encoding" => gzip = value == "gzip",
            "git-protocol" => protocol = Some(value.to_owned()),
            "expect" => expect = true,
            "transfer-encoding" => panic!("chunked request bodies are not supported by the test"),
            _ => {}
        }
    }

    let service = |name: &str| Service::from_query(name).expect("service");
    if method == "GET" {
        let name = target.split("service=").nth(1).expect("service query");
        let body = advertise_refs_with(&repo, service(name), protocol.as_deref())
            .await
            .expect("advertise");
        let head = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/x-{name}-advertisement\r\nCache-Control: no-cache\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        write.write_all(head.as_bytes()).await.expect("head");
        write.write_all(&body).await.expect("body");
        return;
    }

    if expect {
        write
            .write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
            .await
            .expect("continue");
    }
    let name = target.rsplit('/').next().expect("service path").to_owned();
    let body = reader.take(length.expect("content-length"));
    let service = service(&name);
    let guard = (service == Service::ReceivePack).then_some(guard.as_ref());
    let process = service_rpc(&repo, service, body, gzip, protocol, guard)
        .await
        .expect("spawn");
    let meltingface_git::RpcProcess { mut stdout, exit } = process;
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/x-{name}-result\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n"
    );
    write.write_all(head.as_bytes()).await.expect("head");
    tokio::io::copy(&mut stdout, &mut write)
        .await
        .expect("stream stdout");
    exit.wait().await.expect("git exited cleanly");
    write.shutdown().await.expect("shutdown");
}

async fn start(repo: PathBuf, guard: PushGuardSpec) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let guard = Arc::new(guard);
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.expect("accept");
            tokio::spawn(serve_one(stream, repo.clone(), Arc::clone(&guard)));
        }
    });
    port
}

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args(args)
        .current_dir(dir)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("HOME", dir)
        .env("GIT_AUTHOR_NAME", "Test")
        .env("GIT_AUTHOR_EMAIL", "test@example.com")
        .env("GIT_COMMITTER_NAME", "Test")
        .env("GIT_COMMITTER_EMAIL", "test@example.com")
        .output()
        .expect("git is on PATH");
    assert!(
        out.status.success(),
        "git {:?} failed\nstdout: {}\nstderr: {}",
        args,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

async fn git_async(dir: &Path, args: Vec<String>) -> String {
    let dir = dir.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        git(&dir, &args)
    })
    .await
    .expect("join")
}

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

fn sig() -> Signature {
    Signature::new("Seed", "seed@example.com", 1_700_000_000, 0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clone_and_large_push_over_http() {
    use std::os::unix::fs::PermissionsExt as _;

    let dir = tempfile::tempdir().expect("tempdir");
    let server_path = dir.path().join("server.git");
    let repo = GitRepo::init_bare(&server_path, "main")
        .await
        .expect("init");
    let mut b = repo.commit_builder(None);
    b.put_file("README.md", b"hello\n".to_vec()).expect("put");
    b.put_file("data/blob.bin", noise(300_000, 7)).expect("put");
    b.commit(sig(), sig(), "seed", "main", RefExpect::CurrentTip)
        .await
        .expect("seed");
    let hooks_path = dir.path().join("hooks");
    std::fs::create_dir(&hooks_path).expect("hook dir");
    let hook = hooks_path.join(PRE_RECEIVE_HOOK);
    let shell = option_env!("MELT_HOOK_SHELL").unwrap_or("/bin/sh");
    std::fs::write(
        &hook,
        format!(
            "#!{shell}\n\
             test \"$HOME\" = /nonexistent && test \"$GIT_CONFIG_GLOBAL\" = /dev/null && \
             test \"$TEST_GUARD\" = active && test -z \"${{CARGO_MANIFEST_DIR+x}}\" && \
             test -n \"$GIT_OBJECT_DIRECTORY\""
        ),
    )
    .expect("write test hook");
    std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o700)).expect("chmod");
    let port = start(
        server_path.clone(),
        PushGuardSpec {
            hooks_path,
            env: vec![("TEST_GUARD", "active".into())],
        },
    )
    .await;
    let url = format!("http://127.0.0.1:{port}/server.git");

    for (protocol, name) in [("2", "clone-v2"), ("0", "clone-v0")] {
        let work = dir.path().join(name);
        std::fs::create_dir(&work).expect("mkdir");
        git_async(
            &work,
            vec![
                "-c".into(),
                format!("protocol.version={protocol}"),
                "clone".into(),
                "-q".into(),
                url.clone(),
                "checkout".into(),
            ],
        )
        .await;
        let checkout = work.join("checkout");
        assert_eq!(
            std::fs::read(checkout.join("data/blob.bin")).expect("blob"),
            noise(300_000, 7)
        );
    }

    // Push ~16 MB of incompressible data, well past any pipe buffer, while
    // git writes the response concurrently.
    let checkout = dir.path().join("clone-v2/checkout");
    std::fs::write(checkout.join("big1.bin"), noise(8 << 20, 11)).expect("write");
    std::fs::write(checkout.join("big2.bin"), noise(8 << 20, 13)).expect("write");
    git(&checkout, &["add", "-A"]);
    git(&checkout, &["commit", "-qm", "big"]);
    let local_head = git(&checkout, &["rev-parse", "HEAD"]).trim().to_owned();
    tokio::time::timeout(
        Duration::from_secs(120),
        git_async(
            &checkout,
            vec![
                "-c".into(),
                "http.postBuffer=1073741824".into(),
                "push".into(),
                "-q".into(),
                "origin".into(),
                "HEAD:main".into(),
                "HEAD:refs/heads/second".into(),
            ],
        ),
    )
    .await
    .expect("push finished without deadlock");
    assert_eq!(git(&server_path, &["rev-parse", "main"]).trim(), local_head);
    assert_eq!(
        git(&server_path, &["rev-parse", "second"]).trim(),
        local_head
    );
    git(&server_path, &["fsck", "--strict", "--no-progress"]);

    // The pushed state is visible through the library as well.
    let entries = repo.list_tree(&local_head, "", false).await.expect("list");
    assert!(entries
        .iter()
        .any(|e| e.path == "big2.bin" && e.size == 8 << 20));

    // A rejected push (stale old value) reports failure to the client and leaves
    // the repository alone.
    let other = dir.path().join("clone-v0/checkout");
    std::fs::write(other.join("stale.txt"), b"x").expect("write");
    git(&other, &["add", "-A"]);
    git(&other, &["commit", "-qm", "stale"]);
    let rejected = Command::new("git")
        .args(["push", "-q", "origin", "HEAD:main"])
        .current_dir(&other)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("HOME", &other)
        .output()
        .expect("git");
    assert!(!rejected.status.success());
    assert_eq!(git(&server_path, &["rev-parse", "main"]).trim(), local_head);
}

#[tokio::test]
async fn rpc_error_paths_do_not_hang() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("r.git");
    GitRepo::init_bare(&path, "main").await.expect("init");

    let unguarded = service_rpc(&path, Service::ReceivePack, &b""[..], false, None, None).await;
    assert!(matches!(unguarded, Err(HfError::Internal(_))));

    // Bad protocol values never spawn anything.
    for bad in ["version=2 --evil", "version=22", "x", "version=a"] {
        let result = service_rpc(
            &path,
            Service::UploadPack,
            &b""[..],
            false,
            Some(bad.to_owned()),
            None,
        )
        .await;
        assert!(matches!(result, Err(HfError::BadRequest(_))), "{bad}");
    }

    // Garbage that git rejects immediately, with far more data than a pipe
    // holds: must finish, with git's complaint in the error.
    let garbage = tokio::io::repeat(b'z').take(64 << 20);
    let process = service_rpc(&path, Service::UploadPack, garbage, false, None, None)
        .await
        .expect("spawn");
    let meltingface_git::RpcProcess { mut stdout, exit } = process;
    let outcome = tokio::time::timeout(Duration::from_secs(30), async {
        let mut out = Vec::new();
        stdout.read_to_end(&mut out).await.expect("read");
        exit.wait().await
    })
    .await
    .expect("no hang");
    assert!(matches!(outcome, Err(HfError::Internal(_))), "{outcome:?}");
    assert!(format!("{outcome:?}").contains("fatal"), "{outcome:?}");

    // A corrupt gzip body is a client error, not a hang.
    let process = service_rpc(
        &path,
        Service::UploadPack,
        &b"this is not gzip at all"[..],
        true,
        None,
        None,
    )
    .await
    .expect("spawn");
    let meltingface_git::RpcProcess { mut stdout, exit } = process;
    let outcome = tokio::time::timeout(Duration::from_secs(30), async {
        let mut out = Vec::new();
        stdout.read_to_end(&mut out).await.expect("read");
        exit.wait().await
    })
    .await
    .expect("no hang");
    assert!(outcome.is_err(), "{outcome:?}");

    // Gzip bodies are decoded: an empty v0 negotiation request, compressed.
    let request = b"0000";
    let mut compressed = Vec::new();
    let mut encoder = async_compression::tokio::write::GzipEncoder::new(&mut compressed);
    encoder.write_all(request).await.expect("encode");
    encoder.shutdown().await.expect("finish");
    let process = service_rpc(
        &path,
        Service::UploadPack,
        std::io::Cursor::new(compressed),
        true,
        Some("version=0".to_owned()),
        None,
    )
    .await
    .expect("spawn");
    let meltingface_git::RpcProcess { mut stdout, exit } = process;
    let mut out = Vec::new();
    stdout.read_to_end(&mut out).await.expect("read");
    exit.wait().await.expect("empty negotiation succeeds");
    assert!(out.is_empty());

    // A missing repository fails advertisement and carries git's message.
    let missing =
        advertise_refs_with(&dir.path().join("nope.git"), Service::UploadPack, None).await;
    assert!(missing.is_err());
}

#[tokio::test]
async fn internal_mirror_refs_are_not_advertised_or_fetchable() {
    let dir = tempfile::tempdir().expect("tempdir");
    let work = dir.path().join("work");
    std::fs::create_dir(&work).expect("work dir");
    git(&work, &["init", "-q", "-b", "main"]);
    std::fs::write(work.join("a"), b"a").expect("write");
    git(&work, &["add", "-A"]);
    git(&work, &["commit", "-qm", "one"]);
    let first = git(&work, &["rev-parse", "HEAD"]).trim().to_owned();
    std::fs::write(work.join("hidden"), b"hidden").expect("write");
    git(&work, &["add", "-A"]);
    git(&work, &["commit", "-qm", "hidden"]);
    let hidden = git(&work, &["rev-parse", "HEAD"]).trim().to_owned();

    let server_path = dir.path().join("server.git");
    git(
        dir.path(),
        &[
            "clone",
            "--quiet",
            "--bare",
            work.to_str().expect("utf8 path"),
            server_path.to_str().expect("utf8 path"),
        ],
    );
    // Keep the hidden commit in the object database only through internal refs.
    git(&server_path, &["update-ref", "refs/heads/main", &first]);
    git(
        &server_path,
        &["update-ref", "refs/mirror-import/0", &hidden],
    );
    git(
        &server_path,
        &["update-ref", "refs/mirror-staging/heads/x", &hidden],
    );
    git(
        &server_path,
        &["update-ref", "refs/internal/snapshot", &hidden],
    );
    git(&server_path, &["update-ref", "refs/pr/1", &first]);
    git(&server_path, &["update-ref", "refs/tags/fixture", &first]);

    let hooks = dir.path().join("hooks");
    std::fs::create_dir(&hooks).expect("hooks dir");
    let port = start(
        server_path.clone(),
        PushGuardSpec {
            hooks_path: hooks,
            env: Vec::new(),
        },
    )
    .await;
    let url = format!("http://127.0.0.1:{port}/server.git");
    let listing = git_async(dir.path(), vec!["ls-remote".into(), url.clone()]).await;
    assert!(listing.contains(&first), "{listing}");
    assert!(listing.contains("refs/heads/main"), "{listing}");
    assert!(listing.contains("refs/pr/1"), "{listing}");
    assert!(listing.contains("refs/tags/fixture"), "{listing}");
    assert!(!listing.contains("mirror-import"), "{listing}");
    assert!(!listing.contains("mirror-staging"), "{listing}");
    assert!(!listing.contains("refs/internal/"), "{listing}");

    let probe = dir.path().join("probe");
    std::fs::create_dir(&probe).expect("probe dir");
    git(&probe, &["init", "-q"]);
    for revision in ["refs/mirror-import/0", "refs/internal/snapshot", &hidden] {
        let output = tokio::time::timeout(
            Duration::from_secs(10),
            tokio::process::Command::new("git")
                .args(["fetch", "-q", &url, revision])
                .current_dir(&probe)
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .env("GIT_TERMINAL_PROMPT", "0")
                .env("HOME", &probe)
                .kill_on_drop(true)
                .output(),
        )
        .await
        .expect("fetch must terminate")
        .expect("git fetch");
        assert!(
            !output.status.success(),
            "hidden revision must not be fetchable"
        );
    }
}
