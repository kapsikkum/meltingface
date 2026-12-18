//! Integration tests against repositories built with the `git` CLI.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;

use meltingface_core::HfError;
use meltingface_git::{EntryKind, GitRepo, RefExpect, Service, Signature};
use meltingface_store::{LfsPointer, Oid};

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args(args)
        .current_dir(dir)
        .env("GIT_CONFIG_NOSYSTEM", "1")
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

fn git_ok(dir: &Path, args: &[&str]) -> bool {
    Command::new("git")
        .args(args)
        .current_dir(dir)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("HOME", dir)
        .output()
        .map(|out| out.status.success())
        .unwrap_or(false)
}

/// Run `git <args> <spec>` where `spec` is built by the caller.
fn git_spec(dir: &Path, args: &[&str], spec: &str) -> String {
    let mut full: Vec<&str> = args.to_vec();
    full.push(spec);
    git(dir, &full)
}

fn pointer() -> LfsPointer {
    let oid = Oid::from_hex("a1".repeat(32)).expect("valid oid");
    LfsPointer::new(oid, 4096)
}

#[tokio::test]
async fn file_inventory_reads_only_the_exact_commit_and_rejects_partial_walks() {
    let fixture = Fixture::new();
    let sha_named_ref = "1".repeat(40);
    git(&fixture.path, &["branch", &sha_named_ref, &fixture.first]);
    let repo = GitRepo::open(&fixture.path).unwrap();
    assert!(repo.resolve_rev(&sha_named_ref).await.is_ok());
    assert!(repo
        .file_oids_at_commit(&sha_named_ref, 100, 1024)
        .await
        .is_err());
    let files = repo
        .file_oids_at_commit(&fixture.first, 100, 1024)
        .await
        .unwrap();
    assert_eq!(
        files["sub/deep/b.txt"],
        git(
            &fixture.path,
            &["rev-parse", &format!("{}:sub/deep/b.txt", fixture.first)]
        )
        .trim()
    );
    assert!(repo
        .file_oids_at_commit(&fixture.first, 2, 1024)
        .await
        .is_err());
    assert!(repo
        .file_oids_at_commit(&fixture.first, 100, 4)
        .await
        .is_err());
}

#[tokio::test]
async fn history_walk_reads_merge_parents_and_packed_annotated_tags() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    git(path, &["init", "-q", "-b", "main"]);
    git(path, &["commit", "--allow-empty", "-qm", "base"]);
    git(path, &["switch", "-qc", "side"]);
    std::fs::write(path.join("weights.bin"), pointer().to_bytes()).unwrap();
    git(path, &["add", "weights.bin"]);
    git(path, &["commit", "-qm", "pointer only on side"]);
    git(path, &["switch", "-q", "main"]);
    git(
        path,
        &["merge", "--no-ff", "-s", "ours", "-qm", "merge", "side"],
    );
    git(path, &["branch", "-D", "side"]);
    git(path, &["tag", "-a", "release", "-m", "annotated tip"]);
    git(path, &["pack-refs", "--all"]);
    git(path, &["gc", "--quiet"]);

    let repo = GitRepo::open(path).unwrap();
    let scan = repo.lfs_pointers_in_history().await.unwrap();
    assert!(scan.errors.is_empty(), "{scan:?}");
    assert_eq!(scan.refs, 2);
    assert_eq!(scan.commits, 3);
    assert!(scan.tip_paths.is_empty());
    assert_eq!(scan.pointers[0].oid, pointer().oid().as_str());
    assert_eq!(scan.pointers[0].paths, ["weights.bin"]);
}

struct Fixture {
    _dir: tempfile::TempDir,
    path: PathBuf,
    first: String,
    second: String,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().to_path_buf();

        git(&path, &["init", "-q", "-b", "main"]);
        std::fs::write(path.join("README.md"), b"# readme\n").expect("write readme");
        std::fs::create_dir_all(path.join("sub/deep")).expect("mkdir");
        std::fs::write(path.join("sub/a.txt"), b"a\n").expect("write a");
        std::fs::write(path.join("sub/deep/b.txt"), b"b\n").expect("write b");
        std::fs::write(path.join("pointer.bin"), pointer().to_bytes()).expect("write pointer");
        git(&path, &["add", "-A"]);
        git(&path, &["commit", "-qm", "initial"]);
        let first = git(&path, &["rev-parse", "HEAD"]).trim().to_owned();

        git(&path, &["tag", "-a", "v1", "-m", "release"]);

        std::fs::write(path.join("second.txt"), b"second\n").expect("write second");
        git(&path, &["add", "-A"]);
        git(&path, &["commit", "-qm", "second\n\nwith a body"]);
        let second = git(&path, &["rev-parse", "HEAD"]).trim().to_owned();

        git(&path, &["branch", "feature/slash"]);

        Self {
            _dir: dir,
            path,
            first,
            second,
        }
    }

    async fn repo(&self) -> GitRepo {
        GitRepo::open(self.path.clone()).expect("open fixture repo")
    }
}

#[tokio::test]
async fn resolves_revisions() {
    let fixture = Fixture::new();
    let repo = fixture.repo().await;

    let main = repo.resolve_rev("main").await.expect("main");
    assert_eq!(main.ref_name.as_deref(), Some("refs/heads/main"));
    assert_eq!(main.commit, fixture.second);

    let slashed = repo
        .resolve_rev("feature/slash")
        .await
        .expect("branch with slash");
    assert_eq!(
        slashed.ref_name.as_deref(),
        Some("refs/heads/feature/slash")
    );
    assert_eq!(slashed.commit, fixture.second);

    let tag = repo.resolve_rev("v1").await.expect("annotated tag peels");
    assert_eq!(tag.ref_name.as_deref(), Some("refs/tags/v1"));
    assert_eq!(tag.commit, fixture.first);

    let sha = repo
        .resolve_rev(&fixture.first)
        .await
        .expect("full commit id");
    assert_eq!(sha.ref_name, None);
    assert_eq!(sha.commit, fixture.first);

    let full = repo
        .resolve_rev("refs/heads/main")
        .await
        .expect("full ref name");
    assert_eq!(full.ref_name.as_deref(), Some("refs/heads/main"));

    for bad in [
        "",
        "-x",
        "a..b",
        "a~1",
        "a^",
        "a@{1}",
        "a b",
        "a\tb",
        "no-such-revision",
        "/main",
        "main/",
    ] {
        assert!(
            matches!(repo.resolve_rev(bad).await, Err(HfError::RevisionNotFound)),
            "expected RevisionNotFound for {bad:?}"
        );
    }

    // A 40 character id that is not a commit in this repository.
    let missing = "0".repeat(40);
    assert!(matches!(
        repo.resolve_rev(&missing).await,
        Err(HfError::RevisionNotFound)
    ));
}

#[tokio::test]
async fn lists_trees() {
    let fixture = Fixture::new();
    let repo = fixture.repo().await;

    let root = repo
        .list_tree(&fixture.second, "", false)
        .await
        .expect("root listing");
    let paths: Vec<&str> = root.iter().map(|entry| entry.path.as_str()).collect();
    assert_eq!(paths, vec!["README.md", "pointer.bin", "second.txt", "sub"]);

    let readme = &root[0];
    assert_eq!(readme.kind, EntryKind::File);
    assert_eq!(readme.size, "# readme\n".len() as u64);
    assert!(readme.lfs.is_none());

    let pointer_entry = &root[1];
    assert_eq!(pointer_entry.kind, EntryKind::File);
    assert_eq!(pointer_entry.lfs.as_ref(), Some(&pointer()));

    let sub = &root[3];
    assert_eq!(sub.kind, EntryKind::Directory);
    assert_eq!(sub.size, 0);

    let recursive = repo
        .list_tree(&fixture.second, "", true)
        .await
        .expect("recursive listing");
    let recursive_paths: Vec<&str> = recursive.iter().map(|entry| entry.path.as_str()).collect();
    assert_eq!(
        recursive_paths,
        vec![
            "README.md",
            "pointer.bin",
            "second.txt",
            "sub",
            "sub/a.txt",
            "sub/deep",
            "sub/deep/b.txt",
        ]
    );

    let subpath = repo
        .list_tree(&fixture.second, "sub", false)
        .await
        .expect("subpath listing");
    let subpath_names: Vec<&str> = subpath.iter().map(|entry| entry.path.as_str()).collect();
    assert_eq!(subpath_names, vec!["sub/a.txt", "sub/deep"]);

    let single = repo
        .list_tree(&fixture.second, "sub/a.txt", false)
        .await
        .expect("file listing");
    assert_eq!(single.len(), 1);
    assert_eq!(single[0].path, "sub/a.txt");
    assert_eq!(single[0].kind, EntryKind::File);

    let entry = repo
        .get_entry(&fixture.second, "sub/deep/b.txt")
        .await
        .expect("entry");
    assert_eq!(entry.path, "sub/deep/b.txt");
    let blob = repo
        .read_blob(&entry.blob_oid, None)
        .await
        .expect("blob content");
    assert_eq!(blob, b"b\n");

    let dir_entry = repo
        .get_entry(&fixture.second, "sub")
        .await
        .expect("dir entry");
    assert_eq!(dir_entry.kind, EntryKind::Directory);
    let tree_hex = git(&fixture.path, &["rev-parse", "HEAD:sub"])
        .trim()
        .to_owned();
    assert_eq!(dir_entry.blob_oid, tree_hex);

    for bad in ["/sub", "sub/", "sub//a", "..", "sub/../a", "sub/."] {
        assert!(
            matches!(
                repo.list_tree(&fixture.second, bad, false).await,
                Err(HfError::EntryNotFound)
            ),
            "expected EntryNotFound for {bad:?}"
        );
        assert!(
            matches!(
                repo.get_entry(&fixture.second, bad).await,
                Err(HfError::EntryNotFound)
            ),
            "expected EntryNotFound for {bad:?}"
        );
    }

    assert!(matches!(
        repo.get_entry(&fixture.second, "").await,
        Err(HfError::EntryNotFound)
    ));
    assert!(matches!(
        repo.get_entry(&fixture.second, "no/such/file").await,
        Err(HfError::EntryNotFound)
    ));
    assert!(matches!(
        repo.read_blob(&entry.blob_oid, Some(0)).await,
        Err(HfError::BadRequest(_))
    ));
    assert!(matches!(
        repo.read_blob("not-a-blob-id", None).await,
        Err(HfError::EntryNotFound)
    ));
}

#[tokio::test]
async fn finds_lfs_pointers() {
    let fixture = Fixture::new();
    let repo = fixture.repo().await;

    let all = repo.lfs_pointers_at(&fixture.second).await.expect("scan");
    assert_eq!(all, vec![("pointer.bin".to_owned(), pointer())]);

    let initial = repo
        .lfs_pointers_between(None, &fixture.first)
        .await
        .expect("initial import");
    assert_eq!(initial.len(), 1);

    let unchanged = repo
        .lfs_pointers_between(Some(&fixture.first), &fixture.second)
        .await
        .expect("delta");
    assert!(unchanged.is_empty());
}

#[tokio::test]
async fn refs_and_log() {
    let fixture = Fixture::new();
    let repo = fixture.repo().await;

    let refs = repo.list_refs().await.expect("refs");
    assert_eq!(
        refs.branches,
        vec![
            ("feature/slash".to_owned(), fixture.second.clone()),
            ("main".to_owned(), fixture.second.clone()),
        ]
    );
    assert_eq!(refs.tags, vec![("v1".to_owned(), fixture.first.clone())]);
    assert!(refs.pulls.is_empty());

    assert_eq!(repo.default_branch().await.expect("default"), "main");

    let snapshot: BTreeMap<String, String> = repo.snapshot_refs().await.expect("snapshot");
    assert_eq!(
        snapshot.get("refs/heads/main").map(String::as_str),
        Some(fixture.second.as_str())
    );

    let log = repo.log(&fixture.second, 0, 10).await.expect("log");
    assert_eq!(log.len(), 2);
    assert_eq!(log[0].sha, fixture.second);
    assert_eq!(log[0].title, "second");
    assert!(log[0].message.contains("with a body"));
    assert_eq!(log[0].parents, vec![fixture.first.clone()]);
    assert_eq!(log[0].author_name, "Test");
    assert_eq!(log[0].author_email, "test@example.com");
    assert!(log[0].time > 0);
    assert_eq!(log[1].sha, fixture.first);
    assert_eq!(log[1].title, "initial");
    assert!(log[1].parents.is_empty());

    let skipped = repo.log(&fixture.second, 1, 10).await.expect("skip");
    assert_eq!(skipped.len(), 1);
    assert_eq!(skipped[0].title, "initial");
    assert!(repo
        .log(&fixture.second, 0, 0)
        .await
        .expect("zero")
        .is_empty());
    assert!(repo
        .log(&fixture.second, 5, 10)
        .await
        .expect("past")
        .is_empty());

    repo.create_branch("release", &fixture.first)
        .await
        .expect("create branch");
    assert!(matches!(
        repo.create_branch("release", &fixture.second).await,
        Err(HfError::Conflict(_))
    ));
    repo.delete_branch("release").await.expect("delete branch");
    assert!(matches!(
        repo.delete_branch("release").await,
        Err(HfError::EntryNotFound)
    ));

    repo.create_tag("v2", &fixture.second)
        .await
        .expect("create tag");
    let refs = repo.list_refs().await.expect("refs after tag");
    assert!(refs
        .tags
        .iter()
        .any(|(name, sha)| name == "v2" && sha == &fixture.second));
    repo.delete_tag("v2").await.expect("delete tag");
    assert!(matches!(
        repo.delete_tag("v2").await,
        Err(HfError::EntryNotFound)
    ));
}

fn author() -> Signature {
    Signature::new("Author", "author@example.com", 1_700_000_000, 120)
}

fn committer() -> Signature {
    Signature::new("Meltingface", "server@example.com", 1_700_000_100, 0)
}

#[tokio::test]
async fn builds_commits() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("repo.git");
    let repo = GitRepo::init_bare(&path, "main").await.expect("init bare");

    let config = std::fs::read_to_string(path.join("config")).expect("config");
    assert!(config.contains("fsckObjects = true"), "{config}");
    assert!(config.contains("allowFilter = true"), "{config}");
    assert!(config.contains("receivepack = true"), "{config}");
    assert_eq!(
        std::fs::read_to_string(path.join("HEAD")).expect("HEAD"),
        "ref: refs/heads/main\n"
    );

    let mut builder = repo.commit_builder(None);
    builder
        .put_file("README.md", b"# hi\n".to_vec())
        .expect("put readme")
        .put_file("dir/nested.txt", b"nested\n".to_vec())
        .expect("put nested")
        .put_lfs("model.bin", &pointer())
        .expect("put lfs");
    let first = builder
        .commit(
            author(),
            committer(),
            "initial",
            "main",
            RefExpect::CurrentTip,
        )
        .await
        .expect("commit");
    assert!(!first.no_change);

    let listed = git(&path, &["ls-tree", "-r", "--name-only", &first.commit]);
    let mut names: Vec<&str> = listed.lines().collect();
    names.sort_unstable();
    assert_eq!(names, vec!["README.md", "dir/nested.txt", "model.bin"]);
    assert_eq!(
        git_spec(
            &path,
            &["cat-file", "-p"],
            &format!("{}:dir/nested.txt", first.commit)
        ),
        "nested\n"
    );
    assert_eq!(
        git_spec(
            &path,
            &["cat-file", "-p"],
            &format!("{}:model.bin", first.commit)
        ),
        String::from_utf8(pointer().to_bytes()).expect("pointer utf8")
    );
    assert_eq!(
        git(&path, &["rev-parse", "main"]).trim(),
        first.commit.as_str()
    );
    assert_eq!(
        git(&path, &["log", "-1", "--format=%an <%ae>", &first.commit]).trim(),
        "Author <author@example.com>"
    );

    // Second commit: copy, delete a file, add a deeper tree.
    let mut builder = repo.commit_builder(Some(&first.commit));
    builder
        .copy_file(None, "dir/nested.txt", "copied.txt")
        .expect("copy")
        .delete_file("README.md")
        .expect("delete")
        .put_file("dir/deeper/new.txt", b"new\n".to_vec())
        .expect("put new");
    let second = builder
        .commit(
            author(),
            committer(),
            "copy and delete",
            "main",
            RefExpect::MustMatch(first.commit.clone()),
        )
        .await
        .expect("second commit");
    assert!(!second.no_change);
    assert_eq!(
        git_spec(&path, &["rev-parse"], &format!("{}^", second.commit)).trim(),
        first.commit.as_str()
    );

    let listed = git(&path, &["ls-tree", "-r", "--name-only", &second.commit]);
    let mut names: Vec<&str> = listed.lines().collect();
    names.sort_unstable();
    assert_eq!(
        names,
        vec![
            "copied.txt",
            "dir/deeper/new.txt",
            "dir/nested.txt",
            "model.bin"
        ]
    );
    assert_eq!(
        git_spec(
            &path,
            &["cat-file", "-p"],
            &format!("{}:copied.txt", second.commit)
        ),
        "nested\n"
    );

    // Deleting a whole folder.
    let mut builder = repo.commit_builder(Some(&second.commit));
    builder
        .delete_folder("dir")
        .expect("delete folder")
        .put_file("copied.txt", b"changed\n".to_vec())
        .expect("overwrite");
    let third = builder
        .commit(
            author(),
            committer(),
            "delete folder",
            "main",
            RefExpect::MustMatch(second.commit.clone()),
        )
        .await
        .expect("third commit");
    let listed = git(&path, &["ls-tree", "-r", "--name-only", &third.commit]);
    let mut names: Vec<&str> = listed.lines().collect();
    names.sort_unstable();
    assert_eq!(names, vec!["copied.txt", "model.bin"]);
    assert_eq!(
        git_spec(
            &path,
            &["cat-file", "-p"],
            &format!("{}:copied.txt", third.commit)
        ),
        "changed\n"
    );

    // An empty commit is allowed and reported as such: same tree, new commit.
    let builder = repo.commit_builder(Some(&third.commit));
    let unchanged = builder
        .commit(
            author(),
            committer(),
            "no changes",
            "main",
            RefExpect::MustMatch(third.commit.clone()),
        )
        .await
        .expect("empty commit");
    assert!(unchanged.no_change);
    assert_ne!(unchanged.commit, third.commit);
    assert_eq!(
        git_spec(
            &path,
            &["rev-parse"],
            &format!("{}^{{tree}}", unchanged.commit)
        ),
        git_spec(&path, &["rev-parse"], &format!("{}^{{tree}}", third.commit))
    );
    assert_eq!(
        git(&path, &["rev-parse", "main"]).trim(),
        unchanged.commit.as_str()
    );
    let third = unchanged;

    assert!(git_ok(&path, &["fsck", "--strict", "--no-progress"]));

    // Compare-and-swap: stale parent is rejected.
    let mut builder = repo.commit_builder(Some(&first.commit));
    builder
        .put_file("stale.txt", b"stale\n".to_vec())
        .expect("put");
    assert!(matches!(
        builder
            .commit(
                author(),
                committer(),
                "stale",
                "main",
                RefExpect::MustMatch(first.commit.clone()),
            )
            .await,
        Err(HfError::PreconditionFailed(_))
    ));

    // Creating an existing reference is rejected.
    let builder = repo.commit_builder(Some(&third.commit));
    assert!(matches!(
        builder
            .commit(
                author(),
                committer(),
                "recreate",
                "main",
                RefExpect::MustNotExist,
            )
            .await,
        Err(HfError::PreconditionFailed(_))
    ));

    // Deleting something that does not exist.
    for (folder, name) in [
        (false, "missing.txt"),
        (true, "copied.txt"),
        (false, "no/dir/x"),
    ] {
        let mut builder = repo.commit_builder(Some(&third.commit));
        if folder {
            builder.delete_folder(name).expect("queue delete");
        } else {
            builder.delete_file(name).expect("queue delete");
        }
        assert!(
            matches!(
                builder
                    .commit(
                        author(),
                        committer(),
                        "bad delete",
                        "scratch",
                        RefExpect::MustNotExist
                    )
                    .await,
                Err(HfError::EntryNotFound)
            ),
            "{name}"
        );
    }
    assert!(!git_ok(&path, &["rev-parse", "--verify", "-q", "scratch"]));

    // Refresh the handle and read the tree back through the object API.
    let repo = GitRepo::open(&path).expect("reopen");
    let entries = repo
        .list_tree(&third.commit, "", true)
        .await
        .expect("list built tree");
    let paths: Vec<&str> = entries.iter().map(|entry| entry.path.as_str()).collect();
    assert_eq!(paths, vec!["copied.txt", "model.bin"]);
    assert_eq!(
        entries[1].lfs.as_ref(),
        Some(&pointer()),
        "builder writes canonical pointers"
    );

    // A pull-request ref can be written with an explicit full name.
    let mut builder = repo.commit_builder(Some(&third.commit));
    builder
        .put_file("pr.txt", b"pr\n".to_vec())
        .expect("put pr");
    builder
        .commit(
            author(),
            committer(),
            "pr",
            "refs/pr/1",
            RefExpect::MustNotExist,
        )
        .await
        .expect("commit to pull ref");
    let refs = repo.list_refs().await.expect("refs");
    assert!(refs.pulls.iter().any(|(name, _)| name == "refs/pr/1"));
}

#[tokio::test]
async fn advertising_refs() {
    let fixture = Fixture::new();

    let advertised = meltingface_git::advertise_refs(&fixture.path, Service::UploadPack)
        .await
        .expect("advertise");
    assert!(
        advertised.starts_with(b"001e# service=git-upload-pack\n0000"),
        "unexpected prefix: {:?}",
        String::from_utf8_lossy(&advertised[..advertised.len().min(48)])
    );
    let text = String::from_utf8_lossy(&advertised);
    assert!(text.contains("refs/heads/main"));
    assert!(text.contains("refs/tags/v1"));

    let v2 =
        meltingface_git::advertise_refs_with(&fixture.path, Service::UploadPack, Some("version=2"))
            .await
            .expect("advertise v2");
    assert!(v2.starts_with(b"001e# service=git-upload-pack\n0000"));

    let receive = meltingface_git::advertise_refs(&fixture.path, Service::ReceivePack)
        .await
        .expect("advertise receive-pack");
    assert!(receive.starts_with(b"001f# service=git-receive-pack\n0000"));

    assert_eq!(
        Service::from_query("git-upload-pack"),
        Some(Service::UploadPack)
    );
    assert_eq!(
        Service::from_query("git-receive-pack"),
        Some(Service::ReceivePack)
    );
    assert_eq!(Service::from_query("git-evil"), None);

    // Rejected protocol versions never reach the child.
    assert!(matches!(
        meltingface_git::advertise_refs_with(
            &fixture.path,
            Service::UploadPack,
            Some("version=2; rm -rf /")
        )
        .await,
        Err(HfError::BadRequest(_))
    ));
}
