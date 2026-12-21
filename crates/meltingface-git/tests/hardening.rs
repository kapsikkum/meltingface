//! Edge cases: revision validation, tree edits, LFS detection, concurrency.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use meltingface_core::HfError;
use meltingface_git::{EntryKind, GitRepo, RefExpect, Signature};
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

fn fsck(dir: &Path) {
    git(dir, &["fsck", "--strict", "--no-progress"]);
}

fn pointer() -> LfsPointer {
    LfsPointer::new(Oid::from_hex("a1".repeat(32)).expect("oid"), 4096)
}

fn author() -> Signature {
    Signature::new("Author", "author@example.com", 1_700_000_000, 120)
}

fn committer() -> Signature {
    Signature::new("Meltingface", "server@example.com", 1_700_000_100, 0)
}

async fn bare() -> (tempfile::TempDir, PathBuf, GitRepo) {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("repo.git");
    let repo = GitRepo::init_bare(&path, "main").await.expect("init");
    (dir, path, repo)
}

async fn commit_files(
    repo: &GitRepo,
    files: &[(&str, &str)],
    message: &str,
    expect: RefExpect,
) -> String {
    let mut builder = repo.commit_builder(None);
    for (path, content) in files {
        builder
            .put_file(path, content.as_bytes().to_vec())
            .expect("put");
    }
    builder
        .commit(author(), committer(), message, "main", expect)
        .await
        .expect("commit")
        .commit
}

async fn tree_names(repo: &GitRepo, rev: &str) -> Vec<String> {
    repo.list_tree(rev, "", true)
        .await
        .expect("list")
        .into_iter()
        .map(|e| e.path)
        .collect()
}

#[tokio::test]
async fn mirror_publication_checks_all_refs_before_switching_head() {
    use std::collections::BTreeMap;

    let (_dir, path, repo) = bare().await;
    let first = commit_files(
        &repo,
        &[("README.md", "first")],
        "first",
        RefExpect::MustNotExist,
    )
    .await;
    let last = commit_files(
        &repo,
        &[("README.md", "last")],
        "last",
        RefExpect::MustMatch(first.clone()),
    )
    .await;
    git(
        &path,
        &["tag", "-a", "fixture", "-m", "annotated fixture", &first],
    );
    let tag = git(&path, &["rev-parse", "refs/tags/fixture"])
        .trim()
        .to_owned();
    git(&path, &["update-ref", "refs/mirror-import/legacy", &last]);
    git(&path, &["pack-refs", "--all"]);

    let previous = repo.snapshot_refs().await.unwrap();
    let updates = BTreeMap::from([
        ("refs/heads/trunk".into(), last.clone()),
        ("refs/tags/fixture".into(), tag.clone()),
    ]);
    let mut stale = previous.clone();
    stale.insert("refs/heads/main".into(), first.clone());
    assert!(repo
        .publish_mirror_refs(updates.clone(), stale, "refs/heads/trunk".into())
        .await
        .is_err());
    assert_eq!(repo.default_branch().await.unwrap(), "main");
    assert_eq!(repo.snapshot_refs().await.unwrap(), previous);

    repo.publish_mirror_refs(updates.clone(), previous, "refs/heads/trunk".into())
        .await
        .unwrap();
    assert_eq!(repo.default_branch().await.unwrap(), "trunk");
    assert_eq!(repo.trusted_head_commit().await.unwrap(), last);
    assert_eq!(repo.resolve_rev(&tag).await.unwrap().commit, first);
    assert_eq!(repo.log("trunk", 0, 10).await.unwrap().len(), 2);
    assert_eq!(repo.snapshot_refs().await.unwrap(), updates);
    fsck(&path);
}

#[tokio::test]
async fn revision_resolution_order_and_validation() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path();
    git(path, &["init", "-q", "-b", "main"]);
    std::fs::write(path.join("a"), b"a").expect("write");
    git(path, &["add", "-A"]);
    git(path, &["commit", "-qm", "one"]);
    let first = git(path, &["rev-parse", "HEAD"]).trim().to_owned();
    git(path, &["tag", "-a", "annotated", "-m", "t"]);
    let tag_object = git(path, &["rev-parse", "annotated"]).trim().to_owned();
    assert_ne!(tag_object, first);
    std::fs::write(path.join("b"), b"b").expect("write");
    git(path, &["add", "-A"]);
    git(path, &["commit", "-qm", "two"]);
    let second = git(path, &["rev-parse", "HEAD"]).trim().to_owned();
    let tree = git(path, &["rev-parse", "HEAD^{tree}"]).trim().to_owned();
    let blob = git(path, &["rev-parse", "HEAD:a"]).trim().to_owned();

    // Branch and tag with the same name: the branch wins.
    git(path, &["update-ref", "refs/heads/dup", &second]);
    git(path, &["update-ref", "refs/tags/dup", &first]);
    // A branch named like another commit's id: the commit id wins.
    git(
        path,
        &["update-ref", &format!("refs/heads/{first}"), &second],
    );
    git(path, &["update-ref", "refs/pr/7", &first]);

    let repo = GitRepo::open(path).expect("open");
    let dup = repo.resolve_rev("dup").await.expect("dup");
    assert_eq!(dup.ref_name.as_deref(), Some("refs/heads/dup"));
    assert_eq!(dup.commit, second);
    assert_eq!(
        repo.resolve_rev("refs/tags/dup").await.expect("tag").commit,
        first
    );
    let by_sha = repo.resolve_rev(&first).await.expect("sha");
    assert_eq!(by_sha.commit, first);
    assert_eq!(by_sha.ref_name, None);
    assert_eq!(
        repo.resolve_rev(&tag_object)
            .await
            .expect("tag object")
            .commit,
        first
    );
    let pr = repo.resolve_rev("refs/pr/7").await.expect("pr");
    assert_eq!(pr.commit, first);
    assert_eq!(pr.ref_name.as_deref(), Some("refs/pr/7"));

    for bad in [
        "\0",
        "main\0",
        "main\n",
        "--upload-pack=touch /tmp/x",
        "-",
        "@{-1}",
        "main@{0}",
        "HEAD",
        "HEAD~1",
        "main^{tree}",
        ":/two",
        "refs/heads/../main",
        "refs/heads/main/..",
        "..",
        "a\\b",
        "a*",
        "a?",
        "[a]",
        ".hidden",
        &tree,
        &blob,
        &"f".repeat(40),
    ] {
        assert!(
            matches!(repo.resolve_rev(bad).await, Err(HfError::RevisionNotFound)),
            "expected RevisionNotFound for {bad:?}"
        );
    }
    assert!(matches!(
        repo.resolve_rev(&"a".repeat(2000)).await,
        Err(HfError::RevisionNotFound)
    ));

    // Created names must stay addressable.
    for bad in ["-x", "a..b", "a b", "x~1", "x.lock", "x/", ""] {
        assert!(
            matches!(
                repo.create_branch(bad, &second).await,
                Err(HfError::BadRequest(_))
            ),
            "branch {bad:?}"
        );
        assert!(
            matches!(
                repo.create_tag(bad, &second).await,
                Err(HfError::BadRequest(_))
            ),
            "tag {bad:?}"
        );
    }
    // Directory/file conflicts between ref names are conflicts, not crashes.
    repo.create_branch("topic", &second).await.expect("topic");
    assert!(matches!(
        repo.create_branch("topic/sub", &second).await,
        Err(HfError::Conflict(_))
    ));
    repo.create_branch("deep/er", &second)
        .await
        .expect("deep/er");
    assert!(matches!(
        repo.create_branch("deep", &second).await,
        Err(HfError::Conflict(_))
    ));
    assert!(matches!(
        repo.create_branch("nope", &"0".repeat(40)).await,
        Err(HfError::RevisionNotFound)
    ));
    fsck(path);
}

#[tokio::test]
async fn lfs_detection_and_tree_entry_kinds() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path();
    git(path, &["init", "-q", "-b", "main"]);
    let good = pointer().to_bytes();

    let mut padded = good.clone();
    padded.resize(1025, b' ');
    std::fs::write(path.join("padded.bin"), &padded).expect("write");
    std::fs::write(path.join("good.bin"), &good).expect("write");
    std::fs::write(path.join("exec.bin"), &good).expect("write");
    std::fs::write(
        path.join("bad.bin"),
        b"version https://git-lfs.github.com/spec/v2\n",
    )
    .expect("write");
    std::fs::write(path.join("tab\tname.bin"), &good).expect("write");
    std::fs::create_dir(path.join("d")).expect("mkdir");
    std::fs::write(path.join("d/nested.bin"), &good).expect("write");
    std::os::unix::fs::symlink(
        "version https://git-lfs.github.com/spec/v1",
        path.join("link"),
    )
    .expect("symlink");
    git(path, &["add", "-A"]);
    git(path, &["update-index", "--chmod=+x", "exec.bin"]);
    git(
        path,
        &[
            "update-index",
            "--add",
            "--cacheinfo",
            &format!("160000,{},submod", "1".repeat(40)),
        ],
    );
    git(path, &["commit", "-qm", "all"]);
    let first = git(path, &["rev-parse", "HEAD"]).trim().to_owned();

    let repo = GitRepo::open(path).expect("open");
    let entries = repo.list_tree(&first, "", true).await.expect("list");
    let by_path = |p: &str| {
        entries
            .iter()
            .find(|e| e.path == p)
            .unwrap_or_else(|| panic!("{p}"))
    };
    assert_eq!(by_path("padded.bin").size, 1025);
    assert!(by_path("padded.bin").lfs.is_none(), "over 1024 bytes");
    assert_eq!(by_path("good.bin").lfs.as_ref(), Some(&pointer()));
    assert_eq!(by_path("exec.bin").lfs.as_ref(), Some(&pointer()));
    assert_eq!(by_path("exec.bin").kind, EntryKind::File);
    assert!(by_path("bad.bin").lfs.is_none());
    assert_eq!(by_path("d/nested.bin").lfs.as_ref(), Some(&pointer()));
    assert_eq!(by_path("link").kind, EntryKind::Symlink);
    assert!(by_path("link").lfs.is_none());
    assert!(by_path("link").size > 0);
    let sub = by_path("submod");
    assert_eq!(sub.kind, EntryKind::Submodule);
    assert_eq!((sub.size, sub.lfs.is_none()), (0, true));
    assert_eq!(sub.blob_oid, "1".repeat(40));
    assert_eq!(by_path("d").kind, EntryKind::Directory);
    // Weird but legal names stay reachable.
    assert!(repo
        .get_entry(&first, "tab\tname.bin")
        .await
        .expect("tab")
        .lfs
        .is_some());
    assert!(matches!(
        repo.get_entry(&first, "a\0b").await,
        Err(HfError::EntryNotFound)
    ));
    // Listing a submodule path yields just that entry.
    assert_eq!(
        repo.list_tree(&first, "submod", true)
            .await
            .expect("submod")
            .len(),
        1
    );
    let through = repo.list_tree(&first, "submod/x", true).await;
    assert!(
        matches!(through, Err(HfError::EntryNotFound)),
        "{through:?}"
    );

    let mut found: Vec<String> = repo
        .lfs_pointers_at(&first)
        .await
        .expect("scan")
        .into_iter()
        .map(|(p, _)| p)
        .collect();
    found.sort();
    assert_eq!(
        found,
        vec!["d/nested.bin", "exec.bin", "good.bin", "tab\tname.bin"]
    );

    // Delta: only the new pointer below an otherwise unchanged tree.
    std::fs::write(
        path.join("d/other.bin"),
        LfsPointer::new(Oid::from_hex("b2".repeat(32)).expect("oid"), 1).to_bytes(),
    )
    .expect("write");
    std::fs::write(path.join("plain.txt"), b"x").expect("write");
    git(path, &["add", "-A"]);
    git(path, &["commit", "-qm", "delta"]);
    let second = git(path, &["rev-parse", "HEAD"]).trim().to_owned();
    let delta = repo
        .lfs_pointers_between(Some(&first), &second)
        .await
        .expect("delta");
    assert_eq!(delta.len(), 1);
    assert_eq!(delta[0].0, "d/other.bin");
    let reverse = repo
        .lfs_pointers_between(Some(&second), &first)
        .await
        .expect("reverse");
    assert!(reverse.is_empty());
}

#[tokio::test]
async fn tree_editing_nested_create_delete_copy() {
    let (_dir, path, repo) = bare().await;
    let first = commit_files(
        &repo,
        &[
            ("a/b/c.txt", "c"),
            ("a/b/d.txt", "d"),
            ("a/e.txt", "e"),
            ("top.txt", "t"),
            ("z/only.txt", "o"),
        ],
        "init",
        RefExpect::CurrentTip,
    )
    .await;
    assert!(git(&path, &["log", "-1", "--format=%B", &first]).starts_with("init\n"));

    // Deleting the last file of a directory removes the directory, recursively.
    let mut b = repo.commit_builder(None);
    b.delete_file("z/only.txt")
        .expect("q")
        .delete_file("a/b/c.txt")
        .expect("q")
        .delete_file("a/b/d.txt")
        .expect("q");
    let second = b
        .commit(
            author(),
            committer(),
            "prune",
            "main",
            RefExpect::CurrentTip,
        )
        .await
        .expect("prune")
        .commit;
    assert_eq!(
        tree_names(&repo, &second).await,
        vec!["a", "a/e.txt", "top.txt"]
    );
    fsck(&path);

    // Delete everything: the empty tree, still a valid commit.
    let mut b = repo.commit_builder(None);
    b.delete_folder("a")
        .expect("q")
        .delete_file("top.txt")
        .expect("q");
    let third = b
        .commit(
            author(),
            committer(),
            "empty",
            "main",
            RefExpect::CurrentTip,
        )
        .await
        .expect("empty");
    assert!(!third.no_change);
    assert!(tree_names(&repo, &third.commit).await.is_empty());
    fsck(&path);

    // Order matters: delete then re-create at the same path as a file.
    let mut b = repo.commit_builder(None);
    b.put_file("x/y.txt", b"1".to_vec()).expect("q");
    b.put_file("x/y.txt", b"2".to_vec()).expect("q");
    b.delete_folder("x").expect("q");
    b.put_file("x", b"now a file".to_vec()).expect("q");
    let fourth = b
        .commit(
            author(),
            committer(),
            "reshape",
            "main",
            RefExpect::CurrentTip,
        )
        .await
        .expect("reshape")
        .commit;
    assert_eq!(tree_names(&repo, &fourth).await, vec!["x"]);
    assert_eq!(
        repo.list_tree(&fourth, "x", false).await.expect("x")[0].kind,
        EntryKind::File
    );

    // File/dir conflicts are rejected, nothing is written.
    let tip_before = git(&path, &["rev-parse", "main"]);
    let mut b = repo.commit_builder(None);
    b.put_file("x/child.txt", b"boom".to_vec()).expect("q");
    let err = b
        .commit(
            author(),
            committer(),
            "conflict",
            "main",
            RefExpect::CurrentTip,
        )
        .await
        .expect_err("file below file");
    assert!(matches!(err, HfError::Conflict(_)), "{err:?}");
    let mut b = repo.commit_builder(None);
    b.put_file("dir/f.txt", b"f".to_vec()).expect("q");
    b.put_file("dir", b"over a dir".to_vec()).expect("q");
    let err = b
        .commit(
            author(),
            committer(),
            "conflict",
            "main",
            RefExpect::CurrentTip,
        )
        .await
        .expect_err("file over dir");
    assert!(matches!(err, HfError::Conflict(_)), "{err:?}");
    assert_eq!(git(&path, &["rev-parse", "main"]), tip_before);

    // Copy from another commit; copying a directory or a missing path fails.
    let mut b = repo.commit_builder(None);
    b.copy_file(Some(&first), "a/b/c.txt", "copied/deep/c.txt")
        .expect("q");
    b.copy_file(Some(&first), "top.txt", "x2.txt").expect("q");
    let fifth = b
        .commit(author(), committer(), "copy", "main", RefExpect::CurrentTip)
        .await
        .expect("copy")
        .commit;
    assert_eq!(
        git(
            &path,
            &["cat-file", "-p", &format!("{fifth}:copied/deep/c.txt")]
        ),
        "c"
    );
    for src in ["a", "nope"] {
        let mut b = repo.commit_builder(None);
        b.copy_file(Some(&first), src, "out.txt").expect("q");
        assert!(matches!(
            b.commit(
                author(),
                committer(),
                "bad copy",
                "main",
                RefExpect::CurrentTip
            )
            .await,
            Err(HfError::EntryNotFound)
        ));
    }
    let mut b = repo.commit_builder(None);
    b.copy_file(Some("no-such-rev"), "a", "out.txt").expect("q");
    assert!(matches!(
        b.commit(
            author(),
            committer(),
            "bad copy",
            "main",
            RefExpect::CurrentTip
        )
        .await,
        Err(HfError::RevisionNotFound)
    ));
    fsck(&path);

    // Paths that must never be written.
    let mut b = repo.commit_builder(None);
    let deep = "d/".repeat(300);
    for bad in [
        "",
        "/a",
        "a/",
        "a//b",
        "./a",
        "a/../b",
        "..",
        ".git/config",
        "sub/.GIT/x",
        "a\0b",
        "a\nb",
        deep.as_str(),
    ] {
        assert!(
            matches!(b.put_file(bad, b"x".to_vec()), Err(HfError::BadRequest(_))),
            "{bad:?}"
        );
    }
    assert!(matches!(
        b.copy_file(None, "a", ".git/hooks/x"),
        Err(HfError::BadRequest(_))
    ));
}

#[tokio::test]
async fn ref_expectations_names_and_identities() {
    let (_dir, path, repo) = bare().await;

    // CurrentTip creates the branch when missing, then builds on the tip.
    let first = commit_files(&repo, &[("a", "1")], "one", RefExpect::CurrentTip).await;
    assert_eq!(git(&path, &["rev-parse", "main"]).trim(), first);
    let second = commit_files(&repo, &[("b", "2")], "two", RefExpect::CurrentTip).await;
    assert_eq!(
        git(&path, &["rev-parse", &format!("{second}^")]).trim(),
        first
    );
    assert_eq!(tree_names(&repo, &second).await, vec!["a", "b"]);

    // CurrentTip with an explicit parent is a usage error.
    let mut b = repo.commit_builder(Some(&first));
    b.put_file("c", b"3".to_vec()).expect("q");
    assert!(matches!(
        b.commit(author(), committer(), "x", "main", RefExpect::CurrentTip)
            .await,
        Err(HfError::BadRequest(_))
    ));

    // MustMatch without explicit parent builds on the expected commit.
    let mut b = repo.commit_builder(None);
    b.put_file("c", b"3".to_vec()).expect("q");
    let third = b
        .commit(
            author(),
            committer(),
            "three",
            "main",
            RefExpect::MustMatch(second.clone()),
        )
        .await
        .expect("match")
        .commit;
    assert_eq!(tree_names(&repo, &third).await, vec!["a", "b", "c"]);

    // Stale or missing expectations.
    let mut b = repo.commit_builder(None);
    b.put_file("d", b"4".to_vec()).expect("q");
    for (name, expect) in [
        ("main", RefExpect::MustMatch(second.clone())),
        ("missing", RefExpect::MustMatch(second.clone())),
        ("main", RefExpect::MustNotExist),
    ] {
        assert!(
            matches!(
                b.clone()
                    .commit(author(), committer(), "x", name, expect)
                    .await,
                Err(HfError::PreconditionFailed(_))
            ),
            "{name}"
        );
    }
    assert!(matches!(
        b.commit(
            author(),
            committer(),
            "x",
            "main",
            RefExpect::MustMatch("zz".into())
        )
        .await,
        Err(HfError::BadRequest(_))
    ));
    assert_eq!(git(&path, &["rev-parse", "main"]).trim(), third);

    // A pull request ref from an explicit base, and a new branch.
    let mut b = repo.commit_builder(Some(&first));
    b.put_file("pr.txt", b"pr".to_vec()).expect("q");
    let pr = b
        .commit(
            author(),
            committer(),
            "pr",
            "refs/pr/12",
            RefExpect::MustNotExist,
        )
        .await
        .expect("pr");
    assert_eq!(git(&path, &["rev-parse", "refs/pr/12"]).trim(), pr.commit);
    assert_eq!(
        git(&path, &["rev-parse", &format!("{}^", pr.commit)]).trim(),
        first
    );
    let mut b = repo.commit_builder(Some("main"));
    b.put_file("branch.txt", b"x".to_vec()).expect("q");
    b.commit(
        author(),
        committer(),
        "br",
        "feature/x",
        RefExpect::MustNotExist,
    )
    .await
    .expect("new branch");
    git(&path, &["rev-parse", "--verify", "refs/heads/feature/x"]);

    // Only branches and pull request refs can be written.
    for bad in [
        "refs/tags/v1",
        "refs/pr/abc",
        "refs/pr/",
        "refs/pr/1/2",
        "refs/pr/12345678901",
        "refs/heads/../x",
        "refs/foo",
        "-x",
        "a..b",
        "",
        "refs/heads/",
        "HEAD",
    ] {
        let mut b = repo.commit_builder(Some(&first));
        b.put_file("n", b"n".to_vec()).expect("q");
        assert!(
            matches!(
                b.commit(author(), committer(), "x", bad, RefExpect::MustNotExist)
                    .await,
                Err(HfError::BadRequest(_))
            ),
            "{bad:?}"
        );
    }

    // Identities and messages cannot smuggle extra commit headers.
    for sig in [
        Signature::new("Eve\nparent 0000", "e@x", 1, 0),
        Signature::new("Eve", "e@x>\ncommitter x <y", 1, 0),
        Signature::new("Eve <x>", "e@x", 1, 0),
        Signature::new("", "e@x", 1, 0),
        Signature::new("Eve\0", "e@x", 1, 0),
    ] {
        let mut b = repo.commit_builder(None);
        b.put_file("n", b"n".to_vec()).expect("q");
        assert!(
            matches!(
                b.commit(sig.clone(), committer(), "x", "main", RefExpect::CurrentTip)
                    .await,
                Err(HfError::BadRequest(_))
            ),
            "{sig:?}"
        );
    }
    let mut b = repo.commit_builder(None);
    b.put_file("n", b"n".to_vec()).expect("q");
    assert!(matches!(
        b.commit(
            author(),
            committer(),
            "nul\0",
            "main",
            RefExpect::CurrentTip
        )
        .await,
        Err(HfError::BadRequest(_))
    ));

    // Author and committer keep their own time and offset.
    let fmt = git(
        &path,
        &["log", "-1", "--format=%an|%ae|%at|%cn|%ct", "refs/pr/12"],
    );
    assert_eq!(
        fmt.trim(),
        "Author|author@example.com|1700000000|Meltingface|1700000100"
    );
    assert_eq!(
        git(&path, &["log", "-1", "--format=%ai|%ci", "refs/pr/12"]).trim(),
        "2023-11-15 00:13:20 +0200|2023-11-14 22:15:00 +0000"
    );
    let mut b = repo.commit_builder(None);
    b.put_file("tz", b"n".to_vec()).expect("q");
    b.commit(
        Signature::new("Neg", "n@x", 1_700_000_000, -90),
        committer(),
        "tz",
        "main",
        RefExpect::CurrentTip,
    )
    .await
    .expect("neg tz");
    assert!(git(&path, &["log", "-1", "--format=%ai", "main"])
        .trim()
        .ends_with("-0130"));
    fsck(&path);
}

async fn join_all<T: Send + 'static>(
    tasks: Vec<tokio::task::JoinHandle<Result<T, HfError>>>,
) -> Vec<Result<T, HfError>> {
    let mut out = Vec::new();
    for task in tasks {
        out.push(task.await.expect("join"));
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_commits_never_corrupt() {
    let (_dir, path, repo) = bare().await;
    let base = commit_files(&repo, &[("base", "0")], "base", RefExpect::CurrentTip).await;
    let repo = Arc::new(repo);

    // Same expectation from many tasks: exactly one wins, the rest are told so.
    let mut tasks = Vec::new();
    for n in 0..16 {
        let repo = Arc::clone(&repo);
        let base = base.clone();
        tasks.push(tokio::spawn(async move {
            let mut b = repo.commit_builder(None);
            b.put_file(&format!("cas/{n}.txt"), format!("{n}").into_bytes())
                .expect("q");
            b.commit(
                author(),
                committer(),
                "cas",
                "main",
                RefExpect::MustMatch(base),
            )
            .await
        }));
    }
    let mut winners = Vec::new();
    for result in join_all(tasks).await {
        match result {
            Ok(outcome) => winners.push(outcome.commit),
            Err(HfError::PreconditionFailed(_)) => {}
            Err(other) => panic!("unexpected {other:?}"),
        }
    }
    assert_eq!(winners.len(), 1, "exactly one CAS winner");
    assert_eq!(git(&path, &["rev-parse", "main"]).trim(), winners[0]);
    fsck(&path);

    // Many writers with "any tip": all land, history is linear, nothing lost.
    let mut tasks = Vec::new();
    for n in 0..24 {
        let repo = Arc::clone(&repo);
        tasks.push(tokio::spawn(async move {
            let mut b = repo.commit_builder(None);
            b.put_file(&format!("tip/{n}.txt"), format!("{n}").into_bytes())
                .expect("q");
            b.commit(author(), committer(), "tip", "main", RefExpect::CurrentTip)
                .await
        }));
    }
    for result in join_all(tasks).await {
        result.expect("tip commit");
    }
    let tip = git(&path, &["rev-parse", "main"]).trim().to_owned();
    let names = tree_names(&repo, &tip).await;
    for n in 0..24 {
        assert!(names.contains(&format!("tip/{n}.txt")), "lost write {n}");
    }
    assert!(names.contains(&"base".to_owned()));
    // base + the one CAS winner + 24
    assert_eq!(git(&path, &["rev-list", "--count", "main"]).trim(), "26");
    assert_eq!(
        git(&path, &["rev-list", "--merges", "--count", "main"]).trim(),
        "0"
    );
    fsck(&path);

    // Racing creators of the same pull request ref.
    let mut tasks = Vec::new();
    for n in 0..8 {
        let repo = Arc::clone(&repo);
        let tip = tip.clone();
        tasks.push(tokio::spawn(async move {
            let mut b = repo.commit_builder(Some(&tip));
            b.put_file(&format!("pr{n}"), b"x".to_vec()).expect("q");
            b.commit(
                author(),
                committer(),
                "pr",
                "refs/pr/1",
                RefExpect::MustNotExist,
            )
            .await
        }));
    }
    let results = join_all(tasks).await;
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    assert!(results
        .iter()
        .all(|r| r.is_ok() || matches!(r, Err(HfError::PreconditionFailed(_)))));

    // Racing branch creation and deletion.
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let repo = Arc::clone(&repo);
        let tip = tip.clone();
        tasks.push(tokio::spawn(async move {
            repo.create_branch("race", &tip).await
        }));
    }
    // gix accepts a "create" whose value equals the existing one, so racing
    // identical creators may all succeed; the others must report a conflict.
    let results = join_all(tasks).await;
    assert!(results.iter().any(|r| r.is_ok()));
    assert!(results
        .iter()
        .all(|r| r.is_ok() || matches!(r, Err(HfError::Conflict(_)))));
    assert_eq!(git(&path, &["rev-parse", "refs/heads/race"]).trim(), tip);
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let repo = Arc::clone(&repo);
        tasks.push(tokio::spawn(
            async move { repo.delete_branch("race").await },
        ));
    }
    let results = join_all(tasks).await;
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    assert!(results
        .iter()
        .all(|r| r.is_ok() || matches!(r, Err(HfError::EntryNotFound))));
    fsck(&path);
}

#[tokio::test]
async fn unreachable_objects_cannot_be_addressed_but_history_and_published_refs_can() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path();
    git(path, &["init", "-q", "-b", "main"]);
    std::fs::write(path.join("a"), b"a").expect("write");
    git(path, &["add", "-A"]);
    git(path, &["commit", "-qm", "one"]);
    let first = git(path, &["rev-parse", "HEAD"]).trim().to_owned();
    git(path, &["tag", "-a", "v1", "-m", "release"]);
    let tag_object = git(path, &["rev-parse", "v1"]).trim().to_owned();
    std::fs::write(path.join("b"), b"b").expect("write");
    git(path, &["add", "-A"]);
    git(path, &["commit", "-qm", "two"]);
    let second = git(path, &["rev-parse", "HEAD"]).trim().to_owned();

    // A commit left in the object database without any ref (like a crashed
    // import or an old force-pushed tip) must stay unaddressable by raw id.
    git(path, &["checkout", "-q", "--detach"]);
    std::fs::write(path.join("orphan"), b"secret").expect("write");
    git(path, &["add", "-A"]);
    git(path, &["commit", "-qm", "orphan"]);
    let orphan = git(path, &["rev-parse", "HEAD"]).trim().to_owned();
    git(path, &["checkout", "-q", "main"]);
    git(path, &["tag", "-a", "orphan-tag", "-m", "tmp", &orphan]);
    let orphan_tag = git(path, &["rev-parse", "orphan-tag"]).trim().to_owned();
    git(path, &["tag", "-d", "orphan-tag"]);

    let repo = GitRepo::open(path).expect("open");
    // Historical ancestors and published tag objects remain resolvable.
    assert_eq!(repo.resolve_rev(&second).await.expect("tip").commit, second);
    assert_eq!(
        repo.resolve_rev(&first).await.expect("ancestor").commit,
        first
    );
    assert_eq!(
        repo.resolve_rev(&tag_object)
            .await
            .expect("tag object")
            .commit,
        first
    );
    assert_eq!(
        repo.resolve_rev("refs/tags/v1")
            .await
            .expect("tag ref")
            .commit,
        first
    );
    repo.verify_commit_pin(&first).await.expect("reachable pin");
    assert!(repo.list_tree_at_commit(&first, "", true).await.is_ok());
    assert!(repo.get_entry_at_commit(&first, "a").await.is_ok());

    for bad in [&orphan, &orphan_tag] {
        assert!(
            matches!(repo.resolve_rev(bad).await, Err(HfError::RevisionNotFound)),
            "expected RevisionNotFound for unreachable {bad}"
        );
        assert!(matches!(
            repo.verify_commit_pin(bad).await,
            Err(HfError::RevisionNotFound)
        ));
    }
    assert!(matches!(
        repo.verify_commit_pin(&tag_object).await,
        Err(HfError::RevisionNotFound)
    ));
    for result in [
        repo.list_tree(&orphan, "", true).await.map(|_| ()),
        repo.get_entry(&orphan, "orphan").await.map(|_| ()),
        repo.log(&orphan, 0, 1).await.map(|_| ()),
        repo.changed_files(&orphan, 1).await.map(|_| ()),
        repo.file_oids_at_commit(&orphan, 10, 1024)
            .await
            .map(|_| ()),
        repo.lfs_pointers_at(&orphan).await.map(|_| ()),
    ] {
        assert!(
            matches!(result, Err(HfError::RevisionNotFound)),
            "unreachable commit exposed: {result:?}"
        );
    }

    // Isolated mirror staging repositories may address commits reachable from
    // refs/mirror-staging/*, while ordinary opens of the same repo may not.
    let staging = dir.path().join("staging.git");
    git(
        dir.path(),
        &[
            "clone",
            "--quiet",
            "--bare",
            path.to_str().expect("utf8 path"),
            staging.to_str().expect("utf8 path"),
        ],
    );
    git(
        &staging,
        &["update-ref", "refs/mirror-staging/heads/main", &second],
    );
    git(&staging, &["update-ref", "-d", "refs/heads/main"]);

    let public = GitRepo::open(&staging).expect("open staging as public");
    assert!(matches!(
        public.resolve_rev(&second).await,
        Err(HfError::RevisionNotFound)
    ));
    assert!(matches!(
        public.resolve_rev("refs/mirror-staging/heads/main").await,
        Err(HfError::RevisionNotFound)
    ));

    let internal = GitRepo::open_mirror_staging(&staging).expect("open staging internal");
    assert_eq!(
        internal
            .resolve_rev(&second)
            .await
            .expect("staged tip")
            .commit,
        second
    );
    assert_eq!(
        internal
            .resolve_rev("refs/mirror-staging/heads/main")
            .await
            .expect("staged ref")
            .commit,
        second
    );
    assert!(internal
        .list_tree_at_commit(&second, "", true)
        .await
        .is_ok());
    assert!(matches!(
        internal.resolve_rev(&orphan).await,
        Err(HfError::RevisionNotFound)
    ));
}
