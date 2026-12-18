//! Walk newly reachable Git history, including objects in receive-pack quarantine.

use std::collections::{BTreeMap, HashSet};
use std::ffi::OsString;
use std::path::Path;
use std::process::Stdio;

use meltingface_core::HfError;
use meltingface_store::{LfsPointer, MAX_POINTER_LEN};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

use crate::error::internal;

const MAX_COMMITS: usize = 100_000;
const MAX_OBJECTS: usize = 500_000;
const MAX_TREE_ENTRIES: usize = 1_000_000;
const MAX_TREE_BYTES: usize = 8 * 1024 * 1024;
const MAX_CONTENT_BYTES: usize = 128 * 1024 * 1024;
const MAX_POINTERS: usize = 20_000;
const MAX_BASELINE_REFS: usize = 100_000;

/// Git object lookup environment, captured only inside the server hook.
#[derive(Default)]
pub struct ObjectEnvironment(Vec<(&'static str, OsString)>);

impl ObjectEnvironment {
    /// Keep Git's quarantine, not arbitrary parent config or the push's
    /// proposed shallow boundary. The walk uses the repo's own shallow file.
    pub fn from_receive_pack() -> Self {
        Self(
            ["GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES"]
                .into_iter()
                .filter_map(|name| std::env::var_os(name).map(|value| (name, value)))
                .collect(),
        )
    }

    fn command(&self, repo: &Path) -> Result<Command, HfError> {
        let mut cmd = Command::new("git");
        crate::smart_http::apply_env(&mut cmd, None, None)?;
        cmd.current_dir(repo)
            .args(["--git-dir=.", "-c", "core.hooksPath=/dev/null"])
            .envs(self.0.iter().map(|(key, value)| (*key, value)))
            .stderr(Stdio::null())
            .kill_on_drop(true);
        Ok(cmd)
    }
}

/// The refs already in place before the push.
pub enum Baseline<'a> {
    /// Read live refs while the pre-receive hook is holding the push.
    Current,
    /// Use the old refs when indexing an accepted push after receive-pack.
    Snapshot(&'a BTreeMap<String, String>),
}

/// Find pointers in every newly reachable commit, not just in the final tips.
/// Non-commit targets (e.g. a tag of a tree or blob) are scanned directly.
/// Each tree and regular blob is visited once, independent of path or ref count.
pub async fn introduced_pointers(
    repo: &Path,
    tips: &[String],
    baseline: Baseline<'_>,
    env: &ObjectEnvironment,
) -> Result<Vec<LfsPointer>, HfError> {
    if tips.is_empty() {
        return Ok(Vec::new());
    }

    let mut objects = Objects::open(repo, env)?;
    let mut commits = HashSet::new();
    let mut pending = Vec::new();
    for tip in tips {
        let target = peel(&mut objects, tip).await?;
        match target.kind {
            Kind::Commit => {
                commits.insert(target.oid);
            }
            Kind::Tree | Kind::Blob => pending.push((target.kind, target.oid)),
            Kind::Tag => return Err(malformed()),
        }
    }

    let mut revisions = String::new();
    for commit in &commits {
        revisions.push_str(commit);
        revisions.push('\n');
    }
    if !commits.is_empty() {
        if let Baseline::Snapshot(before) = &baseline {
            if before.len() > MAX_BASELINE_REFS {
                return Err(over_budget());
            }
            let mut seen = HashSet::new();
            for (name, id) in *before {
                if internal_ref(name) || !seen.insert(id) {
                    continue;
                }
                let target = peel(&mut objects, id).await?;
                if target.kind == Kind::Commit {
                    revisions.push('^');
                    revisions.push_str(&target.oid);
                    revisions.push('\n');
                }
            }
        }
        for tree in commit_trees(repo, env, revisions, baseline).await? {
            pending.push((Kind::Tree, tree));
        }
    }

    let mut visited = HashSet::new();
    let mut pointers = HashSet::new();
    let mut entries = 0;
    let mut bytes = MAX_CONTENT_BYTES;
    while let Some((kind, oid)) = pending.pop() {
        if !visited.insert((kind, oid.clone())) {
            continue;
        }
        if visited.len() > MAX_OBJECTS {
            return Err(over_budget());
        }
        let object = objects.request("info", &oid).await?;
        if object.oid != oid || object.kind != kind {
            return Err(malformed());
        }
        match kind {
            Kind::Tree => {
                if object.size > MAX_TREE_BYTES {
                    return Err(over_budget());
                }
                let data = objects.contents(&object, &mut bytes).await?;
                tree_entries(&data, &mut pending, &mut entries)?;
            }
            Kind::Blob if object.size <= MAX_POINTER_LEN => {
                let data = objects.contents(&object, &mut bytes).await?;
                if let Ok(pointer) = LfsPointer::parse(&data) {
                    pointers.insert((pointer.oid().clone(), pointer.size()));
                    if pointers.len() > MAX_POINTERS {
                        return Err(over_budget());
                    }
                }
            }
            Kind::Blob => {}
            _ => return Err(malformed()),
        }
    }
    objects.finish().await?;
    Ok(pointers
        .into_iter()
        .map(|(oid, size)| LfsPointer::new(oid, size))
        .collect())
}

fn internal_ref(name: &str) -> bool {
    name == "refs/mirror-staging"
        || name.starts_with("refs/mirror-staging/")
        || name == "refs/mirror-import"
        || name.starts_with("refs/mirror-import/")
        || name.starts_with("refs/replace/")
}

async fn peel(objects: &mut Objects, id: &str) -> Result<Object, HfError> {
    if !object_id(id) {
        return Err(malformed());
    }
    objects.request("info", &format!("{id}^{{}}")).await
}

async fn commit_trees(
    repo: &Path,
    env: &ObjectEnvironment,
    revisions: String,
    baseline: Baseline<'_>,
) -> Result<Vec<String>, HfError> {
    let mut cmd = env.command(repo)?;
    cmd.args(["rev-list", "--format=%T", "--no-commit-header", "--stdin"])
        .arg(format!("--max-count={}", MAX_COMMITS + 1))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped());
    if matches!(baseline, Baseline::Current) {
        // --not on the command line affects the ref glob, not revisions on
        // stdin. Use the ref namespace (not --all) so a detached HEAD is not
        // treated as published history, matching the post-push snapshot.
        cmd.args([
            "--not",
            "--exclude=refs/mirror-staging",
            "--exclude=refs/mirror-staging/*",
            "--exclude=refs/mirror-import",
            "--exclude=refs/mirror-import/*",
            "--exclude=refs/replace/*",
            "--glob=refs/*",
        ]);
    }
    let mut child = cmd
        .spawn()
        .map_err(|err| internal("start commit scan", err))?;
    let mut stdin = child.stdin.take().ok_or_else(malformed)?;
    let stdout = child.stdout.take().ok_or_else(malformed)?;
    let mut stdout = stdout.take(((MAX_COMMITS + 1) * 41) as u64);
    let mut output = Vec::new();
    tokio::try_join!(
        async {
            stdin.write_all(revisions.as_bytes()).await?;
            drop(stdin);
            Ok::<_, std::io::Error>(())
        },
        stdout.read_to_end(&mut output),
    )?;
    if output.len() > MAX_COMMITS * 41 {
        return Err(over_budget());
    }
    if !child.wait().await?.success() {
        return Err(internal("commit scan", "git rev-list failed"));
    }
    let mut roots = HashSet::new();
    for line in output.chunks(41) {
        let id = std::str::from_utf8(line.strip_suffix(b"\n").ok_or_else(malformed)?)
            .map_err(|_| malformed())?;
        if !object_id(id) {
            return Err(malformed());
        }
        roots.insert(id.to_owned());
    }
    Ok(roots.into_iter().collect())
}

fn tree_entries(
    mut data: &[u8],
    pending: &mut Vec<(Kind, String)>,
    entries: &mut usize,
) -> Result<(), HfError> {
    while !data.is_empty() {
        *entries += 1;
        if *entries > MAX_TREE_ENTRIES {
            return Err(over_budget());
        }
        // A raw SHA-1 tree entry is `<mode> <name>\0<20-byte oid>`.
        let end = data
            .iter()
            .position(|byte| *byte == 0)
            .ok_or_else(malformed)?;
        let split = data[..end]
            .iter()
            .position(|byte| *byte == b' ')
            .ok_or_else(malformed)?;
        let oid = data.get(end + 1..end + 21).ok_or_else(malformed)?;
        match &data[..split] {
            b"40000" | b"040000" => pending.push((Kind::Tree, hex::encode(oid))),
            b"100644" | b"100755" | b"100664" => pending.push((Kind::Blob, hex::encode(oid))),
            b"120000" | b"160000" => {} // symlink or submodule
            _ => return Err(malformed()),
        }
        data = &data[end + 21..];
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    Blob,
    Tree,
    Commit,
    Tag,
}

#[derive(PartialEq, Eq)]
struct Object {
    oid: String,
    kind: Kind,
    size: usize,
}

struct Objects {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

impl Objects {
    fn open(repo: &Path, env: &ObjectEnvironment) -> Result<Self, HfError> {
        let mut child = env
            .command(repo)?
            .args(["cat-file", "--batch-command"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .map_err(|err| internal("start object scan", err))?;
        let stdin = child.stdin.take().ok_or_else(malformed)?;
        let stdout = BufReader::new(child.stdout.take().ok_or_else(malformed)?);
        Ok(Self {
            child,
            stdin,
            stdout,
        })
    }

    async fn request(&mut self, command: &str, id: &str) -> Result<Object, HfError> {
        self.stdin
            .write_all(format!("{command} {id}\n").as_bytes())
            .await?;
        let mut line = String::new();
        (&mut self.stdout).take(128).read_line(&mut line).await?;
        let mut fields = line.strip_suffix('\n').ok_or_else(malformed)?.split(' ');
        let oid = fields
            .next()
            .filter(|oid| object_id(oid))
            .ok_or_else(malformed)?;
        let kind = match fields.next() {
            Some("blob") => Kind::Blob,
            Some("tree") => Kind::Tree,
            Some("commit") => Kind::Commit,
            Some("tag") => Kind::Tag,
            _ => return Err(malformed()), // includes Git's "missing" reply
        };
        let size = fields
            .next()
            .and_then(|size| size.parse().ok())
            .ok_or_else(malformed)?;
        if fields.next().is_some() {
            return Err(malformed());
        }
        Ok(Object {
            oid: oid.to_owned(),
            kind,
            size,
        })
    }

    async fn contents(&mut self, info: &Object, budget: &mut usize) -> Result<Vec<u8>, HfError> {
        *budget = budget.checked_sub(info.size).ok_or_else(over_budget)?;
        if self.request("contents", &info.oid).await? != *info {
            return Err(malformed());
        }
        let mut bytes = vec![0; info.size];
        self.stdout.read_exact(&mut bytes).await?;
        if self.stdout.read_u8().await? != b'\n' {
            return Err(malformed());
        }
        Ok(bytes)
    }

    async fn finish(self) -> Result<(), HfError> {
        let Self {
            mut child, stdin, ..
        } = self;
        drop(stdin);
        if !child.wait().await?.success() {
            return Err(internal("object scan", "git cat-file failed"));
        }
        Ok(())
    }
}

/// Object IDs supported by the Hub's SHA-1 Git repositories.
pub fn object_id(id: &str) -> bool {
    id.len() == 40
        && id
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
}

fn malformed() -> HfError {
    internal(
        "LFS push scan",
        "unexpected object type, format or missing object",
    )
}

fn over_budget() -> HfError {
    HfError::BadRequest("Git push exceeds the LFS validation limits; try smaller pushes".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tree_walk_reads_regular_files_but_not_links_or_gitlinks() {
        let mut data = Vec::new();
        for (mode, byte) in [
            ("100644", 1),
            ("100755", 2),
            ("120000", 3),
            ("160000", 4),
            ("40000", 5),
        ] {
            data.extend_from_slice(format!("{mode} file\nname\0").as_bytes());
            data.extend_from_slice(&[byte; 20]);
        }
        let mut pending = Vec::new();
        let mut entries = 0;
        tree_entries(&data, &mut pending, &mut entries).unwrap();
        assert_eq!(entries, 5);
        assert_eq!(pending.len(), 3);
        assert!(pending[0].0 == Kind::Blob);
        assert_eq!(pending[1].1, "02".repeat(20));
        assert!(pending[2].0 == Kind::Tree);
        assert!(tree_entries(&data[..data.len() - 1], &mut pending, &mut entries).is_err());
    }
}
