//! Find the LFS pointers a push introduces.
//!
//! A `pre-receive` hook runs while `git receive-pack` holds the pushed objects
//! in its quarantine directory, so the new commits are visible only through the
//! `GIT_OBJECT_DIRECTORY` / `GIT_ALTERNATE_OBJECT_DIRECTORIES` environment that
//! receive-pack exports to the hook. `gix` does not honour those variables, so
//! this module shells out to `git rev-list` and `git cat-file --batch` and
//! inherits the hook's environment unchanged.
//!
//! The scan covers **every commit the push introduces**, not just the new tip
//! trees: a pointer that an intermediate commit added and a later commit removed
//! is still part of the repository's history, and a client could fetch it later.
//!
//! Work is bounded: the object listing is capped ([`MAX_LISTING_BYTES`]) and so
//! is the pointer count ([`MAX_POINTERS`]). Exceeding either rejects the push
//! instead of scanning without a limit.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::process::Stdio;

use meltingface_core::HfError;
use meltingface_store::{LfsPointer, MAX_POINTER_LEN};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::process::Command;

use crate::error::internal;

/// One reference update a push asks for, reduced to what scanning needs.
///
/// `old` is `None` for a newly created reference; a deletion (new object id all
/// zeroes) is not represented at all, because it introduces no objects.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitTip {
    /// Previous tip, if the reference existed.
    pub old: Option<String>,
    /// New tip, always a commit (or an annotated tag that peels to one).
    pub new: String,
}

/// An LFS pointer found in an object the push introduces.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PointerHit {
    /// Repository-relative path of the first tree entry that names the blob;
    /// empty when git did not report one.
    pub path: String,
    /// Parsed pointer (oid and declared size).
    pub pointer: LfsPointer,
}

/// Most bytes of `git rev-list --objects` output a single push may produce.
///
/// One line is roughly 45 bytes plus the path, so this is on the order of a
/// million objects. A larger push is rejected rather than scanned unbounded.
pub const MAX_LISTING_BYTES: usize = 64 * 1024 * 1024;

/// Most LFS pointers a single push may introduce.
pub const MAX_POINTERS: usize = 200_000;

/// Every LFS pointer reachable from the commits `tips` introduces.
///
/// `tips` are the `(old, new)` pairs of the ref updates. Each new tip is listed
/// with its old tip as a negative revision, so only commits and trees that the
/// push actually adds are read. Duplicate blobs (the same object under several
/// paths or commits) are reported once.
pub async fn introduced_pointers(
    repo_path: &Path,
    tips: &[CommitTip],
) -> Result<Vec<PointerHit>, HfError> {
    if tips.is_empty() {
        return Ok(Vec::new());
    }

    let listing = rev_list_objects(repo_path, tips).await?;
    let mut paths: HashMap<String, String> = HashMap::with_capacity(listing.len());
    let mut order: Vec<String> = Vec::with_capacity(listing.len());
    let mut seen: HashSet<String> = HashSet::with_capacity(listing.len());
    for (oid, path) in listing {
        if seen.insert(oid.clone()) {
            order.push(oid.clone());
        }
        // First path wins; later duplicates do not overwrite the diagnostic.
        paths.entry(oid).or_insert(path);
    }

    cat_file_pointers(repo_path, &order, &paths).await
}

/// Run `git rev-list --objects` for the introduced range.
///
/// The `blob:limit` filter keeps full-size blobs out of the listing: only
/// commits, trees and objects small enough to be an LFS pointer are emitted, so
/// a push of large binaries does not stream gigabytes of object ids.
async fn rev_list_objects(
    repo_path: &Path,
    tips: &[CommitTip],
) -> Result<Vec<(String, String)>, HfError> {
    let mut command = git_command(repo_path);
    command
        .args(["rev-list", "--objects"])
        .arg(format!("--filter=blob:limit={}", MAX_POINTER_LEN + 1));
    for tip in tips {
        command.arg(&tip.new);
        if let Some(old) = tip.old.as_deref() {
            command.arg(format!("^{old}"));
        }
    }
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let mut child = command
        .spawn()
        .map_err(|err| internal("spawn git rev-list", err))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| internal("git rev-list", "stdout pipe missing"))?;
    let mut stderr = child
        .stderr
        .take()
        .ok_or_else(|| internal("git rev-list", "stderr pipe missing"))?;

    let stderr_task = tokio::spawn(async move {
        let mut kept = Vec::new();
        let _ = stderr.read_to_end(&mut kept).await;
        String::from_utf8_lossy(&kept).into_owned()
    });

    // A malformed commit can produce a huge listing; stop at the cap rather
    // than buffering it in memory.
    let mut reader = BufReader::new(stdout);
    let mut output = Vec::new();
    let mut line = Vec::new();
    loop {
        line.clear();
        let read = reader
            .read_until(b'\n', &mut line)
            .await
            .map_err(|err| internal("read git rev-list", err))?;
        if read == 0 {
            break;
        }
        if output.len() + line.len() > MAX_LISTING_BYTES {
            // Dropping the child kills it (`kill_on_drop`).
            return Err(HfError::BadRequest(format!(
                "this push introduces more objects than the server will validate \
                 (over {MAX_LISTING_BYTES} bytes of object listing); push it in smaller batches"
            )));
        }
        output.extend_from_slice(&line);
    }

    let status = child
        .wait()
        .await
        .map_err(|err| internal("wait git rev-list", err))?;
    let stderr = stderr_task.await.unwrap_or_default();
    if !status.success() {
        return Err(internal(
            "git rev-list failed",
            format!("{status}: {}", stderr.trim()),
        ));
    }

    let mut listing = Vec::new();
    for raw in output.split(|byte| *byte == b'\n') {
        if raw.is_empty() {
            continue;
        }
        let (oid, path) = match raw.iter().position(|byte| *byte == b' ') {
            Some(index) => (&raw[..index], &raw[index + 1..]),
            None => (raw, &b""[..]),
        };
        let oid = std::str::from_utf8(oid)
            .map_err(|_| internal("parse git rev-list", "object id is not ASCII"))?;
        if oid.len() != 40 || !oid.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(internal(
                "parse git rev-list",
                format!(
                    "unexpected object id {:?}",
                    String::from_utf8_lossy(oid.as_bytes())
                ),
            ));
        }
        listing.push((
            oid.to_ascii_lowercase(),
            String::from_utf8_lossy(path).into_owned(),
        ));
    }
    Ok(listing)
}

/// Read the object listing through `git cat-file --batch` and keep pointers.
async fn cat_file_pointers(
    repo_path: &Path,
    oids: &[String],
    paths: &HashMap<String, String>,
) -> Result<Vec<PointerHit>, HfError> {
    if oids.is_empty() {
        return Ok(Vec::new());
    }

    let mut command = git_command(repo_path);
    command
        .args(["cat-file", "--batch"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command
        .spawn()
        .map_err(|err| internal("spawn git cat-file", err))?;
    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| internal("git cat-file", "stdin pipe missing"))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| internal("git cat-file", "stdout pipe missing"))?;
    let mut stderr = child
        .stderr
        .take()
        .ok_or_else(|| internal("git cat-file", "stderr pipe missing"))?;

    let stderr_task = tokio::spawn(async move {
        let mut kept = Vec::new();
        let _ = stderr.read_to_end(&mut kept).await;
        String::from_utf8_lossy(&kept).into_owned()
    });

    let request = {
        let mut buffer = String::with_capacity(oids.len() * 41);
        for oid in oids {
            buffer.push_str(oid);
            buffer.push('\n');
        }
        buffer
    };
    // git writes an answer per request line, so the oids must be streamed even
    // while the responses are being read.
    let stdin_task = tokio::spawn(async move {
        let result = stdin.write_all(request.as_bytes()).await;
        let _ = stdin.shutdown().await;
        result
    });

    let mut reader = BufReader::new(stdout);
    let mut hits = Vec::new();
    loop {
        let mut header = String::new();
        let read = reader
            .read_line(&mut header)
            .await
            .map_err(|err| internal("read git cat-file header", err))?;
        if read == 0 {
            break;
        }
        let header = header.trim_end();
        let mut fields = header.split(' ');
        let oid = fields.next().unwrap_or_default().to_owned();
        let kind = fields.next();
        let size = fields.next().and_then(|value| value.parse::<u64>().ok());

        let (Some(kind), Some(size)) = (kind, size) else {
            // `<oid> missing` (or a truncated stream); nothing to check.
            continue;
        };

        if kind == "blob" && size <= MAX_POINTER_LEN as u64 {
            let mut data = vec![0u8; size as usize];
            reader
                .read_exact(&mut data)
                .await
                .map_err(|err| internal("read git cat-file object", err))?;
            let mut newline = [0u8; 1];
            reader
                .read_exact(&mut newline)
                .await
                .map_err(|err| internal("read git cat-file separator", err))?;
            if let Ok(pointer) = LfsPointer::parse(&data) {
                hits.push(PointerHit {
                    path: paths.get(&oid).cloned().unwrap_or_default(),
                    pointer,
                });
                if hits.len() > MAX_POINTERS {
                    return Err(HfError::BadRequest(format!(
                        "this push introduces more than {MAX_POINTERS} LFS pointers; \
                         push it in smaller batches"
                    )));
                }
            }
        } else {
            // Skip the body of commits, trees and full-size blobs.
            let mut sink = tokio::io::sink();
            let mut body = (&mut reader).take(size);
            tokio::io::copy(&mut body, &mut sink)
                .await
                .map_err(|err| internal("skip git cat-file object", err))?;
            let mut newline = [0u8; 1];
            reader
                .read_exact(&mut newline)
                .await
                .map_err(|err| internal("read git cat-file separator", err))?;
        }
    }

    let status = child
        .wait()
        .await
        .map_err(|err| internal("wait git cat-file", err))?;
    let stderr = stderr_task.await.unwrap_or_default();
    if !stdin_task.is_finished() {
        stdin_task.abort();
    } else if let Ok(Err(err)) = stdin_task.await {
        if err.kind() != std::io::ErrorKind::BrokenPipe {
            return Err(internal("write git cat-file request", err));
        }
    }
    if !status.success() {
        return Err(internal(
            "git cat-file failed",
            format!("{status}: {}", stderr.trim()),
        ));
    }
    Ok(hits)
}

/// A `git` invocation that inherits the quarantine environment unchanged and
/// never consults a credential helper, pager or index.
fn git_command(repo_path: &Path) -> Command {
    let mut command = Command::new("git");
    command
        .arg("-C")
        .arg(repo_path)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .kill_on_drop(true);
    command
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounds_are_sane() {
        assert!(MAX_LISTING_BYTES >= 1024 * 1024);
        assert!(MAX_POINTERS > 0);
    }
}
