//! Path checks for offline maintenance. Writers must stay stopped; these checks
//! reject existing links, not concurrent path substitution by a local writer.

use std::fs::{self, Metadata};
use std::io;
use std::path::{Component, Path, PathBuf};

pub(crate) fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

pub(crate) fn absolute(path: &Path) -> io::Result<PathBuf> {
    let mut result = PathBuf::new();
    for part in std::path::absolute(path)?.components() {
        match part {
            Component::ParentDir => return Err(invalid("parent path components are not allowed")),
            _ => result.push(part),
        }
    }
    Ok(result)
}

/// Inspect every path component without following symlinks, including dangling
/// links. Absence is distinct from a bad layout or unreadable path.
pub(crate) fn metadata(path: &Path) -> io::Result<Option<Metadata>> {
    let path = absolute(path)?;
    let mut current = PathBuf::new();
    let mut parts = path.components().peekable();
    while let Some(part) = parts.next() {
        current.push(part);
        match fs::symlink_metadata(&current) {
            Ok(meta) if meta.is_symlink() => {
                return Err(invalid(format!("symlink at {}", current.display())));
            }
            Ok(meta) if parts.peek().is_none() => return Ok(Some(meta)),
            Ok(meta) if meta.is_dir() => {}
            Ok(_) => return Err(invalid(format!("{} is not a directory", current.display()))),
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err),
        }
    }
    Ok(None)
}

pub(crate) fn regular(path: &Path) -> io::Result<Metadata> {
    metadata(path)?
        .filter(Metadata::is_file)
        .ok_or_else(|| invalid(format!("{} is not a regular file", path.display())))
}

pub(crate) fn directory(path: &Path) -> io::Result<bool> {
    match metadata(path)? {
        Some(meta) if meta.is_dir() => Ok(true),
        Some(_) => Err(invalid(format!("{} is not a directory", path.display()))),
        None => Ok(false),
    }
}

/// An immutable SQLite connection neither creates nor reads WAL sidecars.
/// Refuse them rather than silently inspecting an old checkpoint.
pub(crate) fn offline_database(path: &Path) -> io::Result<()> {
    regular(path)?;
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut sidecar = path.as_os_str().to_owned();
        sidecar.push(suffix);
        let sidecar = PathBuf::from(sidecar);
        if metadata(&sidecar)?.is_some() {
            return Err(invalid(format!(
                "SQLite sidecar {} exists; stop all writers and cleanly checkpoint/close SQLite first",
                sidecar.display()
            )));
        }
    }
    Ok(())
}

/// Git can load objects outside a repository even without symlinks.
pub(crate) fn check_git_layout(path: &Path) -> io::Result<()> {
    for name in [
        ".git",
        "commondir",
        "objects/info/alternates",
        "objects/info/http-alternates",
    ] {
        if metadata(&path.join(name))?.is_some() {
            return Err(invalid(format!(
                "unsupported Git path {}",
                path.join(name).display()
            )));
        }
    }
    let mut pending = vec![path.to_owned()];
    while let Some(dir) = pending.pop() {
        for item in fs::read_dir(dir)? {
            let item = item?;
            let kind = item.file_type()?;
            if item.path().extension().is_some_and(|ext| ext == "lock") {
                return Err(invalid(format!("Git lock at {}", item.path().display())));
            }
            if kind.is_dir() {
                pending.push(item.path());
            } else if !kind.is_file() {
                return Err(invalid(format!(
                    "unexpected Git entry {}",
                    item.path().display()
                )));
            }
        }
    }
    Ok(())
}
