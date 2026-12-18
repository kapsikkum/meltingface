//! Compare upstream metadata with the commit recorded by the mirror worker.
//! No jobs, refs, timestamps or databases are changed by a watch comparison.

use std::collections::BTreeMap;

use meltingface_core::{HfError, RepoId};
use meltingface_db::Mirror;
use meltingface_git::EntryKind;

use crate::{db_error, discovery, Hub};

/// End state of a check. A matching SHA does not need a file metadata request.
pub enum Comparison {
    Unchanged,
    NotPublished,
    PublishedTreeUnavailable,
    Updated(Changes),
    Unavailable(discovery::Unavailable),
}

/// Current upstream SHA, when known, and result against the stored baseline.
pub struct Watch {
    pub upstream_sha: Option<String>,
    pub comparison: Comparison,
}

/// Changed Git file paths, sorted within each group. Git blob IDs include LFS
/// pointer contents, so changing a large file doesn't require downloading it.
#[derive(Default)]
pub struct Changes {
    pub added: Vec<String>,
    pub removed: Vec<String>,
    pub changed: Vec<String>,
}

/// Compare the mirror's default branch to the upstream default branch. Reads
/// the credential only from this existing mirror, never from request input.
pub async fn compare(hub: &Hub, mirror: &Mirror) -> Result<Watch, HfError> {
    let mut watch = Watch {
        upstream_sha: None,
        comparison: Comparison::Unchanged,
    };
    watch.comparison = match compare_tip(hub, mirror, &mut watch.upstream_sha).await {
        Ok(comparison) => comparison,
        Err(CompareError::Upstream(err)) => Comparison::Unavailable(err),
        Err(CompareError::Database(err)) => return Err(db_error(err)),
    };
    Ok(watch)
}

enum CompareError {
    Upstream(discovery::Unavailable),
    Database(meltingface_db::DbError),
}

async fn compare_tip(
    hub: &Hub,
    mirror: &Mirror,
    upstream_sha: &mut Option<String>,
) -> Result<Comparison, CompareError> {
    use discovery::Unavailable;

    let kind = mirror.kind();
    let upstream_id = RepoId::parse(&mirror.upstream_repo)
        .map_err(|_| CompareError::Upstream(Unavailable::InvalidEndpoint))?;
    let client = discovery::client(hub, &mirror.upstream_endpoint, mirror.token_ref.as_deref())
        .map_err(CompareError::Upstream)?;
    let sha = client
        .default_tip(kind, &upstream_id)
        .await
        .map_err(|err| CompareError::Upstream(err.into()))?;
    let sha = upstream_sha.insert(sha);
    let Some(published) = mirror.last_upstream_sha.as_deref() else {
        return Ok(Comparison::NotPublished);
    };
    if published.eq_ignore_ascii_case(sha) {
        return Ok(Comparison::Unchanged);
    }

    let Some(repo) = hub
        .db
        .repo_by_id(&mirror.repo_id)
        .await
        .map_err(CompareError::Database)?
    else {
        return Ok(Comparison::PublishedTreeUnavailable);
    };
    let Ok(git) = hub.open_git(&repo) else {
        return Ok(Comparison::PublishedTreeUnavailable);
    };
    let Ok(entries) = git.list_tree(published, "", true).await else {
        return Ok(Comparison::PublishedTreeUnavailable);
    };
    let local = entries
        .into_iter()
        .filter(|entry| entry.kind == EntryKind::File)
        .map(|entry| (entry.path, entry.blob_oid))
        .collect();

    let files = client
        .files_at_commit(kind, &upstream_id, sha)
        .await
        .map_err(|err| CompareError::Upstream(err.into()))?;
    let mut remote = BTreeMap::new();
    for file in files {
        let oid = file
            .blob_id
            .ok_or(CompareError::Upstream(Unavailable::InvalidMetadata))?;
        if remote.insert(file.rfilename, oid).is_some() {
            return Err(CompareError::Upstream(Unavailable::InvalidMetadata));
        }
    }
    Ok(Comparison::Updated(diff(local, remote)))
}

fn diff(local: BTreeMap<String, String>, remote: BTreeMap<String, String>) -> Changes {
    let mut result = Changes::default();
    for (path, oid) in &remote {
        match local.get(path) {
            None => result.added.push(path.clone()),
            Some(previous) if !oid.eq_ignore_ascii_case(previous) => {
                result.changed.push(path.clone());
            }
            Some(_) => {}
        }
    }
    for path in local.into_keys() {
        if !remote.contains_key(&path) {
            result.removed.push(path);
        }
    }
    result
}
