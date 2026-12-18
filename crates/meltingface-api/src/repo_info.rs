//! `repo_info`: `GET /api/{models,datasets}/{repo}[/revision/{rev}]`.
//!
//! huggingface_hub only *requires* `id` and `sha`, but `snapshot_download`
//! asserts `sha`, 0.x builds its whole file list from `siblings`, and
//! `revision_exists` depends on `RevisionNotFound`. Everything else here is the
//! cheap metadata the clients read when present (plan §4.1, api-compat §2).

use axum::response::{IntoResponse, Response};
use axum::Json;
use meltingface_auth::{Action, Actor};
use meltingface_core::{HfError, RepoId, RepoType, Revision};
use meltingface_db::Repo;
use meltingface_git::{EntryKind, TreeEntry};

use crate::error::ApiError;
use crate::state::AppState;
use crate::util::{iso8601, query_pairs, query_value, truthy};

/// Build the `ModelInfo`/`DatasetInfo` JSON object.
pub fn repo_info_json(
    repo: &Repo,
    sha: &str,
    entries: &[TreeEntry],
    blobs: bool,
) -> serde_json::Value {
    let mut map = serde_json::Map::new();
    let full_id = repo.full_id();
    map.insert("id".into(), full_id.clone().into());
    if repo.kind() == RepoType::Model {
        map.insert("modelId".into(), full_id.into());
    }
    map.insert("sha".into(), sha.into());
    map.insert("private".into(), repo.private.into());
    map.insert(
        "gated".into(),
        if repo.gated {
            serde_json::Value::String("auto".into())
        } else {
            serde_json::Value::Bool(false)
        },
    );
    map.insert("disabled".into(), repo.disabled.into());
    map.insert("createdAt".into(), iso8601(repo.created_at).into());
    map.insert("lastModified".into(), iso8601(repo.updated_at).into());
    if let Some(author) = repo.namespace.as_deref().filter(|ns| !ns.is_empty()) {
        map.insert("author".into(), author.into());
    }
    map.insert("downloads".into(), repo.downloads.into());
    map.insert("likes".into(), repo.likes.into());
    map.insert("tags".into(), repo.tag_list().into());
    if let Some(card) = repo.card_json() {
        map.insert("cardData".into(), card);
    }
    if let Some(tag) = &repo.pipeline_tag {
        map.insert("pipeline_tag".into(), tag.as_str().into());
    }
    if let Some(name) = &repo.library_name {
        map.insert("library_name".into(), name.as_str().into());
    }

    let siblings: Vec<serde_json::Value> = entries
        .iter()
        .filter(|entry| entry.kind == EntryKind::File)
        .map(|entry| {
            let mut sibling = serde_json::Map::new();
            sibling.insert("rfilename".into(), entry.path.as_str().into());
            if blobs {
                let pointer = entry.lfs.as_ref();
                let size = pointer.map_or(entry.size, |pointer| pointer.size());
                sibling.insert("size".into(), size.into());
                sibling.insert("blobId".into(), entry.blob_oid.as_str().into());
                if let Some(pointer) = pointer {
                    sibling.insert(
                        "lfs".into(),
                        serde_json::json!({
                            "sha256": pointer.oid().as_str(),
                            "size": pointer.size(),
                            "pointerSize": entry.size,
                        }),
                    );
                }
            }
            serde_json::Value::Object(sibling)
        })
        .collect();
    map.insert("siblings".into(), serde_json::Value::Array(siblings));

    serde_json::Value::Object(map)
}

/// Handle `repo_info`; failures become [`ApiError`] responses.
pub async fn handle(
    state: &AppState,
    actor: &Actor,
    repo_type: RepoType,
    id: &RepoId,
    revision: Option<&Revision>,
    query: Option<&str>,
) -> Response {
    match info(state, actor, repo_type, id, revision, query).await {
        Ok(response) => response,
        Err(error) => error.into_response(),
    }
}

async fn info(
    state: &AppState,
    actor: &Actor,
    repo_type: RepoType,
    id: &RepoId,
    revision: Option<&Revision>,
    query: Option<&str>,
) -> Result<Response, ApiError> {
    let repo = state
        .hub
        .find_repo(repo_type, id)
        .await
        .map_err(ApiError::from)?
        .ok_or_else(|| ApiError::new(HfError::repo_not_found(actor.is_anonymous())))?;
    state
        .hub
        .authorize(actor, &repo, Action::Read)
        .await
        .map_err(ApiError::from)?;

    let git = state.hub.open_git(&repo).map_err(ApiError::from)?;
    let rev = revision
        .map(Revision::as_str)
        .unwrap_or(repo.default_branch.as_str());
    let resolved = match git.resolve_rev(rev).await {
        Ok(r) => r,
        Err(meltingface_core::HfError::RevisionNotFound)
            if revision.is_none() && git.list_refs().await?.branches.is_empty() =>
        {
            let mut info = repo_info_json(&repo, "", &[], false);
            info["sha"] = serde_json::Value::Null;
            return Ok(Json(info).into_response());
        }
        Err(e) => return Err(e.into()),
    };
    let entries = git
        .list_tree(&resolved.commit, "", true)
        .await
        .map_err(ApiError::from)?;

    let pairs = query_pairs(query);
    let blobs = query_value(&pairs, "blobs").is_some_and(truthy)
        || query_value(&pairs, "files_metadata").is_some_and(truthy);

    Ok(Json(repo_info_json(&repo, &resolved.commit, &entries, blobs)).into_response())
}

#[cfg(test)]
mod tests {
    use super::*;
    use meltingface_store::{LfsPointer, Oid};

    fn repo() -> Repo {
        Repo {
            id: "11111111-1111-1111-1111-111111111111".into(),
            repo_type: "model".into(),
            namespace: Some("acme".into()),
            name: "tiny-model".into(),
            private: false,
            gated: false,
            disabled: false,
            created_at: 0,
            updated_at: 1_767_225_600,
            default_branch: "main".into(),
            mirror_id: None,
            card_data: Some(r#"{"license":"mit"}"#.into()),
            tags: r#"["test","meltingface"]"#.into(),
            pipeline_tag: Some("text-classification".into()),
            library_name: Some("transformers".into()),
            downloads: 3,
            likes: 1,
        }
    }

    fn entry(path: &str, size: u64, lfs: bool) -> TreeEntry {
        TreeEntry {
            path: path.into(),
            kind: EntryKind::File,
            blob_oid: "b".repeat(40),
            size,
            lfs: lfs.then(|| LfsPointer::new(Oid::from_hex("a".repeat(64)).expect("oid"), size)),
        }
    }

    #[test]
    fn shape_without_blobs() {
        let entries = vec![
            entry("config.json", 42, false),
            TreeEntry {
                path: "dir".into(),
                kind: EntryKind::Directory,
                blob_oid: "c".repeat(40),
                size: 0,
                lfs: None,
            },
        ];
        let value = repo_info_json(&repo(), &"d".repeat(40), &entries, false);
        assert_eq!(value["id"], "acme/tiny-model");
        assert_eq!(value["modelId"], "acme/tiny-model");
        assert_eq!(value["sha"], "d".repeat(40));
        assert_eq!(value["private"], false);
        assert_eq!(value["gated"], false);
        assert_eq!(value["disabled"], false);
        assert_eq!(value["author"], "acme");
        assert_eq!(value["tags"][1], "meltingface");
        assert_eq!(value["cardData"]["license"], "mit");
        assert_eq!(value["pipeline_tag"], "text-classification");
        assert_eq!(value["library_name"], "transformers");
        assert_eq!(value["createdAt"], "1970-01-01T00:00:00.000Z");
        assert_eq!(value["lastModified"], "2026-01-01T00:00:00.000Z");
        let siblings = value["siblings"].as_array().expect("siblings");
        assert_eq!(siblings.len(), 1);
        assert_eq!(siblings[0]["rfilename"], "config.json");
        assert!(siblings[0].get("size").is_none());
    }

    #[test]
    fn shape_with_blobs() {
        let entries = vec![entry("model.safetensors", 3_000_000, true)];
        let value = repo_info_json(&repo(), &"d".repeat(40), &entries, true);
        let sibling = &value["siblings"][0];
        assert_eq!(sibling["rfilename"], "model.safetensors");
        assert_eq!(sibling["size"], 3_000_000);
        assert_eq!(sibling["blobId"], "b".repeat(40));
        assert_eq!(sibling["lfs"]["sha256"], "a".repeat(64));
        assert_eq!(sibling["lfs"]["size"], 3_000_000);
        assert_eq!(sibling["lfs"]["pointerSize"], 3_000_000);
    }

    #[test]
    fn legacy_and_gated() {
        let mut repo = repo();
        repo.namespace = None;
        repo.gated = true;
        repo.repo_type = "dataset".into();
        let value = repo_info_json(&repo, &"d".repeat(40), &[], false);
        assert_eq!(value["id"], "tiny-model");
        assert!(value.get("modelId").is_none());
        assert_eq!(value["gated"], "auto");
        assert!(value.get("author").is_none());
    }
}
