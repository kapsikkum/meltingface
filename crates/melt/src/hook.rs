//! `melt hook …`: entry points `git` calls directly.
//!
//! These subcommands are not part of the operator CLI. `git receive-pack` runs
//! them through the server-owned hook directory installed by
//! `meltingface_service::push_check::install_push_hooks`, with the quarantine
//! object directory in the environment. They read the ref updates from stdin,
//! validate the pushed objects, and exit non-zero to make git discard the push.

use std::path::PathBuf;

use meltingface_service::push_check::{
    PushUpdate, PushValidator, DATA_DIR_ENV, DB_URL_ENV, REPO_ID_ENV, REPO_PATH_ENV,
};
use tokio::io::{AsyncBufReadExt as _, BufReader};

/// `melt hook pre-receive`: refuse a push before any reference moves.
pub async fn pre_receive() -> anyhow::Result<()> {
    let updates = read_updates().await?;
    if updates.is_empty() {
        return Ok(());
    }

    let repo_id = required_env(REPO_ID_ENV)?;
    let repo_path = PathBuf::from(required_env(REPO_PATH_ENV)?);
    let data_dir = PathBuf::from(required_env(DATA_DIR_ENV)?);
    let db_url = required_env(DB_URL_ENV)?;

    let validator = PushValidator::open(&data_dir, &db_url, &repo_id)
        .await
        .map_err(|err| anyhow::anyhow!("{err}"))?;
    validator
        .validate(&repo_path, &updates)
        .await
        .map_err(|err| anyhow::anyhow!("{err}"))?;
    Ok(())
}

/// Read `<old-oid> <new-oid> <ref-name>` lines from the hook's stdin.
async fn read_updates() -> anyhow::Result<Vec<PushUpdate>> {
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let mut updates = Vec::new();
    while let Some(line) = lines.next_line().await? {
        let line = line.trim_end_matches('\r');
        if line.is_empty() {
            continue;
        }
        let update = PushUpdate::parse_line(line)
            .map_err(|err| anyhow::anyhow!("malformed pre-receive input: {err}"))?;
        updates.push(update);
    }
    Ok(updates)
}

/// An environment variable the server sets for the hook.
fn required_env(name: &str) -> anyhow::Result<String> {
    match std::env::var(name) {
        Ok(value) if !value.is_empty() => Ok(value),
        _ => Err(anyhow::anyhow!(
            "{name} is not set; this hook only runs from `git receive-pack` started by meltingface"
        )),
    }
}
