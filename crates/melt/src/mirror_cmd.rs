//! `melt mirror` — create, inspect, sync, and remove upstream mirrors.
//!
//! Every subcommand talks to the database directly (SQLite in WAL mode keeps a
//! concurrently running `melt serve` safe); only `serve` runs the job workers.

use std::path::PathBuf;

use anyhow::Context;
use clap::{Args, Subcommand};
use meltingface_core::{Config, RepoId, RepoType};
use meltingface_service::{jobs, mirror, Hub};

/// `melt mirror ...`
#[derive(Debug, Args)]
pub struct MirrorArgs {
    #[command(subcommand)]
    command: MirrorCommand,
}

#[derive(Debug, Subcommand)]
enum MirrorCommand {
    /// Register an upstream mirror and queue the first sync.
    Add(Box<AddArgs>),
    /// List configured mirrors.
    List(ListArgs),
    /// Queue a sync (or run it inline with `--wait`).
    Sync(SyncArgs),
    /// Delete the mirror row, keeping the local repository.
    Remove(RemoveArgs),
    /// Show one mirror and its recent jobs.
    Status(StatusArgs),
}

/// Where the data lives; every subcommand needs it.
#[derive(Debug, Args)]
struct CommonArgs {
    /// Data directory of the target server.
    #[arg(long)]
    data_dir: PathBuf,
}

#[derive(Debug, Args)]
struct AddArgs {
    #[command(flatten)]
    common: CommonArgs,
    /// Upstream repository id, e.g. `hf-internal-testing/tiny-random-bert`.
    #[arg(value_parser = parse_repo_id)]
    upstream_repo: RepoId,
    /// Upstream repository type.
    #[arg(long = "type", value_parser = ["model", "dataset"], default_value = "model")]
    repo_type: String,
    /// Local repository id; defaults to the upstream id.
    #[arg(long = "as", value_parser = parse_repo_id)]
    local_id: Option<RepoId>,
    /// Include glob over repo-relative paths (repeatable).
    #[arg(long = "include", value_name = "GLOB")]
    include: Vec<String>,
    /// Exclude glob over repo-relative paths (repeatable).
    #[arg(long = "exclude", value_name = "GLOB")]
    exclude: Vec<String>,
    /// Revision to mirror (repeatable); defaults to the default branch.
    #[arg(long = "revision", value_name = "REV")]
    revisions: Vec<String>,
    /// Environment variable holding the upstream token (only the name is stored).
    #[arg(long = "token-env", value_name = "NAME")]
    token_env: Option<String>,
    /// Resync schedule, e.g. `6h`, `30m`, `1d`.
    #[arg(long, default_value = "6h")]
    schedule: String,
    /// Upstream endpoint URL (must be in the configured allowlist).
    #[arg(long, value_name = "URL")]
    endpoint: Option<String>,
}

#[derive(Debug, Args)]
struct ListArgs {
    #[command(flatten)]
    common: CommonArgs,
}

#[derive(Debug, Args)]
struct SyncArgs {
    #[command(flatten)]
    common: CommonArgs,
    /// Mirror id or local repository id (`ns/name`).
    reference: String,
    /// Repository type of the reference (only used for `ns/name`).
    #[arg(long = "type", value_parser = ["model", "dataset"], default_value = "model")]
    repo_type: String,
    /// Run the sync inline instead of queueing a job (no server needed).
    #[arg(long)]
    wait: bool,
}

#[derive(Debug, Args)]
struct RemoveArgs {
    #[command(flatten)]
    common: CommonArgs,
    /// Mirror id or local repository id (`ns/name`).
    reference: String,
    /// Repository type of the reference (only used for `ns/name`).
    #[arg(long = "type", value_parser = ["model", "dataset"], default_value = "model")]
    repo_type: String,
}

#[derive(Debug, Args)]
struct StatusArgs {
    #[command(flatten)]
    common: CommonArgs,
    /// Mirror id or local repository id (`ns/name`).
    reference: String,
    /// Repository type of the reference (only used for `ns/name`).
    #[arg(long = "type", value_parser = ["model", "dataset"], default_value = "model")]
    repo_type: String,
    /// How many recent jobs to show.
    #[arg(long, default_value_t = 5)]
    jobs: i64,
}

/// Run one `melt mirror` subcommand.
pub async fn run(args: MirrorArgs) -> anyhow::Result<()> {
    match args.command {
        MirrorCommand::Add(args) => add(*args).await,
        MirrorCommand::List(args) => list(args).await,
        MirrorCommand::Sync(args) => sync(args).await,
        MirrorCommand::Remove(args) => remove(args).await,
        MirrorCommand::Status(args) => status(args).await,
    }
}

async fn open(data_dir: PathBuf) -> anyhow::Result<Hub> {
    let path = std::env::var_os("MELT_CONFIG").map(PathBuf::from);
    let mut config = Config::load(path.as_deref())
        .map_err(|err| anyhow::anyhow!("loading configuration: {err}"))?;
    config.data_dir = data_dir;
    Hub::open(&config)
        .await
        .context("opening the data directory")
}

fn repo_type(value: &str) -> anyhow::Result<RepoType> {
    RepoType::parse(value).ok_or_else(|| anyhow::anyhow!("invalid repository type {value:?}"))
}

async fn add(args: AddArgs) -> anyhow::Result<()> {
    let hub = open(args.common.data_dir).await?;
    let request = mirror::MirrorAddRequest {
        upstream_repo: args.upstream_repo,
        upstream_type: repo_type(&args.repo_type)?,
        local_id: args.local_id,
        include: args.include,
        exclude: args.exclude,
        revisions: args.revisions,
        token_env: args.token_env,
        schedule: Some(args.schedule),
        endpoint: args.endpoint,
    };
    let created = mirror::mirror_add(&hub, &request)
        .await
        .context("creating the mirror")?;
    println!(
        "mirror {} created: {} -> {} (job {} queued)",
        created.mirror.id,
        created.mirror.upstream_repo,
        created.repo.full_id(),
        created.job_id
    );
    Ok(())
}

async fn list(args: ListArgs) -> anyhow::Result<()> {
    let hub = open(args.common.data_dir).await?;
    let mirrors = mirror::list_mirror_views(&hub)
        .await
        .context("listing mirrors")?;
    if mirrors.is_empty() {
        println!("no mirrors configured");
        return Ok(());
    }
    println!(
        "{:<4} {:<9} {:<30} {:<38} {:<7} {:<11} last sha",
        "id", "state", "upstream", "local", "sched", "last sync"
    );
    for view in mirrors {
        println!(
            "{:<4} {:<9} {:<30} {:<38} {:<7} {:<11} {}",
            view.id,
            view.state,
            view.upstream_repo,
            view.local_repo,
            view.schedule,
            view.last_sync_at
                .map(|at| at.to_string())
                .unwrap_or_else(|| "-".to_owned()),
            view.last_upstream_sha.clone().unwrap_or_default()
        );
    }
    Ok(())
}

async fn sync(args: SyncArgs) -> anyhow::Result<()> {
    let hub = open(args.common.data_dir).await?;
    let kind = repo_type(&args.repo_type)?;
    let view = mirror::find_mirror(&hub, &args.reference, kind)
        .await
        .context("resolving the mirror")?;
    let options = mirror::MirrorSyncOptions::from_hub(&hub);
    let job = jobs::enqueue_sync(&hub.db, view.id)
        .await
        .context("queueing the sync")?;
    if !args.wait {
        println!("mirror {} sync queued as job {}", view.id, job.id);
        return Ok(());
    }
    // `--wait` runs the *queued* job rather than starting a second sync, so the
    // command cannot leave a duplicate job behind and a concurrent worker either
    // wins the claim or picks the job up next.
    let owner = jobs::new_lease_owner();
    match hub
        .db
        .claim_job(
            Some(mirror::JOB_KIND),
            Some(job.id),
            &owner,
            jobs::LEASE_SECS,
        )
        .await
        .context("claiming the queued job")?
    {
        Some(job) => {
            let outcome = jobs::run_claimed_job(&hub, &job, &options, &owner)
                .await
                .context("running the sync")?;
            print_outcome(&outcome);
        }
        None => println!(
            "mirror {} sync job {} is already claimed by a worker",
            view.id, job.id
        ),
    }
    Ok(())
}

async fn remove(args: RemoveArgs) -> anyhow::Result<()> {
    let hub = open(args.common.data_dir).await?;
    let kind = repo_type(&args.repo_type)?;
    let view = mirror::find_mirror(&hub, &args.reference, kind)
        .await
        .context("resolving the mirror")?;
    let removed = mirror::remove_mirror(&hub, &args.reference, kind)
        .await
        .context("deleting the mirror")?;
    println!(
        "mirror {} ({}) {}",
        view.id,
        view.local_repo,
        if removed { "removed" } else { "not found" }
    );
    Ok(())
}

async fn status(args: StatusArgs) -> anyhow::Result<()> {
    let hub = open(args.common.data_dir).await?;
    let kind = repo_type(&args.repo_type)?;
    let view = mirror::find_mirror(&hub, &args.reference, kind)
        .await
        .context("resolving the mirror")?;
    println!("mirror {} ({})", view.id, view.local_repo);
    println!(
        "  upstream:   {} ({})",
        view.upstream_repo, view.upstream_type
    );
    println!("  endpoint:   {}", view.upstream_endpoint);
    println!("  state:      {}", view.state);
    println!("  schedule:   {}", view.schedule);
    println!(
        "  last sync:  {}",
        view.last_sync_at
            .map(|at| at.to_string())
            .unwrap_or_else(|| "never".to_owned())
    );
    println!(
        "  last sha:   {}",
        view.last_upstream_sha.as_deref().unwrap_or("-")
    );
    println!(
        "  revisions:  {}",
        if view.revisions.is_empty() {
            "-".to_owned()
        } else {
            view.revisions.join(", ")
        }
    );
    println!(
        "  include:    {}",
        if view.include.is_empty() {
            "*".to_owned()
        } else {
            view.include.join(", ")
        }
    );
    println!(
        "  exclude:    {}",
        if view.exclude.is_empty() {
            "-".to_owned()
        } else {
            view.exclude.join(", ")
        }
    );
    if let Some(name) = &view.token_env {
        println!("  token env:  {name}");
    }
    let jobs = jobs::job_views_for_mirror(&hub, view.id, args.jobs)
        .await
        .context("loading jobs")?;
    if jobs.is_empty() {
        println!("  jobs:       none");
        return Ok(());
    }
    println!("  jobs:");
    for job in jobs {
        println!(
            "    job {:<4} {:<8} attempt {}/{} {}/{} files  {}",
            job.id,
            job.state,
            job.attempts,
            job.max_attempts,
            job.files_done,
            job.files_total,
            job.error.unwrap_or_default()
        );
    }
    Ok(())
}

fn print_outcome(outcome: &mirror::SyncOutcome) {
    if outcome.skipped {
        println!("mirror {} already up to date", outcome.mirror_id);
        return;
    }
    for revision in &outcome.revisions {
        println!(
            "mirror {}: {} -> {}",
            outcome.mirror_id, revision.name, revision.sha
        );
    }
    println!(
        "mirror {}: {} object(s) downloaded ({} bytes), {} already present, {} path(s) filtered",
        outcome.mirror_id,
        outcome.objects_downloaded,
        outcome.bytes_downloaded,
        outcome.objects_present,
        outcome.paths_filtered
    );
}

fn parse_repo_id(value: &str) -> Result<RepoId, String> {
    RepoId::parse(value).map_err(|err| err.to_string())
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;
    use crate::{Cli, Command};

    #[test]
    fn parses_mirror_add() {
        let cli = Cli::try_parse_from([
            "melt",
            "mirror",
            "add",
            "--data-dir",
            "/srv/melt",
            "--type",
            "dataset",
            "--as",
            "local/tiny",
            "--include",
            "*.parquet",
            "--exclude",
            "*.lock",
            "--revision",
            "main",
            "--token-env",
            "HF_TOKEN",
            "--schedule",
            "1h",
            "--endpoint",
            "https://huggingface.co",
            "acme/tiny-data",
        ])
        .expect("parse mirror add");
        let Command::Mirror(args) = cli.command else {
            panic!("expected the mirror command");
        };
        let MirrorCommand::Add(args) = args.command else {
            panic!("expected the add subcommand");
        };
        assert_eq!(args.common.data_dir, PathBuf::from("/srv/melt"));
        assert_eq!(args.repo_type, "dataset");
        assert_eq!(args.upstream_repo.to_string(), "acme/tiny-data");
        assert_eq!(
            args.local_id.map(|id| id.to_string()),
            Some("local/tiny".to_owned())
        );
        assert_eq!(args.include, vec!["*.parquet".to_owned()]);
        assert_eq!(args.exclude, vec!["*.lock".to_owned()]);
        assert_eq!(args.revisions, vec!["main".to_owned()]);
        assert_eq!(args.token_env.as_deref(), Some("HF_TOKEN"));
        assert_eq!(args.schedule, "1h");
    }

    #[test]
    fn parses_mirror_sync_wait() {
        let cli = Cli::try_parse_from([
            "melt",
            "mirror",
            "sync",
            "--data-dir",
            "/srv/melt",
            "--wait",
            "acme/tiny",
        ])
        .expect("parse mirror sync");
        let Command::Mirror(args) = cli.command else {
            panic!("expected the mirror command");
        };
        let MirrorCommand::Sync(args) = args.command else {
            panic!("expected the sync subcommand");
        };
        assert!(args.wait);
        assert_eq!(args.reference, "acme/tiny");
    }

    #[test]
    fn rejects_a_bad_upstream_repo_id() {
        assert!(Cli::try_parse_from([
            "melt",
            "mirror",
            "add",
            "--data-dir",
            "/srv/melt",
            "../evil",
        ])
        .is_err());
    }
}
