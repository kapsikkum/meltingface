//! `melt fsck|gc|backup|restore` — read-only storage tooling.
//!
//! `fsck` and `gc` never write: the service opens SQLite read-only and the blob
//! store without creating directories. `gc` reports safe candidates and has no
//! delete flag at all. `backup`/`restore` operate offline and are documented in
//! `docs/storage.md`.

use std::path::PathBuf;

use anyhow::Context;
use clap::Args;
use meltingface_core::Config;
use meltingface_service::backup;
use meltingface_service::maintenance::{self, FsckOptions, GcOptions, HashVerify};

/// `melt fsck`
#[derive(Debug, Args)]
pub struct FsckArgs {
    /// Server TOML, to detect a configured remote store.
    #[arg(long, env = "MELT_CONFIG")]
    config: Option<PathBuf>,
    /// Data directory of the target server.
    #[arg(long)]
    data_dir: PathBuf,
    /// Override the database URL (defaults to `{data_dir}/meltingface.db`).
    #[arg(long)]
    db_url: Option<String>,
    /// Blob content verification: `none`, `sample`, or `all`.
    #[arg(long, value_parser = ["none", "sample", "all"], default_value = "sample")]
    verify: String,
    /// Number of blobs to hash with `--verify sample`.
    #[arg(long, default_value_t = maintenance::DEFAULT_SAMPLE)]
    sample: usize,
    /// Print the report as JSON.
    #[arg(long)]
    json: bool,
}

/// `melt gc`
#[derive(Debug, Args)]
pub struct GcArgs {
    /// Server TOML, to detect a configured remote store.
    #[arg(long, env = "MELT_CONFIG")]
    config: Option<PathBuf>,
    /// Confirm all servers, workers, import and admin processes are stopped.
    #[arg(long, required = true, action = clap::ArgAction::SetTrue)]
    offline: bool,
    /// Explicitly select dry-run mode (the only available mode).
    #[arg(long)]
    dry_run: bool,
    /// Data directory of the target server.
    #[arg(long)]
    data_dir: PathBuf,
    /// Override the database URL (defaults to `{data_dir}/meltingface.db`).
    #[arg(long)]
    db_url: Option<String>,
    /// Retention window for unreferenced blobs and Xet staging, in hours.
    #[arg(long, default_value_t = 24, value_parser = clap::value_parser!(i64).range(24..))]
    grace_hours: i64,
    /// Print the report as JSON.
    #[arg(long)]
    json: bool,
}

/// `melt backup`
#[derive(Debug, Args)]
pub struct BackupArgs {
    /// Server TOML, to detect custom database/secret paths.
    #[arg(long, env = "MELT_CONFIG")]
    config: Option<PathBuf>,
    /// Data directory to snapshot. The server must be stopped.
    #[arg(long)]
    data_dir: PathBuf,
    /// Non-existent destination directory with an existing parent.
    #[arg(long = "to")]
    to: PathBuf,
    /// Print the manifest as JSON.
    #[arg(long)]
    json: bool,
}

/// `melt restore`
#[derive(Debug, Args)]
pub struct RestoreArgs {
    /// Target server TOML, to detect a configured remote store.
    #[arg(long, env = "MELT_CONFIG")]
    config: Option<PathBuf>,
    /// Snapshot directory made by `melt backup`.
    #[arg(long = "from")]
    from: PathBuf,
    /// Non-existent target data directory with an existing parent.
    #[arg(long)]
    data_dir: PathBuf,
    /// Skip comparing blob hashes to their filenames; still verify all bytes.
    #[arg(long)]
    quick: bool,
    /// Print the report as JSON.
    #[arg(long)]
    json: bool,
}

fn config(
    path: Option<&std::path::Path>,
    data_dir: PathBuf,
    db_url: Option<String>,
) -> anyhow::Result<Config> {
    let mut config =
        Config::load(path).map_err(|err| anyhow::anyhow!("loading configuration: {err}"))?;
    config.data_dir = data_dir;
    if let Some(db_url) = db_url {
        config.db_url = Some(db_url);
    }
    Ok(config)
}

/// Run a `melt fsck` command, including the non-zero exit on errors.
pub async fn fsck(args: FsckArgs) -> anyhow::Result<()> {
    let cfg = config(args.config.as_deref(), args.data_dir, args.db_url)?;
    let verify = match args.verify.as_str() {
        "none" => HashVerify::None,
        "all" => HashVerify::All,
        _ => HashVerify::Sample(args.sample.max(1)),
    };
    let report = maintenance::fsck(&cfg, &FsckOptions { verify })
        .await
        .context("running fsck")?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        println!(
            "fsck {}: {} error(s), {} warning(s) [{}]",
            report.data_dir,
            report.errors,
            report.warnings,
            if report.is_ok() { "ok" } else { "FAILED" }
        );
        println!(
            "  repositories: {} in database, {} git dirs, {} missing, {} orphan",
            report.repositories.in_database,
            report.repositories.git_directories,
            report.repositories.missing_git_directories,
            report.repositories.orphan_git_directories
        );
        println!(
            "  refs: {} scanned over {} commit(s), {} uncertain, {} unreadable, {} truncated",
            report.refs.scanned,
            report.refs.commits,
            report.refs.uncertain,
            report.refs.unreadable,
            report.refs.truncated
        );
        println!(
            "  pointers: {} unique, {} present, {} missing, {} filtered, {} not mirrored, {} unrecorded",
            report.pointers.unique,
            report.pointers.present,
            report.pointers.missing,
            report.pointers.filtered,
            report.pointers.not_mirrored,
            report.pointers.unrecorded
        );
        println!(
            "  blobs: {} files ({} bytes), {} rows, {} hashed, {} size mismatch(es), {} hash mismatch(es)",
            report.blobs.files,
            report.blobs.bytes,
            report.blobs.database_rows,
            report.blobs.hash_checked,
            report.blobs.size_mismatches,
            report.blobs.hash_mismatches
        );
        for issue in &report.issues {
            println!(
                "  {:?} {} {}{}{}: {}",
                issue.severity,
                issue.code,
                issue.repo.as_deref().unwrap_or("-"),
                issue
                    .path
                    .as_deref()
                    .map(|path| format!(" {path}"))
                    .unwrap_or_default(),
                issue
                    .oid
                    .as_deref()
                    .map(|oid| format!(" {oid}"))
                    .unwrap_or_default(),
                issue.detail
            );
        }
    }
    if !report.is_ok() {
        anyhow::bail!(
            "fsck found {} error(s); the data directory is not consistent",
            report.errors
        );
    }
    Ok(())
}

/// Run a `melt gc` dry-run report. It never deletes.
pub async fn gc(args: GcArgs) -> anyhow::Result<()> {
    anyhow::ensure!(args.offline, "all storage writers must be stopped");
    let cfg = config(args.config.as_deref(), args.data_dir, args.db_url)?;
    let options = GcOptions {
        grace_secs: args.grace_hours.saturating_mul(60 * 60).max(0),
    };
    let report = maintenance::gc_report(&cfg, &options)
        .await
        .context("running gc")?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(());
    }
    println!(
        "gc dry run (nothing deleted): {} — {} after {}s retention",
        report.data_dir,
        if report.safe { "SAFE" } else { "NOT SAFE" },
        report.grace_secs
    );
    if !report.blockers.is_empty() {
        println!("  blockers:");
        for blocker in &report.blockers {
            println!(
                "    {} {}: {}",
                blocker.code,
                blocker.repo.as_deref().unwrap_or("-"),
                blocker.detail
            );
        }
    }
    println!(
        "  active jobs: {}",
        if report.active_jobs.is_empty() {
            "none".to_owned()
        } else {
            report
                .active_jobs
                .iter()
                .map(|job| format!("#{} {} {}", job.id, job.kind, job.state))
                .collect::<Vec<_>>()
                .join(", ")
        }
    );
    println!(
        "  safe LFS candidates: {} ({} bytes)",
        report.lfs_candidates.len(),
        report.lfs_candidate_bytes
    );
    for candidate in &report.lfs_candidates {
        println!(
            "    {} {} bytes, {}s old, {}",
            candidate.oid, candidate.size, candidate.age_secs, candidate.reason
        );
    }
    if !report.deferred_lfs.is_empty() {
        println!(
            "  deferred LFS candidates: {} ({} bytes; blocked)",
            report.deferred_lfs.len(),
            report.deferred_lfs_bytes
        );
    }
    println!(
        "  safe Xet staging files: {} ({} bytes)",
        report.xet_staging.len(),
        report.xet_staging_bytes
    );
    for candidate in &report.xet_staging {
        println!(
            "    {} {} bytes, {}s old",
            candidate.path, candidate.bytes, candidate.age_secs
        );
    }
    if !report.deferred_xet_staging.is_empty() {
        println!(
            "  deferred Xet staging files: {} ({} bytes; blocked)",
            report.deferred_xet_staging.len(),
            report.deferred_xet_staging_bytes
        );
    }
    println!(
        "  kept: {} database refs, {} git refs, {} grants, {} young, {} unknown age",
        report.skipped.referenced_database,
        report.skipped.referenced_git,
        report.skipped.upload_grants,
        report.skipped.young,
        report.skipped.unknown_age
    );
    for note in &report.notes {
        println!("  note: {note}");
    }
    Ok(())
}

/// Run `melt backup` against a stopped server.
pub async fn backup(args: BackupArgs) -> anyhow::Result<()> {
    if let Some(path) = &args.config {
        anyhow::ensure!(
            path.is_file(),
            "configuration file {} does not exist",
            path.display()
        );
    }
    let config = Config::load(args.config.as_deref())
        .map_err(|err| anyhow::anyhow!("loading configuration: {err}"))?;
    meltingface_service::storage_backend::require_local(&args.data_dir, Some(&config))?;
    anyhow::ensure!(
        config.db_url.is_none() && config.secret_key_file.is_none(),
        "backup requires the default database and secret paths; see docs/storage.md"
    );
    let manifest = backup::backup_data_dir(&args.data_dir, &args.to)
        .await
        .context("backing up the data directory")?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&manifest)?);
        return Ok(());
    }
    println!(
        "backup {} -> {}",
        manifest.source_data_dir,
        args.to.display()
    );
    println!(
        "  database: {} bytes, sha256 {}",
        manifest.db_bytes, manifest.db_sha256
    );
    println!("  secret: included");
    for (area, stats) in &manifest.areas {
        println!(
            "  {area}: {} file(s), {} bytes, digest {}",
            stats.files, stats.bytes, stats.digest
        );
    }
    Ok(())
}

/// Run `melt restore` into an empty directory, then verify the snapshot.
pub async fn restore(args: RestoreArgs) -> anyhow::Result<()> {
    let cfg = config(args.config.as_deref(), args.data_dir, None)?;
    meltingface_service::storage_backend::require_local(&cfg.data_dir, Some(&cfg))?;
    let report = backup::restore_data_dir(&args.from, &cfg.data_dir, !args.quick)
        .await
        .context("restoring the data directory")?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(());
    }
    println!("restored {} -> {}", args.from.display(), report.data_dir);
    println!(
        "  snapshot from {}: database {} (integrity {}), secret {}",
        report.backup_created_at,
        if report.db_verified {
            "verified"
        } else {
            "UNVERIFIED"
        },
        report.db_integrity,
        if report.secret_verified {
            "verified"
        } else {
            "absent"
        }
    );
    for (area, files) in &report.areas {
        println!("  {area}: {files} file(s)");
    }
    println!(
        "  blobs: {} ({} hash-verified)",
        if report.blob_contents_checked {
            format!("{} verified", report.blobs_verified)
        } else {
            "not content-checked (--quick)".to_owned()
        },
        report.blobs_verified
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;
    use crate::{Cli, Command};

    #[test]
    fn parses_fsck() {
        let cli = Cli::try_parse_from([
            "melt",
            "fsck",
            "--data-dir",
            "/srv/melt",
            "--verify",
            "all",
            "--json",
        ])
        .expect("parse fsck");
        let Command::Fsck(args) = cli.command else {
            panic!("expected fsck");
        };
        assert_eq!(args.data_dir, PathBuf::from("/srv/melt"));
        assert_eq!(args.verify, "all");
        assert!(args.json);
    }

    #[test]
    fn parses_gc() {
        let cli = Cli::try_parse_from([
            "melt",
            "gc",
            "--data-dir",
            "/srv/melt",
            "--grace-hours",
            "48",
            "--offline",
            "--dry-run",
        ])
        .expect("parse gc");
        let Command::Gc(args) = cli.command else {
            panic!("expected gc");
        };
        assert_eq!(args.grace_hours, 48);
    }

    #[test]
    fn parses_backup_and_restore() {
        let cli = Cli::try_parse_from([
            "melt",
            "backup",
            "--data-dir",
            "/srv/melt",
            "--to",
            "/backup/snap",
        ])
        .expect("parse backup");
        assert!(matches!(cli.command, Command::Backup(_)));

        let cli = Cli::try_parse_from([
            "melt",
            "restore",
            "--from",
            "/backup/snap",
            "--data-dir",
            "/srv/melt-restored",
            "--quick",
        ])
        .expect("parse restore");
        let Command::Restore(args) = cli.command else {
            panic!("expected restore");
        };
        assert!(args.quick);
    }
}
