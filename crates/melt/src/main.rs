//! `melt` — meltingface command line and server entry point.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::Context;
use axum::routing::get;
use axum::Router;
use clap::{Args, Parser, Subcommand};
use meltingface_core::{Config, RepoId, RepoType};
use tracing_subscriber::EnvFilter;

/// Exit code used by subcommands that are not implemented yet.
const NOT_IMPLEMENTED: u8 = 2;

#[derive(Debug, Parser)]
#[command(
    name = "melt",
    version,
    about = "Self-hosted Hugging Face compatible model hub"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Run the HTTP server.
    Serve(ServeArgs),
    /// Import an existing bare git+LFS repository.
    Import(ImportArgs),
    /// Administrative user, token, and organization commands.
    Admin,
    /// Manage upstream mirrors.
    Mirror,
    /// Sweep unreferenced blobs.
    Gc,
    /// Verify blob hashes and pointers.
    Fsck,
}

#[derive(Debug, Args)]
struct ServeArgs {
    /// Path to a TOML configuration file.
    #[arg(long, env = "MELT_CONFIG")]
    config: Option<PathBuf>,
    /// Override the data directory.
    #[arg(long)]
    data_dir: Option<PathBuf>,
    /// Override the listen address.
    #[arg(long)]
    listen: Option<SocketAddr>,
    /// Override the public base URL.
    #[arg(long)]
    public_url: Option<String>,
}

#[derive(Debug, Args)]
struct ImportArgs {
    /// Data directory of the target server.
    #[arg(long)]
    data_dir: PathBuf,
    /// Repository type to import as.
    #[arg(long = "type", value_parser = ["model", "dataset"])]
    repo_type: String,
    /// Repository id to create, e.g. `namespace/name` or `gpt2`.
    #[arg(long = "as", value_parser = parse_repo_id)]
    as_repo: RepoId,
    /// Path to the source bare repository.
    path: PathBuf,
}

fn parse_repo_id(value: &str) -> Result<RepoId, String> {
    RepoId::parse(value).map_err(|err| err.to_string())
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err:#}");
            ExitCode::FAILURE
        }
    }
}

#[tokio::main]
async fn run(cli: Cli) -> anyhow::Result<()> {
    match cli.command {
        Command::Serve(args) => serve(args).await,
        Command::Import(args) => import(args),
        Command::Admin => not_implemented("admin"),
        Command::Mirror => not_implemented("mirror"),
        Command::Gc => not_implemented("gc"),
        Command::Fsck => not_implemented("fsck"),
    }
}

async fn serve(args: ServeArgs) -> anyhow::Result<()> {
    let mut config = Config::load(args.config.as_deref())
        .map_err(|err| anyhow::anyhow!("loading configuration: {err}"))?;
    if let Some(data_dir) = args.data_dir {
        config.data_dir = data_dir;
    }
    if let Some(listen) = args.listen {
        config.listen = listen;
    }
    if let Some(public_url) = args.public_url {
        config.public_url = Some(public_url);
    }

    init_tracing();
    tokio::fs::create_dir_all(&config.data_dir)
        .await
        .with_context(|| format!("creating data directory {}", config.data_dir.display()))?;

    let app = Router::new().route("/healthz", get(healthz));
    let listener = tokio::net::TcpListener::bind(config.listen)
        .await
        .with_context(|| format!("binding {}", config.listen))?;
    tracing::info!(
        listen = %config.listen,
        data_dir = %config.data_dir.display(),
        "meltingface listening"
    );
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("serving HTTP")?;
    Ok(())
}

fn import(args: ImportArgs) -> anyhow::Result<()> {
    // Validate the requested values before reporting that the work is pending.
    let repo_type = RepoType::parse(&args.repo_type)
        .ok_or_else(|| anyhow::anyhow!("invalid repository type {:?}", args.repo_type))?;
    eprintln!(
        "not implemented: melt import {} {} from {} (data dir {})",
        repo_type,
        args.as_repo,
        args.path.display(),
        args.data_dir.display()
    );
    std::process::exit(i32::from(NOT_IMPLEMENTED));
}

fn not_implemented(name: &str) -> anyhow::Result<()> {
    eprintln!("not implemented: melt {name}");
    std::process::exit(i32::from(NOT_IMPLEMENTED));
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .try_init();
}

async fn healthz() -> &'static str {
    "ok"
}

async fn shutdown_signal() {
    if let Err(err) = tokio::signal::ctrl_c().await {
        tracing::error!(error = %err, "failed to install signal handler");
        std::future::pending::<()>().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_serve_flags() {
        let cli = Cli::try_parse_from([
            "melt",
            "serve",
            "--data-dir",
            "/srv/melt",
            "--listen",
            "0.0.0.0:8080",
            "--public-url",
            "https://hf.example.com",
        ])
        .expect("parse serve");
        match cli.command {
            Command::Serve(args) => {
                assert_eq!(args.data_dir, Some(PathBuf::from("/srv/melt")));
                assert_eq!(args.listen, Some("0.0.0.0:8080".parse().expect("addr")));
                assert_eq!(args.public_url.as_deref(), Some("https://hf.example.com"));
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn parses_import_flags() {
        let cli = Cli::try_parse_from([
            "melt",
            "import",
            "--data-dir",
            "/srv/melt",
            "--type",
            "dataset",
            "--as",
            "acme/data",
            "/srv/src/data.git",
        ])
        .expect("parse import");
        match cli.command {
            Command::Import(args) => {
                assert_eq!(args.repo_type, "dataset");
                assert_eq!(args.as_repo.to_string(), "acme/data");
                assert_eq!(args.path, PathBuf::from("/srv/src/data.git"));
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn rejects_bad_repo_id() {
        assert!(Cli::try_parse_from([
            "melt",
            "import",
            "--data-dir",
            "/srv/melt",
            "--type",
            "model",
            "--as",
            "../evil",
            "/srv/src/repo.git",
        ])
        .is_err());
    }

    #[test]
    fn stubs_parse() {
        for name in ["admin", "mirror", "gc", "fsck"] {
            Cli::try_parse_from(["melt", name]).expect("parse stub");
        }
    }
}
