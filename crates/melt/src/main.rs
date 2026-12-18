//! `melt` — meltingface command line and server entry point.

mod mirror_cmd;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use anyhow::Context;
use clap::{Args, Parser, Subcommand};
use meltingface_api::AppState;
use meltingface_auth::AuthConfig;
use meltingface_core::{Config, RepoId, RepoType};
use meltingface_service::jobs::BackgroundTasks;
use meltingface_service::mirror::MirrorSyncOptions;
use meltingface_service::Hub;
use tower_http::request_id::{MakeRequestUuid, PropagateRequestIdLayer, SetRequestIdLayer};
use tower_http::trace::TraceLayer;
use tracing_subscriber::EnvFilter;

mod admin;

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
    /// Import an existing git+LFS repository.
    Import(ImportArgs),
    /// Administrative user, token, and organization commands.
    Admin(admin::AdminArgs),
    /// Manage upstream mirrors.
    Mirror(mirror_cmd::MirrorArgs),
    /// Git hook entry points invoked by `git receive-pack` (not for operators).
    #[command(hide = true)]
    Hook(HookArgs),
    /// Sweep unreferenced blobs.
    Gc,
    /// Verify blob hashes and pointers.
    Fsck,
}

#[derive(Debug, Args)]
struct HookArgs {
    #[command(subcommand)]
    command: HookCommand,
}

#[derive(Debug, Subcommand)]
enum HookCommand {
    /// Validate a push before `receive-pack` updates any reference.
    PreReceive,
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
    /// Path to the source git repository (working tree or bare).
    path: PathBuf,
}

fn parse_repo_id(value: &str) -> Result<RepoId, String> {
    RepoId::parse(value).map_err(|err| err.to_string())
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let result = if matches!(&cli.command, Command::Hook(_)) {
        // A hook only runs one check; don't start a worker thread per core.
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(anyhow::Error::from)
            .and_then(|runtime| runtime.block_on(run(cli)))
    } else {
        serve_cli(cli)
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err:#}");
            ExitCode::FAILURE
        }
    }
}

#[tokio::main]
async fn serve_cli(cli: Cli) -> anyhow::Result<()> {
    run(cli).await
}

async fn run(cli: Cli) -> anyhow::Result<()> {
    match cli.command {
        Command::Serve(args) => serve(args).await,
        Command::Import(args) => import(args).await,
        Command::Admin(args) => admin::run(args).await,
        Command::Mirror(args) => mirror_cmd::run(args).await,
        Command::Hook(args) => match args.command {
            HookCommand::PreReceive => meltingface_service::push_check::pre_receive().await,
        },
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

    // Opening the hub creates the data layout and runs migrations.
    let hub = Arc::new(
        Hub::open(&config)
            .await
            .context("opening the data directory")?,
    );
    let public_url = config
        .public_url
        .clone()
        .unwrap_or_else(|| format!("http://{}", config.listen));
    let push_hook = meltingface_service::push_check::PushHook::install(std::env::current_exe()?)
        .await
        .context("installing the pre-receive hook")?;
    let state = Arc::new(
        AppState::new(hub.clone(), public_url, AuthConfig::default()).with_push_hook(push_hook),
    );

    // Mirror workers and the scheduler run in this process: one node, one data
    // directory (plan §3.5). They are stopped with the HTTP server below.
    let mirror_options = MirrorSyncOptions::from_hub(&hub);
    let background = BackgroundTasks::spawn(
        hub,
        meltingface_service::jobs::DEFAULT_WORKERS,
        mirror_options,
    )
    .await;

    let app = meltingface_web::router(state)
        .await?
        // Propagate an inbound request id (or the one we generate) onto the
        // response; `X-Request-Id` is what `HfHubHTTPError.request_id` shows.
        .layer(PropagateRequestIdLayer::x_request_id())
        .layer(SetRequestIdLayer::x_request_id(MakeRequestUuid))
        .layer(TraceLayer::new_for_http());

    let listener = tokio::net::TcpListener::bind(config.listen)
        .await
        .with_context(|| format!("binding {}", config.listen))?;
    tracing::info!(
        listen = %config.listen,
        data_dir = %config.data_dir.display(),
        "meltingface listening"
    );
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown_signal())
    .await
    .context("serving HTTP")?;

    // Cancels the workers and the scheduler and waits for in-flight jobs to
    // notice, so leases are released instead of expiring.
    background.shutdown().await;
    Ok(())
}

async fn import(args: ImportArgs) -> anyhow::Result<()> {
    let repo_type = RepoType::parse(&args.repo_type)
        .ok_or_else(|| anyhow::anyhow!("invalid repository type {:?}", args.repo_type))?;

    // Import talks to the SQLite database directly (WAL keeps a concurrently
    // running `melt serve` safe); it never needs the HTTP listener.
    let mut config =
        Config::load(None).map_err(|err| anyhow::anyhow!("loading configuration: {err}"))?;
    config.data_dir = args.data_dir.clone();
    let hub = Hub::open(&config)
        .await
        .context("opening the data directory")?;

    let repo = hub
        .import_repo(repo_type, &args.as_repo, &args.path)
        .await
        .with_context(|| format!("importing {} as {}", args.path.display(), args.as_repo))?;

    println!(
        "imported {} as {} ({})",
        args.path.display(),
        repo.full_id(),
        repo.repo_type
    );
    Ok(())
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
        for name in ["gc", "fsck"] {
            Cli::try_parse_from(["melt", name]).expect("parse stub");
        }
    }

    #[test]
    fn parses_admin_flags() {
        let cli = Cli::try_parse_from([
            "melt",
            "admin",
            "user",
            "add",
            "--data-dir",
            "/srv/melt",
            "--username",
            "alice",
            "--password",
            "hunter2",
        ])
        .expect("parse admin");
        assert!(matches!(cli.command, Command::Admin(_)));
    }
}
