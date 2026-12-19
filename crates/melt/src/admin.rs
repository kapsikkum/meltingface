//! `melt admin`: users, access tokens, and organizations.
//!
//! Everything here talks to the data directory's SQLite database directly (WAL
//! keeps a concurrent `melt serve` safe), so the operator never needs a running
//! server or an existing admin account.
//!
//! Contracts the compat harness relies on:
//!
//! * `melt admin user add --data-dir D --username U --password P [--admin]`
//!   exits non-zero with a message containing "exist" when the account is
//!   already there, so `start_env` can be run against a warm data dir.
//! * `melt admin token create --data-dir D --username U --name N --scope read|write`
//!   prints **only** the token on stdout (the plaintext is shown exactly once).

use std::path::{Path, PathBuf};

use anyhow::Context;
use clap::{Args, Subcommand};
use meltingface_core::{Config, HfError, RepoId};
use meltingface_service::users;
use meltingface_service::Hub;

/// `melt admin ...`
#[derive(Debug, Args)]
pub struct AdminArgs {
    /// The subcommand to run.
    #[command(subcommand)]
    command: AdminCommand,
}

#[derive(Debug, Subcommand)]
enum AdminCommand {
    /// Manage user accounts.
    User(UserArgs),
    /// Manage access tokens.
    Token(TokenArgs),
    /// Manage organizations and their members.
    Org(OrgArgs),
    /// Inspect or manage logical storage limits.
    Quota(QuotaArgs),
}

#[derive(Debug, Args)]
struct QuotaArgs {
    #[command(subcommand)]
    command: QuotaCommand,
}

#[derive(Debug, Subcommand)]
enum QuotaCommand {
    /// Show the limit, committed bytes, and outstanding reserved bytes.
    Inspect(QuotaTarget),
    /// Set a byte limit (zero allows no new positive-size objects).
    Set {
        #[command(flatten)]
        target: QuotaTarget,
        #[arg(long, value_parser = clap::value_parser!(i64).range(0..))]
        bytes: i64,
    },
    /// Remove the limit, returning the namespace to unlimited.
    Remove(QuotaTarget),
}

#[derive(Debug, Args)]
struct QuotaTarget {
    #[arg(long)]
    data_dir: PathBuf,
    /// User or organization name, or `-` for legacy single-segment repos.
    #[arg(long)]
    namespace: String,
}

#[derive(Debug, Args)]
struct UserArgs {
    /// What to do with users.
    #[command(subcommand)]
    command: UserCommand,
}

#[derive(Debug, Subcommand)]
enum UserCommand {
    /// Create an account (and its personal namespace).
    Add(UserAddArgs),
    /// List accounts.
    List(UserListArgs),
}

#[derive(Debug, Args)]
struct UserAddArgs {
    /// Data directory of the target server.
    #[arg(long)]
    data_dir: PathBuf,
    /// Account name; also the personal namespace.
    #[arg(long)]
    username: String,
    /// Initial password (hashed with argon2id).
    #[arg(long)]
    password: String,
    /// Optional e-mail address.
    #[arg(long)]
    email: Option<String>,
    /// Grant site administrator rights.
    #[arg(long)]
    admin: bool,
}

#[derive(Debug, Args)]
struct UserListArgs {
    /// Data directory of the target server.
    #[arg(long)]
    data_dir: PathBuf,
}

#[derive(Debug, Args)]
struct TokenArgs {
    /// What to do with tokens.
    #[command(subcommand)]
    command: TokenCommand,
}

#[derive(Debug, Subcommand)]
enum TokenCommand {
    /// Mint a token and print it (only shown once).
    Create(TokenCreateArgs),
    /// List a user's tokens by label.
    List(TokenListArgs),
    /// Revoke tokens by label.
    Revoke(TokenRevokeArgs),
}

#[derive(Debug, Args)]
struct TokenCreateArgs {
    /// Data directory of the target server.
    #[arg(long)]
    data_dir: PathBuf,
    /// Owning account.
    #[arg(long)]
    username: String,
    /// Label for the token, e.g. `cli`.
    #[arg(long)]
    name: String,
    /// Token scope.
    #[arg(long, value_parser = ["read", "write"])]
    scope: String,
}

#[derive(Debug, Args)]
struct TokenListArgs {
    /// Data directory of the target server.
    #[arg(long)]
    data_dir: PathBuf,
    /// Owning account.
    #[arg(long)]
    username: String,
}

#[derive(Debug, Args)]
struct TokenRevokeArgs {
    /// Data directory of the target server.
    #[arg(long)]
    data_dir: PathBuf,
    /// Owning account.
    #[arg(long)]
    username: String,
    /// Label of the token(s) to delete.
    #[arg(long)]
    name: String,
}

#[derive(Debug, Args)]
struct OrgArgs {
    /// What to do with organizations.
    #[command(subcommand)]
    command: OrgCommand,
}

#[derive(Debug, Subcommand)]
enum OrgCommand {
    /// Create an organization (and its namespace).
    Create(OrgCreateArgs),
    /// Add a member or change their role.
    AddMember(OrgAddMemberArgs),
}

#[derive(Debug, Args)]
struct OrgCreateArgs {
    /// Data directory of the target server.
    #[arg(long)]
    data_dir: PathBuf,
    /// Organization name; also its namespace.
    #[arg(long)]
    name: String,
}

#[derive(Debug, Args)]
struct OrgAddMemberArgs {
    /// Data directory of the target server.
    #[arg(long)]
    data_dir: PathBuf,
    /// Organization name.
    #[arg(long)]
    org: String,
    /// Account to add.
    #[arg(long)]
    username: String,
    /// Role inside the organization.
    #[arg(long, value_parser = ["read", "write", "admin"])]
    role: String,
}

/// Run an `admin` subcommand.
pub async fn run(args: AdminArgs) -> anyhow::Result<()> {
    let data_dir = match &args.command {
        AdminCommand::User(UserArgs { command }) => match command {
            UserCommand::Add(args) => &args.data_dir,
            UserCommand::List(args) => &args.data_dir,
        },
        AdminCommand::Token(TokenArgs { command }) => match command {
            TokenCommand::Create(args) => &args.data_dir,
            TokenCommand::List(args) => &args.data_dir,
            TokenCommand::Revoke(args) => &args.data_dir,
        },
        AdminCommand::Org(OrgArgs { command }) => match command {
            OrgCommand::Create(args) => &args.data_dir,
            OrgCommand::AddMember(args) => &args.data_dir,
        },
        AdminCommand::Quota(QuotaArgs { command }) => match command {
            QuotaCommand::Inspect(target)
            | QuotaCommand::Set { target, .. }
            | QuotaCommand::Remove(target) => &target.data_dir,
        },
    };
    let hub = open(data_dir).await?;
    let result = match args.command {
        AdminCommand::User(UserArgs { command }) => match command {
            UserCommand::Add(args) => add_user(&hub, args).await,
            UserCommand::List(_) => list_users(&hub).await,
        },
        AdminCommand::Token(TokenArgs { command }) => match command {
            TokenCommand::Create(args) => create_token(&hub, args).await,
            TokenCommand::List(args) => list_tokens(&hub, args).await,
            TokenCommand::Revoke(args) => revoke_token(&hub, args).await,
        },
        AdminCommand::Org(OrgArgs { command }) => match command {
            OrgCommand::Create(args) => create_org(&hub, args).await,
            OrgCommand::AddMember(args) => add_org_member(&hub, args).await,
        },
        AdminCommand::Quota(QuotaArgs { command }) => quota(&hub, command).await,
    };
    hub.db.close().await;
    result
}

async fn quota(hub: &Hub, command: QuotaCommand) -> anyhow::Result<()> {
    let (target, modification) = match command {
        QuotaCommand::Inspect(target) => (target, None),
        QuotaCommand::Set { target, bytes } => (target, Some(Some(bytes))),
        QuotaCommand::Remove(target) => (target, Some(None)),
    };
    let namespace = if target.namespace == "-" {
        None
    } else {
        RepoId::new(
            Some(target.namespace.clone()),
            "quota-validation".to_owned(),
        )?;
        Some(target.namespace.as_str())
    };
    if let Some(bytes) = modification {
        hub.db.set_quota_limit(namespace, bytes).await?;
    }
    let usage = hub.db.quota_usage(namespace).await?;
    let limit = usage
        .limit_bytes
        .map_or_else(|| "unlimited".to_owned(), |bytes| bytes.to_string());
    println!(
        "namespace={} limit_bytes={} used_bytes={} reserved_bytes={}",
        namespace.unwrap_or("-"),
        limit,
        usage.used_bytes,
        usage.reserved_bytes
    );
    Ok(())
}

/// Open the hub for `data_dir`, creating the layout and running migrations.
async fn open(data_dir: &Path) -> anyhow::Result<Hub> {
    let path = std::env::var_os("MELT_CONFIG").map(PathBuf::from);
    let mut config = Config::load(path.as_deref())
        .map_err(|err| anyhow::anyhow!("loading configuration: {err}"))?;
    config.data_dir = data_dir.to_owned();
    Hub::open(&config)
        .await
        .with_context(|| format!("opening the data directory {}", data_dir.display()))
}

/// `HfError` → `anyhow`, keeping the client-visible message.
fn hf(err: HfError) -> anyhow::Error {
    anyhow::anyhow!(err.message())
}

async fn add_user(hub: &Hub, args: UserAddArgs) -> anyhow::Result<()> {
    match users::create_user(
        hub,
        &args.username,
        args.email.as_deref(),
        &args.password,
        args.admin,
    )
    .await
    {
        Ok(user) => {
            println!(
                "created user {}{} (id {})",
                user.username,
                if user.is_admin { " [admin]" } else { "" },
                user.id
            );
            Ok(())
        }
        // The harness greps for "exist" to tolerate an idempotent re-run.
        Err(HfError::Conflict(message)) => Err(anyhow::anyhow!("user already exists: {message}")),
        Err(err) => Err(hf(err)),
    }
}

async fn list_users(hub: &Hub) -> anyhow::Result<()> {
    for user in users::list_users(hub).await.map_err(hf)? {
        let flags = if user.disabled {
            " [disabled]"
        } else if user.is_admin {
            " [admin]"
        } else {
            ""
        };
        println!(
            "{}\t{} id={}{}",
            user.username,
            user.email.as_deref().unwrap_or("-"),
            user.id,
            flags
        );
    }
    Ok(())
}

async fn create_token(hub: &Hub, args: TokenCreateArgs) -> anyhow::Result<()> {
    let token = users::create_token(hub, &args.username, &args.name, &args.scope)
        .await
        .map_err(hf)?;
    // Exactly one line, nothing else: the harness parses this as the token.
    println!("{token}");
    Ok(())
}

async fn list_tokens(hub: &Hub, args: TokenListArgs) -> anyhow::Result<()> {
    for token in users::list_tokens(hub, &args.username).await.map_err(hf)? {
        println!(
            "{}\t{}\tcreated={}\tlast_used={}",
            token.name,
            token.scope,
            token.created_at,
            token
                .last_used_at
                .map(|at| at.to_string())
                .unwrap_or_else(|| "-".to_owned())
        );
    }
    Ok(())
}

async fn revoke_token(hub: &Hub, args: TokenRevokeArgs) -> anyhow::Result<()> {
    let revoked = users::revoke_token(hub, &args.username, &args.name)
        .await
        .map_err(hf)?;
    if !revoked {
        // Same spelling as the duplicate-account path: operators grep for it.
        anyhow::bail!(
            "no token named {:?} exists for {}",
            args.name,
            args.username
        );
    }
    println!("revoked token {:?} of {}", args.name, args.username);
    Ok(())
}

async fn create_org(hub: &Hub, args: OrgCreateArgs) -> anyhow::Result<()> {
    match users::create_org(hub, &args.name).await {
        Ok(name) => {
            println!("created organization {name}");
            Ok(())
        }
        Err(HfError::Conflict(message)) => {
            Err(anyhow::anyhow!("organization already exists: {message}"))
        }
        Err(err) => Err(hf(err)),
    }
}

async fn add_org_member(hub: &Hub, args: OrgAddMemberArgs) -> anyhow::Result<()> {
    users::add_org_member(hub, &args.org, &args.username, &args.role)
        .await
        .map_err(hf)?;
    println!("{} is {} in {}", args.username, args.role, args.org);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(Debug, Parser)]
    #[command(name = "melt")]
    struct TestCli {
        #[command(subcommand)]
        command: TestCommand,
    }

    #[derive(Debug, Subcommand)]
    enum TestCommand {
        Admin(AdminArgs),
    }

    #[test]
    fn parses_harness_invocations() {
        let cli = TestCli::try_parse_from([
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
            "--admin",
        ])
        .expect("parse user add");
        match cli.command {
            TestCommand::Admin(AdminArgs {
                command:
                    AdminCommand::User(UserArgs {
                        command: UserCommand::Add(args),
                    }),
            }) => {
                assert_eq!(args.data_dir, PathBuf::from("/srv/melt"));
                assert_eq!(args.username, "alice");
                assert!(args.admin);
                assert_eq!(args.email, None);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = TestCli::try_parse_from([
            "melt",
            "admin",
            "token",
            "create",
            "--data-dir",
            "/srv/melt",
            "--username",
            "alice",
            "--name",
            "cli",
            "--scope",
            "write",
        ])
        .expect("parse token create");
        match cli.command {
            TestCommand::Admin(AdminArgs {
                command:
                    AdminCommand::Token(TokenArgs {
                        command: TokenCommand::Create(args),
                    }),
            }) => {
                assert_eq!(args.name, "cli");
                assert_eq!(args.scope, "write");
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = TestCli::try_parse_from([
            "melt",
            "admin",
            "org",
            "add-member",
            "--data-dir",
            "/srv/melt",
            "--org",
            "acme",
            "--username",
            "alice",
            "--role",
            "admin",
        ])
        .expect("parse org add-member");
        assert!(matches!(
            cli.command,
            TestCommand::Admin(AdminArgs {
                command: AdminCommand::Org(OrgArgs {
                    command: OrgCommand::AddMember(_)
                })
            })
        ));
    }

    #[test]
    fn rejects_unknown_scope() {
        assert!(TestCli::try_parse_from([
            "melt",
            "admin",
            "token",
            "create",
            "--data-dir",
            "/srv/melt",
            "--username",
            "alice",
            "--name",
            "cli",
            "--scope",
            "admin",
        ])
        .is_err());
    }
}
