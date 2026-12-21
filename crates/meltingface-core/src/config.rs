//! Process configuration: defaults, optional TOML file, `MELT_*` environment.

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};

use figment::providers::{Env, Format, Serialized, Toml};
use figment::Figment;
use serde::{Deserialize, Serialize};

/// Default listen address.
pub const DEFAULT_LISTEN: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8080);

/// Default upstream endpoint allowlist.
pub const DEFAULT_UPSTREAM_ALLOWLIST: &[&str] = &["https://huggingface.co"];

/// Free space every data-directory write path keeps by default (1 GiB).
pub const DEFAULT_STORAGE_RESERVE_BYTES: u64 = 1024 * 1024 * 1024;

/// Runtime configuration.
///
/// Load order (later wins): built-in defaults, TOML file, `MELT_`-prefixed
/// environment variables. CLI flags are applied on top by the binary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    /// Address to bind the HTTP server to.
    pub listen: SocketAddr,
    /// Public base URL used in generated links and `Link` headers.
    pub public_url: Option<String>,
    /// Root data directory (blobs, repos, tmp, default database).
    pub data_dir: PathBuf,
    /// File holding the HMAC secret for signed LFS upload URLs. Defaults to
    /// `{data_dir}/secret.key`, created on first use with mode `0600`.
    pub secret_key_file: Option<PathBuf>,
    /// Database URL. Defaults to a SQLite file inside `data_dir`.
    pub db_url: Option<String>,
    /// Whether self-service registration is enabled.
    pub allow_registration: bool,
    /// Exact TCP peer addresses allowed to supply a single `X-Real-IP` on login.
    pub trusted_login_proxies: Vec<IpAddr>,
    /// Upstream endpoints that mirrors may use.
    pub upstream_allowlist: Vec<String>,
    /// Optional token environment variable per exact configured endpoint URL.
    /// Applies to browser-created mirrors; the browser cannot select a variable.
    pub upstream_token_env: BTreeMap<String, String>,
    /// Maximum number of concurrent mirror downloads.
    pub mirror_concurrency: usize,
    /// Free space kept on the data filesystem by uploads and mirrors, in bytes.
    pub storage_reserve_bytes: u64,
    /// Optional private S3-compatible backend for LFS blobs only.
    pub lfs_s3: Option<S3Config>,
    /// Advertise native Xet downloads for verified, locally ingested files.
    pub xet_reads_enabled: bool,
    /// Serve the read-only MCP endpoint.
    pub mcp_enabled: bool,
    /// Exact HTTP(S) origins accepted if an MCP request includes `Origin`.
    pub mcp_allowed_origins: Vec<String>,
}

/// Non-secret S3 settings. Credentials are supplied separately to the process.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct S3Config {
    /// Existing private bucket.
    pub bucket: String,
    /// Signing region.
    pub region: String,
    /// Optional key namespace ahead of `blobs/sha256`.
    #[serde(default)]
    pub prefix: String,
    /// Custom HTTP(S) origin. Defaults to AWS.
    pub endpoint: Option<String>,
    /// Allow a plaintext custom endpoint, for isolated test environments only.
    #[serde(default)]
    pub allow_http: bool,
    /// Use bucket-as-host addressing instead of path style.
    #[serde(default)]
    pub virtual_hosted_style: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen: DEFAULT_LISTEN,
            public_url: None,
            data_dir: PathBuf::from("./data"),
            secret_key_file: None,
            db_url: None,
            allow_registration: false,
            trusted_login_proxies: Vec::new(),
            upstream_allowlist: DEFAULT_UPSTREAM_ALLOWLIST
                .iter()
                .map(|url| (*url).to_owned())
                .collect(),
            upstream_token_env: BTreeMap::new(),
            mirror_concurrency: 4,
            storage_reserve_bytes: DEFAULT_STORAGE_RESERVE_BYTES,
            lfs_s3: None,
            xet_reads_enabled: false,
            mcp_enabled: false,
            mcp_allowed_origins: Vec::new(),
        }
    }
}

impl Config {
    /// Load the configuration from built-in defaults, an optional TOML file,
    /// and `MELT_*` environment variables.
    pub fn load(path: Option<&Path>) -> Result<Self, Box<figment::Error>> {
        let mut figment = Figment::new().merge(Serialized::defaults(Self::default()));
        if let Some(path) = path {
            figment = figment.merge(Toml::file(path));
        }
        figment
            .merge(Env::prefixed("MELT_").split("__"))
            .extract()
            .map_err(Box::new)
    }

    /// Effective database URL, defaulting to SQLite in the data directory.
    pub fn database_url(&self) -> String {
        match &self.db_url {
            Some(url) => url.clone(),
            None => format!(
                "sqlite://{}",
                self.data_dir.join("meltingface.db").display()
            ),
        }
    }

    /// Path of the SQLite database, when the default is in effect.
    pub fn sqlite_path(&self) -> Option<PathBuf> {
        self.db_url
            .is_none()
            .then(|| self.data_dir.join("meltingface.db"))
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;

    #[test]
    fn defaults() {
        let cfg = Config::load(None).expect("defaults load");
        assert_eq!(cfg.listen.to_string(), "127.0.0.1:8080");
        assert_eq!(cfg.data_dir, PathBuf::from("./data"));
        assert!(!cfg.allow_registration);
        assert!(cfg.trusted_login_proxies.is_empty());
        assert_eq!(cfg.upstream_allowlist, vec!["https://huggingface.co"]);
        assert!(cfg.upstream_token_env.is_empty());
        assert_eq!(cfg.mirror_concurrency, 4);
        assert_eq!(cfg.storage_reserve_bytes, DEFAULT_STORAGE_RESERVE_BYTES);
        assert!(cfg.storage_reserve_bytes > 0);
        assert!(cfg.lfs_s3.is_none());
        assert!(!cfg.xet_reads_enabled);
        assert!(!cfg.mcp_enabled);
        assert!(cfg.mcp_allowed_origins.is_empty());
        assert_eq!(cfg.public_url, None);
        assert_eq!(
            cfg.database_url(),
            format!(
                "sqlite://{}",
                PathBuf::from("./data/meltingface.db").display()
            )
        );
        assert_eq!(
            cfg.sqlite_path(),
            Some(PathBuf::from("./data/meltingface.db"))
        );
    }

    #[test]
    fn toml_overrides_defaults() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        let mut file = std::fs::File::create(&path).expect("create config");
        writeln!(
            file,
            r#"
listen = "0.0.0.0:9000"
data_dir = "/srv/meltingface"
public_url = "https://hf.example.com"
allow_registration = true
trusted_login_proxies = ["127.0.0.1", "::1"]
mirror_concurrency = 16
storage_reserve_bytes = 1073741824
xet_reads_enabled = true
mcp_enabled = true
mcp_allowed_origins = ["https://hf.example.com"]
upstream_allowlist = ["https://huggingface.co", "https://hf.example.net"]

[upstream_token_env]
"https://huggingface.co" = "HF_TOKEN"
"#
        )
        .expect("write config");
        drop(file);

        let cfg = Config::load(Some(&path)).expect("load config");
        assert_eq!(cfg.listen.to_string(), "0.0.0.0:9000");
        assert_eq!(cfg.data_dir, PathBuf::from("/srv/meltingface"));
        assert_eq!(cfg.public_url.as_deref(), Some("https://hf.example.com"));
        assert!(cfg.allow_registration);
        assert_eq!(
            cfg.trusted_login_proxies,
            [
                "127.0.0.1".parse::<IpAddr>().unwrap(),
                "::1".parse().unwrap()
            ]
        );
        assert_eq!(cfg.mirror_concurrency, 16);
        assert_eq!(cfg.storage_reserve_bytes, 1_073_741_824);
        assert!(cfg.xet_reads_enabled);
        assert!(cfg.mcp_enabled);
        assert_eq!(cfg.mcp_allowed_origins, ["https://hf.example.com"]);
        assert_eq!(cfg.upstream_allowlist.len(), 2);
        assert_eq!(cfg.upstream_token_env["https://huggingface.co"], "HF_TOKEN");
        assert_eq!(
            cfg.database_url(),
            "sqlite:///srv/meltingface/meltingface.db"
        );
    }

    #[test]
    fn explicit_db_url_wins() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        std::fs::write(&path, "db_url = \"sqlite:///tmp/x.db\"\n").expect("write config");
        let cfg = Config::load(Some(&path)).expect("load config");
        assert_eq!(cfg.database_url(), "sqlite:///tmp/x.db");
        assert_eq!(cfg.sqlite_path(), None);
    }

    #[test]
    fn missing_file_is_ignored() {
        let cfg = Config::load(Some(Path::new("/nonexistent/meltingface.toml")))
            .expect("missing config file is not an error");
        assert_eq!(cfg, Config::default());
    }
}
