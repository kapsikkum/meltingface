# Deploying meltingface

meltingface ships a Nix flake with the `melt` package, a NixOS module
(`services.meltingface`), and an overlay. The module runs `melt serve` under
systemd with a generated `/etc/meltingface/config.toml`, an optional nginx
vhost, and a dedicated `meltingface` system user.

## Add the flake input

In the fleet flake (or any host flake) add the repository as an input:

```nix
{
  inputs.meltingface.url = "git+https://github.com/kapsikkum/meltingface";
  # While developing locally, point at the checkout instead:
  # inputs.meltingface.url = "path:/mnt/nvme-1tb/code/src/web/localhf";
}
```

The `path:` form uses the working directory without requiring a commit. If you
use a Git flake reference instead, stage new files before testing it locally.

Optional: the overlay installs the package as `pkgs.meltingface` (`pkgs.melt`
in nixpkgs is an unrelated MPD client, so the attribute is not reused):

```nix
{ inputs, pkgs, ... }:
{
  nixpkgs.overlays = [ inputs.meltingface.overlays.default ];
  environment.systemPackages = [ pkgs.meltingface ];
}
```

The module does not need the overlay; it builds the package from the flake
source by default.

## Enable the service

```nix
{ inputs, ... }:
{
  imports = [ inputs.meltingface.nixosModules.default ];

  services.meltingface = {
    enable = true;
    # Absolute external URL: it is what appears in hrefs and Link headers, and
    # it must match what clients send as HF_ENDPOINT.
    publicUrl = "https://hf.example.com";

    nginx = {
      enable = true;
      enableACME = true;          # Let's Encrypt via the host's ACME setup
      # hostName = "hf.example.com"; # defaults to the host part of publicUrl
    };
  };
}
```

`listen` stays on `127.0.0.1:8080` by default, so only nginx is exposed. Set
`openFirewall = true` (plus an `0.0.0.0` listen address) to serve plain HTTP
directly instead.

For ACME, configure the host's `security.acme` settings and make ports 80
and 443 reachable. `services.meltingface.openFirewall` opens only the backend
listener, not the nginx ports.

### Options

| Option | Default | Notes |
|---|---|---|
| `enable` | `false` | Turns on the unit, user, config file, and CLI. |
| `package` | flake package | Must provide `bin/melt`. |
| `user` / `group` | `meltingface` | Created as a system user/group. |
| `dataDir` | `/var/lib/meltingface` | Database, `repos/`, `blobs/`, `xet/`. Must be outside `$HOME` (the unit sets `ProtectHome=`). |
| `listen` | `127.0.0.1:8080` | `host:port` passed to `--listen`. |
| `publicUrl` | — (required) | Absolute URL, no trailing slash. |
| `settings` | `{}` | Extra TOML keys, written to `/etc/meltingface/config.toml`. |
| `environmentFile` | `null` | `EnvironmentFile=` for `MELT_*` and secrets. |
| `openFirewall` | `false` | Opens the `listen` port. |
| `installCli` | `true` | Puts `melt` in `environment.systemPackages`. |
| `nginx.enable` | `false` | Adds the vhost (and enables nginx). |
| `nginx.hostName` | host of `publicUrl` | `server_name`. |
| `nginx.enableACME` | `false` | Passed to the vhost. |
| `nginx.forceSSL` | `nginx.enableACME` | Passed to the vhost; defaults to true once ACME is on. |

`listen`, `dataDir`, and `publicUrl` also land in the TOML file but are passed
on the command line as well (flags win), so `settings` cannot override them.

Example `settings`:

```nix
services.meltingface.settings = {
  allow_registration = false;                   # self-service signup off
  upstream_allowlist = [ "https://huggingface.co" ];
  mirror_concurrency = 8;
  storage_reserve_bytes = 1073741824;           # keep 1 GiB free
};
```

## Secrets

Upstream tokens and any other `MELT_*` variable belong in an environment file:

```nix
services.meltingface.environmentFile = "/run/secrets/meltingface.env";
# contents:
#   HF_TOKEN=hf_...
#   RUST_LOG=info
```

Use a runtime path string (sops-nix, agenix, `services.sops`), not a `path`:
the latter is copied into the Nix store, where secrets are world-readable.

## First admin user

Registration is off by default. Create the first account with the admin CLI
after the module has created the service user and state directory. The CLI
opens SQLite directly and does not need the HTTP server to be running. Run it
as the service user, not root:

```bash
read -r -s -p 'Initial password: ' MELT_ADMIN_PASSWORD
printf '\n'
sudo -u meltingface melt admin user add --data-dir /var/lib/meltingface \
  --username alice --password "$MELT_ADMIN_PASSWORD" --admin
unset MELT_ADMIN_PASSWORD

sudo -u meltingface melt admin token create --data-dir /var/lib/meltingface \
  --username alice --name cli --scope write
```

The password is hashed in SQLite, but `--password` can be visible in local
process listings or sudo logs. Run this on a trusted host. Save the token
securely: the command prints it once. Use `--scope read` for download-only
clients. If the service uses a custom `db_url`, pass the same `MELT_DB_URL`
to the admin command; it does not read the server's TOML or environment file.

## nginx notes

The generated vhost proxies everything to the listener and is tuned for
multi-gigabyte model transfers:

- `client_max_body_size 0` — no upload cap.
- `proxy_request_buffering off` / `proxy_buffering off` — stream both ways.
- `proxy_read_timeout 3600s` / `proxy_send_timeout 3600s`.
- A separate `/xet/` location with the same long timeouts (Xet transfers are
  long-lived; at least 600 s is required).
- `Host`, `X-Forwarded-Proto`, `X-Forwarded-For` are passed through; `publicUrl`
  still decides the URLs the server hands out.

If nginx sits on another host, replicate these settings manually; anything that
buffers or times out early breaks large downloads and Xet reconstruction.

nginx terminates TLS; `melt` does not need access to the certificates.

## Client usage

Point Hugging Face clients at the instance; no local configuration is needed:

```sh
export HF_ENDPOINT=https://hf.example.com
hf download gpt2
hf download gpt2 config.json
python -c 'from transformers import AutoModel; AutoModel.from_pretrained("gpt2")'
```

Private repositories take a `melt_`-prefixed token as `HF_TOKEN` (read scope is
enough for downloads; `write` for pushes). Git remotes work too:

```sh
git clone https://hf.example.com/gpt2
```

Disable Xet where the server has not implemented it yet:
`export HF_HUB_DISABLE_XET=1`.

## Backups and restore

State lives in `dataDir`:

- `meltingface.db` (SQLite, WAL) — users, repos, LFS pointers, refs.
- `repos/` — bare git repositories.
- `blobs/` — content-addressed LFS blobs, immutable.
- `xet/` — Xet CAS (M3), regenerable except for in-flight uploads.

Pause writes during the backup so the database snapshot and repository refs
agree. The example assumes the default SQLite path, a mounted backup destination,
and `sqlite3` and `rsync` on the host:

```sh
stamp=$(date +%Y%m%d-%H%M%S)
sudo install -d -m 0750 -o meltingface -g meltingface /var/lib/meltingface/backup
sudo -u meltingface sqlite3 /var/lib/meltingface/meltingface.db \
  "VACUUM INTO '/var/lib/meltingface/backup/$stamp.db'"
sudo install -d -m 0700 "/backup/meltingface/snapshots/$stamp"
sudo install -m 0600 "/var/lib/meltingface/backup/$stamp.db" \
  "/backup/meltingface/snapshots/$stamp/meltingface.db"
sudo rsync -a /var/lib/meltingface/repos/ "/backup/meltingface/snapshots/$stamp/repos/"
sudo rsync -a /var/lib/meltingface/blobs/ /backup/meltingface/blobs/
```

Protect the backup destination like the live data directory. Blobs are immutable
and named by hash, so subsequent copies are incremental. Do not copy a live
`*.db`/`*.db-wal` pair by hand; `VACUUM INTO` yields a consistent single file.

Restore:

1. `systemctl stop meltingface`
2. Restore into a clean `dataDir`: copy `repos/` and `meltingface.db` from the
   same completed snapshot, and copy the shared `blobs/` tree. Do not carry over
   stale WAL or SHM files.
3. `chown -R meltingface:meltingface <dataDir>`
4. `systemctl start meltingface`; it re-runs migrations on open.
5. Spot-check with an authenticated request to `/api/whoami-v2` and a client
   download.

## Hardening and caveats

- The unit runs with `ProtectSystem=strict`, `ReadWritePaths=<dataDir>`,
  `ProtectHome=`, `PrivateTmp`, `PrivateDevices`, `NoNewPrivileges`,
  `MemoryDenyWriteExecute`, `RestrictAddressFamilies=AF_INET AF_INET6 AF_UNIX`,
  `SystemCallFilter=@system-service`, and `LimitNOFILE=65536`.
- `MemoryDenyWriteExecute` is safe today (no JIT); revisit it if an engine that
  JITs is added.
- The `melt` wrapper puts `git` and `git-lfs` on its `PATH`; the service does
  not need system-wide installs of either.
- systemd sends SIGINT so `melt serve` can drain in-flight requests. It waits
  up to 90 seconds before forcing shutdown.
- Check the rendered unit without building anything:
  `nix flake check --no-build` (the `module-eval` check enables the module and
  renders the unit, vhost, and config path into a JSON file).
