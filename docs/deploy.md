# Deploying meltingface

meltingface ships a Nix flake with the `melt` package, a NixOS module
(`services.meltingface`), and an overlay. The module runs `melt serve` under
systemd with a generated `/etc/meltingface/config.toml`, an optional nginx
vhost, and a dedicated `meltingface` system user — the shape plan §8 asks for.

## Add the flake input

In the fleet flake (or any host flake) add the repository as an input:

```nix
{
  inputs.meltingface.url = "git+https://github.com/kapsikkum/meltingface";
  # While developing locally, point at the checkout instead:
  # inputs.meltingface.url = "path:/mnt/nvme-1tb/code/src/web/localhf";
}
```

The `path:` form tracks the working tree without committing, but Nix only sees
files Git tracks, so `git add` new files first.

Optional: the overlay installs the package as `pkgs.meltingface` (`pkgs.melt`
in nixpkgs is an unrelated MPD client, so the attribute is not reused):

```nix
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

Registration is off by default, so the first account comes from the admin CLI.
Admin commands open the data directory directly (SQLite in WAL mode keeps a
running server safe), so run them as the service user, never as root:

```sh
sudo -u meltingface melt admin user add alice --admin --data-dir /var/lib/meltingface
sudo -u meltingface melt admin token add alice --scope write --data-dir /var/lib/meltingface
```

`melt admin` and `melt mirror` are still stubs in the current milestone (they
exit 2 with "not implemented"), so keep `allow_registration = false` and expect
`melt import` to be the only working write path until they land.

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

Behind nginx, `ProtectSystem=strict` plus `ReadWritePaths=<dataDir>` means the
service cannot write certificates itself — ACME belongs to nginx, which is the
default here.

## Client usage

Point Hugging Face clients at the instance; no local configuration is needed:

```sh
export HF_ENDPOINT=https://hf.example.com
huggingface-cli download gpt2
huggingface-cli download gpt2 config.json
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

Snapshot the database without stopping the service, then rsync the trees:

```sh
sudo -u meltingface sqlite3 /var/lib/meltingface/meltingface.db \
  "VACUUM INTO '/var/lib/meltingface/backup/meltingface-$(date +%F).db'"
sudo rsync -a --delete /var/lib/meltingface/repos/ /backup/meltingface/repos/
sudo rsync -a --delete /var/lib/meltingface/blobs/ /backup/meltingface/blobs/
```

Blobs are immutable and named by hash, so after the first copy the rsync is a
cheap incremental pass. Do not copy a live `*.db`/`*.db-wal` pair by hand;
`VACUUM INTO` yields a consistent single file.

Restore:

1. `systemctl stop meltingface`
2. Restore `repos/` and `blobs/` into `dataDir`, and copy the snapshot to
   `meltingface.db` (delete stale `meltingface.db-wal`/`-shm`).
3. `chown -R meltingface:meltingface <dataDir>`
4. `systemctl start meltingface`; it re-runs migrations on open.
5. Spot-check with `curl -fsS http://127.0.0.1:8080/api/whoami-v2` and a client
   download.

## Hardening and caveats

- The unit runs with `ProtectSystem=strict`, `ReadWritePaths=<dataDir>`,
  `ProtectHome=`, `PrivateTmp`, `PrivateDevices`, `NoNewPrivileges`,
  `MemoryDenyWriteExecute`, `RestrictAddressFamilies=AF_INET AF_INET6 AF_UNIX`,
  `SystemCallFilter=@system-service`, and `LimitNOFILE=65536`.
- `MemoryDenyWriteExecute` is safe today (no JIT); revisit it if an engine that
  JITs is added.
- `git` and `git-lfs` come from the wrapper's PATH, so `melt import`, mirroring,
  and `git gc` work without system-wide packages.
- `melt serve` handles SIGINT for graceful shutdown; systemd sends SIGTERM, so a
  stop is immediate. `TimeoutStopSec=90` bounds it.
- Check the rendered unit without building anything:
  `nix flake check --no-build` (the `module-eval` check enables the module and
  renders the unit, vhost, and config path into a JSON file).
