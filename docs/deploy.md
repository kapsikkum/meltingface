# Deploying meltingface

meltingface ships a Nix flake with the `melt` package, a NixOS module
(`services.meltingface`), and an overlay. The module runs `melt serve` under
systemd with a generated `/etc/meltingface/config.toml`, an optional nginx
vhost, and a dedicated `meltingface` system user.

For Docker or a plain Cargo build on Ubuntu 24.04/Debian without Nix, see the
[Docker and plain Cargo guide](docker.md).

Git smart-HTTP reads negotiate protocol v0, even when the client requests v2,
so unadvertised objects stay private. Clone or fetch a published branch or tag
to get its history. Git pushes and the Hub APIs use their normal routes.

## Add the flake input

In your host flake add the repository as an input:

```nix
{
  inputs.meltingface.url = "git+https://github.com/kapsikkum/meltingface";
  # While developing locally, point at the checkout instead:
  # inputs.meltingface.url = "path:/path/to/meltingface";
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
  storage_reserve_bytes = 1073741824;           # safety floor; default 1 GiB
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
- Upload bodies also have server-side deadlines: 60 s idle between chunks,
  with total body limits for LFS (6 h), xorbs (15 min), and shards (30 min).
- The proxy sets `Host` and `X-Forwarded-Proto`; `publicUrl` still decides the
  URLs the server hands out.
- The vhost overwrites `X-Real-IP` with nginx's `$remote_addr` and strips
  `X-Forwarded-For`. Browser login uses the TCP peer unless it exactly matches
  an address in the TOML `trusted_login_proxies` list. From a trusted peer it
  accepts only one `X-Real-IP` containing one bare IP address. `Forwarded` and
  `X-Forwarded-For` never affect this limit. The process-wide limit of four
  concurrent password checks applies regardless of client address.

If nginx sits on another host, replicate these settings manually; anything that
buffers or times out early breaks large downloads and Xet reconstruction.
Set `trusted_login_proxies` to the exact source addresses that connect to
`melt`, for example `trusted_login_proxies = ["192.0.2.10"]`, and have each
proxy overwrite `X-Real-IP`. The list is empty by default. The shipped NixOS
vhost configures the matching loopback address for a loopback listener; use
`services.meltingface.settings.trusted_login_proxies` to override it or to
configure a non-loopback listener. Do not trust addresses shared with untrusted
clients (including local users on a loopback-trusted host). Limit backend
access to the proxy where possible, and do not configure nginx to accept
client-supplied real-IP headers from untrusted peers.

nginx terminates TLS; `melt` does not need access to the certificates.

## Client usage

Point Hugging Face clients at the instance; no local configuration is needed.
A repository and revision must already be imported or mirrored locally; missing
repositories are not fetched from Hugging Face automatically. The examples use
`acme/my-model` as the local repository name.

```sh
export HF_ENDPOINT=https://hf.example.com
hf download acme/my-model
hf download acme/my-model config.json
python -c 'from transformers import AutoConfig; AutoConfig.from_pretrained("acme/my-model")'
python -c 'from transformers import AutoTokenizer; AutoTokenizer.from_pretrained("acme/my-model")'
```

`AutoConfig.from_pretrained()` and `AutoTokenizer.from_pretrained()` are the
verified Transformers paths. Full model-weight loading with
`AutoModel.from_pretrained()` and inference have not been verified; see the
[API compatibility notes](api-compat.md).

Private repositories take a `melt_`-prefixed token as `HF_TOKEN` (read scope is
enough for downloads; `write` for pushes). Git remotes work too:

```sh
git clone https://hf.example.com/acme/my-model
```

To force the legacy LFS upload path on 2.x clients, disable Xet on the client:
`export HF_HUB_DISABLE_XET=1`.

For opt-in read-only access from MCP clients, see [MCP setup and limits](mcp.md).

## Mirroring upstream repositories

`melt mirror` runs against the data directory directly, like `melt import`; only
`melt serve` runs the sync workers and the scheduler. Plan roughly 2 workers per
server (`melt serve` starts two), with `mirror_concurrency` downloads each.

In the browser, sign in as an admin and open **Admin → Mirrors → Plan a mirror**.
Choose a configured endpoint, then preview the actual ref targets, files, and
deduplicated LFS disk usage. The disk check includes room for temporary LFS
copies and the configured reserve, but does not estimate Git history size.
Exclude individual LFS paths or use globs. The planner checks refs, visibility,
selection, and storage again before queuing the first sync.

The first job only publishes the approved refs. The dashboard shows verified
LFS download progress and the last published default-branch SHA. Both browser
retry and `melt mirror sync` preserve the pins until the first sync succeeds.
If the upstream moved permanently, start a new preview and use a different
local repository name; the planner does not replace existing registrations.
After the first successful publication, scheduled syncs follow upstream changes.

Browser mirrors use server-configured credentials only. Set the token value in
the service's `environmentFile` and map its variable to the **exact** entry in
`upstream_allowlist` in the server TOML. An endpoint without a mapping is
anonymous. The browser cannot supply a token or environment variable name.

```toml
upstream_allowlist = ["https://huggingface.co"]

[upstream_token_env]
"https://huggingface.co" = "HF_TOKEN"
```

For CLI-created mirrors, tokens are referenced by **environment variable name**, never stored:
the name goes in the database, the value is read from the environment of the
sync process. Put it in `environmentFile` (`HF_TOKEN=hf_...`) and pass
`--token-env HF_TOKEN`.

```sh
# Mirror the default branch of a public model, resync every 6 hours.
sudo -u meltingface melt mirror add --data-dir /var/lib/meltingface \
  hf-internal-testing/tiny-random-bert

# A gated/private upstream plus an explicit local name; the token is read from
# HF_TOKEN in the service environment, and the local repo is created private.
sudo -u meltingface melt mirror add --data-dir /var/lib/meltingface \
  --type model --as acme/bert --token-env HF_TOKEN \
  --include '*.safetensors' --include '*.json' --schedule 12h \
  meta-llama/some-gated-model

# Two branches and one tag; the upstream default branch is always included.
sudo -u meltingface melt mirror add --data-dir /var/lib/meltingface \
  --revision main --revision dev --revision refs/tags/v1.0 acme/multi-ref

melt mirror list   --data-dir /var/lib/meltingface
melt mirror status --data-dir /var/lib/meltingface 3
# Queue a resync (a no-op when one is already queued or running):
melt mirror sync   --data-dir /var/lib/meltingface acme/bert
# ...or run the queued sync in this process (no server, useful for a first
# mirror on a big link), which claims the same job a worker would:
melt mirror sync   --data-dir /var/lib/meltingface --wait acme/bert
melt mirror remove --data-dir /var/lib/meltingface acme/bert
```

Behaviour worth knowing before pointing this at a large repo:

- The upstream default branch is discovered with `git ls-remote --symref`, so
  upstreams that use `master`, `trunk`, or any other name work. The revision
  list includes the upstream default branch even when `--revision` names only
  other refs, because `HEAD` must resolve; with no `--revision`, only the
  default branch is published. `--revision '*'` publishes every fetched branch.
- Git objects are fetched into an isolated staging repository under
  `dataDir/tmp/mirror-staging/` and only selected branch/tag tips are imported.
  A publish is a single `update-ref` transaction, and it only runs after every
  LFS object referenced by the selected tips is on disk. Clients therefore never
  see a commit whose files 404, and an interrupted or failed sync leaves all
  previously published refs untouched.
- Filters only decide **which LFS objects are downloaded**; they never rewrite
  commits, so commit shas stay identical to upstream. Excluded LFS paths remain
  in the tree as pointers; if their object is not also included through another
  path, `resolve` answers `EntryNotFound`. Regular Git files (including small
  files, `.gitattributes`, and cards) are always included in the commit and
  remain served.
- Private or gated upstreams create private/gated local repos, and visibility is
  raised *before* the first publish. Narrowing access later is an operator
  decision on the local repo; a sync never makes a repo more visible.
- Pushes to mirrored repositories are rejected (`403`); mirror them writable by
  importing instead.
- Disk space is checked from the selected LFS pointer sizes before the first
  LFS payload is downloaded (`storage_reserve_bytes` keeps a reserve for mirrors
  and uploads; it defaults to 1 GiB). Failed
  jobs retry with exponential backoff and resume from the blob store; a mirror
  whose job used up its attempts is parked in `error` and is resynced with
  `melt mirror sync`.
- Selected Git histories stay intact. LFS objects referenced only by older
  commits are not downloaded by the mirror. `git clone --filter=blob:none`
  still works for the mirrored tips.

## Backups and restore

Follow the [offline backup and restore procedure](storage.md). Keep the server
signing key (`secret.key` or the configured `secret_key_file`) and external
service configuration with your protected backup. Restore into a fresh location
and run `melt fsck --verify all` before switching the service to it.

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
- For v0.1.0, grant native Xet write access only to trusted users. If you
  allow untrusted writers, set `MELT_XET_ENABLED=0` and verify your clients
  can use Git LFS instead. The disk reserve is not a per-user cap or an
  availability guarantee. See [physical disk guard](storage-quotas.md#physical-disk-guard).
- Check the rendered unit without building anything:
  `nix flake check --no-build` (the `module-eval` check enables the module and
  renders the unit, vhost, and config path into a JSON file).
