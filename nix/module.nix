# NixOS module for meltingface: a systemd unit running `melt serve`, a
# generated /etc/meltingface/config.toml, and an optional nginx vhost.
#
# Defaults follow docs/deploy.md: a dedicated (non-DynamicUser) account because
# the data directory is large and must survive the service, all state under
# /var/lib/meltingface, and the HTTP listener bound to localhost behind nginx.
{ config, lib, pkgs, utils, ... }:
let
  inherit (lib) mkEnableOption mkOption mkIf mkDefault optional optionalAttrs types;
  cfg = config.services.meltingface;

  tomlFormat = pkgs.formats.toml { };

  # Command-line flags win over the file, so keep the authoritative copies here.
  configFile = tomlFormat.generate "meltingface-config.toml" (
    lib.recursiveUpdate (lib.recursiveUpdate nginxLoginDefaults cfg.settings) {
      listen = cfg.listen;
      data_dir = cfg.dataDir;
      public_url = cfg.publicUrl;
    }
  );

  # For the shipped local vhost, trust only the exact loopback origin used by
  # nginx. Non-loopback backends need an explicit trusted_login_proxies list.
  nginxLoginDefaults = optionalAttrs cfg.nginx.enable {
    trusted_login_proxies =
      optional (lib.hasPrefix "127.0.0.1:" cfg.listen) "127.0.0.1"
      ++ optional (lib.hasPrefix "[::1]:" cfg.listen) "::1";
  };

  # systemd's StateDirectory= is relative to /var/lib; anywhere else needs a
  # tmpfiles rule instead.
  stateDirName = baseNameOf cfg.dataDir;
  underVarLib = dirOf cfg.dataDir == "/var/lib";

  # The public URL is the source of truth for hrefs and Link headers, so the
  # vhost name defaults to its host part.
  publicUrlHost =
    let match = builtins.match "https?://([^/:]+).*" cfg.publicUrl;
    in if match == null then null else builtins.head match;
  vhostName = if cfg.nginx.hostName != null then cfg.nginx.hostName else publicUrlHost;

  # Hugging Face clients stream multi-gigabyte uploads and downloads; anything
  # that buffers or times out early breaks them (see docs/deploy.md).
  proxyLocation = {
    proxyPass = "http://${cfg.listen}";
    # Supply these headers only once, even if recommended settings are on globally.
    recommendedProxySettings = false;
    extraConfig = ''
      client_max_body_size 0;
      proxy_request_buffering off;
      proxy_buffering off;
      proxy_http_version 1.1;
      proxy_read_timeout 3600s;
      proxy_send_timeout 3600s;
      proxy_set_header Host $host;
      proxy_set_header X-Forwarded-Proto $scheme;
      proxy_set_header X-Real-IP $remote_addr;
      proxy_set_header X-Forwarded-For "";
    '';
  };

  listenPort = lib.toInt (lib.last (lib.splitString ":" cfg.listen));
in
{
  options.services.meltingface = {
    enable = mkEnableOption "the meltingface Hugging Face compatible model hub";

    package = mkOption {
      type = types.package;
      default = pkgs.meltingface or (pkgs.callPackage ./package.nix { });
      defaultText = lib.literalExpression "pkgs.meltingface";
      description = ''
        The meltingface package providing the `melt` binary. Defaults to the
        package from this flake (through the `meltingface` overlay) and falls
        back to building it from this module's flake source. Note that
        `pkgs.melt` in nixpkgs is an unrelated MPD client.
      '';
    };

    user = mkOption {
      type = types.str;
      default = "meltingface";
      description = ''
        Account the service runs as. It is created as a system user unless the
        name already exists.
      '';
    };

    group = mkOption {
      type = types.str;
      default = "meltingface";
      description = "Group the service runs as.";
    };

    dataDir = mkOption {
      type = types.path;
      default = "/var/lib/meltingface";
      description = ''
        Root of the service state: SQLite database, `repos/`, `blobs/`, `xet/`.
        It must be outside `HOME` because the unit sets `ProtectHome=`.
      '';
    };

    listen = mkOption {
      type = types.str;
      default = "127.0.0.1:8080";
      example = "0.0.0.0:8080";
      description = ''
        Address `melt serve` binds to. Keep it on localhost and let nginx
        terminate TLS unless `openFirewall` is enabled.
      '';
    };

    publicUrl = mkOption {
      type = types.str;
      default = "";
      example = "https://hf.example.com";
      description = ''
        Absolute public base URL. It appears in generated links and `Link`
        headers, so behind a reverse proxy it must be the external URL, not the
        listen address. Required whenever the service is enabled.
      '';
    };

    settings = mkOption {
      type = tomlFormat.type;
      default = { };
      example = lib.literalExpression ''
        {
          allow_registration = false;
          upstream_allowlist = [ "https://huggingface.co" ];
          mirror_concurrency = 8;
          storage_reserve_bytes = 1073741824; # default safety floor
        }
      '';
      description = ''
        Extra configuration written to {file}`/etc/meltingface/config.toml`.
        Any field of the TOML schema is accepted; {option}`listen`,
        {option}`dataDir`, and {option}`publicUrl` are taken from their own
        options and override the same keys here (they are also passed on the
        command line).
      '';
    };

    environmentFile = mkOption {
      type = types.nullOr (types.either types.path types.str);
      default = null;
      example = "/run/secrets/meltingface.env";
      description = ''
        File read by systemd as `EnvironmentFile=` for `MELT_*` variables and
        secrets such as upstream tokens (for example `HF_TOKEN=...`). A `path`
        is copied into the Nix store, so prefer a runtime path string such as
        {file}`/run/secrets/meltingface.env` (sops-nix, agenix).
      '';
    };

    openFirewall = mkOption {
      type = types.bool;
      default = false;
      description = "Open the `listen` port in the firewall.";
    };

    installCli = mkOption {
      type = types.bool;
      default = true;
      description = ''
        Put `melt` in {option}`environment.systemPackages` for administrative
        commands. Admin commands open the data directory directly, so run them
        as the service account, for example
        `sudo -u meltingface melt admin ... --data-dir /var/lib/meltingface`,
        never as root.
      '';
    };

    nginx = {
      enable = mkEnableOption "an nginx vhost proxying to meltingface";

      hostName = mkOption {
        type = types.nullOr types.str;
        default = null;
        example = "hf.example.com";
        description = ''
          `server_name` of the vhost. Defaults to the host part of
          {option}`publicUrl`.
        '';
      };

      enableACME = mkOption {
        type = types.bool;
        default = false;
        description = "Obtain a certificate through ACME (Let's Encrypt).";
      };

      forceSSL = mkOption {
        type = types.bool;
        default = cfg.nginx.enableACME;
        defaultText = lib.literalExpression "config.services.meltingface.nginx.enableACME";
        description = ''
          Redirect plain HTTP to HTTPS for this vhost. Defaults to true when
          ACME is enabled, since a certificate is present then.
        '';
      };
    };
  };

  config = mkIf cfg.enable {
    assertions = [
      {
        assertion = cfg.publicUrl != "";
        message = "services.meltingface.publicUrl must be set to the absolute external URL.";
      }
      {
        assertion = !(cfg.nginx.enable && vhostName == null);
        message = ''
          services.meltingface.nginx.hostName could not be derived from publicUrl;
          set it explicitly to the vhost's server_name.
        '';
      }
      {
        assertion = lib.hasPrefix "/" (toString cfg.dataDir);
        message = "services.meltingface.dataDir must be an absolute path.";
      }
    ];

    users.users = optionalAttrs (cfg.user != "root") {
      "${cfg.user}" = {
        isSystemUser = mkDefault true;
        group = mkDefault cfg.group;
        home = mkDefault cfg.dataDir;
        description = mkDefault "meltingface service user";
      };
    };

    users.groups = optionalAttrs (cfg.group != "root") {
      "${cfg.group}" = { };
    };

    # The generated configuration is mounted at /etc/meltingface/config.toml.
    environment.etc."meltingface/config.toml".source = configFile;

    # Outside /var/lib, StateDirectory= cannot express the path.
    systemd.tmpfiles.rules = optional (!underVarLib)
      "d ${cfg.dataDir} 0750 ${cfg.user} ${cfg.group} -";

    systemd.services.meltingface = {
      description = "meltingface Hugging Face compatible model hub";
      wantedBy = [ "multi-user.target" ];
      wants = [ "network-online.target" ];
      after = [ "network-online.target" ];
      restartTriggers = [ configFile ];

      serviceConfig = {
        Type = "simple";
        User = cfg.user;
        Group = cfg.group;
        ExecStart = utils.escapeSystemdExecArgs [
          (lib.getExe cfg.package)
          "serve"
          "--config"
          "/etc/meltingface/config.toml"
          "--data-dir"
          (toString cfg.dataDir)
          "--listen"
          cfg.listen
          "--public-url"
          cfg.publicUrl
        ];
        EnvironmentFile = mkIf (cfg.environmentFile != null) (toString cfg.environmentFile);

        StateDirectory = mkIf underVarLib stateDirName;
        StateDirectoryMode = mkIf underVarLib "0750";
        UMask = "0027";

        Restart = "on-failure";
        RestartSec = 5;
        # `melt serve` listens for SIGINT to drain in-flight requests.
        KillSignal = "SIGINT";
        TimeoutStopSec = 90;
        LimitNOFILE = 65536;

        # The server only needs its data directory; everything else is read-only.
        ProtectSystem = "strict";
        ReadWritePaths = [ cfg.dataDir ];
        NoNewPrivileges = true;
        PrivateTmp = true;
        PrivateDevices = true;
        ProtectHome = true;
        ProtectClock = true;
        ProtectHostname = true;
        ProtectKernelLogs = true;
        ProtectKernelModules = true;
        ProtectKernelTunables = true;
        ProtectControlGroups = true;
        RestrictNamespaces = true;
        RestrictRealtime = true;
        RestrictSUIDSGID = true;
        LockPersonality = true;
        # No JIT: the server, SQLite, and lz4 are all ahead-of-time compiled.
        MemoryDenyWriteExecute = true;
        RestrictAddressFamilies = [
          "AF_INET"
          "AF_INET6"
          "AF_UNIX"
        ];
        SystemCallArchitectures = "native";
        SystemCallFilter = [ "@system-service" ];
        CapabilityBoundingSet = [ "" ];
        AmbientCapabilities = [ "" ];
      };
    };

    environment.systemPackages = mkIf cfg.installCli [ cfg.package ];

    networking.firewall.allowedTCPPorts = mkIf cfg.openFirewall [ listenPort ];

    services.nginx.enable = mkIf cfg.nginx.enable true;
    services.nginx.virtualHosts = mkIf cfg.nginx.enable {
      "${toString vhostName}" = {
        inherit (cfg.nginx) enableACME forceSSL;
        locations = {
          "/" = proxyLocation;
          # Xet transfers are long-lived; give them at least 600s (same as /).
          "/xet/" = proxyLocation;
        };
      };
    };
  };
}
