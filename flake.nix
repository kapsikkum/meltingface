{
  description = "meltingface - self-hosted Hugging Face compatible model hub";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

  outputs = { self, nixpkgs }:
    let
      inherit (nixpkgs) lib;
      systems = [ "x86_64-linux" "aarch64-linux" ];
      forAllPkgs = f: lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      packages = forAllPkgs (pkgs:
        let
          melt = pkgs.callPackage ./nix/package.nix { };
        in
        {
          inherit melt;
          default = melt;
        });

      # `pkgs.melt` already exists in nixpkgs (an unrelated MPD client), so the
      # overlay adds `meltingface` rather than shadowing it.
      overlays.default = final: _prev: {
        meltingface = final.callPackage ./nix/package.nix { };
      };

      nixosModules = {
        meltingface = import ./nix/module.nix;
        default = self.nixosModules.meltingface;
      };

      # Evaluation-only check: enables the module (nginx vhost, env file, CLI,
      # settings) and renders the resulting unit and vhost into a text file.
      # `nix flake check` forces every value, so a broken option reference or a
      # non-string ExecStart fails here without building anything.
      checks = forAllPkgs (pkgs:
        let
          system = pkgs.stdenv.hostPlatform.system;
          evaluated = lib.nixosSystem {
            modules = [
              { nixpkgs.hostPlatform = system; }
              self.nixosModules.default
              {
                system.stateVersion = "25.11";
                services.nginx.recommendedProxySettings = true;
                services.meltingface = {
                  enable = true;
                  publicUrl = "https://hf.example.com";
                  nginx.enable = true;
                  environmentFile = "/run/secrets/meltingface.env";
                  settings = {
                    allow_registration = false;
                    mirror_concurrency = 8;
                  };
                };
              }
            ];
          };
          cfg = evaluated.config;
          sys = cfg.systemd.services.meltingface;
          unit = cfg.systemd.units."meltingface.service";
          configToml = cfg.environment.etc."meltingface/config.toml".source;
          vhost = cfg.services.nginx.virtualHosts."hf.example.com";
          xet = vhost.locations."/xet/";
        in
        {
          module-eval =
            assert cfg.services.meltingface.package.outPath == self.packages.${system}.melt.outPath;
            assert lib.hasInfix "/etc/meltingface/config.toml" sys.serviceConfig.ExecStart;
            assert builtins.elem configToml sys.restartTriggers;
            assert sys.serviceConfig.KillSignal == "SIGINT";
            assert !xet.recommendedProxySettings;
            assert lib.hasInfix "proxy_read_timeout 3600s;" xet.extraConfig;
            # Drop the store context: the check is evaluation-only, and keeping
            # it would make `nix flake check` build (and compile) the package.
            pkgs.writeText "meltingface-module-eval.json" (builtins.unsafeDiscardStringContext (
              builtins.toJSON {
                unit = unit.text;
                nginx = lib.mapAttrs (_: location: location.extraConfig) vhost.locations;
                configToml = toString configToml;
              }
            ));
        });

      devShells = forAllPkgs (pkgs: {
        default = pkgs.mkShell {
          packages = with pkgs; [
            cargo
            rustc
            rustfmt
            clippy
            rust-analyzer
            cargo-nextest
            pkg-config
            cmake
            sqlite
            sqlx-cli
            git
            git-lfs
            uv
            python3
          ];
          RUST_SRC_PATH = "${pkgs.rustPlatform.rustLibSrc}";
          MELT_HOOK_SHELL = pkgs.runtimeShell;
        };
      });
    };
}
