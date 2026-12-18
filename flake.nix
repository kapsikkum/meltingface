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
          sys = evaluated.config.systemd.services.meltingface;
          vhost = evaluated.config.services.nginx.virtualHosts."hf.example.com";
        in
        {
          module-eval = pkgs.writeText "meltingface-module-eval.json" (lib.generators.toJSON { } {
            # Drop the store context: the check is evaluation-only, and keeping
            # it would make `nix flake check` build (and compile) the package.
            execStart = builtins.unsafeDiscardStringContext sys.serviceConfig.ExecStart;
            user = sys.serviceConfig.User;
            stateDirectory = sys.serviceConfig.StateDirectory;
            hardening = lib.filterAttrs (_: v: v == true) sys.serviceConfig;
            nginx = {
              serverName = "hf.example.com";
              locations = builtins.attrNames vhost.locations;
              bodySize = vhost.locations."/".extraConfig;
            };
            configToml = toString
              evaluated.config.environment.etc."meltingface/config.toml".source;
          });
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
            sqlite
            sqlx-cli
            git
            git-lfs
            uv
            python3
          ];
          RUST_SRC_PATH = "${pkgs.rustPlatform.rustLibSrc}";
        };
      });
    };
}
