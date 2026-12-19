# meltingface: the `melt` binary (HTTP server + admin CLI), built from the
# workspace with the vendored Cargo.lock. No crane, no extra flake inputs.
{
  lib,
  rustPlatform,
  pkg-config,
  aws-lc,
  makeWrapper,
  runtimeShell,
  git,
  git-lfs,
  sqlite,
}:
let
  # The version lives in the workspace manifest; read it instead of repeating it.
  version = (builtins.fromTOML (builtins.readFile ../Cargo.toml)).workspace.package.version;

  # The vendored dependency set only needs the manifests, the crates, and the
  # SQL migrations (the `sqlx::migrate!` macro embeds them at compile time). The
  # Python compatibility suite (`tests/`), docs, and the plan/notes under
  # `.opencode/` stay out of the store path so edits there do not rebuild.
  src = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      ../Cargo.toml
      ../Cargo.lock
      ../crates
      ../migrations
    ];
  };
in
rustPlatform.buildRustPackage {
  pname = "meltingface";
  inherit version src;

  cargoLock.lockFile = ../Cargo.lock;

  # The generated pre-receive hook must also run on hosts without /bin/sh.
  env.MELT_HOOK_SHELL = runtimeShell;

  nativeBuildInputs = [
    pkg-config
    makeWrapper
  ];

  # Keep SQLite available to the linker even though SQLx enables its bundled
  # feature. Without this input `sqlx-macros` fails with "cannot find -lsqlite3";
  # the packaged binary also links to this library.
  buildInputs = [
    sqlite
    aws-lc # nixpkgs requires system AWS-LC for the S3 TLS client.
  ];

  # The unit and integration tests want git, network, and a writable TMPDIR;
  # they are exercised separately (`cargo nextest run`) rather than at build time.
  doCheck = false;

  # `melt import`, `meltingface-git` and future mirror jobs shell out to git and
  # git-lfs, so put them on the service's PATH rather than assuming /run/current-system.
  postInstall = ''
    wrapProgram $out/bin/melt --prefix PATH : ${lib.makeBinPath [ git git-lfs ]}
  '';

  meta = {
    description = "Self-hosted Hugging Face compatible model hub";
    homepage = "https://github.com/kapsikkum/meltingface";
    license = lib.licenses.agpl3Plus;
    mainProgram = "melt";
    platforms = lib.platforms.linux;
  };
}
