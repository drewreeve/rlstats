{
  description = "RL Stats dev shell";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";

  outputs =
    { self, nixpkgs }:
    let
      # rrrocket isn't in nixpkgs; use its prebuilt release binaries.
      # Keep the version in step with mise.toml and the Dockerfile's RRROCKET_VERSION.
      rrrocketVersion = "0.11.8";
      rrrocketTargets = {
        aarch64-darwin = {
          triple = "aarch64-apple-darwin";
          hash = "sha256-FAj53A83Qed1X44Z9luNdeA5OU2Lf6H4kSxuKSrPRyM=";
        };
        x86_64-darwin = {
          triple = "x86_64-apple-darwin";
          hash = "sha256-KUD05UyAlnyNfS0th3WiPMiUCKBcAHu5mG+9S3IPY/0=";
        };
        x86_64-linux = {
          triple = "x86_64-unknown-linux-musl";
          hash = "sha256-x4tnRyjekV+hp26n/sFtV99/k3H7vBBi9PULRJmfUw8=";
        };
      };

      forAllSystems =
        f: nixpkgs.lib.genAttrs (builtins.attrNames rrrocketTargets) (system: f nixpkgs.legacyPackages.${system});
    in
    {
      packages = forAllSystems (
        pkgs:
        let
          target = rrrocketTargets.${pkgs.stdenv.hostPlatform.system};
        in
        {
          rrrocket = pkgs.stdenvNoCC.mkDerivation {
            pname = "rrrocket";
            version = rrrocketVersion;
            src = pkgs.fetchurl {
              url = "https://github.com/nickbabcock/rrrocket/releases/download/v${rrrocketVersion}/rrrocket-${rrrocketVersion}-${target.triple}.tar.gz";
              inherit (target) hash;
            };
            installPhase = ''
              install -Dm755 rrrocket $out/bin/rrrocket
            '';
          };
        }
      );

      devShells = forAllSystems (pkgs: {
        default = pkgs.mkShellNoCC {
          packages = [
            pkgs.python314
            pkgs.uv
            pkgs.nodejs_24
            pkgs.pre-commit
            self.packages.${pkgs.stdenv.hostPlatform.system}.rrrocket
          ];

          # Make uv use the Nix Python instead of downloading its own.
          env = {
            UV_PYTHON = "${pkgs.python314}/bin/python3.14";
            UV_PYTHON_DOWNLOADS = "never";
          };
        };
      });
    };
}
