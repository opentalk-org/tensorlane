{
  description = "Fieldgraph: the .tlane language";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-parts.url = "github:hercules-ci/flake-parts";
    flake-parts.inputs.nixpkgs-lib.follows = "nixpkgs";
    rust-overlay.url = "github:oxalica/rust-overlay";
    rust-overlay.inputs.nixpkgs.follows = "nixpkgs";
    dnvr.url = "github:dialohq/dnvr";
    dnvr.inputs.nixpkgs.follows = "nixpkgs";
  };

  outputs =
    inputs@{ flake-parts, ... }:
    flake-parts.lib.mkFlake { inherit inputs; } {
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "aarch64-darwin"
      ];
      imports = [ inputs.dnvr.flakeModule ];

      perSystem =
        {
          system,
          pkgs,
          lib,
          ...
        }:
        let
          python = pkgs.python313;
          toolchain = (lib.importTOML ./rust-toolchain.toml).toolchain;
          rust = pkgs.rust-bin.fromRustupToolchain (
            toolchain
            // {
              components = toolchain.components ++ [
                "rust-src"
                "rust-analyzer"
              ];
            }
          );
        in
        {
          _module.args.pkgs = import inputs.nixpkgs {
            inherit system;
            overlays = [ inputs.rust-overlay.overlays.default ];
          };

          formatter = pkgs.nixfmt;

          dnvr.shells.default = {
            description = "Fieldgraph: the .tlane language";
            packages = [
              rust
              python
              pkgs.uv
              pkgs.ruff
              pkgs.ty
              pkgs.tree-sitter
              pkgs.nodejs
              pkgs.nixfmt
            ];
            env = {
              UV_PYTHON = lib.getExe python;
              UV_PYTHON_DOWNLOADS = "never";
              UV_PYTHON_PREFERENCE = "only-system";
            }
            # Wheels such as pyarrow and torch, used by the example ops, link libstdc++ and zlib,
            # which NixOS keeps off the default library path.
            // lib.optionalAttrs pkgs.stdenv.hostPlatform.isLinux {
              LD_LIBRARY_PATH = lib.makeLibraryPath [
                pkgs.stdenv.cc.cc.lib
                pkgs.zlib
              ];
            };
          };
        };
    };
}
