{
  description = "Fieldgraph: streaming dataflow and ML pipeline runtime";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-parts.url = "github:hercules-ci/flake-parts";
    flake-parts.inputs.nixpkgs-lib.follows = "nixpkgs";
    crane.url = "github:ipetkov/crane";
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
          built = import ./nix/packages.nix {
            inherit pkgs lib python;
            inherit (inputs) crane;
          };
          editors = import ./nix/editors.nix { inherit pkgs lib; };

          tools = [
            built.rustDev
            python
            pkgs.uv
            pkgs.ruff
            pkgs.ty
            pkgs.maturin
            pkgs.pkg-config
            pkgs.sqlite
            pkgs.nixfmt
            pkgs.tree-sitter
            pkgs.nodejs
          ]
          ++ lib.optionals pkgs.stdenv.hostPlatform.isLinux [
            pkgs.clang
            pkgs.mold
          ];

          # `fg` is a bash and zsh builtin, so processes name the dev build by path.
          fg = ''fg="$DNVR_ROOT/target/debug/fg"; [ -x "$fg" ] || { echo "no $fg: run 'dnvr build' first" >&2; exit 1; }'';
          script =
            name: runtimeInputs: text:
            pkgs.writeShellApplication {
              inherit name runtimeInputs;
              text = ''
                cd "$DNVR_ROOT"
                ${text}
              '';
            };

          shared = {
            packages = tools;
            env = {
              UV_PYTHON = lib.getExe python;
              UV_PYTHON_DOWNLOADS = "never";
              UV_PYTHON_PREFERENCE = "only-system";
              FG_IDE_STORE = "$DNVR_ROOT/.dnvr/fg/store";
              FG_CLUSTER_STORE = "$DNVR_ROOT/.dnvr/fg/cluster";
            }
            # Wheels such as pyarrow and torch link libstdc++ and zlib, which NixOS keeps off the
            # default library path.
            // lib.optionalAttrs pkgs.stdenv.hostPlatform.isLinux {
              LD_LIBRARY_PATH = lib.makeLibraryPath [
                pkgs.stdenv.cc.cc.lib
                pkgs.zlib
              ];
            };
            shellHook = ''
              export PATH="$DNVR_ROOT/target/debug:$PATH"
            '';

            # The gates of AGENTS.md, in order: cargo and uv sync never run at once.
            scripts.build = {
              description = "Build fg and sync python/.venv with the fieldgraph extension";
              runtimeInputs = tools;
              text = ''
                cd "$DNVR_ROOT"
                cargo build
                uv sync --project python
              '';
            };
            scripts.lint = {
              description = "rustfmt, clippy, line budgets, ruff and the tree-sitter grammar";
              runtimeInputs = tools;
              text = ''
                cd "$DNVR_ROOT"
                cargo fmt --check
                cargo clippy --workspace --all-targets -- -D warnings
                python3 tools/budget.py
                uv run --project python ruff check .
                uv run --project python ruff format --check .
                editors/tree-sitter-tlane/check-corpus.sh
              '';
            };
            scripts.run-tests = {
              description = "Rust unit and integration tests, then the Python integration tests";
              runtimeInputs = tools;
              text = ''
                cd "$DNVR_ROOT"
                cargo test
                uv sync --project python
                uv run --project python pytest -n 4 tests
              '';
            };
          };

          ide = script "fg-ide" [ pkgs.curl ] ''
            py="$DNVR_ROOT/python/.venv/bin/python"
            [ -x "$py" ] || { echo "no $py: run 'dnvr build' first" >&2; exit 1; }
            export PATH="$DNVR_ROOT/target/debug:$PATH"
            url="http://127.0.0.1:$FG_IDE_PORT"
            (until curl -sfo /dev/null "$url"; do sleep 0.2; done; dnvr-state set url "$url") &
            exec "$py" tools/run_ide.py --store "$FG_IDE_STORE" --project "$FG_IDE_PROJECT" --port "$FG_IDE_PORT"
          '';

          # The coordinator keeps its CA under its HOME, here inside .dnvr; it publishes the client
          # and node addresses once it listens.
          coordinator = script "fg-coordinator" [ ] ''
            ${fg}
            export HOME="$DNVR_ROOT/.dnvr/fg/coordinator" FG_LISTEN="127.0.0.1:7700"
            mkdir -p "$HOME"
            exec "$fg" cluster server --store "$FG_CLUSTER_STORE" 2> >(
              while IFS= read -r line; do
                printf '%s\n' "$line" >&2
                if [[ $line =~ clients\ on\ ([^,]+),\ nodes\ on\ ([^[:space:]]+) ]]; then
                  dnvr-state set clients "''${BASH_REMATCH[1]}"
                  dnvr-state set nodes "''${BASH_REMATCH[2]}"
                fi
              done
            )
          '';

          node = script "fg-node" [ ] ''
            ${fg}
            export FG_STORE="$FG_CLUSTER_STORE"
            exec "$fg" cluster node --connect "$FG_NODES"
          '';
        in
        {
          _module.args.pkgs = import inputs.nixpkgs {
            inherit system;
            overlays = [ inputs.rust-overlay.overlays.default ];
          };

          formatter = pkgs.nixfmt;

          packages = {
            default = built.fg;
            inherit (built) fg fieldgraph;
            fieldgraph-wheel = built.wheel;
            inherit (editors) tree-sitter-tlane tlane-nvim;
          };

          checks = built.checks // {
            inherit (built) fg fieldgraph;
            tree-sitter-tlane = editors.check;
          };

          dnvr.shells.default = {
            imports = [ shared ];
            description = "Fieldgraph: Rust, uv and the Run IDE on a local store";
            processes.ide = {
              command = ide;
              env = {
                FG_IDE_PROJECT = "dev";
                FG_IDE_PORT = "8790";
              };
            };
          };

          dnvr.shells.cluster = {
            imports = [ shared ];
            description = "Fieldgraph: a local coordinator and one worker node";
            env = {
              FG_CLUSTER = "127.0.0.1:7700";
              FG_CA = "$DNVR_ROOT/.dnvr/fg/coordinator/.fieldgraph/server/ca.pem";
            };
            processes.coordinator.command = coordinator;
            processes.node = {
              command = node;
              env.FG_NODES = "dnvr://coordinator/nodes";
            };
          };
        };
    };
}
