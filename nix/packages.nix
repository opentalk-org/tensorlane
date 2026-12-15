# The `fg` CLI and the `fieldgraph` Python package, built with crane from one release
# dependency build. Rust comes from rust-toolchain.toml.
{
  pkgs,
  lib,
  crane,
  python,
}:
let
  root = ../.;
  inherit (lib) fileset;

  toolchain = (lib.importTOML ../rust-toolchain.toml).toolchain;
  rust = pkgs.rust-bin.fromRustupToolchain toolchain;
  # The editor's extras: rust-analyzer and the std sources it reads.
  rustDev = pkgs.rust-bin.fromRustupToolchain (
    toolchain
    // {
      components = toolchain.components ++ [
        "rust-src"
        "rust-analyzer"
      ];
    }
  );
  craneLib = (crane.mkLib pkgs).overrideToolchain (_: rust);

  version = (lib.importTOML ../Cargo.toml).workspace.package.version;

  # .cargo/config.toml links x86_64 Linux with clang and mold.
  linkers = lib.optionals pkgs.stdenv.hostPlatform.isLinux [
    pkgs.clang
    pkgs.mold
  ];

  rustSources = [
    ../Cargo.toml
    ../Cargo.lock
    ../.cargo
    ../crates
  ];
  src = fileset.toSource {
    inherit root;
    fileset = fileset.unions rustSources;
  };
  wheelSrc = fileset.toSource {
    inherit root;
    fileset = fileset.unions (
      rustSources
      ++ [
        (fileset.difference ../python (
          fileset.unions [
            (fileset.maybeMissing ../python/.venv)
            (fileset.fileFilter (f: f.hasExt "so" || f.hasExt "pyc") ../python)
          ]
        ))
      ]
    );
  };

  commonArgs = {
    inherit src version;
    pname = "fieldgraph";
    strictDeps = true;
    nativeBuildInputs = linkers ++ [ python ];
    # pyo3's build script, for fg-py.
    PYO3_PYTHON = lib.getExe python;
  };

  # The test build needs uv and network access for worker environments; tests run in the devshell.
  cargoArtifacts = craneLib.buildDepsOnly (commonArgs // { doCheck = false; });

  wheel = craneLib.mkCargoDerivation (
    commonArgs
    // {
      pname = "fieldgraph-wheel";
      src = wheelSrc;
      inherit cargoArtifacts;
      doInstallCargoArtifacts = false;
      nativeBuildInputs = commonArgs.nativeBuildInputs ++ [ pkgs.maturin ];
      buildPhaseCargoCommand = ''
        (cd python && maturin build --offline --release --compatibility linux --auditwheel skip \
          --interpreter ${lib.getExe python} --out "$NIX_BUILD_TOP/wheels")
      '';
      installPhaseCommand = ''
        mkdir -p "$out"
        cp "$NIX_BUILD_TOP"/wheels/*.whl "$out/"
      '';
    }
  );

  fieldgraph = python.pkgs.buildPythonPackage {
    pname = "fieldgraph";
    inherit version;
    format = "wheel";
    src = wheel;
    unpackPhase = ''
      mkdir -p dist
      cp "$src"/*.whl dist/
    '';
    dependencies = with python.pkgs; [
      pyarrow
      numpy
      blake3
      cloudpickle
    ];
    pythonImportsCheck = [ "fieldgraph" ];
  };

  workerPython = python.withPackages (_: [ fieldgraph ]);

  fg = craneLib.buildPackage (
    commonArgs
    // {
      pname = "fg";
      inherit cargoArtifacts;
      cargoExtraArgs = "--locked -p fg";
      doCheck = false;
      nativeBuildInputs = commonArgs.nativeBuildInputs ++ [ pkgs.makeWrapper ];
      # Workers run in the bundled Python unless a venv or FG_PYTHON names another; nodes build
      # op environments with uv.
      postInstall = ''
        wrapProgram "$out/bin/fg" \
          --prefix PATH : ${lib.makeBinPath [ pkgs.uv ]} \
          --run 'if [ -z "''${FG_PYTHON:-}" ] && [ -z "''${VIRTUAL_ENV:-}" ]; then export FG_PYTHON=${workerPython}/bin/python3; fi'
      '';
      meta.mainProgram = "fg";
    }
  );
in
{
  inherit
    rustDev
    fg
    fieldgraph
    wheel
    ;

  checks = {
    fmt = craneLib.cargoFmt { inherit src; };
    clippy = craneLib.cargoClippy (
      commonArgs
      // {
        inherit cargoArtifacts;
        cargoClippyExtraArgs = "--workspace --all-targets -- -D warnings";
      }
    );
  };
}
