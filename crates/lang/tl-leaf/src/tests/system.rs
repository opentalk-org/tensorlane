//! System packages pinned by `pixi.lock`: what is accepted, and what changes an operation's hash.
use super::vfs;
use crate::{Hash, Sources, inspect, package_hash_in, system_lock, validate_sources};
use tl_source::InMemoryVfs;

const LOCK: &str = "version: 6
environments:
  default:
    channels:
    - url: https://conda.anaconda.org/conda-forge/
    indexes:
    - https://pypi.org/simple
    packages:
      linux-64:
      - conda: https://conda.anaconda.org/conda-forge/linux-64/ffmpeg-7.1-h1.conda
      - conda: https://conda.anaconda.org/conda-forge/linux-64/sox-14.4-h2.tar.bz2
      - pypi: https://files.pythonhosted.org/packages/a/numpy-2.0-py3-none-any.whl
      - pypi: ./libs/dsp
  gpu:
    channels:
    - url: https://conda.anaconda.org/conda-forge/
    packages: {}
packages:
- conda: https://conda.anaconda.org/conda-forge/linux-64/ffmpeg-7.1-h1.conda
  sha256: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
  md5: bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
  depends:
  - __glibc >=2.17,<3.0.a0
  - libgcc
  license: GPL-2.0-or-later
  size: 100
- conda: https://conda.anaconda.org/conda-forge/linux-64/sox-14.4-h2.tar.bz2
  md5: cccccccccccccccccccccccccccccccc
  purls: []
- pypi: https://files.pythonhosted.org/packages/a/numpy-2.0-py3-none-any.whl
  name: numpy
  version: '2.0'
  sha256: eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee
  requires_dist:
  - pytest>=6 ; extra == 'test'
- pypi: ./libs/dsp
  name: dsp
  editable: true
";

fn check(text: &str, environment: Option<&str>) -> Result<(), String> {
    let settings = environment.map_or(String::new(), |name| format!("[system]\nenvironment = '{name}'"));
    let repo = vfs(&[("pixi.lock", text), ("pixi.toml", ""), ("tl.toml", &settings)]);
    system_lock(&Sources::new(&repo).unwrap(), "").map(|_| ()).map_err(|e| e.to_string())
}

#[track_caller]
fn rejects(text: &str, reason: &str) {
    let error = check(text, None).unwrap_err();
    assert!(error.starts_with("pixi.lock") && error.contains(reason), "{error}");
}

/// One edit, which must apply.
#[track_caller]
fn edit(old: &str, new: &str) -> String {
    assert!(LOCK.contains(old), "{old}");
    LOCK.replace(old, new)
}

#[test]
fn a_pinned_lock_and_its_environments_are_accepted() {
    for environment in [None, Some("default"), Some("gpu")] {
        check(LOCK, environment).unwrap();
    }
    assert!(check(LOCK, Some("cuda")).unwrap_err().contains("missing environment cuda"));
    // Neither a platform nor a channel list is an environment.
    assert!(check(LOCK, Some("linux-64")).is_err() && check(LOCK, Some("packages")).is_err());
    check(&LOCK.replace('\n', "\r\n"), Some("gpu")).unwrap();

    let v5 = "version: 5\nenvironments:\n  default:\n    packages:\n      linux-64:\n      - conda: https://c.org/a-1.conda\npackages:\n- kind: conda\n  name: a\n  url: https://c.org/a-1.conda\n  sha256: {SUM}\n- kind: pypi\n  name: b\n  path: ./b\n- kind: pypi\n  name: c\n  url: https://c.org/c-1.whl\n  sha256: {SUM}\n";
    check(&v5.replace("{SUM}", &"0".repeat(64)), Some("default")).unwrap();
    assert!(check(&v5.replace("{SUM}", "0"), None).unwrap_err().contains("requires a pinned"));
    assert!(check(&v5.replace("  sha256: {SUM}\n", ""), None).unwrap_err().contains("requires a pinned"));
}

#[test]
fn a_lock_has_the_environment_that_is_installed() {
    let gpu = "version: 6\nenvironments:\n  gpu:\n    packages: {}\npackages: []\n";
    for text in ["version: 6\n", "version: 6\npackages: []\n", "version: 6\nenvironments: {}\n", gpu] {
        for environment in [None, Some("default")] {
            let error = check(text, environment).unwrap_err();
            assert!(error.contains("pixi.lock: missing environment default"), "{text}{error}");
        }
    }
    check(gpu, Some("gpu")).unwrap();
    // A check of all files selects the same environment.
    let repo = |settings| vfs(&[("pixi.lock", gpu), ("pixi.toml", ""), ("tl.toml", settings)]);
    validate_sources(&repo("[system]\nenvironment = 'gpu'")).unwrap();
    assert!(validate_sources(&repo("")).is_err());
}

#[test]
fn a_lock_needs_its_manifest() {
    let op = ("op.py", "def f(x: int) -> int: return x");
    let custom = ("tl.toml", "[system]\nlockfile = 'system.lock'");
    for files in [&[op, ("pixi.lock", LOCK)][..], &[op, custom, ("system.lock", LOCK)]] {
        let mut repo = vfs(files);
        let error = inspect(&repo, "op.py", "f").unwrap_err().to_string();
        assert!(error.contains(".lock: missing pixi.toml"), "{error}");
        repo.add("pixi.toml", "");
        inspect(&repo, "op.py", "f").unwrap();
    }
    let nested = vfs(&[("env/pixi.lock", LOCK), ("pixi.toml", "")]);
    assert!(validate_sources(&nested).unwrap_err().to_string().contains("missing env/pixi.toml"));
}

#[test]
fn a_lock_needs_a_positive_integer_version() {
    for version in ["", "version: 0\n", "version: -1\n", "version: six\n", "version: 6.1\n", "version:\n"] {
        rejects(&edit("version: 6\n", version), "expected positive lockfile version");
    }
    rejects("", "expected positive lockfile version");
    rejects("version = 6\n", "unsupported YAML");
}

#[test]
fn a_remote_conda_package_needs_a_checksum() {
    rejects(&edit("  md5: cccccccccccccccccccccccccccccccc\n", ""), "requires a pinned sha256 or md5");
    rejects(&edit("  md5: cccccccccccccccccccccccccccccccc\n", "  md5: cc\n"), "requires a pinned");
    rejects(&edit("  md5: cccc", "  md5: zzzz"), "requires a pinned");
    // The error names the package and its own line, not where the next one starts.
    rejects(
        &edit("  md5: cccccccccccccccccccccccccccccccc\n", ""),
        "pixi.lock:27: conda package sox-14.4-h2",
    );
    // A checksum of something nested is not the package's.
    rejects(&edit("  md5: cccc", "  input:\n    md5: cccc"), "requires a pinned");
    // An environment installs only what `packages` pins.
    rejects(
        &edit(
            "- conda: https://conda.anaconda.org/conda-forge/linux-64/sox-14.4-h2.tar.bz2\n  md5: cccccccccccccccccccccccccccccccc\n  purls: []\n",
            "",
        ),
        "no pinned entry",
    );
    check(&edit("  md5: bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n", ""), None).unwrap();
}

#[test]
fn a_pypi_package_is_pinned_like_a_conda_package() {
    let wheel = "- pypi: https://files.pythonhosted.org/packages/a/numpy-2.0-py3-none-any.whl\n";
    let sum = format!("  sha256: {}\n", "e".repeat(64));
    let md5 = format!("  md5: {}\n", "e".repeat(32));
    for bad in ["", "  sha256: eeee\n", "  md5: eeee\n", &sum.replace("ee\n", "ez\n")] {
        rejects(&edit(&sum, bad), "pypi package numpy-2.0-py3-none-any.whl requires a pinned");
    }
    check(&edit(&sum, &md5), None).unwrap();
    let entry = format!(
        "{wheel}  name: numpy\n  version: '2.0'\n{sum}  requires_dist:\n  - pytest>=6 ; extra == 'test'\n"
    );
    rejects(&edit(&entry, ""), "pypi package numpy-2.0-py3-none-any.whl has no pinned entry");
    rejects(
        &edit("- pypi: ./libs/dsp\n  name: dsp\n  editable: true\n", ""),
        "pypi package dsp has no pinned",
    );
    // An entry of the other kind pins nothing.
    rejects(
        &edit(&format!("\n{wheel}"), &format!("\n{}", wheel.replace("pypi:", "conda:"))),
        "no pinned entry",
    );
}

#[test]
fn sources_stay_in_the_repository() {
    for source in [
        "../dsp",
        "./libs/../../dsp",
        "/opt/dsp",
        "~/dsp",
        "file:///opt/dsp",
        "FILE:/opt/dsp",
        "file:/opt/dsp",
        "file:../dsp",
        "git+file:/opt/dsp",
        "git+file:///opt/dsp",
        "'../dsp'",
        "\"../dsp\"",
    ] {
        for place in ["      - pypi: ./libs/dsp\n", "\n- pypi: ./libs/dsp\n"] {
            let text = edit(place, &place.replace("./libs/dsp", source));
            assert!(check(&text, None).is_err(), "{place}{source}");
        }
        assert!(
            check(&edit("- pypi: ./libs/dsp\n  name", &format!("- conda: {source}\n  name")), None).is_err()
        );
        let channel = edit("- url: https://conda.anaconda.org/conda-forge/", &format!("- url: {source}"));
        assert!(check(&channel, None).is_err(), "{source}");
        for place in ["- url: https://conda.anaconda.org/conda-forge/", "- https://pypi.org/simple"] {
            assert!(check(&edit(place, &format!("- {source}")), None).is_err(), "{place} {source}");
        }
    }
    for source in ["conda-forge", "./libs/channel", "libs/../channel", "https://c.org/a/../b"] {
        check(&edit("- https://pypi.org/simple", &format!("- {source}")), None).unwrap();
    }
    // A path starts at the lock's own directory.
    let nested = edit("./libs/dsp", "../dsp");
    let repo = vfs(&[
        ("env/pixi.lock", &nested),
        ("env/pixi.toml", ""),
        ("@dep/pixi.lock", LOCK),
        ("@dep/pixi.toml", ""),
    ]);
    validate_sources(&repo).unwrap();
    assert!(validate_sources(&vfs(&[("@dep/pixi.lock", &nested), ("@dep/pixi.toml", "")])).is_err());
}

#[test]
fn yaml_that_could_hide_a_source_is_rejected() {
    for hidden in [
        "- pypi: *alias",
        "- &name pypi: ../dsp",
        "- {pypi: ../dsp}",
        "- !tag pypi: ../dsp",
        "- pypi:\t../dsp",
        "- \"p\\x79pi\": ../dsp",
        "- pypi: \"\\x2e./dsp\"",
        "- pypi: >-\n          ../dsp",
        "- - pypi: ../dsp",
        "- pypi:\n          ../dsp",
    ] {
        let text = edit("- pypi: ./libs/dsp\n  gpu", &format!("{hidden}\n  gpu"));
        assert!(check(&text, None).is_err(), "{hidden}");
    }
    // Text in a block scalar is neither a source nor a comment.
    let license = |text: &str| edit("  license: GPL-2.0-or-later\n", &format!("  license: |-\n    {text}\n"));
    check(&license("- conda: ../x"), None).unwrap();
    assert_ne!(hash(&license("a # b")), hash(&license("a # c")));
}

#[test]
fn a_pixi_manifest_stays_in_the_repository() {
    let check = |text: &str| validate_sources(&vfs(&[("pixi.toml", text)]));
    for bad in [
        "[pypi-dependencies]\ndsp = { path = \"../dsp\" }",
        "[feature.gpu.dependencies]\ndsp = { path = \"/opt/dsp\" }",
        "[workspace]\nchannels = [\"file:///opt/channel\"]",
        "[workspace]\nchannels = [\"file:/opt/channel\"]",
        "[workspace]\nchannels = [\"FILE:channel\"]",
        "[workspace]\nchannels = [\"conda-forge\", \"../outside\"]",
        "[workspace]\nchannels = [\"/opt/channel\"]",
        "[workspace]\nchannels = [\"~/channel\"]",
        "[feature.gpu]\nchannels = [{ channel = \"libs/../../outside\", priority = 1 }]",
        "[dependencies]\nsox = { version = \"*\", channel = \"../outside\" }",
        "[pypi-dependencies]\ndsp = { git = \"git+file:/opt/dsp\" }",
    ] {
        assert!(check(bad).is_err(), "{bad}");
        let repo = vfs(&[("op.py", "def f(x: int) -> int: return x"), ("pixi.toml", bad)]);
        assert!(inspect(&repo, "op.py", "f").is_err(), "{bad}");
    }
    check("[pypi-dependencies]\ndsp = { path = \"./libs/dsp\", editable = true }").unwrap();
    check(
        "[workspace]\nchannels = [\"conda-forge\", \"nvidia\", \"pytorch\", \"bioconda\", \
         \"conda-forge/label/rust_dev\", \"./channel\", \"https://prefix.dev/a\", \"s3://bucket/a\"]",
    )
    .unwrap();
    // A task is a command and a build string a pattern, not a path.
    check("[tasks]\nbuild = \"cmake -S ../src -B /tmp/b\"\n[dependencies]\nx = { build = \"*cuda\" }")
        .unwrap();
}

fn hash(text: &str) -> Hash {
    let repo = vfs(&[("pixi.lock", text)]);
    package_hash_in(&Sources::new(&repo).unwrap(), "pixi.lock").unwrap()
}

/// Comments, blank lines, trailing spaces and line endings.
fn reformatted() -> String {
    let text = edit("  depends:\n", "\n  # why\n  depends:   # needed\n");
    format!("# generated\n{}", text.replace('\n', "  \r\n"))
}

const CHANGES: [(&str, &str); 4] = [
    ("sha256: aaaa", "sha256: dddd"),
    ("version: '2.0'", "version: '2.1'"),
    ("url: https://conda.anaconda.org/conda-forge/", "url: https://conda.anaconda.org/bioconda/"),
    ("  - libgcc\n", "  - libgcc\n  - zlib\n"),
];

#[test]
fn a_lock_hashes_without_its_formatting() {
    assert_eq!(hash(LOCK), hash(&reformatted()));
    for (old, new) in CHANGES {
        assert_ne!(hash(LOCK), hash(&edit(old, new)), "{new}");
    }
    // A URL's fragment is no comment, nor is a # inside quotes.
    let pinned = |commit: &str| {
        edit("pypi: ./libs/dsp", &format!("pypi: git+https://g.org/dsp#{commit}"))
            .replace("  name: dsp\n", &format!("  name: dsp\n  sha256: {}\n", "f".repeat(64)))
    };
    assert_ne!(hash(&pinned("a")), hash(&pinned("b")));
    let quoted = |text: &str| edit("version: '2.0'", &format!("version: 'it''s # {text}'"));
    assert_ne!(hash(&quoted("a")), hash(&quoted("b")));

    // Another name for the lock, next to a TOML lock.
    let repo = vfs(&[("system.lock", LOCK), ("uv.lock", "version = 1"), ("pixi.toml", "[workspace]\n")]);
    let sources = Sources::new(&repo).unwrap();
    assert_eq!(package_hash_in(&sources, "system.lock").unwrap(), hash(LOCK));
    package_hash_in(&sources, "uv.lock").unwrap();
    package_hash_in(&sources, "pixi.toml").unwrap();
}

#[test]
fn system_packages_are_part_of_every_operation() {
    let base = || {
        vfs(&[
            ("ops/a.py", "def f(x: int) -> int: return x"),
            ("ops/b.rs", "pub fn f(x: i64) -> i64 { x }"),
            ("crate/Cargo.toml", "[package]\nname = 'c'"),
            ("crate/src/lib.rs", "pub fn f(x: i64) -> i64 { x }"),
            ("uv.lock", "version = 1\n[[package]]\nname = 'lib'\nversion = '1'"),
            ("pixi.toml", ""),
            ("@pkg/lib/ops.pyi", "def f(x: int) -> int: ..."),
        ])
    };
    for file in ["ops/a.py", "ops/b.rs", "crate/src/lib.rs", "pkg:lib.ops"] {
        let op = |repo: &InMemoryVfs| inspect(repo, file, "f").unwrap().hash;
        let with = |files: &[(&str, &str)]| {
            let mut repo = base();
            files.iter().for_each(|(name, text)| repo.add(name, *text));
            repo
        };
        let locked = op(&with(&[("pixi.lock", LOCK)]));
        assert_ne!(locked, op(&base()), "{file}");
        assert_eq!(locked, op(&with(&[("pixi.lock", &reformatted())])), "{file}");
        for (old, new) in CHANGES {
            assert_ne!(locked, op(&with(&[("pixi.lock", &edit(old, new))])), "{file} {new}");
        }
        let reaches = inspect(&with(&[("pixi.lock", LOCK)]), file, "f").unwrap().source.reaches;
        assert!(reaches.contains(&"pixi.lock".to_owned()), "{file}");

        // The declared environment selects other packages. Pixi calls the implicit one default.
        let named = |name: &str| {
            with(&[("pixi.lock", LOCK), ("tl.toml", &format!("[system]\nenvironment = '{name}'"))])
        };
        assert_eq!(locked, op(&named("default")), "{file}");
        assert_ne!(locked, op(&named("gpu")), "{file}");
        assert!(inspect(&named("cuda"), file, "f").is_err(), "{file}");

        // A declared lock must exist, and its own name is honored.
        let declared = ("tl.toml", "[system]\nlockfile = 'system.lock'");
        let error = inspect(&with(&[declared]), file, "f").unwrap_err().to_string();
        assert!(error.contains("system.lock: missing system package lock"), "{error}");
        let custom = |text: &str| op(&with(&[declared, ("system.lock", text)]));
        assert_ne!(custom(LOCK), custom(&edit("sha256: aaaa", "sha256: dddd")), "{file}");
    }
    // A mounted repository has its own system packages.
    let mut repo = vfs(&[("@dep/op.py", "def f(x: int) -> int: return x")]);
    let alone = inspect(&repo, "@dep/op.py", "f").unwrap().hash;
    repo.add("pixi.lock", LOCK);
    assert_eq!(alone, inspect(&repo, "@dep/op.py", "f").unwrap().hash);
    repo.add("@dep/pixi.lock", LOCK);
    repo.add("@dep/pixi.toml", "");
    assert_ne!(alone, inspect(&repo, "@dep/op.py", "f").unwrap().hash);
}

#[test]
fn review_regressions_single_quotes_git_sha_and_tilde_paths() {
    // Single-quoted '' escapes (real rattler-lock requires_dist) and git+https 40-hex PyPI pins pass.
    let sha = "a".repeat(40);
    let lock = edit("  - libgcc\n", "  - libgcc\n  - 'pkg>=1.0 ; extra == ''dev'''\n")
        .replace("pypi: ./libs/dsp", &format!("pypi: git+https://g.org/dsp#{sha}"));
    let ok = vfs(&[("pixi.toml", ""), ("pixi.lock", &lock)]);
    assert!(validate_sources(&ok).is_ok());

    // Unpinned git+https (short/branch ref) still fails.
    let short_git = edit("pypi: ./libs/dsp", "pypi: git+https://g.org/dsp#main");
    assert!(validate_sources(&vfs(&[("pixi.toml", ""), ("pixi.lock", &short_git)])).is_err());

    // ~/ path escapes and git+file: in pixi.toml are rejected even via system_lock alone.
    for bad in ["[dependencies]\ndsp = { path = '~/dsp' }", "[pypi-dependencies]\na = 'git+file:local'"] {
        let repo = vfs(&[("pixi.toml", bad), ("pixi.lock", LOCK)]);
        assert!(system_lock(&Sources::new(&repo).unwrap(), "").is_err(), "{bad}");
    }

    // Custom [system].lockfile is validated by validate_sources even without root pixi.lock.
    let bad_custom = vfs(&[
        ("tl.toml", "[system]\nlockfile = 'gpu.lock'\nenvironment = 'missing'"),
        ("pixi.toml", ""),
        ("gpu.lock", LOCK),
    ]);
    assert!(validate_sources(&bad_custom).is_err());
}
