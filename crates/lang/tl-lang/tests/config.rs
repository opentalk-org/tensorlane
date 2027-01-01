use tl_core::digest;
use tl_lang::{Lock, Pin, lock, parse_manifest as parse, read_manifest as read};
use tl_source::{InMemoryVfs, Vfs};

const EXAMPLE: &str = r#"
[deps]
utils = { git = "https://github.com/opentalk-org/utils", rev = "v1.4.0" }
audio_prep = { git = "https://github.com/opentalk-org/audio_prep", rev = "v2", store = true }
[python]
requires = ">=3.12"
lockfile = "uv.lock"
[rust]
toolchain = "1.86"
lockfile = "Cargo.lock"
profile = "release"
[run]
eval = { targets = ["pipeline.tlane:eval_report"] }
quick = { targets = ["pipeline.tlane:data"], cache = "REFRESH pipeline.tlane:data" }
"#;
fn fixture() -> InMemoryVfs {
    let mut repo = InMemoryVfs::default();
    repo.add("tl.toml", EXAMPLE);
    repo.add(
        "uv.lock",
        r#"
        version=1
        [[package]]
        name="my-audio-lib"
        version="2.1.1"
    "#,
    );
    repo.add("Cargo.lock", "version=4");
    let deps = parse(EXAMPLE)
        .unwrap()
        .deps
        .into_iter()
        .map(|(name, d)| {
            let hash = digest("config test", [&name]);
            (name, Pin { git: d.git, rev: d.rev, sha: hash[..40].to_string(), path: d.path })
        })
        .collect();
    repo.add("tl.lock", toml::to_string(&Lock { deps, ..Lock::default() }).unwrap());
    repo
}

#[test]
fn config_defaults_and_example() {
    let project = parse("").unwrap().project;
    assert_eq!(project.branch, "main");
    assert_eq!(project.require_clean_git_refs, ["main", "v*"]);
    let repo = fixture();
    let cfg = read(&repo).unwrap();
    assert_eq!(cfg.run["eval"].targets, ["pipeline.tlane:eval_report"]);
    assert!(cfg.run["quick"].cache.as_deref().unwrap().starts_with("REFRESH"));
    assert_eq!(cfg.deps["audio_prep"].store, Some(tl_lang::DependencyStore::Enabled(true)));
    assert_eq!(lock(&repo, &cfg).unwrap().deps["utils"].rev, "v1.4.0");
    assert_eq!(cfg.python.unwrap().lockfile, "uv.lock");
}

#[test]
fn tracked_config_rejects_machine_settings_and_unscoped_targets() {
    for src in [
        "[run]\nx={targets=['a.tlane:events[Metric]']}",
        "[vars]",
        "[gc]",
        "[op.encode]",
        "[actor.agent]",
        "[loop.rl]",
        "[project]\nname='x'",
        "[project]\nbranch='../main'",
        "[stores]",
        "store='local'",
        "[deps.override]",
        "[run]\nqa={targets=['result']}",
        "[run]\nx={targets=['../x.tlane:result']}",
        "[rust]\nlockfile='/tmp/deps'",
        "[python]\nlockfile='../uv.lock'",
        // A same-repository mount is a path and nothing else.
        "[deps]\na={path=''}",
        "[deps]\na={path='../a',rev='main'}",
        "[deps]\na={path='../a',store=true}",
        "[deps]\noverride={path='../a'}",
        // A pinned project's directory lies inside its repository.
        "[deps]\na={git='https://github.com/o/r',rev='main',path='../a'}",
        "[deps]\na={git='https://github.com/o/r',rev='main',path='/a'}",
    ] {
        assert!(parse(src).is_err(), "accepted {src}");
    }
}

#[test]
fn deps_name_a_directory_of_this_repository_or_of_a_pinned_one() {
    let cfg = parse(
        "[deps]\naudio={path='../../libs/audio'}\nprep={git='https://github.com/o/r',rev='main',path='pipelines/prep'}",
    )
    .unwrap();
    assert_eq!(cfg.mounts, [("audio".to_owned(), "../../libs/audio".to_owned())].into());
    // Only the pinned dependency needs a lock entry.
    assert_eq!(cfg.deps.keys().collect::<Vec<_>>(), ["prep"]);
    assert_eq!(cfg.deps["prep"].path.as_deref(), Some("pipelines/prep"));
}

#[test]
fn dep_urls_and_store_opt_in() {
    for bad in [
        "https://github.com.evil/a/b",
        "https://github.com/a/../b",
        "file:///tmp/x",
        "/tmp/x",
        "https://github.com/a/b#v1",
    ] {
        assert!(parse(&EXAMPLE.replace("https://github.com/opentalk-org/utils", bad)).is_err());
    }
    for good in ["'team:data'", "'required'", "'fallback'", "false"] {
        assert!(parse(&EXAMPLE.replace("store = true", &format!("store = {good}"))).is_ok());
    }
    assert!(parse(&EXAMPLE.replace("store = true", "store = 's3://bucket'")).is_err());
}

#[test]
fn offline_lock_drift_fails_closed() {
    let repo = fixture();
    for file in ["tl.lock", "uv.lock", "Cargo.lock"] {
        let mut missing = repo.clone();
        missing.0.remove(file);
        assert!(read(&missing).is_err());
    }
    let old = repo.text("tl.lock").unwrap();
    let sha = lock(&repo, &parse(EXAMPLE).unwrap()).unwrap().deps["utils"].sha.clone();
    for bad in [
        old.replace("v1.4.0", "v1.4.1"),
        old.replace("/utils", "/other"),
        old.replace(&sha, "deadbeef"),
        old.replace(&sha, &"g".repeat(40)),
    ] {
        let mut stale = repo.clone();
        stale.add("tl.lock", bad);
        assert!(read(&stale).is_err());
    }
    let mut unpinned = repo.clone();
    unpinned.add("uv.lock", repo.text("uv.lock").unwrap().replace("2.1.1", ">=2"));
    assert!(read(&unpinned).is_err());
}

#[test]
fn conflicts_and_external_import_requirements() {
    let mut repo = InMemoryVfs::default();
    repo.add("foo.tlane", "import \"@dep/data.tlane\" as d");
    assert!(read(&repo).is_err());
    repo.add("foo.tlane", "let x = 1");
    assert!(read(&repo).is_ok());
    repo.add("foo.py", "<<<<<<< HEAD\nx = 1\n=======\nx = 2\n>>>>>>> main\n");
    assert!(read(&repo).is_err());
}

/// The IDs after each step of edits, by declaration.
fn moved(steps: &[&[(&str, &str)]]) -> Vec<tl_core::Map<String, tl_core::Hash>> {
    let mut roots = tl_core::Map::new();
    let mut count = 0;
    let mut fresh = |name: &str| {
        count += 1;
        digest("test", [format!("{name}{count}")])
    };
    let mut found = Vec::new();
    for files in steps {
        let mut repo = InMemoryVfs::default();
        for (path, text) in *files {
            repo.add(path, *text);
        }
        roots = tl_lang::allocate_roots(&repo, &roots, &mut fresh).unwrap();
        found.push(roots.iter().map(|(name, root)| (name.clone(), root.id.clone())).collect());
    }
    found
}

#[test]
fn an_external_declaration_keeps_its_rows_when_it_moves() {
    const ROW: &str = "type Item { a: int }\ntype Row { key id: int, items: list[Item] }\n";
    let own = format!("{ROW}external x: Row");
    let steps = moved(&[
        &[("a.tlane", &own)],
        // To another file that imports the type, then with its file.
        &[("a.tlane", ROW), ("b.tlane", "import \"a.tlane\" as t\nexternal x: t.Row")],
        &[("c.tlane", ROW), ("d.tlane", "import \"c.tlane\"\nexternal y: Row")],
        &[("c.tlane", "external z: { key id: int, items: list[Item] }\ntype Item { a: int }")],
    ]);
    let ids = steps.iter().map(|step| step.values().next().unwrap()).collect::<Vec<_>>();
    assert!(ids.iter().all(|id| *id == ids[0]), "{steps:?}");
}

#[test]
fn an_external_declaration_never_takes_the_rows_of_another_table() {
    let one = "external x: { key id: int, a: int }";
    for after in [
        // Another type with the same name, another nested type, two candidates.
        &[("b.tlane", "type Row { key id: int, a: str }\nexternal x: Row")][..],
        &[("b.tlane", "type Row { key id: int, a: int }\nexternal y: Row\nexternal z: Row")],
    ] {
        for before in ["type Row { key id: int, a: int }\nexternal x: Row", one] {
            let steps = moved(&[&[("a.tlane", before)], after]);
            let old = steps[0].values().next().unwrap();
            assert!(steps[1].values().all(|id| id != old), "{before} {after:?}");
        }
    }
    let nested =
        |ty: &str| format!("type Item {{ a: {ty} }}\nexternal x: {{ key id: int, items: list[Item] }}");
    let steps = moved(&[&[("a.tlane", &nested("int"))], &[("b.tlane", &nested("str"))]]);
    assert_ne!(steps[0].values().next(), steps[1].values().next());
}

#[test]
fn moved_external_declarations_of_one_type_keep_their_own_rows() {
    let table = |name: &str| format!("external {name}: {{ key id: int }}\n");
    let (orders, returns) = (table("orders"), table("returns"));
    let start = [("a.tlane", orders.as_str()), ("b.tlane", returns.as_str())];
    // The tables trade files.
    let steps = moved(&[&start, &[("a.tlane", &returns), ("b.tlane", &orders)]]);
    assert_eq!(steps[0]["a.tlane:orders"], steps[1]["b.tlane:orders"]);
    assert_eq!(steps[0]["b.tlane:returns"], steps[1]["a.tlane:returns"]);
    // One moves, and a new one is declared where it was.
    let steps = moved(&[&start[..1], &[("a.tlane", &returns), ("b.tlane", &orders)]]);
    assert_eq!(steps[0]["a.tlane:orders"], steps[1]["b.tlane:orders"]);
    assert_ne!(steps[0]["a.tlane:orders"], steps[1]["a.tlane:returns"]);
    // A file with several of them is renamed.
    let both = format!("{orders}{returns}");
    let steps = moved(&[&[("a.tlane", &both)], &[("c.tlane", &both)]]);
    assert!(steps[0].values().eq(steps[1].values()));
}

const PIXI: &str = "version: 6
environments:
  default:
    packages:
      linux-64:
      - conda: https://c.org/linux-64/sox-14.4-h2.conda
packages:
- conda: https://c.org/linux-64/sox-14.4-h2.conda
  md5: cccccccccccccccccccccccccccccccc
";

#[test]
fn system_packages_are_declared_with_a_lock_and_an_environment() {
    assert!(parse("").unwrap().system.is_none());
    let system = parse("[system]").unwrap().system.unwrap();
    assert_eq!((system.lockfile.as_str(), system.environment), ("pixi.lock", None));
    let system = parse("[system]\nlockfile='gpu.lock'\nenvironment='gpu'").unwrap().system.unwrap();
    assert_eq!((system.lockfile.as_str(), system.environment.as_deref()), ("gpu.lock", Some("gpu")));
    for bad in [
        "lockfile='../pixi.lock'",
        "lockfile='/tmp/pixi.lock'",
        "lockfile='env/pixi.lock'",
        "environment=''",
        "environment='../gpu'",
        "channels=['conda-forge']",
    ] {
        assert!(parse(&format!("[system]\n{bad}")).is_err(), "{bad}");
    }
    for section in ["python", "rust", "system"] {
        for name in ["pixi.yaml", "lock", "pixi.lock.yml", "tl.lock"] {
            let error = parse(&format!("[{section}]\nlockfile='{name}'")).unwrap_err().to_string();
            assert!(error.contains(&format!("lockfile {name} must be named *.lock")), "{section} {error}");
        }
        parse(&format!("[{section}]\nlockfile='custom.lock'")).unwrap();
    }

    let mut repo = InMemoryVfs::default();
    repo.add("tl.toml", "[system]\nenvironment='default'");
    assert!(read(&repo).unwrap_err().to_string().contains("pixi.lock: missing system package lock"));
    repo.add("pixi.lock", PIXI);
    // The lock needs its manifest whether or not the settings name it.
    for settings in ["[system]", ""] {
        repo.add("tl.toml", settings);
        assert!(read(&repo).unwrap_err().to_string().contains("pixi.lock: missing pixi.toml"));
    }
    repo.add("pixi.toml", "[workspace]");
    read(&repo).unwrap();
    repo.add("tl.toml", "[system]\nenvironment='gpu'");
    assert!(read(&repo).unwrap_err().to_string().contains("missing environment gpu"));
}

#[test]
fn locked_checks_pin_the_pixi_manifest_and_its_lock() {
    let mut repo = InMemoryVfs::default();
    repo.add("pixi.toml", "[workspace]\nchannels=['conda-forge']\n[dependencies]\nsox='14.*'");
    repo.add("pixi.lock", PIXI);
    repo.add("tools/pixi.toml", "[workspace]");
    repo.add("tools/pixi.lock", PIXI);
    let inputs = |toml: &str| tl_lang::package_inputs(&repo, &parse(toml).unwrap()).unwrap();
    let custom = inputs("[system]\nlockfile='system.lock'").outputs;
    assert_eq!(custom["pixi.toml"], "system.lock");
    assert_eq!(custom["tools/pixi.toml"], "tools/pixi.lock");
    let found = inputs("");
    assert_eq!(found.outputs["pixi.toml"], "pixi.lock");

    let error = |repo: &InMemoryVfs| tl_lang::project_pins(repo, true).unwrap_err().to_string();
    assert!(error(&repo).contains("pixi.toml: missing package pin"));
    let mut packages = found.hashes;
    let pin = |packages: &tl_core::Map<String, tl_core::Hash>| {
        toml::to_string(&Lock { packages: packages.clone(), ..Lock::default() }).unwrap()
    };
    let mut unpinned = repo.clone();
    unpinned.add("tl.lock", pin(&packages));
    assert!(error(&unpinned).contains("pixi.lock: missing package pin"));
    for lock in ["pixi.lock", "tools/pixi.lock"] {
        packages.insert(lock.into(), tl_lang::package_hash(&repo, lock).unwrap());
    }
    repo.add("tl.lock", pin(&packages));
    tl_lang::project_pins(&repo, true).unwrap();

    let mut commented = repo.clone();
    commented.add("pixi.lock", format!("# pixi\n{PIXI}"));
    tl_lang::project_pins(&commented, true).unwrap();
    let mut missing = repo.clone();
    missing.0.remove("pixi.lock");
    assert!(tl_lang::project_pins(&missing, true).is_err());
    for (file, text) in [
        ("pixi.lock", PIXI.replace("cccc", "dddd")),
        ("pixi.toml", "[workspace]\nchannels=['conda-forge']\n[dependencies]\nsox='15.*'".into()),
    ] {
        let mut changed = repo.clone();
        changed.add(file, text);
        assert!(error(&changed).contains(&format!("{file} changed")), "{file}");
    }
}
