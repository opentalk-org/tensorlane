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
            (name, Pin { git: d.git, rev: d.rev, sha: hash[..40].to_string() })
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
        "[deps]\na={path='../a'}",
    ] {
        assert!(parse(src).is_err(), "accepted {src}");
    }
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
