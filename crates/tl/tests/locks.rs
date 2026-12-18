use std::{
    fs,
    path::Path,
    process::{Command, Output},
};
use tempfile::{TempDir, tempdir};

fn repo() -> TempDir {
    let dir = tempdir().unwrap();
    git(dir.path(), &["init", "-q"]);
    dir
}

fn git(dir: &Path, args: &[&str]) {
    let status = Command::new("git").current_dir(dir).args(args).status().unwrap();
    assert!(status.success());
}

fn check(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_tl"))
        .current_dir(dir)
        .arg("check")
        .args(args)
        .env("CARGO_NET_OFFLINE", "true")
        .env("UV_OFFLINE", "1")
        .env("GIT_ALLOW_PROTOCOL", "file")
        .output()
        .unwrap()
}

fn pass(out: Output) {
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
}

#[test]
fn cargo_manifest_and_lock_are_verified_offline() {
    let repo = repo();
    let root = repo.path();
    fs::write(root.join("Cargo.toml"), "[package]\nname='demo'\nversion='1.0.0'\nedition='2024'").unwrap();
    fs::write(root.join("tl.toml"), "[rust]").unwrap();
    fs::create_dir(root.join("src")).unwrap();
    fs::write(root.join("src/lib.rs"), "pub fn multiply(x:i64)->i64 {x*2}").unwrap();
    fs::write(
        root.join("main.tlane"),
        "from \"src/lib.rs\" import multiply\nlet a=[1] let b=multiply(a.value)",
    )
    .unwrap();
    assert!(!check(root, &["--locked"]).status.success());
    pass(check(root, &["--update-lock"]));
    pass(check(root, &["--locked"]));
    assert!(!root.join("target").exists());
    let pins = fs::read_to_string(root.join("tl.lock")).unwrap();
    let incomplete = pins.lines().filter(|s| !s.contains("Cargo.lock")).collect::<Vec<_>>().join("\n");
    fs::write(root.join("tl.lock"), incomplete).unwrap();
    assert!(!check(root, &["--locked"]).status.success());
    fs::write(root.join("tl.lock"), pins).unwrap();
    fs::write(root.join("Cargo.lock"), "version=4").unwrap();
    assert!(!check(root, &["--locked"]).status.success());
}

#[test]
fn offline_git_pin_uses_retained_tree() {
    let repo = repo();
    let root = repo.path();
    let dep = super_repo();
    git(
        root,
        &["config", &format!("url.{}.insteadOf", dep.path().display()), "https://github.com/example/shared"],
    );
    fs::write(root.join("tl.toml"), "[deps]\nshared={git='https://github.com/example/shared',rev='HEAD'}")
        .unwrap();
    fs::write(root.join("main.tlane"), "import \"@shared/input.tlane\" as shared\nlet a=shared.rows")
        .unwrap();
    pass(check(root, &["--update-lock"]));
    drop(dep);
    pass(check(root, &["--locked"]));
    fs::write(root.join("tl.toml"), "[deps]\nshared={git='https://github.com/example/shared',rev='v2'}")
        .unwrap();
    assert!(!check(root, &[]).status.success());
}

fn super_repo() -> TempDir {
    let dep = repo();
    fs::write(dep.path().join("input.tlane"), "import \"values.tlane\" as source\nlet rows=source.data")
        .unwrap();
    fs::write(dep.path().join("values.tlane"), "let data=[1,2]").unwrap();
    git(dep.path(), &["add", "input.tlane", "values.tlane"]);
    git(
        dep.path(),
        &["-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-qm", "fixture"],
    );
    dep
}

#[test]
fn rejected_overrides_never_replace_the_previous_dependency_lock() {
    let caller = repo();
    let root = caller.path();
    let source = super_repo();
    let local = super_repo();
    git(
        root,
        &[
            "config",
            &format!("url.{}.insteadOf", source.path().display()),
            "https://github.com/example/shared",
        ],
    );
    fs::write(root.join("tl.toml"), "[deps]\nshared={git='https://github.com/example/shared',rev='HEAD'}")
        .unwrap();
    fs::write(root.join("main.tlane"), "import \"@shared/input.tlane\" as shared let out=shared.rows")
        .unwrap();
    pass(check(root, &["--update-lock"]));
    let lock = root.join("tl.lock");
    let original = fs::read_to_string(&lock).unwrap();
    let kept = format!("# previous lock\n{original}");
    fs::write(&lock, &kept).unwrap();
    let settings = root.join("tl.local.toml");
    let valid = format!("[deps.override]\nshared={{path={:?}}}", local.path());
    fs::write(
        local.path().join("tl.toml"),
        "[deps]\nchild={git='https://github.com/example/child',rev='HEAD'}",
    )
    .unwrap();
    for config in [
        "deps=7",
        "[deps.override]\nother={path='.'}",
        "[deps.override]\nshared={path='missing'}",
        "[deps.override]\nshared={path=''}",
        "[deps.override]\nshared={path='.'}",
        &valid,
    ] {
        fs::write(&settings, config).unwrap();
        let failed = check(root, &["--update-lock"]);
        assert!(!failed.status.success(), "accepted {config}");
        assert_eq!(fs::read_to_string(&lock).unwrap(), kept, "replaced lock for {config}");
    }
    // The local checkout may have unpinned package edits. Updating the
    // caller must neither resolve nor write its private package manifests.
    fs::write(local.path().join("tl.toml"), "").unwrap();
    fs::write(local.path().join("pyproject.toml"), "[project]\nname='local'\nversion='1.0'").unwrap();
    pass(check(root, &["--update-lock"]));
    assert_eq!(fs::read_to_string(lock).unwrap(), original);
    assert!(!local.path().join("tl.lock").exists());
    assert!(!local.path().join("uv.lock").exists());
}

#[test]
fn nested_update_fetches_the_locked_commit_and_preserves_a_previous_lock_on_failure() {
    let encode =
        |alias: &str| format!("[deps.{alias}]\ngit='https://github.com/example/{alias}'\nrev='HEAD'\n");
    let publish = |root: &Path| {
        git(root, &["add", "-A"]);
        git(
            root,
            &["-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-qm", "fixture"],
        );
    };
    let leaf = repo();
    fs::write(leaf.path().join("data.tlane"), "let original=[2,3]").unwrap();
    publish(leaf.path());
    let sha = Command::new("git").current_dir(leaf.path()).args(["rev-parse", "HEAD"]).output().unwrap();
    assert!(sha.status.success());
    let sha = String::from_utf8(sha.stdout).unwrap();
    fs::write(leaf.path().join("data.tlane"), "let replacement=[1]").unwrap();
    publish(leaf.path());

    let parent = repo();
    let file = parent.path().join("tl.lock");
    fs::write(parent.path().join("tl.toml"), encode("leaf")).unwrap();
    fs::write(&file, format!("{}sha='{}'", encode("leaf"), sha.trim())).unwrap();
    fs::write(parent.path().join("input.tlane"), "import \"@leaf/data.tlane\" as d let rows=d.original")
        .unwrap();
    publish(parent.path());
    let caller = repo();
    let root = caller.path();
    for (name, dir) in [("leaf", leaf.path()), ("parent", parent.path())] {
        git(
            root,
            &[
                "config",
                &format!("url.{}.insteadOf", dir.display()),
                &format!("https://github.com/example/{name}"),
            ],
        );
    }
    fs::write(root.join("tl.toml"), encode("parent")).unwrap();
    fs::write(root.join("main.tlane"), "import \"@parent/input.tlane\" as p let out=p.rows").unwrap();
    pass(check(root, &["--update-lock"]));
    let before = fs::read_to_string(root.join("tl.lock")).unwrap();
    assert!(before.contains("deps.parent"));
    assert!(!before.contains("deps.leaf"));
    let refs = Command::new("git")
        .current_dir(root)
        .args(["for-each-ref", "--format=%(objectname)", "refs/tl/deps"])
        .output()
        .unwrap();
    assert!(refs.status.success());
    let refs = String::from_utf8(refs.stdout).unwrap();
    assert_eq!(refs.lines().count(), 2);
    assert!(refs.lines().any(|id| id == sha.trim()), "missing exact child keep-ref");
    fs::write(&file, format!("{}sha='{}'", encode("leaf"), "e".repeat(40))).unwrap();
    publish(parent.path());
    let rejected = check(root, &["--update-lock"]);
    assert!(!rejected.status.success());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("fetch"));
    assert_eq!(fs::read_to_string(root.join("tl.lock")).unwrap(), before);
    drop((leaf, parent));
    pass(check(root, &["--locked"]));
}

#[test]
fn uv_and_script_pins_ignore_python_body_edits() {
    let repo = repo();
    let root = repo.path();
    fs::write(root.join("tl.toml"), "[python]").unwrap();
    fs::write(
        root.join("pyproject.toml"),
        "[project]\nname='example'\nversion='0.1.0'\nrequires-python='>=3.11'",
    )
    .unwrap();
    let src =
        "# /// script\n# requires-python = '>=3.11'\n# dependencies = []\n# ///\ndef f()->int: return 1\n";
    fs::write(root.join("entry.py"), src).unwrap();
    fs::write(root.join("main.tlane"), "from \"entry.py\" import f\nlet out=f()").unwrap();
    pass(check(root, &["--update-lock"]));
    assert!(root.join("entry.py.lock").exists());
    assert!(root.join("uv.lock").exists());
    fs::write(root.join("entry.py"), src.replace("return 1", "return 2")).unwrap();
    pass(check(root, &["--locked"]));
    fs::write(root.join("entry.py"), src.replace("3.11", "3.12")).unwrap();
    assert!(!check(root, &["--locked"]).status.success());
}

#[test]
fn shared_and_independent_cargo_locks() {
    let repo = repo();
    let root = repo.path();
    fs::write(root.join("Cargo.toml"), "[workspace]\nmembers=['members/*']\nexclude=['extra']\nresolver='3'")
        .unwrap();
    for (path, name) in [("members/one", "one"), ("extra", "extra")] {
        let dir = root.join(path);
        fs::create_dir_all(dir.join("src")).unwrap();
        fs::write(
            dir.join("Cargo.toml"),
            format!("[package]\nname='{name}'\nversion='1.0.0'\nedition='2024'"),
        )
        .unwrap();
        fs::write(dir.join("src/lib.rs"), "").unwrap();
    }
    pass(check(root, &["--update-lock"]));
    pass(check(root, &["--locked"]));
    assert!(root.join("Cargo.lock").exists());
    assert!(root.join("extra/Cargo.lock").exists());
    assert!(!root.join("members/one/Cargo.lock").exists());
}

#[test]
fn sibling_dependency_is_locked_from_one_git_root_and_cannot_escape_it() {
    let dir = repo();
    let root = dir.path();
    fs::write(root.join("Cargo.toml"), "[workspace]\nmembers=['crates/*']\nresolver='3'").unwrap();
    fs::write(root.join("tl.toml"), "[run.all]\ntargets=['pipeline/run.tlane:out']").unwrap();
    for (name, body) in
        [("app", "pub fn f(x:i64)->i64 { helper::g(x) }"), ("helper", "pub fn g(x:i64)->i64 { x + 1 }")]
    {
        let path = root.join("crates").join(name);
        fs::create_dir_all(path.join("src")).unwrap();
        fs::write(path.join("src/lib.rs"), body).unwrap();
        fs::write(
            path.join("Cargo.toml"),
            format!("[package]\nname='{name}'\nversion='1.0.0'\nedition='2024'"),
        )
        .unwrap();
    }
    let app = root.join("crates/app/Cargo.toml");
    let manifest = fs::read_to_string(&app).unwrap() + "\n[dependencies]\nhelper={path='../helper'}";
    fs::write(&app, &manifest).unwrap();
    let pipeline = root.join("pipeline");
    fs::create_dir(&pipeline).unwrap();
    fs::write(
        pipeline.join("run.tlane"),
        "from \"crates/app/src/lib.rs\" import f\nlet a=[1] let out=f(a.value)",
    )
    .unwrap();
    pass(check(root, &["--update-lock"]));
    pass(check(root, &["--locked", "--deny-warnings"]));
    pass(check(&pipeline, &["--locked", "--deny-warnings"]));
    let before = fs::read(root.join("tl.lock")).unwrap();
    assert!(!pipeline.join("tl.lock").exists());
    fs::write(app, manifest.replace("../helper", "../../../helper")).unwrap();
    let failed = check(root, &["--update-lock"]);
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("escapes repository"));
    assert_eq!(fs::read(root.join("tl.lock")).unwrap(), before);
}
