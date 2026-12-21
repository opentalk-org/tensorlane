//! Loading and resolution scenarios, plus helpers shared with module tests.

use crate::*;
use manifest::{GitSha, GitUrl, LocalPath, RepoPath};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

// ---- helpers ----

/// A directory under the system temporary directory, removed on drop.
pub(crate) struct TempDir(PathBuf);

impl TempDir {
    pub(crate) fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("tl-project-{}-{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    pub(crate) fn path(&self) -> &Path {
        &self.0
    }

    pub(crate) fn write(&self, path: &str, text: &str) {
        let path = self.0.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Commits `files` to the Git repository at `dir`, creating it first, and returns the commit.
pub(crate) fn git_repo(dir: &Path, files: &[(&str, &str)]) -> String {
    let git = |args: &[&str]| {
        let output = Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(["-c", "user.name=test", "-c", "user.email=test@example.invalid"])
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&output.stderr));
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    };
    if !dir.join(".git").exists() {
        std::fs::create_dir_all(dir).unwrap();
        git(&["init", "--quiet"]);
    }
    for (path, text) in files {
        let path = dir.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
    git(&["add", "--all"]);
    git(&["commit", "--quiet", "--allow-empty", "-m", "commit"]);
    git(&["rev-parse", "HEAD"])
}

fn path(s: &str) -> RepoPath {
    RepoPath::try_from(s.to_owned()).unwrap()
}

type Files = Vec<(String, String)>;

fn files(files: &[(&str, &str)]) -> Files {
    files.iter().map(|(p, t)| ((*p).to_owned(), (*t).to_owned())).collect()
}

fn memory(files: &Files) -> Box<dyn Source> {
    Box::new(MemorySource::new(files.iter().map(|(p, t)| (path(p), t.clone()))))
}

/// Serves overrides and Git dependencies from memory and records each fetch.
#[derive(Default)]
struct Fixture {
    local: BTreeMap<String, Files>,
    remote: BTreeMap<(String, String), Files>,
    fetched: RefCell<Vec<String>>,
}

impl Fixture {
    fn remote(mut self, url: &str, sha: &str, tree: &[(&str, &str)]) -> Self {
        self.remote.insert((url.to_owned(), sha.to_owned()), files(tree));
        self
    }

    fn local(mut self, path: &str, tree: &[(&str, &str)]) -> Self {
        self.local.insert(path.to_owned(), files(tree));
        self
    }
}

impl Loader for Fixture {
    fn local(&self, path: &LocalPath) -> std::io::Result<Box<dyn Source>> {
        self.local.get(path.as_str()).map(memory).ok_or_else(|| std::io::ErrorKind::NotFound.into())
    }

    fn remote(&self, url: &GitUrl, sha: &GitSha) -> Result<Box<dyn Source>, GitError> {
        self.fetched.borrow_mut().push(format!("{}@{}", url.repository().1, &sha.as_str()[..1]));
        self.remote
            .get(&(url.to_string(), sha.to_string()))
            .map(memory)
            .ok_or_else(|| GitError::MissingCommit { url: url.clone(), sha: sha.clone() })
    }
}

fn load(root: &[(&str, &str)], loader: &Fixture) -> Result<Project, LoadErrors> {
    Project::load(memory(&files(root)), loader)
}

/// The rendered errors of a load expected to fail, one line each.
fn load_errors(root: &[(&str, &str)], loader: &Fixture) -> Vec<String> {
    match load(root, loader) {
        Ok(_) => panic!("loaded unexpectedly"),
        Err(e) => e.to_string().lines().map(str::to_owned).collect(),
    }
}

fn sha(c: char) -> String {
    c.to_string().repeat(40)
}

fn dep(name: &str, rev: &str) -> String {
    format!("{name} = {{ git = \"https://github.com/org/{name}\", rev = \"{rev}\" }}\n")
}

fn pin(name: &str, rev: &str, sha: &str) -> String {
    format!("[deps.{name}]\ngit = \"https://github.com/org/{name}\"\nrev = \"{rev}\"\nsha = \"{sha}\"\n")
}

fn url(name: &str) -> String {
    format!("https://github.com/org/{name}")
}

/// The file at `path` in `package`.
fn file(project: &Project, package: PackageId, path: &str) -> FileId {
    project.package(package).files.iter().copied().find(|&f| project.file(f).path.as_str() == path).unwrap()
}

/// `package-origin:path` of each file, to compare resolutions readably.
fn names(project: &Project, ids: &[FileId]) -> Vec<String> {
    ids.iter()
        .map(|&id| {
            let file = project.file(id);
            match &project.package(file.package).origin {
                Origin::Root => file.path.to_string(),
                Origin::Git { url, .. } => format!("@{}:{}", url.repository().1, file.path),
                Origin::Override(dir) => format!("{dir}:{}", file.path),
            }
        })
        .collect()
}

// ---- a root with two dependencies that share a third ----

fn root_files() -> Vec<(&'static str, String)> {
    vec![
        (
            "tl.toml",
            format!("[deps]\n{}{}[python]\nlockfile = \"uv.lock\"\n", dep("a", "v1"), dep("b", "main")),
        ),
        ("tl.lock", format!("{}\n{}", pin("a", "v1", &sha('a')), pin("b", "main", &sha('b')))),
        ("uv.lock", "[[package]]\nname = \"my-lib\"\nversion = \"1.0\"\n".into()),
        ("main.tlane", "import \"types.tlane\"".into()),
        ("types.tlane", String::new()),
        ("models/x.tlane", String::new()),
        ("models/y.tlane", String::new()),
        ("models/sub/z.tlane", String::new()),
        ("ops/f.py", String::new()),
        ("my_lib/__init__.py", String::new()),
        ("my_lib/ops.pyi", String::new()),
        ("my_lib/ops.py", String::new()),
        (".venv/lib/site.py", String::new()),
        ("ops/__pycache__/f.cpython.pyc", String::new()),
        (".hidden.tlane", String::new()),
        ("data/in.jsonl", String::new()),
        ("notes.md", String::new()),
    ]
}

fn borrowed<'a>(files: &'a [(&'static str, String)]) -> Vec<(&'static str, &'a str)> {
    files.iter().map(|(p, t)| (*p, t.as_str())).collect()
}

fn deps() -> Fixture {
    let c_dep = format!("[deps]\n{}", dep("c", "v2"));
    let c_pin = pin("c", "v2", &sha('c'));
    Fixture::default()
        .remote(
            &url("a"),
            &sha('a'),
            &[
                ("tl.toml", &c_dep),
                ("tl.lock", &c_pin),
                ("lib.tlane", ""),
                ("types.tlane", ""),
                ("helpers.py", ""),
            ],
        )
        .remote(&url("b"), &sha('b'), &[("tl.toml", &c_dep), ("tl.lock", &c_pin)])
        .remote(&url("c"), &sha('c'), &[("c.tlane", "")])
}

fn loaded() -> (Project, Fixture) {
    let loader = deps();
    let project = load(&borrowed(&root_files()), &loader).unwrap_or_else(|e| panic!("{e}"));
    (project, loader)
}

#[test]
fn loads_the_root_and_every_dependency_once() {
    let (project, loader) = loaded();
    let origins: Vec<String> = project.packages().map(|p| p.origin.to_string()).collect();
    assert_eq!(
        origins,
        [
            ".",
            "https://github.com/org/a@aaaaaaaaaaaa",
            "https://github.com/org/b@bbbbbbbbbbbb",
            "https://github.com/org/c@cccccccccccc"
        ]
    );
    // `c` is reached through both `a` and `b` but fetched and loaded once.
    assert_eq!(*loader.fetched.borrow(), ["a@a", "b@b", "c@c"]);
    let deps = |p: PackageId| -> Vec<(String, PackageId)> {
        project.package(p).deps.iter().map(|(name, &id)| (name.to_string(), id)).collect()
    };
    let (a, b, c) = (PackageId::new(1), PackageId::new(2), PackageId::new(3));
    assert_eq!(deps(PackageId::ROOT), [("a".into(), a), ("b".into(), b)]);
    assert_eq!(deps(a), [("c".into(), c)]);
    assert_eq!(deps(b), [("c".into(), c)]);
    assert!(deps(c).is_empty());
    assert!(project.root().local.is_none());
}

#[test]
fn discovery_loads_manifests_and_sources_only() {
    let (project, _) = loaded();
    let root: Vec<_> = project.root().files.iter().map(|&f| project.file(f).path.to_string()).collect();
    assert_eq!(
        root,
        [
            "main.tlane",
            "models/sub/z.tlane",
            "models/x.tlane",
            "models/y.tlane",
            "my_lib/__init__.py",
            "my_lib/ops.py",
            "my_lib/ops.pyi",
            "ops/f.py",
            "tl.lock",
            "tl.toml",
            "types.tlane",
            "uv.lock",
        ]
    );
    let modules: Vec<_> = project.modules(PackageId::ROOT).collect();
    assert_eq!(
        names(&project, &modules),
        ["main.tlane", "models/sub/z.tlane", "models/x.tlane", "models/y.tlane", "types.tlane"]
    );
    let main = project.file(file(&project, PackageId::ROOT, "main.tlane"));
    assert_eq!((main.kind, main.text.as_str()), (FileKind::Module, "import \"types.tlane\""));
    assert_eq!(project.file(file(&project, PackageId::ROOT, "tl.lock")).kind, FileKind::Manifest);
    assert_eq!(project.file(file(&project, PackageId::ROOT, "ops/f.py")).kind, FileKind::Python);
}

#[test]
fn resolves_modules_globs_and_dependency_paths() {
    let (project, _) = loaded();
    let main = file(&project, PackageId::ROOT, "main.tlane");
    let module = |from, path| names(&project, &project.resolve_module(from, path).unwrap());
    assert_eq!(module(main, "types.tlane"), ["types.tlane"]);
    assert_eq!(module(main, "models/*.tlane"), ["models/x.tlane", "models/y.tlane"]);
    assert_eq!(module(main, "models/*/*.tlane"), ["models/sub/z.tlane"]);
    assert_eq!(module(main, "@a/lib.tlane"), ["@a:lib.tlane"]);
    // Inside a dependency, paths and `@` names are that dependency's own.
    let lib = file(&project, PackageId::new(1), "lib.tlane");
    assert_eq!(module(lib, "types.tlane"), ["@a:types.tlane"]);
    assert_eq!(module(lib, "@c/c.tlane"), ["@c:c.tlane"]);
    let leaf = |from, path| names(&project, &[project.resolve_leaf(from, path).unwrap()]);
    assert_eq!(leaf(main, "ops/f.py"), ["ops/f.py"]);
    assert_eq!(leaf(main, "@a/helpers.py"), ["@a:helpers.py"]);
}

#[test]
fn resolution_errors() {
    let (project, _) = loaded();
    let main = file(&project, PackageId::ROOT, "main.tlane");
    let module = |path| project.resolve_module(main, path).unwrap_err().to_string();
    let leaf = |path| project.resolve_leaf(main, path).unwrap_err().to_string();
    assert_eq!(module("ops/f.py"), "`ops/f.py` is not a `.tlane` file");
    assert_eq!(leaf("types.tlane"), "`types.tlane` is not a `.py` file");
    for invalid in
        ["/types.tlane", "../types.tlane", "models//x.tlane", "./types.tlane", "@/x.tlane", "@a.tlane"]
    {
        assert!(module(invalid).contains("is not a relative path inside the package"), "{invalid}");
    }
    assert!(leaf("ops/*.py").contains("is not a relative path"));
    assert_eq!(module("missing.tlane"), "no file `missing.tlane`");
    assert_eq!(module("@a/missing.tlane"), "no file `@a/missing.tlane`");
    assert_eq!(module("nothing/*.tlane"), "no module matches `nothing/*.tlane`");
    // Only declared dependencies are importable, not their dependencies.
    assert_eq!(module("@c/c.tlane"), "`@c` is not a dependency declared in this package's `tl.toml`");
    // Hidden and unloaded files do not resolve.
    assert_eq!(module(".hidden.tlane"), "no file `.hidden.tlane`");
    assert_eq!(leaf(".venv/lib/site.py"), "no file `.venv/lib/site.py`");
}

#[test]
fn package_imports_need_a_pin_and_prefer_stubs() {
    let (project, _) = loaded();
    let main = file(&project, PackageId::ROOT, "main.tlane");
    let package = |module| project.resolve_package(main, module).map(|f| names(&project, &[f]).remove(0));
    assert_eq!(package("my_lib.ops").unwrap(), "my_lib/ops.pyi");
    assert_eq!(package("my_lib").unwrap(), "my_lib/__init__.py");
    let error = |module| package(module).unwrap_err().to_string();
    assert_eq!(error("numpy"), "package `numpy` is not pinned in this package's Python lockfile");
    assert_eq!(error("my_lib.missing"), "no `.pyi` or `.py` file for `my_lib.missing` in this package");
    assert!(error("my-lib.ops").contains("is not a relative path"));
    // A dependency has its own Python lockfile; `a` pins nothing.
    let lib = file(&project, PackageId::new(1), "lib.tlane");
    assert!(matches!(project.resolve_package(lib, "my_lib.ops"), Err(ResolveError::UnpinnedPackage { .. })));
}

#[test]
fn root_overrides_replace_pins() {
    let mut root = root_files();
    root.push(("tl.local.toml", "[deps.override]\na = { path = \"../a-dev\" }\n".into()));
    let c_dep = format!("[deps]\n{}", dep("c", "v2"));
    let c_pin = pin("c", "v2", &sha('c'));
    let loader = deps().local("../a-dev", &[("tl.toml", &c_dep), ("tl.lock", &c_pin), ("dev.tlane", "")]);
    let project = load(&borrowed(&root), &loader).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(*loader.fetched.borrow(), ["b@b", "c@c"]);
    let a = project.root().deps.iter().find(|(n, _)| n.as_str() == "a").map(|(_, &id)| id).unwrap();
    assert_eq!(project.package(a).origin.to_string(), "../a-dev");
    let main = file(&project, PackageId::ROOT, "main.tlane");
    assert_eq!(
        names(&project, &project.resolve_module(main, "@a/dev.tlane").unwrap()),
        ["../a-dev:dev.tlane"]
    );
    assert!(project.root().local.is_some());
}

#[test]
fn only_the_root_reads_its_local_settings() {
    let local = "[deps.override]\nc = { path = \"../c-dev\" }\n";
    let c_dep = format!("[deps]\n{}", dep("c", "v2"));
    let c_pin = pin("c", "v2", &sha('c'));
    let loader = deps().remote(
        &url("a"),
        &sha('a'),
        &[("tl.toml", &c_dep), ("tl.lock", &c_pin), ("tl.local.toml", local), ("lib.tlane", "")],
    );
    let project = load(&borrowed(&root_files()), &loader).unwrap_or_else(|e| panic!("{e}"));
    let a = project.package(PackageId::new(1));
    assert!(a.local.is_none());
    assert_eq!(
        project.package(a.deps.values().next().copied().unwrap()).origin.to_string(),
        "https://github.com/org/c@cccccccccccc"
    );
}

// ---- errors ----

#[test]
fn pin_and_override_errors_are_all_reported_with_locations() {
    let tl_toml = format!("[deps]\n{}{}{}", dep("a", "v1"), dep("b", "main"), dep("d", "v1"));
    let tl_lock = format!(
        "{}\n{}\n{}",
        pin("a", "v0", &sha('a')),
        pin("b", "main", &sha('b')),
        pin("e", "v1", &sha('e'))
    );
    let local = "[deps.override]\nz = { path = \"../z\" }\n";
    let errors =
        load_errors(&[("tl.toml", &tl_toml), ("tl.lock", &tl_lock), ("tl.local.toml", local)], &deps());
    assert_eq!(
        errors,
        [
            "tl.lock:1:7: the pin for `a` in `tl.lock` does not match `tl.toml`; run `tl check --update-lock`",
            "tl.toml:4:1: dependency `d` is not pinned in `tl.lock`; run `tl check --update-lock`",
            "tl.lock:11:7: `tl.lock` pins `e`, which `tl.toml` does not declare; run `tl check --update-lock`",
            "tl.local.toml:2:1: `[deps.override]` names `z`, which `tl.toml` does not declare",
        ]
    );
}

#[test]
fn manifest_errors_point_into_the_file_and_loading_continues() {
    let tl_toml = format!("[deps]\n{}[project]\nbranche = \"main\"\n", dep("a", "v1"));
    let tl_lock = pin("a", "v1", &sha('a'));
    let loader = deps().remote(&url("a"), &sha('a'), &[("tl.toml", "[deps\n")]);
    let errors =
        load_errors(&[("tl.toml", &tl_toml), ("tl.lock", &tl_lock), ("uv.lock", "not toml")], &loader);
    // `tl.toml` is unreadable, so its dependencies are unknown and the pin for `a` is unused.
    assert_eq!(errors.len(), 2, "{errors:#?}");
    assert!(errors[0].starts_with("tl.toml:4:1: unknown field `branche`"), "{}", errors[0]);
    assert!(errors[1].starts_with("tl.lock:1:7: `tl.lock` pins `a`"), "{}", errors[1]);

    // Errors inside a dependency's manifest name the dependency.
    let root = [("tl.toml", dep("a", "v1")), ("tl.lock", pin("a", "v1", &sha('a')))];
    let root = [("tl.toml", format!("[deps]\n{}", root[0].1)), ("tl.lock", root[1].1.clone())];
    let errors = load_errors(&borrowed(&root), &loader);
    assert_eq!(errors, ["https://github.com/org/a@aaaaaaaaaaaa/tl.toml:1:6: unclosed table, expected `]`"]);
}

#[test]
fn fetch_and_override_failures_point_at_the_declaration() {
    let tl_toml = format!("[deps]\n{}{}", dep("a", "v1"), dep("b", "main"));
    let tl_lock = format!("{}\n{}", pin("a", "v1", &sha('f')), pin("b", "main", &sha('b')));
    let local = "[deps.override]\nb = { path = \"../nowhere\" }\n";
    let errors =
        load_errors(&[("tl.toml", &tl_toml), ("tl.lock", &tl_lock), ("tl.local.toml", local)], &deps());
    assert_eq!(
        errors,
        [
            "tl.toml:2:1: cannot fetch dependency `a`: https://github.com/org/a has no commit ffffffffffffffffffffffffffffffffffffffff",
            "tl.toml:3:1: cannot open `../nowhere`, the override for `b`: entity not found",
        ]
    );
}

// ---- the reference project ----

const EXAMPLES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples");

/// The examples' tracked files, read through `DirSource`, plus `extra` files. A local `tl install`
/// leaves `tl.lock` and maybe `tl.local.toml` behind; they are left out so results do not depend
/// on the checkout.
fn examples(extra: &[(&str, &str)]) -> Files {
    let source = DirSource::new(EXAMPLES);
    let mut files: Files = source
        .paths()
        .unwrap()
        .into_iter()
        .filter(|p| !matches!(p.as_str(), "tl.lock" | "tl.local.toml"))
        .map(|p| (p.to_string(), source.read(&p).unwrap()))
        .collect();
    files.extend(extra.iter().map(|(p, t)| ((*p).to_owned(), (*t).to_owned())));
    files
}

#[test]
fn the_examples_need_a_lock() {
    let errors = match Project::load(memory(&examples(&[])), &Fixture::default()) {
        Ok(_) => panic!("loaded without a lock"),
        Err(e) => e.to_string(),
    };
    assert_eq!(
        errors.lines().collect::<Vec<_>>(),
        [
            "tl.toml:13:1: dependency `audio_prep` is not pinned in `tl.lock`; run `tl check --update-lock`",
            "tl.toml:12:1: dependency `utils` is not pinned in `tl.lock`; run `tl check --update-lock`",
        ]
    );
}

#[test]
fn the_examples_resolve_every_import_of_the_pipeline() {
    let lock = format!(
        "[deps.audio_prep]\ngit = \"https://github.com/opentalk-org/audio_prep\"\nrev = \"v2.1.0\"\nsha = \"{}\"\n\n\
         [deps.utils]\ngit = \"https://github.com/opentalk-org/utils\"\nrev = \"v1.4.0\"\nsha = \"{}\"\n",
        sha('1'),
        sha('2')
    );
    let loader = Fixture::default()
        .remote("https://github.com/opentalk-org/audio_prep", &sha('1'), &[("pipeline.tlane", "")])
        .remote("https://github.com/opentalk-org/utils", &sha('2'), &[("nlp.py", "")]);
    let project =
        Project::load(memory(&examples(&[("tl.lock", &lock)])), &loader).unwrap_or_else(|e| panic!("{e}"));
    let pipeline = file(&project, PackageId::ROOT, "pipeline.tlane");
    let module = |path| names(&project, &project.resolve_module(pipeline, path).unwrap());
    let leaf = |path| names(&project, &[project.resolve_leaf(pipeline, path).unwrap()]);
    assert_eq!(module("types.tlane"), ["types.tlane"]);
    assert_eq!(module("models/bge.tlane"), ["models/bge.tlane"]);
    assert_eq!(module("models/*.tlane"), ["models/bge.tlane", "models/compact.tlane"]);
    assert_eq!(module("@audio_prep/pipeline.tlane"), ["@audio_prep:pipeline.tlane"]);
    assert_eq!(leaf("ops/train.py"), ["ops/train.py"]);
    assert_eq!(leaf("ops/dsp.py"), ["ops/dsp.py"]);
    assert_eq!(leaf("@utils/nlp.py"), ["@utils:nlp.py"]);
    let package = project.resolve_package(pipeline, "my_audio_lib.ops").unwrap();
    assert_eq!(names(&project, &[package]), ["my_audio_lib/ops.pyi"]);
}

// ---- end to end through Git ----

#[test]
fn a_project_on_disk_loads_its_dependency_through_the_git_cache() {
    let dir = TempDir::new();
    let remote = dir.path().join("remote");
    let commit = git_repo(&remote, &[("shared.tlane", "let x = 1"), ("tl.toml", "")]);
    dir.write("app/tl.toml", &format!("[deps]\n{}", dep("shared", "main")));
    dir.write("app/tl.lock", &pin("shared", "main", &commit));
    dir.write("app/main.tlane", "import \"@shared/shared.tlane\"");
    let machine = Machine {
        root: dir.path().join("app"),
        cache: GitCache::new(dir.path().join("cache"))
            .with_config(format!("url.{}.insteadOf", remote.display()), url("shared")),
    };
    let load = || Project::load(Box::new(DirSource::new(dir.path().join("app"))), &machine);
    let project = load().unwrap_or_else(|e| panic!("{e}"));
    let main = file(&project, PackageId::ROOT, "main.tlane");
    let shared = project.resolve_module(main, "@shared/shared.tlane").unwrap();
    assert_eq!(project.file(shared[0]).text, "let x = 1");
    assert!(dir.path().join("cache/trees").join(&commit).join("shared.tlane").is_file());
    // A second load needs no remote.
    std::fs::remove_dir_all(&remote).unwrap();
    assert!(load().is_ok());
}
