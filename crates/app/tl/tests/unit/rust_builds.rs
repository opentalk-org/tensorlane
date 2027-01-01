//! Executables that come from a store. These are unit tests of `build::rust`. Each runs again in a process of its
//! own, since what this is about are the variables of a process: its caches, its `PATH` and its SDK.
use std::fs::Permissions;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::time::SystemTime;

use bytes::Bytes;
use tl_api::Source;
use tl_core::Set;
use tl_engine::{Place, ProjectStore, StoreHost};
use tl_server::Sources;

use super::cache::artifact_key;
use super::*;
use crate::build::system;
use crate::project::{Project, Setup};
use crate::source::{Catalog, Compiled, ProjectSources, Version, repository};
use crate::store::Remotes;

/// Set in the process that does the work, to a directory of the test.
const DESK: &str = "TL_TEST_DESK";
const CODE: &str = "from \"ops.rs\" import triple, half\nlet start = [8]\nlet r = triple(start.value)\n\
    let out = loop(max_iters = 2) {\n  let state = [...start, ...next]\n  let next = half(state.value)\n  \
    return next\n}\n";
const OPS: &str = "pub fn triple(x: i64) -> i64 { x * 3 }\npub fn half(x: i64) -> i64 { x / 2 }\n";

/// The directory of this test in its own process, or `None` after that process has passed.
fn desk(test: &str, change: impl FnOnce(&Path, &mut Command)) -> Option<PathBuf> {
    if let Some(desk) = env::var_os(DESK) {
        return Some(desk.into());
    }
    let dir = tempfile::tempdir().unwrap();
    let mut command = Command::new(env::current_exe().unwrap());
    command.args(["--exact", &format!("build::rust::tests::{test}"), "--nocapture"]);
    command
        .env(DESK, dir.path())
        .env("XDG_CACHE_HOME", dir.path().join("cache"))
        .env_remove("PKG_CONFIG_PATH");
    change(dir.path(), &mut command);
    let output = command.output().unwrap();
    let said = [output.stdout, output.stderr].concat();
    let said = String::from_utf8_lossy(&said);
    assert!(output.status.success() && said.contains("1 passed"), "{said}");
    None
}

/// The SDK that Cargo built for these tests.
fn sdk() -> PathBuf {
    let tests = env::current_exe().unwrap();
    let built = fs::read_dir(tests.parent().unwrap()).unwrap().map(|entry| entry.unwrap().path());
    let ours = built.filter(|path| {
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        name.starts_with("librs_worker-") && name.ends_with(".rlib")
    });
    ours.max_by_key(|path| path.metadata().unwrap().modified().unwrap()).unwrap()
}

fn with_sdk(_: &Path, command: &mut Command) {
    command.env("TL_RS_WORKER_RLIB", sdk());
}

/// Git reads the source. There is nothing else.
fn without_compiler(dir: &Path, command: &mut Command) {
    let search = env::var_os("PATH").unwrap();
    let git = env::split_paths(&search).map(|dir| dir.join("git")).find(|git| git.is_file());
    fs::create_dir(dir.join("bin")).unwrap();
    symlink(git.unwrap(), dir.join("bin/git")).unwrap();
    command.env("PATH", dir.join("bin")).env("TL_RS_WORKER_RLIB", "/nonexistent.rlib");
}

fn git(root: &Path, args: &[&str]) {
    let who = ["-c", "user.name=t", "-c", "user.email=t@example.com"];
    let done = Command::new("git").arg("-C").arg(root).args(who).args(args).output().unwrap();
    assert!(done.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&done.stderr));
}

fn checkout(desk: &Path, ops: &str) -> PathBuf {
    let root = desk.join("work");
    fs::create_dir(&root).unwrap();
    git(&root, &["init", "-q", "-b", "main"]);
    fs::write(root.join("a.tlane"), CODE).unwrap();
    fs::write(root.join("ops.rs"), ops).unwrap();
    git(&root, &["add", "-A"]);
    git(&root, &["commit", "-qm", "first"]);
    root
}

fn version(root: &Path) -> (Arc<Tree>, Version) {
    let version = Version::checkout(&repository(root).unwrap()).unwrap();
    (Arc::new(Tree::create(version.view.clone()).unwrap()), version)
}

async fn store(desk: &Path, name: &str) -> ProjectStore {
    let cache = desk.join("cache/tensorlane");
    for part in ["locks", "slab"] {
        fs::create_dir_all(cache.join(part)).unwrap();
        fs::set_permissions(&cache, Permissions::from_mode(0o700)).unwrap();
    }
    let host = StoreHost { cache, postgres: None };
    ProjectStore::open(Place::Disk(desk.join(name)), &host).await.unwrap()
}

/// Names of the files in a directory, without locks.
fn names(dir: &Path) -> Vec<String> {
    let Ok(entries) = fs::read_dir(dir) else { return Vec::new() };
    let names = entries.map(|entry| entry.unwrap().file_name().into_string().unwrap());
    names.filter(|name| !name.ends_with(".lock") && name != "fetched").collect()
}

#[test]
fn the_sdk_is_named_or_beside_the_executable_or_in_its_release() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let (exe, release) = (root.join("bin/tl"), root.join("lib/tensorlane"));
    fs::create_dir_all(root.join("bin")).unwrap();
    fs::create_dir_all(release.join("deps")).unwrap();
    assert_eq!(library(None, &exe), root.join("bin").join(LIBRARY), "the error names the usual place");
    fs::write(release.join(LIBRARY), "").unwrap();
    let found = library(None, &exe).canonicalize().unwrap();
    assert_eq!((&found, dependencies(&found)), (&release.join(LIBRARY), release.join("deps")));
    fs::write(root.join("bin").join(LIBRARY), "").unwrap();
    assert_eq!(library(None, &exe), root.join("bin").join(LIBRARY));
    assert_eq!(library(Some("".into()), &exe), root.join("bin").join(LIBRARY));
    assert_eq!(library(Some("/named.rlib".into()), &exe), Path::new("/named.rlib"));
}

#[test]
fn a_target_names_the_machine() {
    let target = host_target();
    assert!(target.starts_with(&format!("{}-{}", consts::ARCH, consts::OS)), "{target}");
    assert_eq!(target.matches('-').count(), if cfg!(target_os = "linux") { 2 } else { 1 });
}

#[tokio::test]
async fn a_worker_without_a_compiler_runs_what_the_store_has() {
    let Some(desk) = desk("a_worker_without_a_compiler_runs_what_the_store_has", without_compiler) else {
        return;
    };
    assert!(
        Command::new("rustc").arg("--version").output().is_err() && Toolchain::find(false, None).is_err()
    );
    let (tree, version) = version(&checkout(&desk, OPS));
    let store = store(&desk, "store").await;
    let resolve = || resolve(&tree, "ops.rs", "triple", Some(&store), None);

    let error = resolve().await.unwrap_err().to_string();
    assert!(error.contains(&host_target()) && error.contains("no local Rust toolchain"), "{error}");
    precompile(tree.clone(), &version.compilation.graph, &store).await.unwrap();

    let build = Build::of(tree.clone(), "ops.rs".into(), "triple".into()).unwrap();
    let script = Bytes::from_static(b"#!/bin/sh\necho ran\n");
    store.put_build(&host_target(), &build.key, script.clone()).await.unwrap();
    let binary = resolve().await.unwrap();
    assert_eq!(fs::metadata(&binary).unwrap().permissions().mode() & 0o777, 0o755);
    // The shell reads it, so a process that another test starts at this moment cannot be in the way.
    let output = Command::new("/bin/sh").arg(&binary).output().unwrap();
    assert_eq!(output.stdout, b"ran\n");

    // Sweeping the local builds must not take the directory of the others, however old it looks.
    let all = cache().unwrap().join("fetched");
    let old = SystemTime::now() - KEEP * 2;
    File::open(&all).unwrap().set_modified(old).unwrap();
    fs::remove_dir_all(desk.join("store/builds")).unwrap();
    assert_eq!(resolve().await.unwrap(), binary, "known here");
    sweep(all.parent().unwrap(), KEEP).unwrap();
    assert_eq!(fs::read(&binary).unwrap(), script);
}

#[tokio::test]
async fn no_store_runs_what_another_one_has() {
    let Some(desk) = desk("no_store_runs_what_another_one_has", without_compiler) else { return };
    let (tree, _) = version(&checkout(&desk, OPS));
    let (one, two) = (store(&desk, "one").await, store(&desk, "two").await);
    let resolve = |store| resolve(&tree, "ops.rs", "triple", store, None);
    let key = Build::of(tree.clone(), "ops.rs".into(), "triple".into()).unwrap().key;
    one.put_build(&host_target(), &key, Bytes::from_static(b"one")).await.unwrap();
    let first = resolve(Some(&one)).await.unwrap();

    for other in [Some(&two), None] {
        assert!(resolve(other).await.is_err(), "it has no executable, and nothing here can build one");
    }
    two.put_build(&host_target(), &key, Bytes::from_static(b"two")).await.unwrap();
    let second = resolve(Some(&two)).await.unwrap();
    assert_eq!((fs::read(&first).unwrap(), fs::read(&second).unwrap()), (b"one".to_vec(), b"two".to_vec()));
    assert_eq!(resolve(Some(&one)).await.unwrap(), first);
}

#[tokio::test]
async fn a_link_in_the_cache_is_never_followed() {
    let Some(desk) = desk("a_link_in_the_cache_is_never_followed", without_compiler) else { return };
    let (tree, _) = version(&checkout(&desk, OPS));
    let store = store(&desk, "store").await;
    let resolve = || resolve(&tree, "ops.rs", "triple", Some(&store), None);
    let key = Build::of(tree.clone(), "ops.rs".into(), "triple".into()).unwrap().key;
    store.put_build(&host_target(), &key, Bytes::from_static(b"ours")).await.unwrap();
    let binary = resolve().await.unwrap();

    // The executable itself, and every directory that leads to it. Each link leads to what was there, so that only
    // the link is wrong.
    let fetched = cache().unwrap().join("fetched");
    let places: Vec<_> = binary.ancestors().take_while(|place| place.starts_with(&fetched)).collect();
    assert_eq!(places.len(), 4, "{places:?}");
    let (aside, old) = (desk.join("aside"), SystemTime::UNIX_EPOCH + Duration::from_secs(1));
    for place in places {
        fs::rename(place, &aside).unwrap();
        File::open(&aside).unwrap().set_modified(old).unwrap();
        symlink(&aside, place).unwrap();
        let error = resolve().await.unwrap_err().to_string();
        assert!(error.contains("this has to be"), "{}: {error}", place.display());
        assert_eq!(fs::metadata(&aside).unwrap().modified().unwrap(), old, "not even touched");
        fs::remove_file(place).unwrap();
        fs::rename(&aside, place).unwrap();
        assert_eq!(resolve().await.unwrap(), binary);
    }
    symlink("/nonexistent", desk.join("dangling")).unwrap();
    fs::rename(desk.join("dangling"), &binary).unwrap();
    assert!(resolve().await.is_err(), "a link to nothing is no free place either");
    fs::remove_file(&binary).unwrap();
    fs::set_permissions(binary.parent().unwrap(), Permissions::from_mode(0o755)).unwrap();
    assert!(resolve().await.is_err(), "others may look into it");
}

#[test]
fn the_sdk_and_every_input_are_part_of_a_key() {
    let inputs = |hash: &str| Map::from([("ops.rs".to_owned(), hash.to_owned())]);
    let parts = ["ops.rs", "main", "", "", ""];
    let keys = [
        artifact_key("one", parts, &inputs("a")),
        artifact_key("two", parts, &inputs("a")),
        artifact_key("one", parts, &inputs("b")),
        artifact_key("one", ["ops.rs", "main", "", "", "system"], &inputs("a")),
        artifact_key("one", ["ops.rs", "main", "", "system", ""], &inputs("a")),
    ];
    assert_eq!(Set::from(keys.clone()).len(), keys.len());
    assert_eq!(keys[0], artifact_key("one", parts, &inputs("a")));
}

#[tokio::test]
async fn a_host_without_pixi_leaves_the_build_to_a_worker() {
    let test = "a_host_without_pixi_leaves_the_build_to_a_worker";
    let with_pixi = |dir: &Path, command: &mut Command| {
        with_sdk(dir, command);
        command.env("TL_PIXI", dir.join("pixi"));
    };
    let Some(desk) = desk(test, with_pixi) else { return };
    let root = checkout(&desk, OPS);
    fs::write(root.join("pixi.toml"), "[workspace]\n").unwrap();
    let lock = "version: 6\nenvironments:\n  default:\n    packages: {}\npackages: []\n";
    fs::write(root.join("pixi.lock"), lock).unwrap();
    git(&root, &["add", "-A"]);
    git(&root, &["commit", "-qm", "system"]);
    let (tree, version) = version(&root);
    let store = store(&desk, "store").await;
    let precompile = || precompile(tree.clone(), &version.compilation.graph, &store);
    assert!(Toolchain::find(false, None).is_ok() && !system::available());
    precompile().await.unwrap();
    assert!(!desk.join("store/builds").exists());

    // One that is there but fails says something about the project.
    fs::write(desk.join("pixi"), "#!/bin/sh\necho 'bad lock' >&2\nexit 1\n").unwrap();
    fs::set_permissions(desk.join("pixi"), Permissions::from_mode(0o700)).unwrap();
    let error = precompile().await.unwrap_err().to_string();
    assert!(error.contains("bad lock"), "{error}");
}

#[tokio::test]
async fn every_operation_is_built_once_and_only_where_code_may_run() {
    let test = "every_operation_is_built_once_and_only_where_code_may_run";
    let Some(desk) = desk(test, with_sdk) else { return };
    let root = checkout(&desk, OPS);
    let (tree, version) = version(&root);
    let graph = &version.compilation.graph;
    assert_eq!(operations(graph), Set::from(["half", "triple"].map(|name| ("ops.rs".into(), name.into()))));
    let (shared, local) = (store(&desk, "store").await, cache().unwrap());
    let uploaded = || names(&desk.join("store/builds/rust").join(host_target()));

    let setup = Setup { inputs: Vec::new(), compute: false, member: None, remotes: Remotes::Hosted };
    let project = Project::open(&root, shared.clone(), setup).unwrap();
    let keep = async |compute| {
        let catalog = Catalog::new(root.clone(), shared.clone());
        let (engine, store) = (project.engine.clone(), Some(shared.clone()));
        let compiled = Arc::<Compiled>::default();
        let sources = ProjectSources::new(root.clone(), engine, catalog, compiled, store, compute);
        let frozen = sources.freeze("main", &Source::Current, &Map::new()).await.unwrap();
        assert!(!frozen.held.keep().await.unwrap().git_sha.is_empty());
        frozen.held
    };
    keep(false).await;
    assert!(
        uploaded().is_empty() && names(&local).is_empty(),
        "a server that may not compute builds nothing"
    );
    let held = keep(true).await;
    assert_eq!((uploaded().len(), names(&local).len()), (2, 2));

    // The next run puts back what somebody deleted, also with code that was kept before.
    fs::remove_dir_all(desk.join("store/builds")).unwrap();
    held.keep().await.unwrap();
    assert_eq!((uploaded().len(), names(&local).len()), (2, 2));

    // What the store has is not built again.
    fs::remove_dir_all(&local).unwrap();
    precompile(tree.clone(), graph, &shared).await.unwrap();
    held.keep().await.unwrap();
    assert!(names(&local).is_empty());
    let binary = resolve(&tree, "ops.rs", "half", Some(&shared), None).await.unwrap();
    assert!(binary.starts_with(local.join("fetched")) && names(&local).is_empty());
    assert!(fs::read(binary).unwrap().starts_with(if cfg!(target_os = "linux") { b"\x7fELF" } else { b"" }));
}

#[tokio::test]
async fn a_build_finds_the_tools_and_libraries_of_the_system_environment() {
    let test = "a_build_finds_the_tools_and_libraries_of_the_system_environment";
    let Some(desk) = desk(test, with_sdk) else { return };
    let system = SystemEnv { key: "one".into(), prefix: desk.join("prefix") };
    fs::create_dir_all(system.prefix.join("lib")).unwrap();
    let code = desk.join("demo.c");
    fs::write(&code, "long demo(long x) { return x + 1; }\n").unwrap();
    let library = system.prefix.join("lib").join(format!("libdemo{}", env::consts::DLL_SUFFIX));
    let made = Command::new("cc").args(["-shared", "-fPIC", "-o"]).arg(&library).arg(&code).status().unwrap();
    assert!(made.success());

    let tools = Toolchain::find(false, Some(&system)).unwrap();
    let command = tools.tool("rustc");
    let seen: Map<_, _> = command.get_envs().map(|(name, value)| (name, value.unwrap())).collect();
    let first = |name: &str| env::split_paths(seen[OsStr::new(name)]).next().unwrap();
    assert_eq!((first("PATH"), first("PKG_CONFIG_PATH")), (system.bin_dir(), system.pkg_config_dir()));
    assert_ne!(tools.identity, Toolchain::find(false, None).unwrap().identity);

    let linked = "#[link(name = \"demo\")]\nunsafe extern \"C\" { safe fn demo(x: i64) -> i64; }\n\
        pub fn triple(x: i64) -> i64 { demo(x) * 3 }\npub fn half(x: i64) -> i64 { x / 2 }\n";
    let (tree, _) = version(&checkout(&desk, linked));
    assert!(resolve(&tree, "ops.rs", "triple", None, None).await.is_err(), "only the environment has it");
    resolve(&tree, "ops.rs", "triple", None, Some(&system)).await.unwrap();
}
