//! Locked Python environments are built once, layered on the worker
//! environment, published atomically and never published after a failure.
use super::super::python::provision;
use std::path::{Path, PathBuf};
use std::process::Command;
use tempfile::TempDir;

const PROJECT: &[u8] =
    b"[project]\nname = \"probe\"\nversion = \"0.1.0\"\nrequires-python = \">=3.12\"\ndependencies = []\n";
const LOCK: &[u8] = b"version = 1\nrevision = 5\nrequires-python = \">=3.12\"\n\n[[package]]\nname = \"probe\"\nversion = \"0.1.0\"\nsource = { virtual = \".\" }\n";

/// A dedicated worker environment whose site-packages holds a probe module
/// that stands in for the Tensorlane SDK.
fn worker(temp: &Path) -> PathBuf {
    let found = Command::new("uv").args(["python", "find", "--offline"]).output().unwrap();
    assert!(found.status.success(), "these tests require uv and a managed Python");
    let interpreter = String::from_utf8(found.stdout).unwrap();
    let env = temp.join("worker");
    let mut create = Command::new("uv");
    create.args(["venv", "--quiet", "--offline", "--python", interpreter.trim()]).arg(&env);
    assert!(create.status().unwrap().success());
    let site = std::fs::read_dir(env.join("lib")).unwrap().next().unwrap().unwrap().path();
    std::fs::write(site.join("site-packages/layer_probe.py"), "VALUE = 7\n").unwrap();
    env.join("bin/python")
}

fn entries(cache: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(cache)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

#[test]
fn locked_environment_is_layered_published_once_and_reused() {
    let temp = TempDir::new().unwrap();
    let (python, cache) = (worker(temp.path()), temp.path().join("cache"));
    let built = provision(LOCK, PROJECT, &python, &cache).unwrap();
    let mut probe = Command::new(&built);
    probe.args(["-IBc", "import layer_probe; assert layer_probe.VALUE == 7"]);
    assert!(probe.status().unwrap().success(), "the worker layer must stay importable");
    let env = built.parent().unwrap().parent().unwrap().to_owned();
    let key = env.file_name().unwrap().to_str().unwrap().to_owned();
    assert_eq!(entries(&cache), [key.clone(), format!("{key}.lock")], "no staging directory may remain");
    std::fs::write(env.join("reused"), "").unwrap();
    assert_eq!(provision(LOCK, PROJECT, &python, &cache).unwrap(), built);
    assert!(env.join("reused").exists(), "a published environment is reused, not rebuilt");
    let changed = [LOCK, b"\n"].concat();
    assert_ne!(provision(&changed, PROJECT, &python, &cache).unwrap(), built);
}

#[test]
fn concurrent_builders_share_one_environment() {
    let temp = TempDir::new().unwrap();
    let (python, cache) = (worker(temp.path()), temp.path().join("cache"));
    let built: Vec<PathBuf> = std::thread::scope(|scope| {
        let builders: Vec<_> =
            (0..4).map(|_| scope.spawn(|| provision(LOCK, PROJECT, &python, &cache).unwrap())).collect();
        builders.into_iter().map(|builder| builder.join().unwrap()).collect()
    });
    assert!(built.iter().all(|path| path == &built[0] && path.is_file()));
    assert_eq!(entries(&cache).len(), 2);
}

#[test]
fn an_unusable_lock_fails_with_context_and_publishes_nothing() {
    let temp = TempDir::new().unwrap();
    let (python, cache) = (worker(temp.path()), temp.path().join("cache"));
    let error = provision(b"version = 1\n[[package]]\nname = 7\n", PROJECT, &python, &cache).unwrap_err();
    assert!(error.to_string().contains("uv.lock"), "{error}");
    assert!(entries(&cache).iter().all(|name| name.ends_with(".lock")), "a failed build must not publish");
}
