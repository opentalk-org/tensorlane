//! Lockfile resolution must not depend on where the staging directory lives.
//! This binary holds one test because it redirects the process temp dir.
mod support;
use std::fs;
use support::*;
use tl_repo::{Resolver, WorkingTree};

const PACKAGE: &str = "[package]\nname = \"demo\"\nversion = \"1.0.0\"\nedition = \"2024\"\n";

#[test]
fn cargo_locks_ignore_workspaces_enclosing_the_staging_directory() {
    let outer = tempfile::tempdir().unwrap();
    fs::write(outer.path().join("Cargo.toml"), "[workspace]\nmembers = []\n").unwrap();
    let staging = outer.path().join("tmp");
    fs::create_dir(&staging).unwrap();
    // SAFETY: the only test in this binary sets the variable before it
    // starts any thread that could read the environment.
    unsafe { std::env::set_var("TMPDIR", &staging) };

    let dir = checkout();
    let root = dir.path();
    assert!(root.starts_with(&staging));
    write(root, "Cargo.toml", PACKAGE);
    write(root, "src/lib.rs", "pub fn twice(x: i64) -> i64 { x * 2 }\n");
    commit(root);
    let tree = WorkingTree::discover(root).unwrap();
    let lock = Resolver::stage(&tree).unwrap().lock("Cargo.toml").unwrap();
    assert!(lock.contains("name = \"demo\""), "{lock}");
    // The checkout itself never receives the staging-only workspace table.
    assert_eq!(fs::read_to_string(root.join("Cargo.toml")).unwrap(), PACKAGE);

    // A repository that declares its own workspace keeps it unchanged.
    write(root, "Cargo.toml", format!("{PACKAGE}\n[workspace]\nresolver = \"3\"\n"));
    commit(root);
    let tree = WorkingTree::discover(root).unwrap();
    let lock = Resolver::stage(&tree).unwrap().lock("Cargo.toml").unwrap();
    assert!(lock.contains("name = \"demo\""), "{lock}");
}
