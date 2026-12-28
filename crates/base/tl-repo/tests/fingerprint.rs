mod support;
use std::{fs, path::Path};
use support::*;
use tl_core::Set;
use tl_repo::GitRepository;

fn fingerprint(root: &Path) -> String {
    let store = root.join(".tensorlane");
    GitRepository::open(root).unwrap().fingerprint(&store).unwrap().expect("a checkout has a fingerprint")
}

fn proposal(root: &Path) -> tl_repo::Preview {
    let repo = GitRepository::open(root).unwrap();
    repo.proposal(&root.join(".tensorlane"), false, |_| Ok(Set::new())).unwrap().0
}

#[test]
fn fingerprint_follows_edits_additions_and_deletions_of_proposed_files() {
    let dir = checkout();
    let root = dir.path();
    write(root, ".gitignore", "ignored/\n.tensorlane/\n");
    write(root, "pipeline.tlane", "table a = 1\n");
    write(root, "ops/main.py", "def f(): pass\n");
    commit(root);
    let clean = fingerprint(root);
    assert_eq!(fingerprint(root), clean, "an unchanged checkout keeps its fingerprint");

    write(root, "pipeline.tlane", "table a = 2\n");
    let edited = fingerprint(root);
    assert_ne!(edited, clean, "edit");

    write(root, "ops/new.py", "def g(): pass\n");
    let added = fingerprint(root);
    assert_ne!(added, edited, "untracked addition");

    fs::remove_file(root.join("ops/main.py")).unwrap();
    let deleted = fingerprint(root);
    assert_ne!(deleted, added, "deletion");

    // Ignored files, the private store and the local store are never proposed.
    write(root, "ignored/data.bin", "x");
    write(root, ".tensorlane/cache", "x");
    assert_eq!(fingerprint(root), deleted, "ignored and store files are not source");

    // Committing the same files changes the proposal from a tree to a commit.
    let before = proposal(root);
    commit(root);
    assert_ne!(fingerprint(root), deleted, "commit");
    assert_ne!(proposal(root), before);
}

#[test]
fn rewriting_identical_bytes_changes_the_fingerprint_but_not_the_proposal() {
    let dir = checkout();
    let root = dir.path();
    write(root, "pipeline.tlane", "table a = 1\n");
    commit(root);
    write(root, "pipeline.tlane", "table a = 2\n");
    let (before, source) = (fingerprint(root), proposal(root));
    // Inode change times have at least nanosecond granularity, but some
    // filesystems round them; wait so the rewrite is visible either way.
    std::thread::sleep(std::time::Duration::from_millis(20));
    write(root, "pipeline.tlane", "table a = 2\n");
    assert_ne!(fingerprint(root), before, "documented: a same-bytes rewrite is a change signal");
    assert_eq!(proposal(root), source, "and the replan freezes the same tree");
}

#[test]
fn local_configuration_and_override_checkouts_are_part_of_the_fingerprint() {
    let (dir, upstream) = (checkout(), checkout());
    let root = dir.path();
    write(root, "pipeline.tlane", "table a = 1\n");
    write(upstream.path(), "lib.tlane", "table b = 1\n");
    commit(upstream.path());
    let plain = fingerprint(root);
    let path = upstream.path().to_str().unwrap();
    write(root, "tl.local.toml", format!("[deps.override.lib]\npath = \"{path}\"\n"));
    let overridden = fingerprint(root);
    assert_ne!(overridden, plain, "local configuration");
    write(upstream.path(), "lib.tlane", "table b = 2\n");
    assert_ne!(fingerprint(root), overridden, "edit in a dependency override");
}

#[test]
fn a_bare_repository_has_no_fingerprint() {
    let dir = tempfile::tempdir().unwrap();
    git(dir.path(), &["init", "--bare", "-q", "-b", "main"]);
    let repo = GitRepository::open(dir.path()).unwrap();
    assert!(repo.bare());
    assert_eq!(repo.fingerprint(&dir.path().join("store")).unwrap(), None);
}
