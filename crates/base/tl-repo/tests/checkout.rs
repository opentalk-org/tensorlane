mod support;
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
};
use support::*;
use tl_core::Map;
use tl_repo::{Capture, Dependency, GitRepository, Preview, Repository, Resolver, RunHistory, WorkingTree};
use tl_run::GitRevision;
use tl_source::Vfs;

#[test]
fn git_visibility_and_modes_are_pinned_to_the_requested_revision() {
    let dir = checkout();
    let root = dir.path();
    write(root, "ops/script.py", "print(1)");
    fs::set_permissions(root.join("ops/script.py"), fs::Permissions::from_mode(0o755)).unwrap();
    write(root, "ops/hidden.py", "hidden");
    write(root, ".gitignore", "*.py\n");
    write(root, "ops/.gitignore", "!script.py\n");
    git(root, &["add", "-f", "ops/hidden.py"]);
    let id = GitRevision::parse(&commit(root)).unwrap();
    let repo = GitRepository::open(root).unwrap();
    let view = repo.working_tree(&Map::new()).unwrap();
    let Preview::Tree(tree) = view.preview() else { panic!() };
    assert!(git(root, &["ls-tree", tree.as_str(), "ops/script.py"]).starts_with("100755"));
    let paths = [".gitignore", "ops/.gitignore", "ops/script.py"];
    assert_eq!(view.paths(), paths);
    write(root, "ops/.gitignore", "*\n");
    write(root, "ops/script.py", "print(2)");
    let next = commit(root);
    git(root, &["replace", id.as_str(), &next]);
    let exact = repo.at_commit(&id, &Map::new()).unwrap();
    assert_eq!(exact.paths(), paths);
    assert_eq!(exact.text("ops/script.py").unwrap(), "print(1)");
    assert!(exact.read("ops/hidden.py").is_err());
    assert!(repo.at_tree(&id, &Map::new()).is_err());
    let mut lazy = WorkingTree::discover(root).unwrap();
    lazy.mount("old", &id).unwrap();
    assert_eq!(lazy.text("@old/ops/script.py").unwrap(), "print(1)");
    assert!(!lazy.contains("@old/ops/hidden.py"));
}

#[test]
fn local_reads_and_outputs_reject_substitutions_and_escapes() {
    let dir = checkout();
    let external = checkout();
    let root = dir.path();
    write(root, "ops/main.py", "alpha");
    write(root, "a", "initial");
    write(root, ".gitignore", "ignored/\n");
    write(external.path(), "main.py", "external");
    let tree = WorkingTree::discover(root).unwrap();
    write(root, "ops/main.py", "bravo");
    assert!(tree.read("ops/main.py").is_err());
    assert!(Resolver::stage(&tree).is_err());
    fs::rename(root.join("ops"), root.join("old")).unwrap();
    symlink(external.path(), root.join("ops")).unwrap();
    assert!(tree.read("ops/main.py").is_err());
    assert!(WorkingTree::discover(root).is_err());
    for name in [
        "ops/main.py",
        "ops/new",
        "../secret",
        "/host",
        "@dep/b",
        "ignored/out",
        "tl.local.toml",
        ".git/HEAD",
    ] {
        assert!(tree.write(&Map::from([(name.into(), "replaced".into())])).is_err(), "{name}");
    }
    assert_eq!(fs::read_to_string(external.path().join("main.py")).unwrap(), "external");
    assert!(!external.path().join("new").exists());
    symlink(external.path().join("main.py"), root.join("tl.local.toml")).unwrap();
    assert!(tree.local_config().is_err());
    let sha = GitRevision::parse(&commit(root)).unwrap();
    let repo = GitRepository::open(root).unwrap();
    assert!(repo.at_commit(&sha, &Map::new()).is_err());
    assert!(repo.working_tree(&Map::new()).is_err());
}

#[test]
fn output_staging_keeps_modes_and_handles_failures_before_publish() {
    let dir = checkout();
    let root = dir.path();
    write(root, "a", "before");
    fs::set_permissions(root.join("a"), fs::Permissions::from_mode(0o755)).unwrap();
    write(root, ".gitignore", "*.ignore\n");
    let tree = WorkingTree::discover(root).unwrap();
    let mut edits = Map::from([("a".into(), "after".into()), ("z.ignore".into(), "no".into())]);
    assert!(tree.write(&edits).is_err());
    assert_eq!(tree.text("a").unwrap(), "before");
    edits.remove("z.ignore");
    edits.insert("sub/lock".into(), "new".into());
    tree.write(&edits).unwrap();
    assert_eq!(fs::read_to_string(root.join("a")).unwrap(), "after");
    assert_eq!(fs::metadata(root.join("a")).unwrap().permissions().mode() & 0o777, 0o755);
    assert_eq!(fs::read_to_string(root.join("sub/lock")).unwrap(), "new");
    assert!(tree.write(&edits).is_err());
}

#[test]
fn frozen_overrides_are_local_and_must_be_declared_and_recorded() {
    let dir = checkout();
    let root = dir.path();
    write(root, "main.py", "root");
    let base = GitRevision::parse(&commit(root)).unwrap();
    let other = checkout();
    write(other.path(), "src/main.py", "override");
    write(other.path(), "tl.local.toml", "private");
    let mut repo = GitRepository::open(root).unwrap();
    let mut overrides = Map::from([("dep".to_owned(), other.path().to_owned())]);
    let deps =
        Map::from([("dep".to_owned(), Dependency { git: "example".into(), revision: base, path: None })]);
    assert!(repo.with_overrides(&Map::new(), &overrides).is_err());
    let view = repo.with_overrides(&deps, &overrides).unwrap();
    assert!(view.read("@dep/tl.local.toml").is_err());
    let mut tree = WorkingTree::discover(root).unwrap();
    tree.mount_override("dep", other.path()).unwrap();
    assert!(tree.mount_override("nested", &other.path().join("src")).is_err());
    write(other.path(), "src/main.py", "modified");
    assert_eq!(view.text("@dep/src/main.py").unwrap(), "override");
    assert!(tree.text("@dep/src/main.py").is_err());
    assert!(view.read("@dep/../main.py").is_err());
    let request = |flag| Capture { run: "local".into(), message: String::new(), deps_overridden: flag };
    assert!(repo.capture(&view, request(false)).is_err());
    let run = repo.capture(&view, request(true)).unwrap();
    assert!(run.deps_overridden);
    assert_eq!(git(root, &["ls-tree", "-r", "--name-only", &run.git_sha]), "main.py");
    overrides.insert("dep".into(), other.path().join("src"));
    assert!(repo.with_overrides(&deps, &overrides).is_err());
}

#[test]
fn unavailable_objects_fail_closed_without_reading_the_checkout() {
    let dir = checkout();
    let root = dir.path();
    write(root, "file", "original");
    let base = GitRevision::parse(&commit(root)).unwrap();
    let mut repo = GitRepository::open(root).unwrap();
    let exact = repo.at_commit(&base, &Map::new()).unwrap();
    let frozen = repo.working_tree(&Map::new()).unwrap();
    repo.protect("backup", &base).unwrap();
    let blob = git(root, &["rev-parse", "HEAD:file"]);
    let path = root.join(".git/objects").join(&blob[..2]).join(&blob[2..]);
    fs::rename(path, root.join(".git/unavailable")).unwrap();
    assert!(exact.read("file").is_err());
    assert!(repo.at_commit(&base, &Map::new()).is_err());
    assert!(repo.verify_protection("backup", &base).is_err());
    assert!(repo.unprotect("backup", &base).is_err());
    let request = Capture { run: "broken".into(), message: "".into(), deps_overridden: false };
    assert!(repo.capture(&frozen, request).is_err());
    assert!(repo.run("broken").is_err());
}

#[test]
fn a_pruned_preview_is_rebuilt_from_the_unchanged_checkout() {
    let dir = checkout();
    let root = dir.path();
    write(root, "dirty.py", "proposed");
    let repo = GitRepository::open(root).unwrap();
    let first = repo.working_tree(&Map::new()).unwrap();
    let Preview::Tree(tree) = first.preview() else { panic!() };
    let blob = git(root, &["rev-parse", &format!("{}:dirty.py", tree.as_str())]);
    let path = root.join(".git/objects").join(&blob[..2]).join(&blob[2..]);
    fs::rename(path, root.join(".git/collected")).unwrap();
    assert!(first.read("dirty.py").is_err());
    let rebuilt = repo.working_tree(&Map::new()).unwrap();
    assert_eq!(rebuilt.preview(), first.preview());
    assert_eq!(rebuilt.text("dirty.py").unwrap(), "proposed");
}

#[test]
fn the_worktree_index_cannot_be_a_link_even_if_it_targets_a_valid_index() {
    let dir = checkout();
    let main = dir.path();
    write(main, "data", "original");
    commit(main);
    let sibling = tempfile::tempdir().unwrap();
    let linked = sibling.path().join("linked");
    git(main, &["worktree", "add", "--detach", linked.to_str().unwrap(), "HEAD"]);
    for root in [main, linked.as_path()] {
        let git_dir = git(root, &["rev-parse", "--absolute-git-dir"]);
        let index = std::path::Path::new(&git_dir).join("index");
        let private = sibling.path().join("private");
        let original = fs::read(&index).unwrap();
        let repo = GitRepository::open(root).unwrap();
        let expected = repo.working_tree(&Map::new()).unwrap().preview();
        fs::rename(&index, &private).unwrap();
        symlink(&private, &index).unwrap();
        assert!(repo.working_tree(&Map::new()).is_err(), "cached index replaced");
        let reopened = GitRepository::open(root).unwrap();
        assert!(reopened.working_tree(&Map::new()).is_err(), "index link at open");
        assert!(WorkingTree::discover(root).is_err(), "index link at discovery");
        assert!(index.is_symlink());
        assert_eq!(fs::read(&private).unwrap(), original);
        fs::remove_file(&index).unwrap();
        fs::rename(&private, &index).unwrap();
        assert_eq!(repo.working_tree(&Map::new()).unwrap().preview(), expected);
        assert_eq!(WorkingTree::discover(root).unwrap().text("data").unwrap(), "original");
    }
}
