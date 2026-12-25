//! A scan lists every project of one Git repository once, each with the
//! store and root of its own directory. Its own test binary: it starts
//! Git, and a process forked beside the launcher's lock tests would hold
//! their lock for a moment.
use std::{fs, path::Path, process::Command};

fn project(path: &Path) {
    fs::create_dir_all(path).unwrap();
    fs::write(path.join("tl.toml"), "").unwrap();
}

#[test]
fn projects_of_one_git_repository_are_listed_once_each_with_their_own_store() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().canonicalize().unwrap();
    assert!(Command::new("git").args(["init", "-q"]).current_dir(&base).status().unwrap().success());
    project(&base.join("services/a"));
    project(&base.join("services/b"));
    fs::create_dir_all(base.join("services/a/ops")).unwrap();
    let (projects, truncated) = tl_cli::discover(&base, None, None).unwrap();
    assert!(!truncated);
    let found: Vec<_> = projects.iter().map(|p| (p.name.as_str(), &p.root, p.store.as_ref())).collect();
    let (a, b) = (base.join("services/a"), base.join("services/b"));
    assert_eq!(
        found,
        [("services/a", &a, Some(&a.join(".tensorlane"))), ("services/b", &b, Some(&b.join(".tensorlane")))]
    );
    // Scanning from inside a project finds that project, not the Git top level.
    let (inner, _) = tl_cli::discover(&a, None, None).unwrap();
    assert_eq!(inner.iter().map(|p| &p.root).collect::<Vec<_>>(), [&a]);
    let names: Vec<_> = tl_cli::neighbours(&base).unwrap();
    assert_eq!(names, [("services/a".to_owned(), a.clone()), ("services/b".to_owned(), b.clone())]);
}
