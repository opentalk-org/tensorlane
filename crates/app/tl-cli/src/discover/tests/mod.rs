use super::*;
use std::os::unix::fs::symlink;

fn project(path: &Path) {
    fs::create_dir_all(path).unwrap();
    fs::write(path.join("tl.toml"), "").unwrap();
}

fn names(dir: &Path) -> Vec<String> {
    let base = dir.canonicalize().unwrap();
    folders(dir).unwrap().0.iter().map(|p| p.strip_prefix(&base).unwrap().display().to_string()).collect()
}

#[test]
fn nested_projects_are_found_shallowest_first() {
    let dir = tempfile::tempdir().unwrap();
    project(dir.path());
    project(&dir.path().join("b/inner"));
    project(&dir.path().join("a"));
    project(&dir.path().join("a/examples/deep"));
    assert_eq!(names(dir.path()), ["", "a", "b/inner", "a/examples/deep"]);
}

#[test]
fn hidden_build_and_store_directories_are_never_entered() {
    let dir = tempfile::tempdir().unwrap();
    for skipped in [".git/x", "target/x", ".tensorlane/x", "node_modules/x", ".venv/x", "p/.tensorlane/q"] {
        project(&dir.path().join(skipped));
    }
    project(&dir.path().join("p"));
    assert_eq!(names(dir.path()), ["p"]);
}

#[test]
fn symlink_loops_end_and_linked_projects_are_listed_once() {
    let dir = tempfile::tempdir().unwrap();
    project(&dir.path().join("real"));
    symlink(dir.path(), dir.path().join("real/up")).unwrap();
    symlink(dir.path().join("real"), dir.path().join("alias")).unwrap();
    symlink(dir.path().join("missing"), dir.path().join("dangling")).unwrap();
    let (found, truncated) = folders(dir.path()).unwrap();
    assert_eq!(found.len(), 1);
    assert!(!truncated);
}

#[test]
fn depth_and_project_bounds_truncate_explicitly() {
    let dir = tempfile::tempdir().unwrap();
    let mut deep = dir.path().to_path_buf();
    for level in 0..=MAX_DEPTH {
        deep.push(format!("d{level}"));
    }
    project(&deep);
    let (found, truncated) = folders(dir.path()).unwrap();
    assert!(found.is_empty() && truncated);
    deep.pop();
    project(&deep);
    assert_eq!(folders(dir.path()).unwrap(), (vec![deep.canonicalize().unwrap()], true));

    let many = tempfile::tempdir().unwrap();
    for i in 0..=MAX_PROJECTS {
        project(&many.path().join(format!("p{i:03}")));
    }
    let (found, truncated) = folders(many.path()).unwrap();
    assert_eq!((found.len(), truncated), (MAX_PROJECTS, true));
}

#[test]
fn each_project_resolves_its_own_store_and_scanning_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    project(&dir.path().join("a"));
    project(&dir.path().join("b"));
    fs::write(dir.path().join("b/tl.local.toml"), "store = \"state\"\nbranch = \"dev\"\n").unwrap();
    let before = listing(dir.path());
    let (projects, truncated) = discover(dir.path(), None, None).unwrap();
    assert!(!truncated);
    let base = dir.path().canonicalize().unwrap();
    assert_eq!(
        projects,
        [
            Discovered {
                name: "a".into(),
                root: base.join("a"),
                store: Some(base.join("a/.tensorlane")),
                bucket: None,
                branch: "main".into()
            },
            Discovered {
                name: "b".into(),
                root: base.join("b"),
                store: Some(base.join("b/state")),
                bucket: None,
                branch: "dev".into()
            },
        ]
    );
    assert_eq!(listing(dir.path()), before, "a scan must not create stores or locks");
    assert!(discover(dir.path(), Some("x".into()), None).is_err());
}

fn listing(dir: &Path) -> Vec<PathBuf> {
    let mut all = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(path) = pending.pop() {
        for entry in fs::read_dir(&path).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                pending.push(entry.path());
            }
            all.push(entry.path());
        }
    }
    all.sort();
    all
}

#[test]
fn a_project_in_a_bucket_is_found_with_its_profile() {
    let dir = tempfile::tempdir().unwrap();
    project(&dir.path().join("a"));
    fs::write(dir.path().join("a/tl.local.toml"), "store = \"bucket:company\"\n").unwrap();
    let (projects, _) = discover(dir.path(), None, None).unwrap();
    assert_eq!((projects[0].store.as_ref(), projects[0].bucket.as_deref()), (None, Some("company")));
}

#[test]
fn a_project_with_broken_settings_is_left_out_alone() {
    let dir = tempfile::tempdir().unwrap();
    project(&dir.path().join("a"));
    project(&dir.path().join("b"));
    fs::write(dir.path().join("a/tl.local.toml"), "store = ").unwrap();
    let (projects, _) = discover(dir.path(), None, None).unwrap();
    assert_eq!(projects.iter().map(|project| project.name.as_str()).collect::<Vec<_>>(), ["b"]);
    assert!(discover(dir.path(), None, Some("../x".into())).is_err(), "nobody can use this branch");
}
