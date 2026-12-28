mod support;
use std::time::Instant;
use support::*;
use tl_repo::{GitRepository, Preview, Repository, WorkingTree};
use tl_run::GitRevision;
use tl_source::Vfs;

#[test]
fn large_repository() {
    let dir = checkout();
    let root = dir.path();
    let files = 2500;
    for i in 0..files {
        write(root, &format!("src/{i:04}.py"), format!("# {i}"));
    }
    let base = GitRevision::parse(&commit(root)).unwrap();
    for _ in 0..5 {
        let start = Instant::now();
        let tree = WorkingTree::discover(root).unwrap();
        let paths = tree.paths();
        assert_eq!(paths.len(), files);
        let discovery = start.elapsed();
        for (i, path) in paths.iter().enumerate() {
            assert_eq!(tree.text(path).unwrap(), format!("# {i}"));
        }
        eprintln!("checkout {discovery:?}, including reads {:?}", start.elapsed());
    }
    let repo = GitRepository::open(root).unwrap();
    for pass in 0..6 {
        let start = Instant::now();
        let frozen = repo.working_tree(&Default::default()).unwrap();
        assert_eq!(frozen.preview(), Preview::Commit(base.clone()));
        eprintln!("freeze {pass} {:?}", start.elapsed());
        let start = Instant::now();
        let exact = repo.at_commit(&base, &Default::default()).unwrap();
        assert_eq!(exact.paths(), frozen.paths());
        let open = start.elapsed();
        for (i, path) in exact.paths().iter().enumerate() {
            assert_eq!(exact.text(path).unwrap(), format!("# {i}"));
        }
        eprintln!("commit {open:?}, including reads {:?}", start.elapsed());
    }
    write(root, "src/0100.py", "# 200");
    let start = Instant::now();
    let changed = repo.working_tree(&Default::default()).unwrap();
    eprintln!("freeze with one edit {:?}", start.elapsed());
    assert_eq!(changed.text("src/0100.py").unwrap(), "# 200");
    assert_eq!(changed.text("src/0101.py").unwrap(), "# 101");
    assert!(matches!(changed.preview(), Preview::Tree(_)));
}
