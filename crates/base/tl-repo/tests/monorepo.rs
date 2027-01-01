//! Several projects in one Git repository: each is the directory holding its
//! `tl.toml`, and captures only its own files.
mod support;
use std::{fs, path::Path};
use support::*;
use tl_repo::{Capture, GitRepository, GitTransfer, Preview, Repository, RunHistory, WorkingTree};
use tl_run::GitRevision;
use tl_source::Vfs;

fn request(run: &str) -> Capture {
    Capture { run: run.into(), message: "run".into(), deps_overridden: false }
}

/// Two projects and a directory that belongs to neither.
fn monorepo() -> (tempfile::TempDir, String) {
    let dir = checkout();
    let root = dir.path();
    write(root, "services/a/tl.toml", "[project]\nbranch = \"main\"\n");
    write(root, "services/a/flow.tlane", "let a = [1]\n");
    write(root, "services/a/ops/leaf.py", "def f(x: int) -> int:\n    return x\n");
    write(root, "services/b/tl.toml", "[project]\nbranch = \"main\"\n");
    write(root, "services/b/flow.tlane", "let b = [2]\n");
    write(root, "docs/notes.md", "unrelated");
    let head = commit(root);
    (dir, head)
}

fn snapshot(dir: &Path) -> (Preview, GitRevision, Vec<String>) {
    let view = GitRepository::open(dir).unwrap().working_tree(&Default::default()).unwrap();
    let tree = GitRevision::parse(&match view.preview() {
        Preview::Tree(tree) => tree.as_str().to_owned(),
        Preview::Commit(base) => git(dir, &["rev-parse", &format!("{}^{{tree}}", base.as_str())]),
    })
    .unwrap();
    (view.preview(), tree, view.paths())
}

#[test]
fn each_project_is_the_directory_of_its_manifest() {
    let (dir, head) = monorepo();
    let root = dir.path().canonicalize().unwrap();
    let a = root.join("services/a");
    assert_eq!(GitRepository::open(&a.join("ops")).unwrap().root(), a);
    assert_eq!(WorkingTree::discover(&a.join("ops")).unwrap().root(), a);
    assert_eq!(GitRepository::open(&root.join("services/b")).unwrap().root(), root.join("services/b"));
    // No manifest at or above: the checkout is one project, as before.
    assert_eq!(GitRepository::open(&root.join("docs")).unwrap().root(), root);

    let (preview, tree, paths) = snapshot(&a);
    assert_eq!(paths, ["flow.tlane", "ops/leaf.py", "tl.toml"]);
    assert_eq!(tree.as_str(), git(&root, &["rev-parse", "HEAD:services/a"]));
    // A clean project is proposed by a parentless commit of its own
    // directory that names the checked-out commit.
    let Preview::Commit(base) = preview else { panic!("expected a clean project") };
    let raw = git(&root, &["cat-file", "commit", base.as_str()]);
    assert!(!raw.contains("\nparent "), "{raw}");
    assert!(raw.contains(&format!("Tensorlane-Base: {head}\nTensorlane-Prefix: services/a")), "{raw}");
    assert_eq!(snapshot(&a).0, Preview::Commit(base.clone()), "the base is derived, not stored");
    let archived = GitRepository::open(&a).unwrap().at_commit(&base, &Default::default()).unwrap();
    assert_eq!(archived.paths(), ["flow.tlane", "ops/leaf.py", "tl.toml"]);
    assert_eq!(archived.text("flow.tlane").unwrap(), "let a = [1]\n");
    assert!(archived.read("../b/flow.tlane").is_err());
}

#[test]
fn changes_outside_a_project_leave_its_snapshot_alone() {
    let (dir, _) = monorepo();
    let root = dir.path();
    let a = root.join("services/a");
    let (clean, tree, _) = snapshot(&a);
    assert!(matches!(clean, Preview::Commit(_)));

    // Uncommitted, untracked and staged work elsewhere.
    write(root, "docs/notes.md", "edited");
    write(root, "services/b/new.tlane", "let c = [3]\n");
    write(root, "services/b/flow.tlane", "let b = [20]\n");
    git(root, &["add", "services/b/flow.tlane"]);
    assert_eq!(snapshot(&a).0, clean);

    // A commit elsewhere keeps the tree and stays clean.
    commit(root);
    let (after, same, _) = snapshot(&a);
    assert_eq!(same, tree);
    assert!(matches!(after, Preview::Commit(_)));

    // Inside the project: an edit, then a staged-only change whose working
    // file again equals the commit.
    write(&a, "flow.tlane", "let a = [9]\n");
    let (dirty, edited, _) = snapshot(&a);
    assert!(matches!(dirty, Preview::Tree(_)));
    assert_ne!(edited, tree);
    git(root, &["add", "services/a/flow.tlane"]);
    write(&a, "flow.tlane", "let a = [1]\n");
    let (staged, restored, _) = snapshot(&a);
    assert_eq!(restored, tree);
    assert_eq!(staged, Preview::Tree(tree));
}

#[test]
fn a_top_level_project_keeps_its_commit_and_tree() {
    let dir = checkout();
    let root = dir.path();
    write(root, "tl.toml", "[project]\nbranch = \"main\"\n");
    write(root, "ops/leaf.py", "x = 1\n");
    let head = commit(root);
    let mut repo = GitRepository::open(&root.join("ops")).unwrap();
    let view = repo.working_tree(&Default::default()).unwrap();
    assert_eq!(view.preview(), Preview::Commit(GitRevision::parse(&head).unwrap()));
    let run = repo.capture(&view, request("top")).unwrap();
    assert_eq!(run.base_git_sha.as_deref(), Some(head.as_str()));
    assert_eq!(git(root, &["rev-parse", "refs/tl/runs/top^"]), head);
    assert_eq!(
        git(root, &["rev-parse", "refs/tl/runs/top^{tree}"]),
        git(root, &["rev-parse", "HEAD^{tree}"])
    );
}

#[test]
fn a_run_carries_only_its_project_to_a_remote() {
    let (dir, head) = monorepo();
    let root = dir.path();
    let a = root.join("services/a");
    let mut repo = GitRepository::open(&a).unwrap();
    let view = repo.working_tree(&Default::default()).unwrap();
    let run = repo.capture(&view, request("0123456789abcdef0123456789abcdef")).unwrap();
    assert!(!run.dirty_worktree);
    let sha = GitRevision::parse(&run.git_sha).unwrap();
    let base = run.base_git_sha.clone().unwrap();

    // run → project base → nothing: the checkout's history stays behind.
    assert_eq!(git(root, &["rev-list", "--count", sha.as_str()]), "2");
    assert_eq!(git(root, &["rev-parse", &format!("{}^", sha.as_str())]), base);
    assert!(git(root, &["cat-file", "commit", &base]).contains(&format!("Tensorlane-Base: {head}\n")));
    assert_eq!(repo.run(&run.run_id).unwrap(), run);
    assert_eq!(repo.runs_of(&GitRevision::parse(&head).unwrap()).unwrap(), std::slice::from_ref(&sha));
    let archived = repo.at_commit(&sha, &Default::default()).unwrap();
    assert_eq!(archived.paths(), ["flow.tlane", "ops/leaf.py", "tl.toml"]);

    let remote = tempfile::tempdir().unwrap();
    git(remote.path(), &["init", "-q", "--bare"]);
    let url = remote.path().to_str().unwrap();
    let pushed = repo.push_run(url, &run.run_id, &sha);
    futures_lite(pushed).unwrap();
    let objects = git(remote.path(), &["rev-list", "--objects", "--all"]);
    let names: Vec<_> = objects.lines().filter_map(|line| line.split_once(' ').map(|(_, n)| n)).collect();
    assert_eq!(names, ["", "flow.tlane", "ops", "ops/leaf.py", "tl.toml"], "{objects}");
    for outside in [head.as_str(), &git(root, &["rev-parse", "HEAD:docs/notes.md"])] {
        let found = std::process::Command::new("git")
            .current_dir(remote.path())
            .args(["cat-file", "-e", outside])
            .output()
            .unwrap();
        assert!(!found.status.success(), "{outside} reached the remote");
    }
}

/// Transfers only block on Git, so one poll per wake is enough here.
fn futures_lite<T>(future: impl Future<Output = T>) -> T {
    use std::{
        sync::Arc,
        task::{Context, Poll, Wake},
    };
    struct Unpark(std::thread::Thread);
    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Arc::new(Unpark(std::thread::current())).into();
    let mut future = std::pin::pin!(future);
    loop {
        if let Poll::Ready(value) = future.as_mut().poll(&mut Context::from_waker(&waker)) {
            return value;
        }
        std::thread::park();
    }
}

#[test]
fn a_project_without_a_committed_directory_has_no_base() {
    // Unborn HEAD.
    let dir = checkout();
    let root = dir.path();
    write(root, "p/tl.toml", "");
    write(root, "p/flow.tlane", "let a = [1]\n");
    write(root, "other/big", "x");
    let mut repo = GitRepository::open(&root.join("p")).unwrap();
    let view = repo.working_tree(&Default::default()).unwrap();
    assert_eq!(view.paths(), ["flow.tlane", "tl.toml"]);
    let run = repo.capture(&view, request("unborn")).unwrap();
    assert_eq!((run.base_git_sha.as_ref(), run.dirty_worktree), (None, true));
    assert_eq!(git(root, &["rev-list", "--count", "refs/tl/runs/unborn"]), "1");

    // A project created after the checked-out commit.
    let (dir, _) = monorepo();
    let root = dir.path();
    write(root, "services/new/tl.toml", "");
    let mut repo = GitRepository::open(&root.join("services/new")).unwrap();
    let view = repo.working_tree(&Default::default()).unwrap();
    assert!(matches!(view.preview(), Preview::Tree(_)));
    let run = repo.capture(&view, request("fresh")).unwrap();
    assert_eq!((run.base_git_sha, run.dirty_worktree), (None, true));
}

#[test]
fn a_linked_worktree_finds_the_same_project() {
    let (dir, head) = monorepo();
    let root = dir.path();
    let linked = tempfile::tempdir().unwrap();
    let other = linked.path().join("wt");
    git(root, &["worktree", "add", "-q", other.to_str().unwrap(), "HEAD"]);
    let a = other.canonicalize().unwrap().join("services/a");
    assert_eq!(GitRepository::open(&a).unwrap().root(), a);
    let (first, tree, paths) = snapshot(&a);
    assert_eq!(paths, ["flow.tlane", "ops/leaf.py", "tl.toml"]);
    // The same commit and directory give the same base in every worktree.
    assert_eq!(first, snapshot(&root.join("services/a")).0);
    assert_eq!(tree.as_str(), git(root, &["rev-parse", &format!("{head}:services/a")]));
    write(&a, "flow.tlane", "let a = [5]\n");
    assert!(matches!(snapshot(&a).0, Preview::Tree(_)));
    assert!(matches!(snapshot(&root.join("services/a")).0, Preview::Commit(_)));
}

#[test]
fn init_creates_a_project_where_it_is_asked_and_never_nests() {
    let dir = checkout();
    let root = dir.path().canonicalize().unwrap();
    write(&root, "README", "x");
    commit(&root);
    fs::create_dir_all(root.join("apps/one/deep")).unwrap();
    let one = root.join("apps/one");
    assert_eq!(tl_repo::init(&one, false).unwrap(), one);
    for file in ["tl.toml", "pipeline.tlane", ".gitignore"] {
        assert!(one.join(file).is_file(), "{file}");
    }
    assert!(!root.join("tl.toml").exists() && !root.join(".gitignore").exists());
    assert_eq!(snapshot(&one).2, [".gitignore", "pipeline.tlane", "tl.toml"]);
    // Inside a project, init finishes that project.
    fs::remove_file(one.join("pipeline.tlane")).unwrap();
    assert_eq!(tl_repo::init(&one.join("deep"), false).unwrap(), one);
    assert!(one.join("pipeline.tlane").is_file() && !one.join("deep/tl.toml").exists());
    // Above a project, init would swallow it.
    let error = tl_repo::init(&root.join("apps"), false).unwrap_err().to_string();
    assert!(error.contains("apps/tl.toml") && error.contains("apps/one/tl.toml"), "{error}");
    assert!(!root.join("apps/tl.toml").exists());
    let error = tl_repo::init(&root, false).unwrap_err().to_string();
    assert!(error.contains("apps/one/tl.toml"), "{error}");
}

#[test]
fn init_adds_a_function_only_where_its_pipeline_calls_it() {
    let dir = checkout();
    let root = dir.path().canonicalize().unwrap();
    let read = |name: &str| fs::read_to_string(root.join(name)).ok();
    let clear = |names: &[&str]| names.iter().for_each(|name| fs::remove_file(root.join(name)).unwrap());
    tl_repo::init(&root, true).unwrap();
    let (ops, pipeline) = (read("ops.py").unwrap(), read("pipeline.tlane").unwrap());
    assert!(ops.contains("def double(x: int) -> int:"));
    assert!(pipeline.contains("from \"ops.py\" import double") && pipeline.contains("let samples = "));
    let ignored = read(".gitignore").unwrap();
    for rule in [".tensorlane/", "tl.local.toml", ".venv/", "__pycache__/"] {
        assert!(ignored.lines().any(|line| line == rule), "{rule}");
    }
    // An interrupted one is finished, whichever file is missing.
    for missing in ["ops.py", "pipeline.tlane", "tl.toml"] {
        clear(&[missing]);
        tl_repo::init(&root, true).unwrap();
        assert_eq!((read("ops.py"), read("pipeline.tlane")), (Some(ops.clone()), Some(pipeline.clone())));
        assert!(root.join("tl.toml").is_file());
    }
    // Functions of the user stay, and the new pipeline does not call what they lack.
    clear(&["pipeline.tlane"]);
    write(&root, "ops.py", "def own() -> int: return 1\n");
    tl_repo::init(&root, true).unwrap();
    assert_eq!(read("ops.py").unwrap(), "def own() -> int: return 1\n");
    assert_eq!(read("pipeline.tlane").unwrap(), "let samples = [1, 2, 3]\n");
    // A pipeline of the user gets no function that it does not call.
    clear(&["ops.py"]);
    tl_repo::init(&root, true).unwrap();
    assert!(read("ops.py").is_none());
}
