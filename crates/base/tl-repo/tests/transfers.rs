mod support;
use std::{
    fs,
    future::Future,
    pin::pin,
    sync::Arc,
    task::{Context, Poll, Wake, Waker},
    thread,
};
use support::*;
use tempfile::{TempDir, tempdir};
use tl_core::Map;
use tl_repo::{Capture, Dependency, GitRepository, GitTransfer, Repository, RunHistory, WorkingTree};
use tl_run::GitRevision;
use tl_source::Vfs;

fn wait<T>(future: impl Future<Output = T>) -> T {
    struct Notify(thread::Thread);
    impl Wake for Notify {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Waker::from(Arc::new(Notify(thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut f = pin!(future);
    loop {
        match f.as_mut().poll(&mut cx) {
            Poll::Ready(value) => return value,
            Poll::Pending => thread::park(),
        }
    }
}

fn bare() -> TempDir {
    let dir = tempdir().unwrap();
    git(dir.path(), &["init", "--bare", "-q", "-b", "main"]);
    dir
}

fn new_run(repo: &mut GitRepository, id: &str, overridden: bool) -> GitRevision {
    let snapshot = repo.working_tree(&Map::new()).unwrap();
    let run = repo
        .capture(
            &snapshot,
            Capture { run: id.into(), message: "submitted".into(), deps_overridden: overridden },
        )
        .unwrap();
    GitRevision::parse(&run.git_sha).unwrap()
}

#[test]
fn push_and_fetch_run_refs_are_create_only_and_retryable() {
    let remote = bare();
    let url = remote.path().to_str().unwrap();
    let dir = checkout();
    let root = dir.path();
    write(root, "ops.py", "initial");
    let base = commit(root);
    git(root, &["remote", "add", "origin", url]);
    git(root, &["push", "-q", "origin", "main"]);
    git(root, &["tag", "other"]);
    write(root, "ops.py", "dirty");
    let mut repo = GitRepository::open(root).unwrap();
    let run = "immutable".to_owned();
    let sha = new_run(&mut repo, &run, false);
    let wrong = GitRevision::parse(&base).unwrap();
    assert!(wait(repo.push_run(url, &run, &wrong)).is_err());
    wait(repo.push_run("origin", &run, &sha)).unwrap();
    wait(repo.push_run("origin", &run, &sha)).unwrap();
    assert_eq!(git(remote.path(), &["rev-parse", "HEAD"]), base);
    assert_eq!(
        git(remote.path(), &["for-each-ref", "--format=%(refname)"]),
        "refs/heads/main\nrefs/tl/runs/immutable"
    );
    let hosted = GitRepository::open(remote.path()).unwrap();
    assert!(hosted.working_tree(&Map::new()).is_err());
    assert_eq!(hosted.run(&run).unwrap().git_sha, sha.as_str());
    assert_eq!(hosted.at_commit(&sha, &Map::new()).unwrap().text("ops.py").unwrap(), "dirty");

    let node = bare();
    let reader = GitRepository::open(node.path()).unwrap();
    for _ in 0..2 {
        assert_eq!(wait(reader.fetch(url, "refs/tl/runs/immutable")).unwrap(), sha);
    }
    assert_eq!(reader.run(&run).unwrap().git_sha, sha.as_str());
    assert!(git(node.path(), &["for-each-ref", "refs/heads"]).is_empty());

    // A competing run whose commit is a fast-forward must still be rejected.
    git(root, &["update-ref", "refs/heads/main", sha.as_str()]);
    repo.release(&run, &sha).unwrap();
    write(root, "ops.py", "different");
    let conflict = new_run(&mut repo, &run, false);
    assert!(wait(repo.push_run(url, &run, &conflict)).is_err());
    assert_eq!(hosted.run(&run).unwrap().git_sha, sha.as_str());
    assert!(wait(repo.fetch(url, "refs/tl/runs/immutable")).is_err());
    assert_eq!(repo.run(&run).unwrap().git_sha, conflict.as_str());
    let local = new_run(&mut repo, "local", true);
    assert!(wait(repo.push_run(url, &"local".into(), &local)).is_err());
}

#[test]
fn pin_verifies_before_publication_and_keeps_old_revisions_offline() {
    let dir = checkout();
    let root = dir.path();
    write(root, "input.py", "main");
    let base = GitRevision::parse(&commit(root)).unwrap();
    let upstream = checkout();
    let url = upstream.path().to_str().unwrap().to_owned();
    write(upstream.path(), "input.py", "one");
    let one = commit(upstream.path());
    git(upstream.path(), &["tag", "-am", "release", "v1"]);
    let repo = GitRepository::open(root).unwrap();
    write(root, ".git/FETCH_HEAD", "unchanged");
    assert!(wait(repo.pin_dependency(&url, "main", Some(&"a".repeat(40)))).is_err());
    assert!(git(root, &["for-each-ref", "refs/tl/deps"]).is_empty());
    let pinned = wait(repo.pin_dependency(&url, "v1", Some(&one))).unwrap();
    assert_eq!(pinned.as_str(), one);
    assert_eq!(wait(repo.pin_dependency(&url, &one, None)).unwrap(), pinned);
    write(upstream.path(), "input.py", "two");
    let two = commit(upstream.path());
    let newer = wait(repo.pin_dependency(&url, "main", Some(&two))).unwrap();
    assert_eq!(newer.as_str(), two);
    assert_eq!(git(root, &["for-each-ref", "refs/tl/deps"]).lines().count(), 2);
    assert_eq!(fs::read_to_string(root.join(".git/FETCH_HEAD")).unwrap(), "unchanged");
    drop(upstream);
    let dep = |revision| Dependency { git: url.clone(), revision, path: None };
    let deps = Map::from([("d".into(), dep(pinned.clone())), ("other".into(), dep(newer))]);
    let exact = repo.at_commit(&base, &deps).unwrap();
    assert_eq!(exact.text("input.py").unwrap(), "main");
    assert_eq!(exact.text("@d/input.py").unwrap(), "one");
    assert_eq!(exact.text("@other/input.py").unwrap(), "two");
    assert!(exact.text("@d/../input.py").is_err());
    assert!(exact.text("@d/@other/input.py").is_err());
    let mut tree = WorkingTree::discover(root).unwrap();
    assert!(tree.mount("../d", &pinned).is_err());
    assert!(tree.mount("a/b", &pinned).is_err());
    tree.mount("d", &pinned).unwrap();
    assert!(tree.contains("@d/input.py"));
    assert!(tree.mount("d", &base).is_err());
    assert!(tree.mount("bad", &GitRevision::parse(&"1".repeat(40)).unwrap()).is_err());
    let blob = git(root, &["rev-parse", "HEAD:input.py"]);
    assert!(tree.mount("blob", &GitRevision::parse(&blob).unwrap()).is_err());
}

#[test]
fn concurrent_fetches_use_private_state_and_do_not_change_tracking_branches() {
    let dir = checkout();
    let root = dir.path();
    write(root, "file", "local");
    let base = commit(root);
    let source = checkout();
    write(source.path(), "file", "first");
    let first = commit(source.path());
    git(source.path(), &["branch", "first"]);
    write(source.path(), "file", "second");
    let second = commit(source.path());
    git(root, &["remote", "add", "upstream", source.path().to_str().unwrap()]);
    let repo = GitRepository::open(root).unwrap();
    thread::scope(|scope| {
        let a = scope.spawn(|| wait(repo.fetch("upstream", "first")).unwrap());
        let b = scope.spawn(|| wait(repo.fetch("upstream", "main")).unwrap());
        assert_eq!(a.join().unwrap().as_str(), first);
        assert_eq!(b.join().unwrap().as_str(), second);
    });
    assert!(git(root, &["for-each-ref", "refs/remotes"]).is_empty());
    assert_eq!(git(root, &["rev-parse", "HEAD"]), base);
    assert!(!root.join(".git/FETCH_HEAD").exists());
    for name in ["main:refs/heads/main", "^main", "--all", "HEAD~1", "*", "refs/tl/runs/missing"] {
        assert!(wait(repo.fetch("upstream", name)).is_err());
    }
    let err = wait(repo.fetch("missing-super-private-token", "main")).unwrap_err();
    assert!(!format!("{err:?}").contains("super-private-token"));
}

#[test]
fn rejects_mismatched_remote_provenance_before_retaining_a_run() {
    let source = checkout();
    let root = source.path();
    write(root, "a", "initial");
    commit(root);
    write(root, "a", "changed");
    git(root, &["add", "a"]);
    let message = "run\n\nTensorlane-Run: bad\nTensorlane-Dirty: false\nTensorlane-Overrides: false";
    git(root, &["commit", "-qm", message]);
    git(root, &["update-ref", "refs/tl/runs/bad", "HEAD"]);
    let node = bare();
    let repo = GitRepository::open(node.path()).unwrap();
    assert!(wait(repo.fetch(root.to_str().unwrap(), "refs/tl/runs/bad")).is_err());
    assert!(git(node.path(), &["for-each-ref"]).is_empty());
}

#[test]
fn assignments_retain_exact_transitive_locks_across_two_hops() -> tl_core::Result<()> {
    let (repo, parent, leaf) = (checkout(), checkout(), checkout());
    let lock = |name: &str, dep: &TempDir, pin: &str| {
        format!("[deps.{name}]\ngit='{}'\nrev='main'\nsha='{pin}'\n", dep.path().display())
    };
    write(leaf.path(), "data", "approved");
    let inner = commit(leaf.path());
    write(parent.path(), "tl.lock", lock("child", &leaf, &inner));
    let outer = commit(parent.path());
    write(repo.path(), "tl.lock", lock("dep", &parent, &outer));
    let revision = GitRevision::parse(&commit(repo.path()))?;
    let source = tl_repo::Preview::Commit(revision.clone());
    let local = GitRepository::open(repo.path())?;
    wait(local.pin_dependency(parent.path().to_str().unwrap(), "main", Some(&outer)))?;
    // Possession of an object without a corresponding dependency pin
    // must not allow a forged lock to export it under a different URL.
    git(repo.path(), &["fetch", "-q", leaf.path().to_str().unwrap(), "main"]);
    assert!(local.pack_source(&source).is_err());
    wait(local.pin_dependency(leaf.path().to_str().unwrap(), "main", Some(&inner)))?;
    write(leaf.path(), "data", "later");
    commit(leaf.path());
    let host = bare();
    let service = GitRepository::open(host.path())?;
    service.stage_source(&source, Some(local.pack_source(&source)?))?;
    drop((repo, parent, leaf));
    let worker = bare();
    let view =
        GitRepository::unpack_assignment(worker.path(), revision.as_str(), service.pack_source(&source)?)?;
    assert_eq!(view.text("@dep/@child/data")?, "approved");
    assert_eq!(git(worker.path(), &["for-each-ref", "refs/tl/deps"]).lines().count(), 2);
    Ok(())
}

#[test]
fn only_the_sources_that_were_staged_last_stay() {
    let source = checkout();
    let host = bare();
    let service = GitRepository::open(host.path()).unwrap();
    let mut names = Vec::new();
    for text in ["one", "two", "three"] {
        write(source.path(), "a", text);
        let sha = commit(source.path());
        let revision = tl_repo::Preview::Commit(GitRevision::parse(&sha).unwrap());
        let pack = GitRepository::open(source.path()).unwrap().pack_source(&revision).unwrap();
        service.stage_source(&revision, Some(pack)).unwrap();
        names.push(format!("refs/tl/staged/{sha}"));
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let used = git(source.path(), &["rev-parse", "HEAD~2"]);
    let used = GitRevision::parse(&used).unwrap();
    service.retain_source(&used).unwrap();
    service.retain_source(&used).unwrap();
    service.prune_staged(2).unwrap();
    let left = git(host.path(), &["for-each-ref", "--format=%(refname)", "refs/tl/staged"]);
    let left: std::collections::BTreeSet<_> = left.lines().map(str::to_owned).collect();
    assert_eq!(left, names[1..].iter().cloned().collect());
    service.prune_staged(0).unwrap();
    assert!(git(host.path(), &["for-each-ref", "refs/tl/staged"]).is_empty());
    // Only what somebody uses is still there, and nothing else can be kept any more.
    let last = git(source.path(), &["rev-parse", "HEAD"]);
    git(host.path(), &["gc", "--quiet", "--prune=now"]);
    assert_eq!(git(host.path(), &["show", &format!("{}:a", used.as_str())]), "one");
    assert!(service.retain_source(&GitRevision::parse(&last).unwrap()).is_err());
}
