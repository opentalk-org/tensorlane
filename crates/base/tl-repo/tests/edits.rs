mod support;

use std::{fs, path::Path, sync::Barrier, thread};
use support::*;
use tl_core::{Error, Map, Set};
use tl_repo::{Capture, GitRepository, GitVfs, Preview, Repository, RunHistory};
use tl_run::GitRevision;
use tl_source::Vfs;

fn propose(repo: &GitRepository, store: &Path) -> Preview {
    repo.proposal(store, true, |_| Ok(Set::new())).unwrap().0
}

fn assign(repo: &GitRepository) -> GitVfs {
    let store = repo.root().join(".tensorlane");
    repo.assign_edit(&store, &propose(repo, &store)).unwrap()
}

fn refs(root: &Path) -> String {
    git(root, &["for-each-ref", "--format=%(refname)", "refs/tl/sources"])
}

#[test]
fn unborn_edit_archives_verified_source_and_locks_without_a_run() {
    let dir = checkout();
    let root = dir.path();
    write(root, "first.tlane", "external source: { key id: int }");
    write(root, "tl.lock", "original lock");
    write(root, "store/catalog/catalog.sqlite", "fixture");
    let store = root.join("store");
    let repo = GitRepository::open(root).unwrap();
    let proposed = propose(&repo, &store);
    let source = repo.assign_edit(&store, &proposed).unwrap();
    assert_eq!(source.preview(), proposed);
    assert!(refs(root).is_empty());
    assert_eq!(source.paths(), ["first.tlane", "tl.lock"]);
    write(root, "first.tlane", "broken after assignment");
    write(root, "tl.lock", "changed");
    let edit = repo.capture_edit(&source).unwrap();
    assert!(edit.dirty);
    assert_eq!(edit.base, None);
    let Preview::Tree(tree) = proposed else { panic!() };
    let raw = git(root, &["cat-file", "commit", edit.revision.as_str()]);
    assert!(raw.starts_with(&format!("tree {tree_id}\nauthor ", tree_id = tree.as_str())));
    assert!(!raw.contains("Tensorlane-Run"));
    assert_eq!(git(root, &["rev-parse", &refs(root)]), edit.revision.as_str());
    assert!(git(root, &["for-each-ref", "refs/tl/runs"]).is_empty());
    assert_eq!(git(root, &["symbolic-ref", "HEAD"]), "refs/heads/main");
    assert!(!root.join(".git/index").exists());
    assert_eq!(fs::read(root.join("tl.lock")).unwrap(), b"changed");
    let reopened = GitRepository::open(root).unwrap();
    assert_eq!(reopened.capture_edit(&source).unwrap(), edit);
    let archived = reopened.at_commit(&edit.revision, &Map::new()).unwrap();
    assert_eq!(archived.read("tl.lock").unwrap(), b"original lock");
    assert_eq!(archived.read("first.tlane").unwrap(), b"external source: { key id: int }");
}

#[test]
fn clean_source_reuses_head_and_staged_only_changes_bind_dirty_provenance() {
    let dir = checkout();
    let root = dir.path();
    write(root, "a", "base");
    let head = GitRevision::parse(&commit(root)).unwrap();
    let repo = GitRepository::open(root).unwrap();
    let clean = repo.capture_edit(&assign(&repo)).unwrap();
    assert!(!clean.dirty);
    assert_eq!(clean.revision, head);
    assert_eq!(clean.base, Some(head.clone()));
    assert_eq!(repo.capture_edit(&assign(&repo)).unwrap(), clean);
    assert_eq!(refs(root).lines().count(), 1);
    write(root, "a", "staged");
    git(root, &["add", "a"]);
    write(root, "a", "base");
    let index = fs::read(root.join(".git/index")).unwrap();
    let dirty = repo.capture_edit(&assign(&repo)).unwrap();
    assert!(dirty.dirty);
    assert_eq!(dirty.base, clean.base);
    assert_ne!(dirty.revision, clean.revision);
    assert_eq!(refs(root).lines().count(), 2);
    assert_eq!(git(root, &["rev-parse", "HEAD"]), head.as_str());
    assert_eq!(fs::read(root.join(".git/index")).unwrap(), index);
    assert_eq!(fs::read(root.join("a")).unwrap(), b"base");
}

#[test]
fn the_same_changes_are_the_same_commit_in_every_clone() {
    let dir = checkout();
    write(dir.path(), "a", "base");
    commit(dir.path());
    let other = tempfile::tempdir().unwrap();
    git(other.path(), &["clone", "-q", dir.path().to_str().unwrap(), "."]);
    let edit = |root: &Path| {
        write(root, "a", "changed");
        let repo = GitRepository::open(root).unwrap();
        repo.capture_edit(&assign(&repo)).unwrap().revision
    };
    let first = edit(dir.path());
    // Commits have the time in seconds.
    thread::sleep(std::time::Duration::from_millis(1100));
    assert_eq!(edit(other.path()), first);
}

#[test]
fn a_commit_that_quotes_an_edit_is_still_a_commit() {
    let dir = checkout();
    let root = dir.path();
    write(root, "a", "base");
    commit(root);
    write(root, "a", "changed");
    let repo = GitRepository::open(root).unwrap();
    let edit = repo.capture_edit(&assign(&repo)).unwrap().revision;
    assert!(matches!(repo.run_source("", edit.as_str()).unwrap(), Preview::Tree(_)));
    let message = git(root, &["log", "-1", "--format=%B", edit.as_str()]);
    git(root, &["commit", "-qam", &format!("Revert this:\n\n{message}")]);
    let head = git(root, &["rev-parse", "HEAD"]);
    let quoted = repo.run_source("", &head).unwrap();
    assert_eq!(quoted, Preview::Commit(GitRevision::parse(&head).unwrap()));
}

#[test]
fn same_tree_on_a_different_base_preserves_both_parents() {
    let dir = checkout();
    let root = dir.path();
    let repo = GitRepository::open(root).unwrap();
    for version in ["one", "two"] {
        write(root, "a", version);
        let head = commit(root);
        write(root, "a", "identical dirty bytes");
        let source = assign(&repo);
        let edit = repo.capture_edit(&source).unwrap();
        assert_eq!(edit.base.unwrap().as_str(), head);
        assert_eq!(git(root, &["rev-parse", &format!("{}^", edit.revision.as_str())]), head);
    }
    assert_eq!(refs(root).lines().count(), 2);
}

#[test]
fn stale_changed_lock_and_hidden_tracked_store_are_rejected_before_capture() {
    let dir = checkout();
    let root = dir.path();
    let repo = GitRepository::open(root).unwrap();
    let store = root.join("store");
    write(root, "tl.lock", "pinned");
    commit(root);
    let clean = propose(&repo, &store);
    write(root, "tl.lock", "new lock");
    assert!(matches!(repo.assign_edit(&store, &clean), Err(Error::PlanStale)));
    let dirty = propose(&repo, &store);
    write(root, "tl.lock", "third lock");
    assert!(matches!(repo.assign_edit(&store, &dirty), Err(Error::PlanStale)));
    let current = propose(&repo, &store);
    write(root, "store/catalog/catalog.sqlite", "tracked");
    git(root, &["add", "store/catalog/catalog.sqlite"]);
    assert!(repo.assign_edit(&store, &current).is_err());
    assert!(refs(root).is_empty());
}

#[test]
fn assignment_checks_total_untracked_bytes_and_local_overrides() {
    let dir = checkout();
    let root = dir.path();
    let repo = GitRepository::open(root).unwrap();
    let store = root.join(".tensorlane");
    write(root, "input", vec![42; 10 << 20]);
    let exact = propose(&repo, &store);
    assert!(repo.assign_edit(&store, &exact).is_ok());
    write(root, "extra", "!");
    let over = propose(&repo, &store);
    assert!(repo.assign_edit(&store, &over).is_err());
    fs::remove_file(root.join("extra")).unwrap();
    write(root, "tl.local.toml", "[deps.override]\nx = { path = 'other' }");
    assert!(repo.assign_edit(&store, &exact).is_err());
    assert!(refs(root).is_empty());
}

#[test]
fn edit_capture_needs_its_own_assignment_and_repository() {
    let one = checkout();
    let two = checkout();
    let mut repo = GitRepository::open(one.path()).unwrap();
    write(one.path(), "a", "same");
    write(two.path(), "a", "same");
    let other = GitRepository::open(two.path()).unwrap();
    let foreign = assign(&other);
    let edit = assign(&repo);
    assert!(repo.capture_edit(&foreign).is_err());
    assert!(repo.capture_edit(&repo.at_preview(&edit.preview()).unwrap()).is_err());
    assert!(repo.capture_edit(&repo.working_tree(&Map::new()).unwrap()).is_err());
    let run = Capture { run: "x".into(), message: "x".into(), deps_overridden: false };
    assert!(repo.capture(&edit, run).is_err());
    commit(one.path());
    let historical = repo.at_preview(&assign(&repo).preview()).unwrap();
    assert!(repo.capture_edit(&historical).is_err());
    assert!(git(one.path(), &["for-each-ref", "refs/tl"]).is_empty());
}

#[test]
fn concurrent_capture_has_one_winner_and_rejects_replaced_protection() {
    let dir = checkout();
    let root = dir.path();
    write(root, "a", "base");
    let base = commit(root);
    write(root, "a", "changed");
    let barrier = Barrier::new(2);
    let take = || {
        let repo = GitRepository::open(root).unwrap();
        let source = assign(&repo);
        barrier.wait();
        repo.capture_edit(&source).unwrap()
    };
    thread::scope(|s| {
        let other = s.spawn(take);
        assert_eq!(take(), other.join().unwrap());
    });
    let reference = refs(root);
    assert_eq!(reference.lines().count(), 1);
    git(root, &["update-ref", &reference, &base]);
    let repo = GitRepository::open(root).unwrap();
    assert!(repo.capture_edit(&assign(&repo)).is_err());
    assert_eq!(git(root, &["rev-parse", &reference]), base);
}

#[test]
fn edit_replay_checks_each_provenance_field_and_rejects_symbolic_refs() {
    let dir = checkout();
    let root = dir.path();
    write(root, "a", "base");
    let base = commit(root);
    let base_tree = git(root, &["rev-parse", "HEAD^{tree}"]);
    write(root, "a", "dirty");
    let repo = GitRepository::open(root).unwrap();
    let source = assign(&repo);
    let edit = repo.capture_edit(&source).unwrap();
    let reference = refs(root);
    let raw = git(root, &["cat-file", "commit", edit.revision.as_str()]);
    let (_, body) = raw.split_once("\n\n").unwrap();
    let Preview::Tree(tree) = source.preview() else { panic!() };
    for args in [
        vec!["commit-tree", &base_tree, "-p", &base, "-m", body],
        vec!["commit-tree", tree.as_str(), "-m", body],
        vec!["commit-tree", tree.as_str(), "-p", &base, "-m", "unrelated"],
    ] {
        let other = git(root, &args);
        git(root, &["update-ref", &reference, &other]);
        assert!(repo.capture_edit(&source).is_err(), "accepted {args:?}");
        assert_eq!(git(root, &["rev-parse", &reference]), other);
    }
    for target in ["refs/heads/main", "refs/heads/unborn"] {
        git(root, &["symbolic-ref", &reference, target]);
        assert!(repo.capture_edit(&source).is_err(), "accepted {target}");
        assert_eq!(git(root, &["symbolic-ref", &reference]), target);
    }
    assert_eq!(git(root, &["rev-parse", "HEAD"]), base);
}

#[test]
fn clean_source_never_replaces_a_mismatched_ref() {
    let dir = checkout();
    let root = dir.path();
    write(root, "a", "old");
    let old = commit(root);
    write(root, "a", "new");
    let head = commit(root);
    let repo = GitRepository::open(root).unwrap();
    let source = assign(&repo);
    repo.capture_edit(&source).unwrap();
    let reference = refs(root);
    git(root, &["update-ref", &reference, &old]);
    assert!(repo.capture_edit(&source).is_err());
    assert_eq!(git(root, &["rev-parse", &reference]), old);
    assert_eq!(git(root, &["rev-parse", "HEAD"]), head);
}

#[test]
fn blocked_source_ref_leaves_no_visible_capture_and_can_retry() {
    // Two unborn repos with identical source have identical protection names.
    let first = checkout();
    let second = checkout();
    for dir in [&first, &second] {
        write(dir.path(), "a", "fixture");
    }
    let one = GitRepository::open(first.path()).unwrap();
    one.capture_edit(&assign(&one)).unwrap();
    let reference = refs(first.path());
    let root = second.path();
    let repo = GitRepository::open(root).unwrap();
    let source = assign(&repo);
    let lock = format!(".git/{reference}.lock");
    write(root, &lock, "");
    assert!(repo.capture_edit(&source).is_err());
    assert!(refs(root).is_empty());
    assert!(root.join(&lock).exists());
    fs::remove_file(root.join(lock)).unwrap();
    let edit = repo.capture_edit(&source).unwrap();
    assert_eq!(git(root, &["rev-parse", &reference]), edit.revision.as_str());
}

#[test]
fn existing_clean_ref_still_requires_the_commit_object() {
    let dir = checkout();
    let root = dir.path();
    write(root, "input", "source");
    let head = commit(root);
    let repo = GitRepository::open(root).unwrap();
    let source = assign(&repo);
    repo.capture_edit(&source).unwrap();
    // Simulate losing only the commit. The tree and its files remain readable.
    let loose = root.join(".git/objects").join(&head[..2]).join(&head[2..]);
    fs::rename(loose, root.join(".git/lost-commit")).unwrap();
    assert_eq!(source.read("input").unwrap(), b"source");
    assert!(repo.capture_edit(&source).is_err(), "accepted an unreadable clean commit");
}

#[test]
fn an_edit_of_data_alone_is_verified_by_the_run_that_keeps_its_source() {
    let dir = checkout();
    let root = dir.path();
    write(root, "a", "base");
    let sha = commit(root);
    let edit = tl_run::GitRun { git_sha: sha.clone(), base_git_sha: Some(sha.clone()), ..Default::default() };
    let repo = GitRepository::open(root).unwrap();
    assert!(repo.verify_source(&edit).is_err(), "nothing keeps this source");
    git(root, &["update-ref", "refs/tl/runs/parent", &sha]);
    repo.verify_source(&edit).unwrap();
}

#[test]
fn an_edit_names_the_source_that_a_run_from_it_uses() {
    let dir = checkout();
    let root = dir.path();
    write(root, "a", "base");
    let sha = GitRevision::parse(&commit(root)).unwrap();
    let mut repo = GitRepository::open(root).unwrap();
    // On the code of a commit, then on files nobody committed.
    let clean = repo.capture_edit(&assign(&repo)).unwrap();
    assert_eq!(repo.run_source("", clean.revision.as_str()).unwrap(), Preview::Commit(sha.clone()));
    write(root, "a", "changed");
    let dirty = repo.capture_edit(&assign(&repo)).unwrap();
    let tree = GitRevision::parse(
        git(root, &["rev-parse", &format!("{}^{{tree}}", dirty.revision.as_str())]).trim(),
    );
    assert_eq!(repo.run_source("", dirty.revision.as_str()).unwrap(), Preview::Tree(tree.unwrap()));
    // An edit of data alone keeps the revision of the run before it.
    write(root, "a", "base");
    let view = repo.working_tree(&Default::default()).unwrap();
    let request = Capture { run: "one".into(), message: String::new(), deps_overridden: false };
    let run = repo.capture(&view, request).unwrap();
    assert_eq!(repo.run_source("", &run.git_sha).unwrap(), Preview::Commit(sha));
}
