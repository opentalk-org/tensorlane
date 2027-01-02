mod support;
use std::{
    fs,
    sync::{Arc, Barrier},
    thread,
};
use support::*;
use tl_repo::{Capture, GitRepository, Preview, Repository, RunHistory};
use tl_run::GitRevision;
use tl_source::Vfs;

fn request(run: &str) -> Capture {
    Capture { run: run.into(), message: "experiment\n\nΔ  \n".into(), deps_overridden: false }
}

#[test]
fn dirty_preview_and_capture_share_exact_bytes_despite_later_edits() {
    let dir = checkout();
    let root = dir.path();
    write(root, "ops/test.py", "before");
    write(root, "deleted", "delete me");
    write(root, ".gitignore", "*.ignore\n");
    let base = commit(root);
    fs::remove_file(root.join("deleted")).unwrap();
    write(root, "ops/test.py", "staged");
    git(root, &["add", "ops/test.py"]);
    write(root, "ops/test.py", "unstaged");
    write(root, "file\twith\nnewline", [255, 0, 7]);
    write(root, "a.ignore", "hidden");
    write(root, "tl.local.toml", "private");
    write(root, ".tensorlane/log", "private");
    let index = fs::read(root.join(".git/index")).unwrap();
    let mut repo = GitRepository::open(&root.join("ops")).unwrap();
    let view = repo.working_tree(&Default::default()).unwrap();
    let Preview::Tree(tree) = view.preview() else { panic!() };
    assert!(git(root, &["for-each-ref", "refs/tl"]).is_empty());
    assert_eq!(git(root, &["rev-list", "--all", "--count"]), "1");
    assert_eq!(view.paths(), [".gitignore", "file\twith\nnewline", "ops/test.py"]);
    write(root, "ops/test.py", "later");
    let planned = repo.at_tree(&tree, &Default::default()).unwrap();
    assert_eq!(planned.text("ops/test.py").unwrap(), "unstaged");
    assert!(repo.at_commit(&tree, &Default::default()).is_err());
    assert!(repo.capture(&planned, request("invalid")).is_err());
    let run = repo.capture(&view, request("run-a")).unwrap();
    assert_eq!(run.base_git_sha.as_ref(), Some(&base));
    assert!(run.dirty_worktree);
    let id = GitRevision::parse(&run.git_sha).unwrap();
    assert_eq!(git(root, &["rev-parse", "refs/tl/runs/run-a^{tree}"]), tree.as_str());
    assert_eq!(git(root, &["rev-parse", "refs/tl/runs/run-a^"]), base);
    let exact = repo.at_commit(&id, &Default::default()).unwrap();
    assert_eq!(exact.paths(), view.paths());
    assert_eq!(exact.text("ops/test.py").unwrap(), "unstaged");
    assert_eq!(exact.read("file\twith\nnewline").unwrap(), [255, 0, 7]);
    assert!(exact.read("../ops/test.py").is_err());
    assert_eq!(git(root, &["rev-parse", "HEAD"]), base);
    assert_eq!(fs::read(root.join(".git/index")).unwrap(), index);
    assert_eq!(fs::read_to_string(root.join("ops/test.py")).unwrap(), "later");
    let mut reopened = GitRepository::open(root).unwrap();
    let changed = reopened.working_tree(&Default::default()).unwrap();
    let replay = reopened.capture(&changed, request("run-a")).unwrap();
    assert_eq!(serde_json::to_value(replay).unwrap(), serde_json::to_value(run).unwrap());
    assert!(reopened.capture(&changed, Capture { message: "different".into(), ..request("run-a") }).is_err());
}

#[test]
fn clean_runs_are_unique_and_staged_changes_are_dirty() {
    let dir = checkout();
    let root = dir.path();
    write(root, "a", "initial");
    let base = commit(root);
    let mut repo = GitRepository::open(root).unwrap();
    let view = repo.working_tree(&Default::default()).unwrap();
    assert_eq!(view.preview(), Preview::Commit(GitRevision::parse(&base).unwrap()));
    let first = repo.capture(&view, request("one")).unwrap();
    let second = repo.capture(&view, request("two")).unwrap();
    assert!(!first.dirty_worktree);
    assert_ne!(first.git_sha, second.git_sha);
    assert_eq!(first.base_git_sha.as_deref(), Some(base.as_str()));
    assert_eq!(
        git(root, &["rev-parse", "refs/tl/runs/one^{tree}"]),
        git(root, &["rev-parse", "HEAD^{tree}"])
    );
    assert!(git(root, &["cat-file", "commit", &first.git_sha]).contains("\nTensorlane-Run: one\n"));
    write(root, "a", "staged");
    git(root, &["add", "a"]);
    write(root, "a", "initial");
    let dirty = repo.working_tree(&Default::default()).unwrap();
    assert!(repo.capture(&dirty, request("three")).unwrap().dirty_worktree);
    for id in ["", "-..", "../heads/main", "bad:ref", "run\nfake"] {
        assert!(repo.capture(&view, request(id)).is_err());
    }
}

#[test]
fn unborn_preserves_absent_index_and_handles_capture_limit() {
    let dir = checkout();
    let root = dir.path();
    let mut repo = GitRepository::open(root).unwrap();
    let empty = repo.working_tree(&Default::default()).unwrap();
    assert!(empty.paths().is_empty());
    let bytes = 10 * 1024 * 1024;
    fs::File::create(root.join("large")).unwrap().set_len(bytes).unwrap();
    let view = repo.working_tree(&Default::default()).unwrap();
    let run = repo.capture(&view, request("at-limit")).unwrap();
    assert_eq!(run.base_git_sha, None);
    assert!(run.dirty_worktree);
    assert_eq!(git(root, &["rev-list", "--parents", "-1", &run.git_sha]), run.git_sha);
    write(root, "more", [1]);
    let view = repo.working_tree(&Default::default()).unwrap();
    assert!(repo.capture(&view, request("too-large")).is_err());
    assert!(git(root, &["for-each-ref", "refs/tl/runs/too-large"]).is_empty());
    assert!(!root.join(".git/index").exists());
    assert_eq!(git(root, &["symbolic-ref", "HEAD"]), "refs/heads/main");
    assert!(git(root, &["for-each-ref", "refs/heads"]).is_empty());
}

#[test]
fn concurrent_captures_choose_one_winner_and_recover_after_interruption() {
    let dir = checkout();
    let root = dir.path();
    write(root, "a", "source");
    let barrier = Arc::new(Barrier::new(4));
    let ids = thread::scope(|scope| {
        let jobs: Vec<_> = (0..4)
            .map(|_| {
                scope.spawn(|| {
                    let mut repo = GitRepository::open(root).unwrap();
                    let snapshot = repo.working_tree(&Default::default()).unwrap();
                    barrier.wait();
                    repo.capture(&snapshot, request("race")).unwrap().git_sha
                })
            })
            .collect();
        jobs.into_iter().map(|j| j.join().unwrap()).collect::<Vec<_>>()
    });
    assert!(ids.iter().all(|sha| sha == &ids[0]));
    let mut repo = GitRepository::open(root).unwrap();
    let view = repo.working_tree(&Default::default()).unwrap();
    write(root, ".git/refs/tl/runs/blocked.lock", "");
    assert!(repo.capture(&view, request("blocked")).is_err());
    assert!(repo.run("blocked").is_err());
    fs::remove_file(root.join(".git/refs/tl/runs/blocked.lock")).unwrap();
    let run = repo.capture(&view, request("blocked")).unwrap();
    assert_eq!(repo.run("blocked").unwrap().git_sha, run.git_sha);
}

#[test]
fn retention_survives_reopen_checks_revision_and_all_watermarks() {
    let dir = checkout();
    let root = dir.path();
    write(root, "a", "initial");
    let base = GitRevision::parse(&commit(root)).unwrap();
    let mut repo = GitRepository::open(root).unwrap();
    let view = repo.working_tree(&Default::default()).unwrap();
    let run = repo.capture(&view, request("hold")).unwrap();
    let sha = GitRevision::parse(&run.git_sha).unwrap();
    assert!(repo.release(&run.run_id, &base).is_err());
    repo.protect("a", &sha).unwrap();
    repo.protect("a", &sha).unwrap();
    repo.protect("b", &sha).unwrap();
    let mut repo = GitRepository::open(root).unwrap();
    assert!(repo.unprotect("a", &base).is_err());
    repo.verify_protection("a", &sha).unwrap();
    repo.unprotect("a", &sha).unwrap();
    assert!(repo.release(&run.run_id, &sha).is_err());
    assert_eq!(repo.run("hold").unwrap().git_sha, run.git_sha);
    repo.unprotect("b", &sha).unwrap();
    repo.release(&run.run_id, &sha).unwrap();
    repo.release(&run.run_id, &sha).unwrap();
    assert!(repo.run("hold").is_err());
    assert_eq!(git(root, &["rev-parse", "HEAD"]), base.as_str());
}

#[test]
fn snapshot_uses_raw_bytes_and_does_not_run_checkout_filters() {
    let dir = checkout();
    let root = dir.path();
    write(root, "raw", "before");
    commit(root);
    git(root, &["config", "filter.unavailable.required", "true"]);
    git(root, &["config", "filter.unavailable.clean", "false"]);
    write(root, ".gitattributes", "raw filter=unavailable text\n");
    write(root, "raw", "after\r\n");
    let mut repo = GitRepository::open(root).unwrap();
    let frozen = repo.working_tree(&Default::default()).unwrap();
    let run = repo.capture(&frozen, request("unfiltered")).unwrap();
    let exact = repo.at_commit(&GitRevision::parse(&run.git_sha).unwrap(), &Default::default()).unwrap();
    assert_eq!(exact.read("raw").unwrap(), b"after\r\n");
    let mut bytes = Vec::new();
    exact
        .stream_file("raw", 7, |source| std::io::copy(source, &mut bytes).map_err(tl_core::runtime))
        .unwrap();
    assert_eq!(bytes, b"after\r\n");
}

#[test]
fn streaming_consumes_exactly_one_pinned_blob() {
    let dir = checkout();
    let root = dir.path();
    let body = "sample\n".repeat(8193);
    write(root, "data", &body);
    let size = body.len() as u64;
    let repo = GitRepository::open(root).unwrap();
    let view = repo.working_tree(&Default::default()).unwrap();
    write(root, "data", "new value\n");
    assert!(view.stream_file("data", size, |_| Ok(())).is_err());
    // The following byte is a newline, the same delimiter used by Git.
    // It must not be mistaken for an end-of-blob marker after a short read.
    assert!(
        view.stream_file("data", size, |reader| {
            let mut prefix = [0; 6];
            reader.read_exact(&mut prefix).map_err(tl_core::runtime)?;
            Ok(())
        })
        .is_err()
    );
    assert!(view.stream_file("../data", size, |_| Ok(())).is_err());
    let mut bytes = Vec::new();
    assert!(view.copy_file("data", size - 1, &mut bytes).is_err());
    let err = view
        .stream_file("data", size - 1, |_| -> tl_core::Result<()> { panic!("oversized file admitted") })
        .unwrap_err();
    assert!(err.to_string().contains("exceeds staging capacity"));
    assert!(bytes.is_empty());
    let count = view
        .stream_file("data", size, |reader| std::io::copy(reader, &mut bytes).map_err(tl_core::runtime))
        .unwrap();
    assert_eq!(count, body.len() as u64);
    assert_eq!(bytes, body.as_bytes());
}

#[test]
fn held_stream_allows_independent_source_reads() {
    let dir = checkout();
    write(dir.path(), "data", "data");
    write(dir.path(), "leaf.py", "source");
    let repo = GitRepository::open(dir.path()).unwrap();
    let view = repo.working_tree(&Default::default()).unwrap();
    let (done, ready) = std::sync::mpsc::channel();
    thread::scope(|scope| {
        let first = view
            .stream_file("data", 4, |reader| {
                let other = &view;
                scope.spawn(move || done.send(other.read("leaf.py")).unwrap());
                let first = ready.recv_timeout(std::time::Duration::from_secs(5));
                let mut bytes = [0; 4];
                reader.read_exact(&mut bytes).map_err(tl_core::runtime)?;
                assert_eq!(&bytes, b"data");
                Ok(first)
            })
            .unwrap();
        let data = first.expect("stalled behind the data stream").unwrap();
        assert_eq!(data, b"source");
    });
}

#[test]
fn an_archived_tree_cannot_have_ignore_rules_without_end() {
    let dir = checkout();
    let root = dir.path();
    write(root, "sub/.gitignore", "#".repeat(1 << 20));
    write(root, "kept", "");
    let read = |sha: &str| {
        let sha = GitRevision::parse(sha).unwrap();
        GitRepository::open(root).unwrap().at_commit(&sha, &Default::default())
    };
    let files = read(&commit(root)).unwrap().own_files().unwrap();
    assert_eq!(
        files.iter().map(|file| (&*file.path, file.size)).collect::<Vec<_>>(),
        [("kept", 0), ("sub/.gitignore", 1 << 20)]
    );
    write(root, "sub/.gitignore", "#".repeat((1 << 20) + 1));
    let Err(error) = read(&commit(root)) else { panic!("it was read") };
    assert!(error.to_string().contains("sub/.gitignore"), "{error}");

    // All of them share one limit, whatever mounts them.
    for at in 0..33 {
        write(root, &format!("sub/{at}/.gitignore"), "#".repeat(1 << 20));
        write(root, &format!("@lib/{at}/.gitignore"), "#".repeat(1 << 20));
    }
    write(root, "sub/.gitignore", "");
    let Err(error) = read(&commit(root)) else { panic!("it was read") };
    assert!(error.to_string().contains(".gitignore"), "{error}");
    fs::remove_dir_all(root.join("sub")).unwrap();
    assert!(read(&commit(root)).is_ok());
}
