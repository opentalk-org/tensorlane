//! Explicit Git transfers. Never surface URLs, stderr, credentials or command
//! lines in diagnostics. Authorization and destination policy belong upstream.
use std::{
    fs,
    future::poll_fn,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Poll, Waker},
    thread,
};
use tl_core::{Hash, Result, digest, invalid, runtime};
use tl_run::{GitRevision, RunId};

use crate::{
    GitRepository, GitTransfer,
    git::{check_ref, command, direct, git, output, revision, update, utf8},
    history::{metadata, run_ref},
};

fn validate_remote(remote: &str) -> Result<()> {
    if remote.is_empty()
        || remote.starts_with('-')
        || remote.contains("::")
        || remote.chars().any(char::is_control)
    {
        return Err(invalid("invalid Git remote"));
    }
    Ok(())
}

fn download(root: &Path, remote: &str, reference: &str, expected: Option<&str>) -> Result<GitRevision> {
    validate_remote(remote)?;
    check_ref(root, reference)?;
    let expected = expected.map(GitRevision::parse).transpose()?;
    // Use Git's per-worktree FETCH_HEAD in a private directory. No temporary
    // remote refs to leak on interruption, no race against another fetch.
    let scratch = tempfile::tempdir().map_err(runtime)?;
    fs::write(scratch.path().join("HEAD"), "ref: refs/heads/unborn\n").map_err(runtime)?;
    let common = git(root, &["rev-parse", "--path-format=absolute", "--git-common-dir"])?;
    let mut cmd = command(root);
    cmd.env("GIT_COMMON_DIR", utf8(&common)?.trim_end_matches('\n')).env("GIT_DIR", scratch.path()).args([
        "-c",
        "fetch.fsckObjects=true",
        "fetch",
        "--no-tags",
        "--no-prune",
        "--no-recurse-submodules",
        "--no-auto-maintenance",
        "--no-write-commit-graph",
        "--refmap=",
        "--",
        remote,
        reference,
    ]);
    if !output(&mut cmd)?.status.success() {
        return Err(invalid("failed to fetch requested Git objects"));
    }
    let head = fs::read(scratch.path().join("FETCH_HEAD")).map_err(|_| invalid("missing fetch result"))?;
    let raw = revision(head.split(|b| *b == b'\t').next().unwrap_or_default())?;
    let sha = revision(&git(root, &["rev-parse", "--verify", &format!("{}^{{commit}}", raw.as_str())])?)?;
    if reference.starts_with("refs/tl/runs/") && raw != sha {
        return Err(invalid("expected a direct run commit"));
    }
    if expected.as_ref().is_some_and(|id| id != &sha)
        || GitRevision::parse(reference).is_ok_and(|id| id != sha)
    {
        return Err(invalid("fetched Git revision differs from expected pin"));
    }
    Ok(sha)
}

fn publish(root: &Path, name: &str, old: Option<&GitRevision>, sha: &GitRevision) -> Result<()> {
    if let Err(e) = update(root, name, old, Some(sha))
        && direct(root, name)?.as_ref() != Some(sha)
    {
        return Err(e);
    }
    Ok(())
}

pub(super) fn dependency_ref(url: &str, sha: &GitRevision) -> String {
    let id = digest("git-pin", [url, sha.as_str()]);
    format!("refs/tl/deps/{id}")
}

pub(super) fn pin(root: &Path, url: &str, reference: &str, expected: Option<&str>) -> Result<GitRevision> {
    let sha = download(root, url, reference, expected)?;
    // A moved branch or tag must never make a historical pin collectible.
    publish(root, &dependency_ref(url, &sha), None, &sha)?;
    Ok(sha)
}

fn fetch(root: &Path, remote: &str, reference: &str) -> Result<GitRevision> {
    let run = reference.strip_prefix("refs/tl/runs/");
    let name = match run {
        Some(id) => run_ref(root, id)?,
        None => format!("refs/tl/remotes/{}", digest("git-remote", [remote, reference])),
    };
    let old = direct(root, &name)?;
    let sha = download(root, remote, reference, None)?;
    if let Some(id) = run {
        metadata(root, id, &sha)?;
        if old.as_ref().is_some_and(|v| v != &sha) {
            return Err(invalid("conflicting immutable run reference"));
        }
    }
    publish(root, &name, old.as_ref(), &sha)?;
    Ok(sha)
}

fn push(root: &Path, remote: &str, run: &str, sha: &GitRevision) -> Result<()> {
    validate_remote(remote)?;
    let name = run_ref(root, run)?;
    if direct(root, &name)?.as_ref() != Some(sha) {
        return Err(invalid("run ref differs from requested Git revision"));
    }
    if metadata(root, run, sha)?.deps_overridden {
        return Err(invalid("cannot push a run with local dependency overrides"));
    }
    // Empty lease means create-only, even for an otherwise valid fast-forward.
    // An identical remote ref is already up to date (lost acknowledgement).
    let lease = format!("--force-with-lease={name}:");
    let spec = format!("{}:{name}", sha.as_str());
    git(
        root,
        &["push", "--no-verify", "--no-follow-tags", "--recurse-submodules=no", &lease, "--", remote, &spec],
    )
    .map_err(|_| invalid("Git run push failed or remote ref conflicts"))?;
    Ok(())
}

// The interface is executor-independent. Keep blocking Git and network waits
// off the polling thread, including when a dropped future outlives its caller.
async fn background<T: Send + 'static>(job: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    static ACTIVE: AtomicUsize = AtomicUsize::new(0);
    struct Slot;
    impl Drop for Slot {
        fn drop(&mut self) {
            ACTIVE.fetch_sub(1, Ordering::Relaxed);
        }
    }
    ACTIVE
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| (n < 16).then_some(n + 1))
        .map_err(|_| runtime("Git transfer capacity reached, retry later"))?;
    let slot = Slot;
    let state = Arc::new(Mutex::new((None, None::<Waker>)));
    let worker = state.clone();
    thread::Builder::new()
        .name("tl-git".into())
        .spawn(move || {
            let _slot = slot;
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job))
                .unwrap_or_else(|_| Err(runtime("Git transfer aborted")));
            let wake = {
                let mut state = worker.lock().unwrap();
                state.0 = Some(result);
                state.1.take()
            };
            if let Some(waker) = wake {
                waker.wake();
            }
        })
        .map_err(runtime)?;
    poll_fn(|cx| {
        let mut state = state.lock().unwrap();
        if let Some(result) = state.0.take() {
            return Poll::Ready(result);
        }
        state.1 = Some(cx.waker().clone());
        Poll::Pending
    })
    .await
}

impl GitTransfer for GitRepository {
    async fn fetch(&self, remote: &str, reference: &str) -> Result<GitRevision> {
        let (root, remote, reference) = (self.root.clone(), remote.to_owned(), reference.to_owned());
        background(move || fetch(&root, &remote, &reference)).await
    }

    async fn push_run(&self, remote: &str, run: &RunId, revision: &GitRevision) -> Result<()> {
        let (root, remote, run, sha) = (self.root.clone(), remote.to_owned(), run.clone(), revision.clone());
        background(move || push(&root, &remote, &run, &sha)).await
    }

    async fn pin_dependency(&self, git: &str, rev: &str, expected: Option<&Hash>) -> Result<GitRevision> {
        let (root, url, reference, expected) =
            (self.root.clone(), git.to_owned(), rev.to_owned(), expected.cloned());
        background(move || pin(&root, &url, &reference, expected.as_deref())).await
    }
}
