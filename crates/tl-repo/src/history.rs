//! Run commits are self-describing so a lost acknowledgement can be replayed
//! without looking at the current checkout, its HEAD, or the user's index.
use std::{fs::File, path::Path};
use tl_core::{Result, digest, invalid, runtime};
use tl_run::{GitRevision, GitRun, RunId};

use crate::{
    Capture, GitRepository, GitVfs, RunHistory,
    git::{
        check_ref, command, direct, git, input, revision, tree_id, update, utf8, verify_objects, verify_type,
    },
    snapshot::Assignment,
};

pub(super) const MAX_UNTRACKED: u64 = 10 * 1024 * 1024;
const TRAILER: &str = "\n\nTensorlane-Run: ";

pub(super) fn run_ref(root: &Path, run: &str) -> Result<String> {
    let reference = format!("refs/tl/runs/{run}");
    check_ref(root, &reference)?;
    Ok(reference)
}

fn flag(line: Option<&str>, key: &str) -> Result<bool> {
    line.and_then(|s| s.strip_prefix(key))
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| invalid("invalid Tensorlane run metadata"))
}

/// Read the object itself. Pretty printers can change message whitespace,
/// parentage (shallow repositories), or the encoding of the commit.
pub(super) fn metadata(root: &Path, run: &str, sha: &GitRevision) -> Result<GitRun> {
    verify_type(root, sha, "commit")?;
    let data = git(root, &["cat-file", "commit", sha.as_str()])?;
    let (headers, body) = utf8(&data)?.split_once("\n\n").ok_or_else(|| invalid("invalid run commit"))?;
    let mut parents = headers.lines().filter_map(|s| s.strip_prefix("parent "));
    let base = parents.next().map(GitRevision::parse).transpose()?;
    let (message, footer) = body.rsplit_once(TRAILER).ok_or_else(|| invalid("missing run trailer"))?;
    let mut lines = footer.lines();
    if parents.next().is_some() || lines.next() != Some(run) {
        return Err(invalid("run provenance mismatch"));
    }
    let dirty = flag(lines.next(), "Tensorlane-Dirty: ")?;
    let overridden = flag(lines.next(), "Tensorlane-Overrides: ")?;
    if lines.next().is_some() || message.lines().any(|s| s.starts_with("Tensorlane-Run:")) {
        return Err(invalid("inconsistent run provenance"));
    }
    if !dirty {
        let parent = base.as_ref().ok_or_else(|| invalid("a clean run must have a parent"))?;
        let tree = headers.lines().next().and_then(|line| line.strip_prefix("tree "));
        if tree != Some(tree_id(root, parent)?.as_str()) {
            return Err(invalid("clean run differs from its base tree"));
        }
    }
    Ok(GitRun {
        run_id: run.into(),
        git_sha: sha.as_str().into(),
        base_git_sha: base.map(|id| id.as_str().into()),
        dirty_worktree: dirty,
        run_message: message.into(),
        deps_overridden: overridden,
    })
}

fn replay(root: &Path, request: &Capture, sha: &GitRevision) -> Result<GitRun> {
    let run = metadata(root, &request.run, sha)?;
    if run.run_message != request.message || run.deps_overridden != request.deps_overridden {
        return Err(invalid("run ID already belongs to a different capture"));
    }
    Ok(run)
}

pub(super) fn commit(root: &Path, snapshot: &GitVfs, message: &str) -> Result<GitRevision> {
    let mut cmd = command(root);
    for role in ["AUTHOR", "COMMITTER"] {
        cmd.env(format!("GIT_{role}_NAME"), "Tensorlane")
            .env(format!("GIT_{role}_EMAIL"), "tensorlane@localhost");
    }
    cmd.args(["-c", "i18n.commitEncoding=UTF-8", "commit-tree", snapshot.tree.as_str()]);
    if let Some(base) = &snapshot.base {
        cmd.args(["-p", base.as_str()]);
    }
    let out = input(&mut cmd, message.as_bytes())?;
    if !out.status.success() {
        return Err(invalid("cannot create Git commit"));
    }
    revision(&out.stdout)
}

impl RunHistory for GitRepository {
    fn capture(&mut self, snapshot: &GitVfs, request: Capture) -> Result<GitRun> {
        if snapshot.view.root != self.root || snapshot.assignment != Assignment::Run {
            return Err(invalid("expected an assigned source snapshot from this repository"));
        }
        let reference = run_ref(&self.root, &request.run)?;
        if let Some(existing) = direct(&self.root, &reference)? {
            return replay(&self.root, &request, &existing);
        }
        if snapshot.untracked > MAX_UNTRACKED {
            return Err(invalid("untracked input exceeds 10 MiB"));
        }
        if snapshot.overridden && !request.deps_overridden {
            return Err(invalid("missing dependency override provenance"));
        }
        if request.message.contains('\0') || request.message.lines().any(|s| s.starts_with("Tensorlane-Run:"))
        {
            return Err(invalid("invalid run message"));
        }
        verify_objects(&self.root, &snapshot.tree, false)?;
        let message = format!(
            "{}{TRAILER}{}\nTensorlane-Dirty: {}\nTensorlane-Overrides: {}\n",
            request.message, request.run, snapshot.dirty, request.deps_overridden,
        );
        let sha = commit(&self.root, snapshot, &message)?;
        // Create-only CAS. Concurrent callers may have built different
        // candidate commits. Only the winner is ever visible to a reader.
        if let Err(e) = update(&self.root, &reference, None, Some(&sha)) {
            let winner = direct(&self.root, &reference)?.ok_or(e)?;
            return replay(&self.root, &request, &winner);
        }
        Ok(GitRun {
            run_id: request.run,
            git_sha: sha.as_str().to_owned(),
            base_git_sha: snapshot.base.as_ref().map(|id| id.as_str().to_owned()),
            dirty_worktree: snapshot.dirty,
            run_message: request.message,
            deps_overridden: request.deps_overridden,
        })
    }

    /// The catalog owner rechecks liveness under its fence before calling.
    /// The repository also serializes Git backup registration with removal.
    fn release(&mut self, run: &RunId, expected: &GitRevision) -> Result<()> {
        let reference = run_ref(&self.root, run)?;
        let _guard = self.retention_lock()?;
        let Some(sha) = direct(&self.root, &reference)? else { return Ok(()) };
        if &sha != expected {
            return Err(invalid("run revision changed before release"));
        }
        metadata(&self.root, run, expected)?;
        let prefix = format!("refs/tl/protected/{}/", sha.as_str());
        if !git(&self.root, &["for-each-ref", "--count=1", "--format=%(refname)", &prefix])?.is_empty() {
            return Err(invalid("Git revision is protected by a backup"));
        }
        update(&self.root, &reference, Some(expected), None)
    }
}

fn protection(watermark: &str, sha: &GitRevision) -> Result<String> {
    if watermark.is_empty() {
        return Err(invalid("missing backup watermark"));
    }
    let id = digest("git-protection", [watermark]);
    Ok(format!("refs/tl/protected/{}/{id}", sha.as_str()))
}

impl GitRepository {
    fn retention_lock(&self) -> Result<File> {
        let file = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(self.common.join("tl-retention.lock"))
            .map_err(runtime)?;
        file.lock().map_err(runtime)?;
        Ok(file)
    }

    /// Resolve the run's retained revision and recorded provenance.
    pub fn run(&self, run: &str) -> Result<GitRun> {
        let name = run_ref(&self.root, run)?;
        let sha = direct(&self.root, &name)?.ok_or_else(|| invalid("missing Git run reference"))?;
        metadata(&self.root, run, &sha)
    }

    /// One backup may retain many revisions and one revision many backups.
    pub fn protect(&self, watermark: &str, sha: &GitRevision) -> Result<()> {
        let name = protection(watermark, sha)?;
        let _guard = self.retention_lock()?;
        verify_type(&self.root, sha, "commit")?;
        verify_objects(&self.root, sha, true)?;
        if direct(&self.root, &name)?.as_ref() != Some(sha) {
            update(&self.root, &name, None, Some(sha))?;
        }
        Ok(())
    }

    pub fn verify_protection(&self, watermark: &str, sha: &GitRevision) -> Result<()> {
        let name = protection(watermark, sha)?;
        if direct(&self.root, &name)?.as_ref() != Some(sha) {
            return Err(invalid("missing or mismatched Git protection"));
        }
        verify_type(&self.root, sha, "commit")?;
        verify_objects(&self.root, sha, true)
    }

    pub fn unprotect(&self, watermark: &str, sha: &GitRevision) -> Result<()> {
        let _guard = self.retention_lock()?;
        self.verify_protection(watermark, sha)?;
        update(&self.root, &protection(watermark, sha)?, Some(sha), None)
    }
}

impl GitRepository {
    /// Retain the mounted view compiled for admission. A replayed capture
    /// must refer to that exact tree before it can back a worker checkout.
    pub fn capture_assigned(&mut self, mut view: GitVfs, request: Capture) -> Result<(GitRun, GitVfs)> {
        let git = self.capture(&view, request)?;
        let revision = GitRevision::parse(&git.git_sha)?;
        if tree_id(&self.root, &revision)? != view.tree {
            return Err(tl_core::Error::PlanStale);
        }
        view.base = Some(revision);
        view.dirty = false;
        view.assignment = Assignment::Preview;
        Ok((git, view))
    }
}
