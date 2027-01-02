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

/// Whether `sha` is the commit of a run over uncommitted files. A retry of it
/// repeats those files, however clean its own checkout is.
fn dirty_run(root: &Path, sha: &GitRevision) -> Result<bool> {
    let data = git(root, &["cat-file", "commit", sha.as_str()])?;
    // The message of somebody else's commit can have any encoding.
    let footer = std::str::from_utf8(&data).ok().and_then(|text| text.rsplit_once(TRAILER));
    Ok(footer.is_some_and(|(_, footer)| footer.lines().nth(1) == Some("Tensorlane-Dirty: true")))
}

fn replay(root: &Path, request: &Capture, sha: &GitRevision) -> Result<GitRun> {
    let run = metadata(root, &request.run, sha)?;
    if run.run_message != request.message || run.deps_overridden != request.deps_overridden {
        return Err(invalid("run ID already belongs to a different capture"));
    }
    Ok(run)
}

/// Without a `date`, it is made now.
pub(super) fn commit(
    root: &Path,
    snapshot: &GitVfs,
    message: &str,
    date: Option<&str>,
) -> Result<GitRevision> {
    let mut cmd = command(root);
    for role in ["AUTHOR", "COMMITTER"] {
        cmd.env(format!("GIT_{role}_NAME"), "Tensorlane")
            .env(format!("GIT_{role}_EMAIL"), "tensorlane@localhost");
        if let Some(date) = date {
            cmd.env(format!("GIT_{role}_DATE"), date);
        }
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
        let dirty = snapshot.dirty
            || snapshot.base.as_ref().map(|base| dirty_run(&self.root, base)).transpose()? == Some(true);
        let message = format!(
            "{}{TRAILER}{}\nTensorlane-Dirty: {}\nTensorlane-Overrides: {}\n",
            request.message, request.run, dirty, request.deps_overridden,
        );
        let sha = commit(&self.root, snapshot, &message, None)?;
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
            dirty_worktree: dirty,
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
    pub(crate) fn retention_lock(&self) -> Result<File> {
        let file = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(self.common.join("tl-retention.lock"))
            .map_err(runtime)?;
        file.lock().map_err(runtime)?;
        Ok(file)
    }

    /// The revision of a run, if this repository has it.
    pub fn find_run(&self, run: &str) -> Result<Option<GitRevision>> {
        direct(&self.root, &run_ref(&self.root, run)?)
    }

    /// Resolve the run's retained revision and recorded provenance.
    pub fn run(&self, run: &str) -> Result<GitRun> {
        let sha = self.find_run(run)?.ok_or_else(|| invalid("missing Git run reference"))?;
        metadata(&self.root, run, &sha)
    }

    /// Recover the exact staged proposal behind a hosted run. The ordinary
    /// assignment path still requires its staging ref and checks protection.
    /// An edit has no run: `run` is empty and its revision says what made it.
    pub fn run_source(&self, run: &str, git_sha: &str) -> Result<tl_run::Preview> {
        if run.is_empty() {
            let sha = GitRevision::parse(git_sha)?;
            let data = git(&self.root, &["cat-file", "commit", sha.as_str()])?;
            let text = std::str::from_utf8(&data).unwrap_or_default();
            if let Some(run) = text.rsplit_once(TRAILER).and_then(|(_, footer)| footer.lines().next()) {
                return self.run_source(run, git_sha);
            }
            // Its whole message says so. Other commits may quote one.
            let changed = text
                .split_once("\n\n")
                .is_some_and(|(_, body)| body.starts_with(crate::edit::TRAILER.trim_start()));
            return Ok(if changed {
                tl_run::Preview::Tree(tree_id(&self.root, &sha)?)
            } else {
                tl_run::Preview::Commit(sha)
            });
        }
        let git = self.run(run)?;
        if git.git_sha != git_sha || git.deps_overridden {
            return Err(tl_core::Error::PlanStale);
        }
        if !git.dirty_worktree
            && let Some(base) = git.base_git_sha
        {
            return Ok(tl_run::Preview::Commit(GitRevision::parse(&base)?));
        }
        Ok(tl_run::Preview::Tree(tree_id(&self.root, &GitRevision::parse(git_sha)?)?))
    }

    /// The commit that has all of `source` but its uncommitted changes, which are the commit `sha`.
    pub fn base(&self, sha: &GitRevision, source: &tl_run::Preview) -> Result<Option<GitRevision>> {
        match source {
            tl_run::Preview::Commit(base) => Ok(Some(base.clone())),
            tl_run::Preview::Tree(_) => crate::git::resolve(&self.root, &format!("{}^", sha.as_str())),
        }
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

impl GitRepository {
    /// Release only the named archive's refs. A crash can resume from the
    /// remaining names without moving a run ref or another export's pin.
    pub fn expire_backup(&self, watermark: &str) -> Result<()> {
        let _lock = self.retention_lock()?;
        let id = digest("git-protection", [watermark]);
        let pattern = format!("refs/tl/protected/*/{id}");
        loop {
            let refs = git(&self.root, &["for-each-ref", "--count=128", "--format=%(refname)", &pattern])?;
            if refs.is_empty() {
                return Ok(());
            }
            for name in utf8(&refs)?.lines() {
                let key = name
                    .strip_prefix("refs/tl/protected/")
                    .and_then(|s| s.split_once('/'))
                    .ok_or_else(|| invalid("invalid protected revision"))?;
                let sha = GitRevision::parse(key.0)?;
                if protection(watermark, &sha)? != name {
                    return Err(invalid("unexpected backup protection"));
                }
                update(&self.root, name, Some(&sha), None)?;
            }
        }
    }
}
