//! Edits retain their compiled source independently from run IDs and data commits.
use crate::{
    GitRepository, GitVfs, Preview,
    git::{direct, git, tree_id, update, utf8, verify_objects, verify_type},
    history::{MAX_UNTRACKED, commit},
    preview::overrides,
    snapshot::Assignment,
};
use std::path::Path;
use tl_core::{Result, digest, invalid};
use tl_run::{GitRevision, GitRun};

/// How a commit made for an edit over uncommitted files ends.
pub(super) const TRAILER: &str = "\n\nTensorlane edit source\n\nTensorlane-Source: ";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EditSource {
    pub revision: GitRevision,
    pub base: Option<GitRevision>,
    pub dirty: bool,
}

fn edit_key(tree: &GitRevision, base: Option<&GitRevision>, dirty: bool) -> tl_core::Hash {
    // A staged change can make a snapshot dirty even when its tree equals HEAD.
    let kind = if dirty { "dirty" } else { "clean" };
    digest("edit-source", [tree.as_str(), base.map_or("", GitRevision::as_str), kind])
}

impl GitRepository {
    /// Check the exact keep-ref without capturing new source or consulting HEAD.
    pub fn verify_source(&self, source: &GitRun) -> Result<()> {
        if !source.run_id.is_empty() {
            if self.run(&source.run_id)? != *source {
                return Err(invalid("branch tip and retained Git run disagree"));
            }
            return Ok(());
        }
        let sha = GitRevision::parse(&source.git_sha)?;
        let base = source.base_git_sha.as_deref().map(GitRevision::parse).transpose()?;
        let key = edit_key(&tree_id(&self.root, &sha)?, base.as_ref(), source.dirty_worktree);
        let name = format!("refs/tl/sources/{key}");
        // An edit of data alone keeps its parent's source, which the parent's
        // own run or edit retains.
        let parent =
            ["for-each-ref", "--count=1", "--points-at", sha.as_str(), "refs/tl/runs", "refs/tl/sources"];
        if direct(&self.root, &name)?.as_ref() != Some(&sha) && git(&self.root, &parent)?.is_empty() {
            return Err(invalid("missing or inconsistent retained Git edit source"));
        }
        Ok(())
    }

    /// Freeze the owner's checkout, including its lock files. A proposal alone
    /// lacks the parent, staged state and untracked byte count needed for edits.
    pub fn assign_edit(&self, store: &Path, proposed: &Preview) -> Result<GitVfs> {
        let mut source = self.assign_run(store, proposed)?;
        if source.untracked > MAX_UNTRACKED {
            return Err(invalid("untracked input exceeds 10 MiB"));
        }
        if !overrides(self.local_config()?)?.is_empty() {
            return Err(invalid("edit sources require pinned dependencies"));
        }
        source.assignment = Assignment::Edit;
        Ok(source)
    }

    /// Retain the exact source after the owner has checked locks and compiled
    /// the edit. The live checkout may already have changed.
    pub fn capture_edit(&self, snapshot: &GitVfs) -> Result<EditSource> {
        if snapshot.view.root != self.root || snapshot.assignment != Assignment::Edit || snapshot.overridden {
            return Err(invalid("expected this repository's assigned edit source"));
        }
        let key = edit_key(&snapshot.tree, snapshot.base.as_ref(), snapshot.dirty);
        let name = format!("refs/tl/sources/{key}");
        let message = format!("{}{key}\n", TRAILER.trim_start());
        // A ref can survive the loss of the clean commit even if the whole
        // tree is still readable. Verify the object that will be retained.
        let clean = snapshot.base.as_ref().filter(|_| !snapshot.dirty);
        verify_objects(&self.root, clean.unwrap_or(&snapshot.tree), false)?;
        let revision = if let Some(existing) = direct(&self.root, &name)? {
            existing
        } else {
            let candidate = match clean {
                Some(base) => base.clone(),
                // The same changes are the same commit, whoever made them and whenever.
                _ => commit(&self.root, snapshot, &message, Some("@0 +0000"))?,
            };
            match update(&self.root, &name, None, Some(&candidate)) {
                Ok(()) => candidate,
                Err(error) => direct(&self.root, &name)?.ok_or(error)?,
            }
        };
        self.check_edit(&snapshot.tree, snapshot.base.as_ref(), snapshot.dirty, &revision, &message)?;
        Ok(EditSource { revision, base: snapshot.base.clone(), dirty: snapshot.dirty })
    }

    /// Retain the same immutable edit ref after quarantine on a hosted owner.
    pub fn retain_edit(&self, source: &GitRun) -> Result<()> {
        if !self.bare()
            || source.deps_overridden
            || !source.run_id.is_empty()
            || !source.run_message.is_empty()
        {
            return Err(invalid("expected a hosted edit source"));
        }
        let sha = GitRevision::parse(&source.git_sha)?;
        let base = source.base_git_sha.as_deref().map(GitRevision::parse).transpose()?;
        let tree = tree_id(&self.root, &sha)?;
        let key = edit_key(&tree, base.as_ref(), source.dirty_worktree);
        let name = format!("refs/tl/sources/{key}");
        let message = format!("{}{key}\n", TRAILER.trim_start());
        self.check_edit(&tree, base.as_ref(), source.dirty_worktree, &sha, &message)?;
        if direct(&self.root, &name)?.is_none() {
            update(&self.root, &name, None, Some(&sha))?;
        }
        self.verify_source(source)
    }

    fn check_edit(
        &self,
        tree_id: &GitRevision,
        base: Option<&GitRevision>,
        dirty: bool,
        revision: &GitRevision,
        message: &str,
    ) -> Result<()> {
        // Replays and competing writers must resolve the same source, including
        // the original parent. A ref name alone proves neither.
        if dirty {
            verify_type(&self.root, revision, "commit")?;
            let raw = git(&self.root, &["cat-file", "commit", revision.as_str()])?;
            let (headers, body) =
                utf8(&raw)?.split_once("\n\n").ok_or_else(|| invalid("invalid edit commit"))?;
            let tree = headers.lines().next().and_then(|line| line.strip_prefix("tree "));
            let parents = headers.lines().filter_map(|line| line.strip_prefix("parent "));
            if tree != Some(tree_id.as_str())
                || !parents.eq(base.into_iter().map(GitRevision::as_str))
                || body != message
            {
                return Err(invalid("edit source provenance mismatch"));
            }
        } else if Some(revision) != base {
            return Err(invalid("edit source differs from the clean commit"));
        }
        Ok(())
    }
}
