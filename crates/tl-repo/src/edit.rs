//! Edits retain their compiled source independently from run IDs and data commits.
use crate::{
    GitRepository, GitVfs, Preview,
    git::{direct, git, update, utf8, verify_objects, verify_type},
    history::{MAX_UNTRACKED, commit},
    preview::overrides,
    snapshot::Assignment,
};
use std::path::Path;
use tl_core::{Result, digest, invalid};
use tl_run::GitRevision;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EditSource {
    pub revision: GitRevision,
    pub base: Option<GitRevision>,
    pub dirty: bool,
}

impl GitRepository {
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
        let base = snapshot.base.as_ref().map_or("", GitRevision::as_str);
        // A staged change can make a snapshot dirty even when its tree equals HEAD.
        let kind = if snapshot.dirty { "dirty" } else { "clean" };
        let key = digest("edit-source", [snapshot.tree.as_str(), base, kind]);
        let name = format!("refs/tl/sources/{key}");
        let message = format!("Tensorlane edit source\n\nTensorlane-Source: {key}\n");
        // A ref can survive the loss of the clean commit even if the whole
        // tree is still readable. Verify the object that will be retained.
        let clean = snapshot.base.as_ref().filter(|_| !snapshot.dirty);
        verify_objects(&self.root, clean.unwrap_or(&snapshot.tree), false)?;
        let revision = if let Some(existing) = direct(&self.root, &name)? {
            existing
        } else {
            let candidate = match clean {
                Some(base) => base.clone(),
                _ => commit(&self.root, snapshot, &message)?,
            };
            match update(&self.root, &name, None, Some(&candidate)) {
                Ok(()) => candidate,
                Err(error) => direct(&self.root, &name)?.ok_or(error)?,
            }
        };
        // Replays and competing writers must resolve the same source, including
        // the original parent. A ref name alone proves neither.
        if snapshot.dirty {
            verify_type(&self.root, &revision, "commit")?;
            let raw = git(&self.root, &["cat-file", "commit", revision.as_str()])?;
            let (headers, body) =
                utf8(&raw)?.split_once("\n\n").ok_or_else(|| invalid("invalid edit commit"))?;
            let tree = headers.lines().next().and_then(|line| line.strip_prefix("tree "));
            let parents = headers.lines().filter_map(|line| line.strip_prefix("parent "));
            if tree != Some(snapshot.tree.as_str())
                || !parents.eq(snapshot.base.iter().map(GitRevision::as_str))
                || body != message
            {
                return Err(invalid("edit source provenance mismatch"));
            }
        } else if Some(&revision) != snapshot.base.as_ref() {
            return Err(invalid("edit source differs from the clean commit"));
        }
        Ok(EditSource { revision, base: snapshot.base.clone(), dirty: snapshot.dirty })
    }
}
