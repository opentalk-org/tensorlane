//! What changed since the marks were taken. Checked right before anything goes that cannot come back.
use tl_core::{Error, Result};
use tl_refs::RefKeys;
use tl_types::{FailedRunRecord, RunRecord};

use super::Run;
use super::roots::{GitRef, decode, run_of};
use crate::commit::{CommitRef, HeadRef, PinRef};
use crate::walk::commit_key;

/// Refs that name commits, and that anybody may write at any time.
pub(super) const ROOTS: [fn() -> &'static str; 5] =
    [RefKeys::heads, RefKeys::tags, RefKeys::pins, RefKeys::runs, RefKeys::failures];

impl Run<'_> {
    /// Mark the data of new commits that nothing names yet. Whoever wrote one may still publish it, and somebody else may
    /// pin it by its ID, however old the data is that it reuses.
    pub(super) async fn recent(&mut self) -> Result<()> {
        let stored = self.marks.stored.iter().filter(|(_, stored_ms)| !self.old(**stored_ms));
        let open: Vec<_> =
            stored.map(|(id, _)| id.clone()).filter(|id| !self.marks.holds(&commit_key(id))).collect();
        for id in open {
            let Some(commit) = self.store.stored_commit(0, &id).await? else { continue };
            self.marks.credit(&commit);
            match self.store.reach_commit(&id, &commit, &mut self.marks.pinned).await {
                // The older versions of a copied history can come without their data.
                Ok(()) | Err(Error::NotFound(_)) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// Mark what refs name now and did not before. What they named before stays marked.
    pub(super) async fn recheck(&mut self) -> Result<()> {
        for kind in ROOTS {
            for entry in self.refs(kind()).await? {
                if self.marks.seen.get(&entry.key).is_some_and(|seen| seen.token == entry.state.token) {
                    continue;
                }
                let (id, protected) = if let Some(branch) = entry.key.strip_prefix(RefKeys::heads()) {
                    let head: HeadRef = decode(&entry)?;
                    (head.head, head.protected || self.policy.protect_branches.contains(branch))
                } else if let Some(tag) = entry.key.strip_prefix(RefKeys::tags()) {
                    (Some(decode::<CommitRef>(&entry)?.commit), self.policy.protect_tags.contains(tag))
                } else if entry.key.starts_with(RefKeys::pins()) {
                    (Some(decode::<PinRef>(&entry)?.commit), false)
                } else {
                    self.marks.runs.insert(run_of(&entry).to_owned());
                    match entry.key.starts_with(RefKeys::runs()) {
                        true => (decode::<RunRecord>(&entry)?.partial_commit, false),
                        false => (Some(decode::<FailedRunRecord>(&entry)?.partial_commit), false),
                    }
                };
                if let Some(id) = id {
                    self.named(id, protected).await?;
                }
                self.marks.seen.insert(entry.key, entry.state);
            }
        }
        Ok(())
    }

    /// Mark a commit that somebody started to name, and its history up to where the policy has decided already.
    async fn named(&mut self, id: String, protected: bool) -> Result<()> {
        let mut child = self.root(&id).await?;
        if protected {
            return self.history(id, child, true).await;
        }
        while let Some(parent) = child.parent.take().filter(|id| !self.marks.holds(&commit_key(id))) {
            let Some(commit) = self.store.stored_commit(0, &parent).await? else { break };
            if child.compacted_from.as_ref() == Some(&parent) {
                self.superseded(&parent, &commit, self.now).await?;
            } else {
                self.pin(&parent, &commit).await?;
            }
            child = commit;
        }
        Ok(())
    }

    /// Give up the sources of runs that nothing came from. Their refs go last: a collection that stops in between finds
    /// them again. The inner result has the first failure, which keeps only what it is about.
    pub(super) async fn release_sources(&mut self) -> Result<Result<()>> {
        let mut failed = Ok(());
        for entry in std::mem::take(&mut self.marks.unused) {
            let run = run_of(&entry).to_owned();
            let released = match self.hooks.filter(|_| !self.dry_run) {
                _ if self.marks.runs.contains(&run) => Ok(false),
                Some(hooks) => hooks.release(&run).await.map(|()| true),
                None => Ok(true),
            };
            let gone = match released {
                Ok(released) => released && self.delete_ref(&entry).await?,
                Err(error) => {
                    failed = failed.and(Err(error));
                    false
                }
            };
            if gone {
                self.report.released_git_runs.push(run);
            } else {
                self.marks.git_packs.extend(decode::<GitRef>(&entry)?.pack_hashes);
            }
        }
        Ok(failed)
    }
}
