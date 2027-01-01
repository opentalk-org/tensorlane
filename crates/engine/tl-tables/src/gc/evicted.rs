//! What a policy evicts: which of the objects that a collection deletes were history until then.
use std::collections::HashSet;
use std::time::Duration;

use tl_core::{Error, Result};
use tl_objects::ObjectEntry;
use tl_types::Commit;

use super::Run;
use crate::walk::{Reach, commit_id, commit_key};

/// Limits of what one collection reads about the revisions whose time is over.
const COMMITS: usize = 1024;
const OBJECTS: usize = 65_536;
const TIME: Duration = Duration::from_secs(5);

impl Run<'_> {
    /// Note the revisions whose time is over, and their objects. Some of those can still be in use elsewhere.
    ///
    /// This only tells what a collection evicts, and decides nothing. So it ends early where that takes long or fails,
    /// long before the marks are too old to delete by, and the report then says less than what is evicted.
    pub(super) async fn note_expired(&mut self) {
        let expired = std::mem::take(&mut self.marks.expired);
        if expired.is_empty() {
            return;
        }
        // Nothing below a marked page can go, so those are not read again.
        let mut gone = Reach { pages: self.marks.pages(), ..Reach::default() };
        let time = TIME.min(Duration::from_millis(self.grace_ms / 8));
        // What was found until then holds in any case.
        let _ = tokio::time::timeout(time, self.walk_expired(expired, &mut gone)).await;
        self.marks.evicted_objects.extend(gone.objects);
    }

    async fn walk_expired(&mut self, expired: Vec<Commit>, gone: &mut Reach) -> Result<()> {
        let pages = |reach: &Reach| reach.pages.values().map(|pages| pages.len()).sum::<usize>();
        let marked = pages(gone);
        // By whether a compaction replaced them, because that depends on the child.
        let mut visited = HashSet::new();
        for mut child in expired {
            while let Some(parent) = child.parent.take() {
                let replaced = child.compacted_from.as_ref() == Some(&parent);
                // From there on another branch has this history, or a walk from another branch has noted it.
                if [true, false].iter().any(|kept| self.marks.history.contains(&(parent.clone(), *kept)))
                    || !visited.insert((parent.clone(), replaced))
                {
                    break;
                }
                if visited.len() > COMMITS || gone.objects.len() + pages(gone) - marked >= OBJECTS {
                    return Ok(());
                }
                let Some(commit) = self.store.stored_commit(0, &parent).await? else { break };
                gone.objects.insert(commit_key(&parent));
                // What a compaction replaced was only a link to older history, and no version of its own.
                if !replaced {
                    self.marks.evicted.insert(parent.clone());
                    if !self.marks.walked.contains(&parent) {
                        match self.store.reach_commit(&parent, &commit, gone).await {
                            // The older versions of a copied history can come without their data.
                            Ok(()) | Err(Error::NotFound(_)) => {}
                            Err(error) => return Err(error),
                        }
                        gone.blobs.clear();
                    }
                }
                child = commit;
            }
        }
        Ok(())
    }

    /// Count what is deleted. Counting here leaves out all that something else still needs.
    pub(super) fn count(&mut self, deleted: &[ObjectEntry]) {
        self.report.deleted_objects += deleted.len() as u64;
        for entry in deleted {
            self.report.deleted_bytes += entry.len;
            if self.marks.evicted_objects.contains(&entry.key) {
                self.report.evicted_bytes += entry.len;
            }
            if commit_id(&entry.key).is_some_and(|id| self.marks.evicted.contains(id)) {
                self.report.evicted_commits += 1;
            }
        }
    }
}
