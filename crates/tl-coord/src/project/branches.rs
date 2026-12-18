//! A caller supplies names. Only the owner can issue fenced ref changes.
use super::Project;
use tl_api::{BranchChange, BranchHead};
use tl_core::{Error, Result, invalid};
use tl_run::{Caller, CommitId};
use tl_store::{ArtifactReader, RefCursor, RefEdit, References, Store};

pub struct BranchPages<S> {
    store: Store<S>,
    cursor: RefCursor,
}

impl<S> Project<S>
where
    Store<S>: ArtifactReader + References + Clone + Send + 'static,
{
    pub fn refs(&self, caller: &Caller) -> Result<BranchPages<S>> {
        self.authorize(caller)?;
        Ok(BranchPages { store: self.store.clone(), cursor: RefCursor::default() })
    }

    pub async fn change_branch(
        &self,
        caller: &Caller,
        branch: &str,
        change: BranchChange,
    ) -> Result<Option<CommitId>> {
        self.authorize(caller)?;
        if !tl_lang::valid_reference(branch) || branch.starts_with("failed/") {
            return Err(invalid("expected a valid data branch"));
        }
        // Owner policy is independent of files sent by the client.
        if branch == "main" || branch.starts_with('v') {
            return Err(Error::PermissionDenied("protected data branch".into()));
        }
        let head = self.store.head(branch)?;
        if head.expected.is_none() {
            return Err(Error::NotFound("branch does not exist".into()));
        }
        let edit = match change {
            BranchChange::Delete => RefEdit::Delete { head },
            BranchChange::Reset(to) => {
                if !tl_lang::valid_reference(&to) || to.starts_with("failed/") {
                    return Err(invalid("expected an earlier data branch or commit"));
                }
                RefEdit::Reset { head, to }
            }
        };
        self.store.edit_ref(edit).await
    }
}

impl<S> BranchPages<S>
where
    Store<S>: References,
{
    /// An empty page can consist entirely of tombstones. Only None ends a listing.
    pub fn page(&mut self) -> Result<Option<Vec<BranchHead>>> {
        Ok(self.store.refs(&mut self.cursor)?.map(|page| {
            page.into_iter()
                .map(|(name, entry)| BranchHead { name, commit: entry.commit, updated_at: entry.updated_at })
                .collect()
        }))
    }
}
