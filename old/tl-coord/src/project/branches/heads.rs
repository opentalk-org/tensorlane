//! Branch heads compared with one selected branch, for the Workbench. The
//! comparison walks at most `WALK` parents per branch, so one listing costs
//! a bounded number of commit reads however long the histories are.
use super::super::Project;
use tl_api::{BranchSummary, HistoryEntry};
use tl_core::{Map, Result};
use tl_pack::ArtifactReader;
use tl_run::{Caller, CommitId};
use tl_store::{References, Store};

/// Commits counted on each side before a count is reported as unknown.
pub const WALK: u32 = 100;

impl<S> Project<S>
where
    Store<S>: ArtifactReader + References + Clone + Send + 'static,
{
    /// The first page of data branches, each compared with `selected`.
    pub fn branch_heads(&self, caller: &Caller, selected: &str) -> Result<Vec<BranchSummary>> {
        self.authorize(caller)?;
        let policy = self.store.collector().gc_policy(None)?;
        let base = self.walk(caller, selected)?;
        let depth: Map<&CommitId, u32> =
            base.0.iter().enumerate().map(|(i, e)| (&e.commit, i as u32)).collect();
        let mut out = Vec::new();
        for head in self.refs(caller)?.page()?.unwrap_or_default() {
            let (chain, complete) = self.walk(caller, &head.name)?;
            let Some(first) = chain.first() else { continue };
            let common =
                chain.iter().enumerate().find_map(|(i, e)| depth.get(&e.commit).map(|j| (i as u32, *j)));
            out.push(BranchSummary {
                name: head.name.clone(),
                head: first.clone(),
                ahead: common.map(|(i, _)| i),
                behind: common.map(|(_, j)| j),
                unrelated: common.is_none() && complete && base.1,
                protected: super::fixed(&head.name) || policy.protect_branches.contains(&head.name),
            });
        }
        Ok(out)
    }

    /// Up to `WALK + 1` commits from the head, newest first, and whether
    /// the walk reached the first commit of the branch.
    fn walk(&self, caller: &Caller, branch: &str) -> Result<(Vec<HistoryEntry>, bool)> {
        let mut pages = self.log(caller, branch.to_owned(), None, WALK + 1)?;
        let mut chain = Vec::new();
        loop {
            let page = pages.page()?;
            if page.is_empty() {
                break;
            }
            chain.extend(page);
        }
        let complete = chain.len() <= WALK as usize || chain.last().is_some_and(|e| e.parent.is_none());
        Ok((chain, complete))
    }
}
