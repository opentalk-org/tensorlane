//! Large hosted job inputs are granted page by page. The coordinator signs
//! the first page with the assignment and each later page when the worker's
//! scan reaches it, so one assignment's grants stay bounded however many
//! blocks its input holds, and presigned reads are fresh when they are used.
use super::*;
use futures::future::BoxFuture;
use std::sync::Arc;

/// Requests the grants for one root from a block index over the
/// assignment's coordinator channel.
pub type Pager = Arc<dyn Fn(Hash, u64) -> BoxFuture<'static, Result<QueryGrants>> + Send + Sync>;

impl QueryGrants {
    pub fn paged(&self) -> bool {
        !self.pages.is_empty()
    }

    pub fn set_pager(&mut self, pager: Pager) {
        self.pager = Some(pager);
    }

    /// Where later pages come from: a coordinator channel on a node, the
    /// pinned snapshot on the coordinator that issued an interactive query.
    pub fn pager(&self) -> Option<Pager> {
        self.pager.clone()
    }

    pub fn pages_root(&self, root: &Hash) -> bool {
        self.pages.contains_key(root)
    }

    /// Where each paged root's next page starts.
    pub fn page_starts(&self) -> Map<Hash, u64> {
        self.pages.iter().map(|(root, range)| (root.clone(), range.start)).collect()
    }

    /// These grants under keys private to one foreign store. Later pages are
    /// still requested by the root their owner knows, and arrive rescoped.
    pub fn scoped(self, prefix: &str) -> Self {
        let key = |root: Hash| format!("{prefix}/{root}");
        let pager = self.pager.map(|inner| {
            let prefix = prefix.to_owned();
            Arc::new(move |root: Hash, start| {
                let page = root
                    .strip_prefix(&prefix)
                    .and_then(|r| r.strip_prefix('/'))
                    .map(|r| inner(r.into(), start));
                let prefix = prefix.clone();
                Box::pin(async move { Ok(page.ok_or(Error::PlanStale)?.await?.scoped(&prefix)) })
                    as BoxFuture<'static, _>
            }) as Pager
        });
        Self {
            blocks: self.blocks.into_iter().map(|(root, blocks)| (key(root), blocks)).collect(),
            pages: self.pages.into_iter().map(|(root, range)| (key(root), range)).collect(),
            pager,
            ..self
        }
    }

    /// Later pages of `other`, already part of these grants, come from its
    /// own source. Without one their scan fails instead of ending early.
    pub fn join_pages(&mut self, other: &mut Self) -> Result<()> {
        let theirs = std::mem::take(&mut other.pages);
        if theirs.keys().any(|root| self.pages.contains_key(root)) {
            return Err(Error::PlanStale);
        }
        let (roots, first, second) = (theirs.clone(), other.pager.take(), self.pager.take());
        self.pages.extend(theirs);
        if first.is_some() || second.is_some() {
            self.pager = Some(Arc::new(move |root: Hash, start| {
                let source = if roots.contains_key(&root) { &first } else { &second };
                match source {
                    Some(pager) => pager(root, start),
                    None => Box::pin(async { Err(invalid("paged input grants need a coordinator channel")) }),
                }
            }));
        }
        Ok(())
    }

    pub(super) fn block_stream(&self, root: &Hash) -> Option<BoxStream<'static, Result<GrantBlock>>> {
        let first = resolved(self.blocks.get(root)?.clone(), &self.windows);
        let first = stream::iter(first.into_iter().map(Ok));
        let Some(range) = self.pages.get(root).cloned() else { return Some(first.boxed()) };
        let (pager, root) = (self.pager.clone(), root.clone());
        let rest = stream::try_unfold(range.start, move |start| {
            let (pager, root, end) = (pager.clone(), root.clone(), range.end);
            async move {
                if start >= end {
                    return Ok(None);
                }
                let pager = pager.ok_or_else(|| invalid("paged input grants need a coordinator channel"))?;
                let mut page = pager(root.clone(), start).await?;
                let blocks = resolved(page.blocks.remove(&root).ok_or(Error::PlanStale)?, &page.windows);
                let next = page.pages.get(&root).map_or(end, |r| r.start);
                // Every page advances within the input granted at assignment.
                if next <= start || page.pages.get(&root).is_some_and(|r| r.end != end) {
                    return Err(Error::PlanStale);
                }
                Ok(Some((stream::iter(blocks.into_iter().map(Ok)), next)))
            }
        })
        .try_flatten();
        Some(first.chain(rest).boxed())
    }
}

/// Blocks whose windowed extents know their windows' signed URLs.
fn resolved(mut blocks: Vec<GrantBlock>, windows: &Map<String, String>) -> Vec<GrantBlock> {
    for grant in blocks.iter_mut().flat_map(|b| b.columns.values_mut().flatten()) {
        grant.resolve_window(windows);
    }
    blocks
}
