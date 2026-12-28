//! The owner signs a large input one page at a time: the first page with the
//! assignment, each later one when the scan that holds it asks.
use crate::{remote::*, table::Table};
use std::sync::Arc;
use tl_owner::Owner;

/// Signed ranges one grant message may hold.
pub(super) const RANGES: usize = 512;
/// Rows whose positions and identities it may list, for tables with holes and
/// for derived rows.
pub(super) const LISTED: usize = 8192;

/// What a grant message still has room for.
pub struct Room {
    ranges: usize,
    listed: usize,
}

impl Default for Room {
    fn default() -> Self {
        Self { ranges: RANGES, listed: LISTED }
    }
}

impl Room {
    /// Take the blocks of `t` from `start` that fit. Returns the one after.
    fn take(
        &mut self,
        tx: &dyn tl_db::Transaction,
        t: &Table,
        columns: usize,
        start: u64,
        identities: bool,
    ) -> Result<u64> {
        for index in start..t.root.blocks {
            let Some(ranges) = self.ranges.checked_sub(1 + columns) else { return Ok(index) };
            let listed = if t.dense() && t.identities.is_none() {
                0
            } else {
                let block = t.block(tx, index)?;
                let listed = block.ids.is_some() || identities && t.identities.is_some();
                if listed { block.rows as usize } else { 0 }
            };
            let Some(listed) = self.listed.checked_sub(listed) else { return Ok(index) };
            *self = Self { ranges, listed };
        }
        Ok(t.root.blocks)
    }
}

impl IssuedGrants {
    /// Whether the message has no room for every block of `root`. The room is
    /// taken if it has.
    pub fn needs_pages<S: ObjectStore>(
        store: &Owner<S>,
        root: &Hash,
        columns: usize,
        identities: bool,
        room: &mut Room,
    ) -> Result<bool> {
        store.read(|tx, _| {
            let t = Table::open(tx, root)?;
            let mut left = Room { ..*room };
            if left.take(tx, &t, columns, 0, identities)? < t.root.blocks {
                return Ok(true);
            }
            *room = left;
            Ok(false)
        })
    }

    /// Grants for `root` from block `start`, as many blocks as one message
    /// holds, recording where the following page begins.
    pub fn page<S: ObjectStore>(
        store: &Owner<S>,
        root: &Hash,
        columns: &Set<usize>,
        start: u64,
        identities: bool,
    ) -> Result<Self> {
        let (blocks, end) = store.read(|tx, _| {
            let t = Table::open(tx, root)?;
            let end = Room::default().take(tx, &t, columns.len(), start, identities)?;
            Ok((t.root.blocks, end.max(start + 1)))
        })?;
        if start >= blocks {
            return Err(Error::PlanStale);
        }
        let window = Some(crate::table::Pruning::Blocks(start..end));
        let roots = Set::from([root.clone()]);
        let mut page =
            Self::projected(store, &roots, None, window, None, identities, |_, i| columns.contains(&i))?;
        if end < blocks {
            page.reads.pages.insert(root.clone(), end..blocks);
        }
        Ok(page)
    }

    /// Grants for an interactive query. A plain scan of a root whose blocks
    /// exceed one message is paged like a job input: the issuing
    /// coordinator answers the node's page requests while `hold` keeps the
    /// pinned snapshot alive. Inspection budgets and pruned windows are
    /// already bounded and stay whole.
    pub fn interactive<S: ObjectStore + Clone + Send + Sync + 'static>(
        store: &Owner<S>,
        roots: &Set<Hash>,
        budget: Option<InspectionBudget>,
        window: Option<crate::table::Pruning>,
        identities: bool,
        hold: Arc<dyn std::any::Any + Send + Sync>,
    ) -> Result<Self> {
        if budget.is_some() || window.is_some() {
            return Self::queried(store, roots, budget, window, identities);
        }
        let mut whole = Set::new();
        let mut paged = Map::new();
        let mut room = Room::default();
        for root in roots {
            let width = store.read(|tx, _| Ok(Table::open(tx, root)?.columns.len()))?;
            if Self::needs_pages(store, root, width, identities, &mut room)? {
                paged.insert(root.clone(), (0..width).collect::<Set<usize>>());
            } else {
                whole.insert(root.clone());
            }
        }
        let mut grants = Self::queried(store, &whole, None, None, identities)?;
        for (root, columns) in &paged {
            grants.add_page(root, Self::page(store, root, columns, 0, identities)?)?;
        }
        if !paged.is_empty() {
            let (store, paged) = (store.clone(), Arc::new(paged));
            grants.reads.set_pager(Arc::new(move |root: Hash, start| {
                let (store, paged, hold) = (store.clone(), paged.clone(), hold.clone());
                Box::pin(async move {
                    tokio::task::spawn_blocking(move || {
                        let _snapshot = hold;
                        let columns = paged
                            .get(&root)
                            .ok_or_else(|| Error::PermissionDenied("page outside query".into()))?;
                        Ok(Self::page(&store, &root, columns, start, identities)?.reads)
                    })
                    .await
                    .map_err(tl_core::runtime)?
                })
            }));
        }
        Ok(grants)
    }

    /// Adds a paged root's first page to these grants.
    pub fn add_page(&mut self, root: &Hash, mut page: Self) -> Result<()> {
        let blocks = page.reads.blocks.remove(root).ok_or(Error::PlanStale)?;
        if self.reads.blocks.insert(root.clone(), blocks).is_some() {
            return Err(Error::PlanStale);
        }
        self.approved.append(&mut page.approved);
        self.reads.pages.append(&mut page.reads.pages);
        self.reads.windows.append(&mut page.reads.windows);
        Ok(())
    }
}
