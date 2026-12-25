//! Coordinator side of paged input grants: the first page travels with the
//! assignment and the worker requests each following page in order.
use crate::assignment::read::*;
use tl_table::IssuedGrants;

impl<S: ObjectStore> JobAccess<S> {
    /// Grants for plain (unselected, ungathered) input roots. A root whose
    /// blocks exceed one grant message is paged; the rest are granted whole.
    pub(super) fn grant_inputs(
        &self,
        allowed: &Map<Hash, tl_core::Set<usize>>,
        selected: Option<&refresh::Selection>,
    ) -> Result<IssuedGrants> {
        let mut whole = tl_core::Set::new();
        let mut paged = Vec::new();
        let mut room = tl_table::Room::default();
        for (root, columns) in allowed {
            let chosen = selected.is_some_and(|s| s.roots.contains(root));
            if !chosen
                && self.peer.is_none()
                && IssuedGrants::needs_pages(&self.store, root, columns.len(), true, &mut room)?
            {
                paged.push(root);
            } else {
                whole.insert(root.clone());
            }
        }
        let mut grants = IssuedGrants::projected(
            &self.store,
            &whole,
            None,
            None,
            selected.map(|s| (&s.roots, &s.blocks)),
            true,
            |root, i| allowed[root].contains(&i),
        )?;
        for root in paged {
            grants.add_page(root, IssuedGrants::page(&self.store, root, &allowed[root], 0, true)?)?;
        }
        Ok(grants)
    }

    /// The next page of a paged input root, for the worker holding this
    /// assignment. Columns are those its plain input slots project.
    pub(crate) fn input_page(&self, root: &Hash, start: u64) -> Result<IssuedGrants> {
        current(&self.state)?;
        self.write.live(&self.store)?;
        let columns = self
            .slots
            .values()
            .filter(|input| &input.root.content == root)
            .flat_map(|input| input.projection.iter().copied())
            .collect::<tl_core::Set<usize>>();
        if columns.is_empty() {
            return Err(Error::PermissionDenied("input page outside assignment".into()));
        }
        IssuedGrants::page(&self.store, root, &columns, start, true)
    }

    /// Row counts of a parent's non-empty blocks, read from the catalog
    /// because a paged parent's grants hold only the first page.
    pub(super) fn block_widths(&self, parent: &Hash, grants: &IssuedGrants) -> Result<Vec<usize>> {
        if !grants.reads.pages_root(parent) {
            return grants.reads.widths(parent);
        }
        self.stored_widths(parent)
    }

    pub(super) fn stored_widths(&self, parent: &Hash) -> Result<Vec<usize>> {
        self.store.read(|tx, _| {
            let t = tl_table::Table::open(tx, parent)?;
            let mut widths = Vec::new();
            for index in 0..t.root.blocks {
                let rows = t.block(tx, index)?.rows as usize;
                if rows > 0 {
                    widths.push(rows);
                }
            }
            Ok(widths)
        })
    }
}
