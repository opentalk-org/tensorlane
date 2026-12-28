//! Issuing signed grants for whole tables or chosen blocks, under the range,
//! metadata-probe and sparse-identity budgets of one assignment frame.
use crate::{remote::*, table::Table};
use tl_owner::Owner;

impl IssuedGrants {
    pub fn selected<S: ObjectStore>(
        store: &Owner<S>,
        roots: &Set<Hash>,
        budget: Option<InspectionBudget>,
        window: Option<crate::table::Pruning>,
        allow: impl Fn(&Hash, usize) -> bool,
    ) -> Result<Self> {
        Self::projected(store, roots, budget, window, None, true, allow)
    }

    /// Grants for a SQL query. Without `identities` the query never reads
    /// `_id`, so sparse identities stay in the catalog: they are 16 bytes a
    /// row and would bound a hosted scan to the assignment frame.
    pub fn queried<S: ObjectStore>(
        store: &Owner<S>,
        roots: &Set<Hash>,
        budget: Option<InspectionBudget>,
        window: Option<crate::table::Pruning>,
        identities: bool,
    ) -> Result<Self> {
        Self::projected(store, roots, budget, window, None, identities, |_, _| true)
    }

    pub fn projected<S: ObjectStore>(
        store: &Owner<S>,
        roots: &Set<Hash>,
        budget: Option<InspectionBudget>,
        window: Option<crate::table::Pruning>,
        selected: Option<(&Set<Hash>, &Set<u64>)>,
        identities: bool,
        allow: impl Fn(&Hash, usize) -> bool,
    ) -> Result<Self> {
        store.check_grants()?;
        store.read(|tx, _| {
            let mut remaining = pages::RANGES;
            let mut grants = Map::new();
            let mut approved = Set::new();
            let mut sparse_budget = pages::LISTED;
            let mut windows = Map::new();
            for root in roots {
                let t = Table::open(tx, root)?;
                let width = t.columns.len();
                // One block message plus one signed range per granted column.
                let charge = 1 + (0..width).filter(|&i| allow(root, i)).count();
                let mut blocks = Vec::new();
                let subset = selected.filter(|(only, _)| only.contains(root));
                let indices: Box<dyn Iterator<Item = u64> + '_> = match (subset, &budget) {
                    (Some((_, set)), _) => Box::new(set.iter().copied()),
                    (_, Some(b)) => Box::new(b.selected(t.root.blocks)?),
                    (_, None) => Box::new(match &window {
                        Some(crate::table::Pruning::Blocks(range)) => range.clone(),
                        _ => 0..t.root.blocks,
                    }),
                };
                let key = window.as_ref().map(|w| w.key(tx, &t)).transpose()?.flatten();
                for (probe, index) in indices.enumerate() {
                    if probe >= 4096 {
                        return Err(invalid("query exceeds signed block metadata budget"));
                    }
                    let block = t.block(tx, index)?;
                    if match &window {
                        Some(w) => w.excludes(tx, key.as_ref(), index, &block)?,
                        None => false,
                    } {
                        continue;
                    }
                    remaining = remaining
                        .checked_sub(charge)
                        .ok_or_else(|| invalid("query exceeds signed range budget"))?;
                    if block.rows == 0 {
                        if subset.is_some() {
                            return Err(Error::PlanStale);
                        }
                        continue;
                    }
                    let (columns, slices) = columns::issue(
                        store.payloads(),
                        tx,
                        &block,
                        &t.schema,
                        |i| allow(root, i),
                        &mut remaining,
                        &mut approved,
                    )?;
                    let sparse = identities && t.identities.is_some();
                    if block.ids.is_some() || sparse {
                        sparse_budget = sparse_budget
                            .checked_sub(block.rows as usize)
                            .ok_or_else(|| invalid("too many non-dense identities"))?;
                    }
                    let positions = block.row_ids(tx)?;
                    let ids = sparse.then(|| identity::read_ids(tx, &t, &positions)).transpose()?;
                    blocks.push(GrantBlock {
                        ranges: columns
                            .keys()
                            .filter_map(|&i| block.extrema(i).map(|bound| (i, bound)))
                            .collect(),
                        fixed: columns.keys().all(|&i| columns::fixed_width(&t.schema[i].ty)),
                        start: block.start,
                        slices,
                        rows: block.rows as usize,
                        width,
                        positions: block.ids.is_some().then_some(positions),
                        ids,
                        omitted: t.identities.is_some() && !identities,
                        namespace: t.namespace.clone(),
                        columns,
                    });
                }
                tl_pack::coalesce_grants(
                    store.payloads().objects(),
                    blocks.iter_mut().flat_map(|b| b.columns.values_mut().flatten()),
                    &mut windows,
                )?;
                grants.insert(root.clone(), blocks);
            }
            let mut reads = QueryGrants::new(grants);
            reads.windows = windows;
            reads.budget = budget;
            Ok(Self { reads, approved, ..Self::default() })
        })
    }
}
