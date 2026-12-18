use crate::{
    Store,
    db::Transaction,
    pages::{self, Tree, ordinal},
};
use serde::{Deserialize, Serialize};
use tl_core::{Error, Hash, Result, Set, invalid};
use tl_work::{ChangedUnit, UnitKey, WorkIndex};

#[derive(Serialize, Deserialize)]
struct Selection {
    tree: Tree,
    epoch: u64,
    units: u64,
    rows: u64,
}

pub(crate) fn buckets(tx: &dyn Transaction, keys: Set<Hash>, generation: u64) -> Result<WorkIndex> {
    selection(tx, keys.into_iter().map(|key| (UnitKey::Bucket(key), vec![0])), generation)
}

pub(crate) fn selection(
    tx: &dyn Transaction,
    units: impl IntoIterator<Item = (UnitKey, Vec<u64>)>,
    generation: u64,
) -> Result<WorkIndex> {
    try_selection(tx, units.into_iter().map(Ok), generation)
}

pub(crate) fn unit(tx: &dyn Transaction, unit: UnitKey, positions: Vec<u64>) -> Result<ChangedUnit> {
    if positions.is_empty() || positions.windows(2).any(|p| p[0] >= p[1]) {
        return Err(invalid("invalid changed positions"));
    }
    let rows = positions.len() as u64;
    let mut masks = Tree::default();
    for (page, chunk) in positions.chunks(2048).enumerate() {
        masks.update(tx, tl_core::Map::from([(ordinal(page as u64), pages::save(tx, &chunk)?)]))?;
    }
    let positions = masks.0;
    Ok(ChangedUnit { unit, positions, rows })
}

// Units have already been checked in strictly increasing order by the
// owner. Append a single changed unit without rereading the prefix.
pub(crate) fn extend(
    tx: &dyn Transaction,
    previous: Option<&WorkIndex>,
    mut change: ChangedUnit,
    epoch: u64,
    filtered: bool,
) -> Result<WorkIndex> {
    let mut index: Selection = if let Some(old) = previous {
        let saved: Selection = pages::load(tx, &old.root)?;
        if saved.epoch != epoch {
            return Err(Error::PlanStale);
        }
        let mut saved = saved;
        if filtered {
            // Two selected input blocks can end and start in the same
            // survivor block. Append only the new local offsets to that unit.
            let tail: ChangedUnit = pages::load(tx, &saved.tree.at(tx, saved.units - 1)?)?;
            if tail.unit == change.unit {
                let mut rows = page(tx, &tail, 0)?;
                rows.extend(page(tx, &change, 0)?);
                if rows.len() > tl_catalog::TableRoot::BLOCK_ROWS {
                    return Err(Error::PlanStale);
                }
                change = unit(tx, change.unit, rows)?;
                saved.units -= 1;
                saved.rows -= tail.rows;
            } else if tail.unit > change.unit {
                return Err(Error::PlanStale);
            }
        }
        saved
    } else {
        Selection { epoch, tree: Tree::default(), units: 0, rows: 0 }
    };
    index.tree.update(tx, tl_core::Map::from([(ordinal(index.units), pages::save(tx, &change)?)]))?;
    index.units += 1;
    index.rows = index.rows.checked_add(change.rows).ok_or(Error::PlanStale)?;
    Ok(WorkIndex { root: pages::save(tx, &index)?, units: index.units, rows: index.rows, generation: epoch })
}

pub(crate) fn try_selection(
    tx: &dyn Transaction,
    units: impl Iterator<Item = Result<(UnitKey, Vec<u64>)>>,
    generation: u64,
) -> Result<WorkIndex> {
    let mut batch = tl_core::Map::new();
    let mut index = Selection { epoch: generation, tree: Tree::default(), units: 0, rows: 0 };
    let mut previous = None;
    for unit in units {
        let (unit, positions) = unit?;
        if unit.key().is_empty() || previous.as_ref().is_some_and(|p| p >= &unit) {
            return Err(invalid("units must be strictly ordered"));
        }
        previous = Some(unit.clone());
        let page = self::unit(tx, unit, positions)?;
        let rows = page.rows;
        let id = pages::save(tx, &page)?;
        batch.insert(ordinal(index.units), id);
        index.units += 1;
        index.rows = index.rows.checked_add(rows).ok_or(Error::PlanStale)?;
        if batch.len() == 128 {
            index.tree.update(tx, std::mem::take(&mut batch))?
        }
    }
    index.tree.update(tx, batch)?;
    if index.units == 0 {
        return Err(invalid("empty work index"));
    }
    Ok(WorkIndex { root: pages::save(tx, &index)?, units: index.units, rows: index.rows, generation })
}
impl<S> Store<S> {
    /// Register the bounded replacement masks for a set of logical units.
    pub fn index_changes(&self, units: impl IntoIterator<Item = (UnitKey, Vec<u64>)>) -> Result<WorkIndex> {
        self.write(|tx, f| selection(tx, units, f.epoch))
    }
    pub fn changes(&self, index: &WorkIndex, start: u64, limit: usize) -> Result<Vec<ChangedUnit>> {
        if !(1..=128).contains(&limit) {
            return Err(invalid("invalid work page size"));
        }
        self.read(|tx, f| {
            let s: Selection = pages::load(tx, &index.root)?;
            if s.epoch != f.epoch
                || (s.units, s.rows, f.epoch) != (index.units, index.rows, index.generation)
                || start > s.units
            {
                return Err(Error::PlanStale);
            }
            (start..s.units.min(start.saturating_add(limit as u64)))
                .map(|i| pages::load(tx, &s.tree.at(tx, i)?))
                .collect()
        })
    }
    pub fn positions(&self, index: &WorkIndex, unit: u64, page: u64) -> Result<Vec<u64>> {
        let selected = self.changes(index, unit, 1)?.pop().ok_or(Error::PlanStale)?;
        self.read(|tx, f| {
            if index.generation != f.epoch || page >= selected.rows.div_ceil(2048) {
                return Err(Error::PlanStale);
            }
            self::page(tx, &selected, page)
        })
    }
}

pub(crate) fn page(tx: &dyn Transaction, selected: &ChangedUnit, page: u64) -> Result<Vec<u64>> {
    let rows: Vec<u64> = pages::load(tx, &Tree(selected.positions.clone()).at(tx, page)?)?;
    if rows.len() as u64 != (selected.rows - page * 2048).min(2048) {
        return Err(Error::PlanStale);
    }
    Ok(rows)
}

pub(crate) fn verify(tx: &dyn Transaction, index: &WorkIndex) -> Result<()> {
    let s: Selection = pages::load(tx, &index.root)?;
    if !index.valid() || (s.units, s.rows, s.epoch) != (index.units, index.rows, index.generation) {
        return Err(Error::PlanStale);
    }
    Ok(())
}

pub(crate) fn subset(tx: &dyn Transaction, old: &WorkIndex, new: &WorkIndex) -> Result<bool> {
    if old.rows < new.rows || old.units < new.units {
        return Ok(false);
    }
    if old == new {
        return Ok(true);
    }
    let previous: Selection = pages::load(tx, &old.root)?;
    let next: Selection = pages::load(tx, &new.root)?;
    let mut cursor = 0;
    for i in 0..next.units {
        let b: ChangedUnit = pages::load(tx, &next.tree.at(tx, i)?)?;
        let a = loop {
            if cursor >= previous.units {
                return Ok(false);
            }
            let a: ChangedUnit = pages::load(tx, &previous.tree.at(tx, cursor)?)?;
            cursor += 1;
            if a.unit >= b.unit {
                break a;
            }
        };
        if a.unit != b.unit || a.rows < b.rows {
            return Ok(false);
        }
        if a.positions == b.positions {
            continue;
        }
        let mut before = Mask::new(a);
        let mut after = Mask::new(b);
        while let Some(wanted) = after.next(tx)? {
            loop {
                let Some(position) = before.next(tx)? else { return Ok(false) };
                if position > wanted {
                    return Ok(false);
                }
                if position == wanted {
                    break;
                }
            }
        }
    }
    Ok(true)
}
struct Mask {
    pages: Tree,
    remaining: u64,
    page: u64,
    values: std::vec::IntoIter<u64>,
}
impl Mask {
    fn new(unit: ChangedUnit) -> Self {
        Self { pages: Tree(unit.positions), remaining: unit.rows, page: 0, values: Vec::new().into_iter() }
    }
    fn next(&mut self, tx: &dyn Transaction) -> Result<Option<u64>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        if self.values.len() == 0 {
            let batch: Vec<u64> = pages::load(tx, &self.pages.at(tx, self.page)?)?;
            self.values = batch.into_iter();
            self.page += 1;
        }
        self.remaining -= 1;
        self.values.next().map(Some).ok_or(Error::PlanStale)
    }
}

/// Merge bounded sparse masks while editing, never during a preview. Larger
/// histories retain the immediate delta and require conservative planning
/// for consumers that cannot prove a match against that version.
pub(crate) fn union(tx: &dyn Transaction, left: &WorkIndex, right: &WorkIndex) -> Result<Option<WorkIndex>> {
    if left == right {
        return Ok(Some(left.clone()));
    }
    if left.rows.saturating_add(right.rows) > 4096 {
        return Ok(None);
    }
    let mut units = tl_core::Map::<UnitKey, Vec<u64>>::new();
    for index in [left, right] {
        let s: Selection = pages::load(tx, &index.root)?;
        if (s.units, s.rows, s.epoch) != (index.units, index.rows, index.generation) {
            return Err(Error::PlanStale);
        }
        for i in 0..index.units {
            let item: ChangedUnit = pages::load(tx, &s.tree.at(tx, i)?)?;
            let positions: Vec<u64> = pages::load(tx, &Tree(item.positions).at(tx, 0)?)?;
            if positions.len() as u64 != item.rows {
                return Err(Error::PlanStale);
            }
            units.entry(item.unit).or_default().extend(positions);
        }
    }
    let mut count = 0;
    for rows in units.values_mut() {
        rows.sort_unstable();
        rows.dedup();
        count += rows.len() as u64;
    }
    if count == left.rows {
        return Ok(Some(left.clone()));
    }
    if count == right.rows {
        return Ok(Some(right.clone()));
    }
    selection(tx, units, left.generation).map(Some)
}
