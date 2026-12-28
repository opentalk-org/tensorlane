use crate::{
    Owner,
    pages::{self, Tree, ordinal_key},
};
use serde::{Deserialize, Serialize};
use tl_core::{Error, Hash, Result, Set, invalid};
use tl_db::Transaction;
use tl_work::{ChangedUnit, UnitKey, WorkIndex};

#[derive(Serialize, Deserialize)]
struct Selection {
    tree: Tree,
    epoch: u64,
    units: u64,
    rows: u64,
}

pub fn select_buckets(tx: &dyn Transaction, keys: Set<Hash>, generation: u64) -> Result<WorkIndex> {
    save_selection(tx, keys.into_iter().map(|key| (UnitKey::Bucket(key), vec![0])), generation)
}

pub fn save_selection(
    tx: &dyn Transaction,
    units: impl IntoIterator<Item = (UnitKey, Vec<u64>)>,
    generation: u64,
) -> Result<WorkIndex> {
    try_save_selection(tx, units.into_iter().map(Ok), generation)
}

pub fn save_unit(tx: &dyn Transaction, unit: UnitKey, positions: Vec<u64>) -> Result<ChangedUnit> {
    if positions.is_empty() || positions.windows(2).any(|p| p[0] >= p[1]) {
        return Err(invalid("invalid changed positions"));
    }
    let rows = positions.len() as u64;
    let mut masks = Tree::default();
    for (page, chunk) in positions.chunks(2048).enumerate() {
        masks.update(tx, tl_core::Map::from([(ordinal_key(page as u64), pages::save_page(tx, &chunk)?)]))?;
    }
    let positions = masks.0;
    Ok(ChangedUnit { unit, positions, rows })
}

// Units have already been checked in strictly increasing order by the
// owner. Append a single changed unit without rereading the prefix.
pub fn extend_selection(
    tx: &dyn Transaction,
    previous: Option<&WorkIndex>,
    mut change: ChangedUnit,
    epoch: u64,
    filtered: bool,
) -> Result<WorkIndex> {
    let mut index: Selection = if let Some(old) = previous {
        let saved: Selection = pages::load_page(tx, &old.root)?;
        if saved.epoch != epoch {
            return Err(Error::PlanStale);
        }
        let mut saved = saved;
        if filtered {
            // Two selected input blocks can end and start in the same
            // survivor block. Append only the new local offsets to that unit.
            let tail: ChangedUnit = pages::load_page(tx, &saved.tree.at(tx, saved.units - 1)?)?;
            if tail.unit == change.unit {
                let mut rows = selected_positions(tx, &tail, 0)?;
                rows.extend(selected_positions(tx, &change, 0)?);
                if rows.len() > tl_catalog::TableRoot::BLOCK_ROWS {
                    return Err(Error::PlanStale);
                }
                change = save_unit(tx, change.unit, rows)?;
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
    index
        .tree
        .update(tx, tl_core::Map::from([(ordinal_key(index.units), pages::save_page(tx, &change)?)]))?;
    index.units += 1;
    index.rows = index.rows.checked_add(change.rows).ok_or(Error::PlanStale)?;
    Ok(WorkIndex {
        root: pages::save_page(tx, &index)?,
        units: index.units,
        rows: index.rows,
        generation: epoch,
    })
}

pub fn try_save_selection(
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
        let page = self::save_unit(tx, unit, positions)?;
        let rows = page.rows;
        let id = pages::save_page(tx, &page)?;
        batch.insert(ordinal_key(index.units), id);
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
    Ok(WorkIndex { root: pages::save_page(tx, &index)?, units: index.units, rows: index.rows, generation })
}
impl<S> Owner<S> {
    /// Register the bounded replacement masks for a set of logical units.
    pub fn index_changes(&self, units: impl IntoIterator<Item = (UnitKey, Vec<u64>)>) -> Result<WorkIndex> {
        self.write(|tx, f| save_selection(tx, units, f.epoch()))
    }
    pub fn changes(&self, index: &WorkIndex, start: u64, limit: usize) -> Result<Vec<ChangedUnit>> {
        if !(1..=128).contains(&limit) {
            return Err(invalid("invalid work page size"));
        }
        self.read(|tx, f| {
            let s: Selection = pages::load_page(tx, &index.root)?;
            if s.epoch > f.epoch()
                || s.epoch > index.generation
                || (s.units, s.rows, f.epoch()) != (index.units, index.rows, index.generation)
                || start > s.units
            {
                return Err(Error::PlanStale);
            }
            (start..s.units.min(start.saturating_add(limit as u64)))
                .map(|i| pages::load_page(tx, &s.tree.at(tx, i)?))
                .collect()
        })
    }
    pub fn positions(&self, index: &WorkIndex, unit: u64, page: u64) -> Result<Vec<u64>> {
        let selected = self.changes(index, unit, 1)?.pop().ok_or(Error::PlanStale)?;
        self.read(|tx, f| {
            if index.generation != f.epoch() || page >= selected.rows.div_ceil(2048) {
                return Err(Error::PlanStale);
            }
            self::selected_positions(tx, &selected, page)
        })
    }
}

pub fn selected_positions(tx: &dyn Transaction, selected: &ChangedUnit, page: u64) -> Result<Vec<u64>> {
    let rows: Vec<u64> = pages::load_page(tx, &Tree(selected.positions.clone()).at(tx, page)?)?;
    if rows.len() as u64 != (selected.rows - page * 2048).min(2048) {
        return Err(Error::PlanStale);
    }
    Ok(rows)
}

pub fn verify_selection(tx: &dyn Transaction, index: &WorkIndex) -> Result<()> {
    let s: Selection = pages::load_page(tx, &index.root)?;
    if !index.valid() || (s.units, s.rows) != (index.units, index.rows) || s.epoch > index.generation {
        return Err(Error::PlanStale);
    }
    Ok(())
}

pub fn selection_within(tx: &dyn Transaction, old: &WorkIndex, new: &WorkIndex) -> Result<bool> {
    if old.rows < new.rows || old.units < new.units {
        return Ok(false);
    }
    if old == new {
        return Ok(true);
    }
    let previous: Selection = pages::load_page(tx, &old.root)?;
    let next: Selection = pages::load_page(tx, &new.root)?;
    let mut cursor = 0;
    for i in 0..next.units {
        let b: ChangedUnit = pages::load_page(tx, &next.tree.at(tx, i)?)?;
        let a = loop {
            if cursor >= previous.units {
                return Ok(false);
            }
            let a: ChangedUnit = pages::load_page(tx, &previous.tree.at(tx, cursor)?)?;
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
            let batch: Vec<u64> = pages::load_page(tx, &self.pages.at(tx, self.page)?)?;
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
pub fn merge_selections(
    tx: &dyn Transaction,
    left: &WorkIndex,
    right: &WorkIndex,
) -> Result<Option<WorkIndex>> {
    const MAX_UNION_ROWS: u64 = 65_536;
    if left == right {
        return Ok(Some(left.clone()));
    }
    let mut units = tl_core::Map::<UnitKey, Vec<u64>>::new();
    for index in [left, right] {
        let s: Selection = pages::load_page(tx, &index.root)?;
        if (s.units, s.rows) != (index.units, index.rows) || s.epoch > index.generation {
            return Err(Error::PlanStale);
        }
        for i in 0..index.units {
            let item: ChangedUnit = pages::load_page(tx, &s.tree.at(tx, i)?)?;
            let pages = item.rows.div_ceil(2048);
            let target = units.entry(item.unit.clone()).or_default();
            for p in 0..pages {
                let positions = self::selected_positions(tx, &item, p)?;
                target.extend(positions);
            }
            if target.len() as u64 > MAX_UNION_ROWS * 2 {
                target.sort_unstable();
                target.dedup();
                if target.len() as u64 > MAX_UNION_ROWS {
                    return Ok(None);
                }
            }
        }
    }
    let mut count = 0u64;
    for rows in units.values_mut() {
        rows.sort_unstable();
        rows.dedup();
        count = count.saturating_add(rows.len() as u64);
        if count > MAX_UNION_ROWS {
            return Ok(None);
        }
    }
    if count == left.rows {
        return Ok(Some(left.clone()));
    }
    if count == right.rows {
        return Ok(Some(right.clone()));
    }
    save_selection(tx, units, left.generation.max(right.generation)).map(Some)
}
