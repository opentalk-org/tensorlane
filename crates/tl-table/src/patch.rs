//! A planned sparse map owns one immutable block-relative position page.
//! Decode it on the node on first use and share it with all input slots
//! and the output writer. Only immutable indexes return to the owner.
use crate::{
    changes::ChangedPage,
    positions::{PositionPage, Positions},
    table::{BLOCK_ROWS, Table},
};
use std::sync::{Arc, OnceLock};
use tl_catalog::{Changes, SavedPrefix, TableRoot};
use tl_core::{Error, Map, Result, invalid};
use tl_db::Transaction;
use tl_graph::{NodeId, Schema};
use tl_owner::Owner;
use tl_work::{ChangedUnit, UnitKey};

pub enum TableDelta {
    Projected(ChangedPage),
    Filtered { emitted: u64, pages: Vec<(UnitKey, ChangedPage)>, grew: bool },
}

pub struct Patch {
    pub filter: Option<crate::filter::selected::SelectedRows>,
    /// The first base. All of them share its rows, blocks and domain.
    pub prior: TableRoot,
    /// The previous result of every port.
    bases: Map<String, TableRoot>,
    pub append: bool,
    pub refresh: Option<Arc<Positions>>,
    /// A base rebuilt by UNREFRESH is not a published root. Readers saw this
    /// one, and it differs at the refreshed and at the restored positions.
    restored: Option<(TableRoot, Positions)>,
    final_domain: Option<tl_core::Hash>,
    /// The input whose new block this one follows.
    grown: Option<TableRoot>,
    previous: Option<Changes>,
    multi: bool,
    last: bool,
    pub continuation: bool,
    /// The index of all changed blocks and how many come before this one.
    step: Option<(tl_core::Hash, u64)>,
    /// How many rows the whole edit or refresh selects.
    pub selected: u64,
    pub block: u64,
    pub change: ChangedUnit,
    rows: OnceLock<Result<Arc<[u64]>>>,
}

impl Patch {
    pub(crate) fn bind(
        driver: &TableRoot,
        unit: &UnitKey,
        page: &crate::step::MapStep,
        bases: Map<String, TableRoot>,
        previous: Option<Changes>,
        filtered: Option<&TableRoot>,
    ) -> Result<Self> {
        let prior = bases.values().next().ok_or(Error::PlanStale)?.clone();
        if bases.values().any(|base| !base.same_rows(&prior) || base.blocks != prior.blocks) {
            return Err(Error::PlanStale);
        }
        let change = page.change();
        let UnitKey::Chunk(key) = unit else { return Err(Error::PlanStale) };
        let block = u64::from_str_radix(key, 16).map_err(|_| Error::PlanStale)?;
        // A growth selection may replace old positions first. Every
        // new block follows the last durable ordinal, without gaps.
        let growing =
            prior.rows < driver.rows && prior.blocks < driver.blocks && prior.domain != driver.domain;
        // A held block only reads its inputs. A failed one before it left a gap.
        let held = page.held() && filtered.is_none();
        let append = held && block >= prior.blocks
            || filtered.is_none()
                && growing
                && block == prior.blocks
                && match prior.rows.checked_add(change.rows) {
                    Some(end) if page.more() => end < driver.rows && prior.blocks + 1 < driver.blocks,
                    Some(end) => end == driver.rows && prior.blocks + 1 == driver.blocks,
                    None => false,
                };
        let replace = block < prior.blocks
            && (held || growing && page.more() || prior.same_rows(driver) && prior.blocks == driver.blocks);
        if *key != tl_owner::ordinal_key(block)
            || block >= driver.blocks
            || unit != &change.unit
            || change.rows == 0
            || change.rows > BLOCK_ROWS as u64
            || !(append || replace || filtered.is_some())
        {
            return Err(invalid("selected map lacks an aligned previous result"));
        }
        Ok(Self {
            prior,
            previous,
            bases,
            append,
            refresh: None,
            restored: None,
            filter: filtered.map(|initial| crate::filter::selected::SelectedRows {
                parent: driver.clone(),
                domain: initial.domain.clone(),
            }),
            multi: page.multiple(),
            last: !page.more(),
            continuation: page.continuation(),
            step: Some((page.index().root.clone(), page.consumed())),
            selected: page.index().rows,
            grown: (append && !held).then(|| driver.clone()),
            final_domain: (append && !held && !page.more()).then(|| driver.domain.clone()),
            block,
            change: change.clone(),
            rows: OnceLock::new(),
        })
    }
    /// `restored` holds the published root when UNREFRESH rebuilt the base,
    /// and every position where the result can differ from it.
    pub fn refresh(
        bases: Map<String, TableRoot>,
        unit: UnitKey,
        positions: Positions,
        restored: Option<(TableRoot, Positions)>,
    ) -> Result<Self> {
        let prior = bases.values().next().ok_or(Error::PlanStale)?.clone();
        let change = ChangedUnit { unit, rows: positions.rows, positions: positions.id()? };
        Ok(Self {
            step: None,
            selected: positions.rows,
            prior,
            append: false,
            bases,
            filter: None,
            refresh: Some(Arc::new(positions)),
            restored,
            final_domain: None,
            grown: None,
            previous: None,
            multi: false,
            last: true,
            continuation: false,
            block: 0,
            change,
            rows: OnceLock::new(),
        })
    }

    /// The finished blocks before this one, for a retry of this run.
    pub fn finished(&self) -> Option<SavedPrefix> {
        let (index, consumed) = self.step.as_ref().filter(|(_, before)| *before > 0)?;
        Some(SavedPrefix {
            index: index.clone(),
            consumed: *consumed,
            root: self.prior.clone(),
            changes: self.previous.clone(),
        })
    }

    /// How many blocks are done once this one is.
    pub fn consumed(&self) -> Option<u64> {
        self.step.as_ref().map(|(_, before)| before + 1)
    }

    pub fn rows<S>(&self, store: &Owner<S>) -> Result<Arc<[u64]>> {
        self.rows
            .get_or_init(|| {
                store.read(|tx, _| {
                    let rows = tl_owner::selected_positions(tx, &self.change, 0)?;
                    let valid = if self.append {
                        rows.iter().copied().eq(0..self.change.rows)
                    } else {
                        rows.windows(2).all(|p| p[0] < p[1])
                            && rows.last().is_some_and(|&r| r < BLOCK_ROWS as u64)
                    };
                    if !valid {
                        return Err(invalid("invalid assigned row positions"));
                    }
                    Ok(rows.into())
                })
            })
            .clone()
    }
    pub fn joined_page<S>(&self, store: &Owner<S>, page: u64) -> Result<Option<PositionPage>> {
        if let Some(pages) = &self.refresh {
            pages.load(store, page)
        } else if page == 0 {
            Ok(Some((self.block, self.rows(store)?)))
        } else {
            Ok(None)
        }
    }

    pub fn open<S>(&self, store: &Owner<S>, schema: &Schema, port: &str) -> Result<Table> {
        let prior = self.bases.get(port).ok_or(Error::PlanStale)?;
        let mut t = store.read(|tx, _| Table::open(tx, &prior.content))?;
        let physical = |field: &tl_graph::Field| (field.ty.clone(), field.key);
        if t.root != *prior || t.schema.iter().map(physical).ne(schema.iter().map(physical)) {
            return Err(Error::PlanStale);
        }
        // Row positions come from one counter for every branch, so new rows
        // need not follow the last ones of this table.
        if let Some(input) = &self.grown {
            let start =
                store.read(|tx, _| Ok(Table::open(tx, &input.content)?.block(tx, self.block)?.start))?;
            if start < t.next_id {
                return Err(Error::PlanStale);
            }
            t.next_id = start;
        }
        t.schema.clone_from(schema);
        Ok(t)
    }
    pub(crate) fn changes(
        &self,
        tx: &dyn Transaction,
        node: &NodeId,
        root: &TableRoot,
        epoch: u64,
        changed: TableDelta,
    ) -> Result<Option<Changes>> {
        // Verify the domain built from the old prefix and newly allocated
        // IDs. Never substitute the desired membership for the actual one.
        if self.final_domain.as_ref().is_some_and(|domain| root.domain != *domain) {
            return Err(Error::PlanStale);
        }
        // Ports change at different positions. Their readers take the
        // assigned ones instead, which cover every port.
        if self.refresh.is_none() && self.bases.len() > 1 {
            return Ok(None);
        }
        // Emit refreshed positions only relative to the published prior.
        // A restored base exists nowhere else, and its restores lie outside
        // the refreshed positions.
        if let Some(refreshed) = &self.refresh {
            let (published, positions) =
                self.restored.as_ref().map_or((&self.prior, &**refreshed), |(root, rows)| (root, rows));
            if published.content == root.content || positions.rows == 0 {
                return Ok(None);
            }
            let mut units = Vec::new();
            let mut idx = 0u64;
            while let Some((block, rows)) = positions.get(tx, idx)? {
                units.push((UnitKey::Chunk(tl_owner::ordinal_key(block)), rows.to_vec()));
                idx += 1;
            }
            if units.is_empty() {
                return Ok(None);
            }
            let selection = tl_owner::save_selection(tx, units, epoch)?;
            return Ok(Some(Changes {
                previous: published.content.clone(),
                current: root.content.clone(),
                selection,
                columns: Map::new(),
            }));
        }
        let (pages, grew) = match (changed, &self.filter) {
            (TableDelta::Projected(page), None) => (vec![(self.change.unit.clone(), page)], false),
            (TableDelta::Filtered { pages, grew, .. }, Some(selection)) => {
                if selection.domain != root.domain {
                    return Ok(None);
                }
                (pages, grew)
            }
            _ => return Err(Error::PlanStale),
        };
        let mut result = self.previous.clone();
        let mut updated = false;
        for (unit, page) in pages {
            if !self.append && page.rows.is_empty() {
                continue;
            }
            result = self.extend(tx, root, epoch, &unit, page, result.as_ref())?;
            updated = true;
        }
        if !updated && !grew && self.prior.content != root.content {
            return Err(Error::PlanStale);
        }
        if self.last
            && let Some(changes) = result.as_mut()
        {
            finish_columns(tx, node, changes)?;
        }
        Ok(result)
    }

    fn extend(
        &self,
        tx: &dyn Transaction,
        root: &TableRoot,
        epoch: u64,
        unit_key: &UnitKey,
        changed: ChangedPage,
        prior: Option<&Changes>,
    ) -> Result<Option<Changes>> {
        let delta = if self.append {
            if !self.multi {
                return Ok(None);
            }
            self.change.clone()
        } else {
            tl_owner::save_unit(tx, unit_key.clone(), changed.rows)?
        };
        let total = prior.map(|p| &p.selection);
        let count = delta.rows;
        let selection = tl_owner::extend_selection(tx, total, delta, epoch, self.filter.is_some())?;
        let mut columns = Map::new();
        // Keep full-width masks in private prefixes. Another block may
        // subsequently change a different field. Never restart a dropped index.
        if !self.append && !changed.fields.is_empty() && prior.is_none_or(|p| !p.columns.is_empty()) {
            if let Some(old) = prior {
                columns.clone_from(&old.columns);
            }
            for (field, rows) in changed.fields {
                let key = vec![field];
                let prior = columns.get(&key);
                let index = if rows.len() as u64 == count && prior == total {
                    selection.clone()
                } else {
                    let unit = tl_owner::save_unit(tx, unit_key.clone(), rows)?;
                    tl_owner::extend_selection(tx, prior, unit, epoch, self.filter.is_some())?
                };
                columns.insert(key, index);
            }
        }
        let previous = prior.map_or_else(|| self.prior.content.clone(), |p| p.previous.clone());
        Ok(Some(Changes { previous, current: root.content.clone(), selection, columns }))
    }
}

/// Combine requested multi-field projections only after seeing the last
/// block. Never infer that an untracked field was unchanged.
fn finish_columns(tx: &dyn Transaction, node: &NodeId, changes: &mut Changes) -> Result<()> {
    let columns = &mut changes.columns;
    let all = changes.selection.rows;
    let sets = crate::changes::groups::field_sets(tx, node, columns.len(), |&col| {
        columns.contains_key([col].as_slice())
    })?;
    'sets: for fields in sets {
        let mut selected = columns[[fields[0]].as_slice()].clone();
        for &field in &fields[1..] {
            let next = &columns[[field].as_slice()];
            if selected.rows == all || next.rows == all {
                continue 'sets;
            }
            // The same bounded union used for cumulative source edits.
            let Some(merged) = tl_owner::merge_selections(tx, &selected, next)? else {
                continue 'sets;
            };
            selected = merged;
        }
        columns.insert(fields, selected);
    }
    columns.retain(|_, index| index.rows < all);
    Ok(())
}
