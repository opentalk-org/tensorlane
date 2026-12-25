//! Merge selected parent groups with the immutable prior view. Parent
//! coordinates in a change page are local live ordinals, not allocation IDs.
use crate::{
    identity::read_ids,
    positions::Positions,
    table::Table,
    writer::bundle::{Layout, Parent, Parents, WriteUnit, replay::Replay},
};
use tl_columns::RowId;
use tl_core::{Error, Result};
use tl_owner::Owner;
use tl_storage::ObjectStore;

struct Picks<'a> {
    positions: &'a Positions,
    page: u64,
    consumed: u64,
    skip: u64,
    block: u64,
    rows: std::iter::Peekable<std::vec::IntoIter<(u64, RowId)>>,
}

impl<'a> Picks<'a> {
    fn new(positions: &'a Positions) -> Self {
        Self { positions, page: 0, consumed: 0, skip: 0, block: 0, rows: Vec::new().into_iter().peekable() }
    }

    fn peek<S>(
        &mut self,
        store: &Owner<S>,
        driver: &Table,
        active: &(dyn Fn() -> Result<()> + Sync),
    ) -> Result<Option<u64>> {
        if self.rows.peek().is_none() {
            if self.consumed == self.positions.rows {
                return Ok(None);
            }
            let (block, slots) = self.positions.load(store, self.page)?.ok_or(Error::PlanStale)?;
            if block < self.block || block >= driver.root.blocks {
                return Err(Error::PlanStale);
            }
            self.page += 1;
            // Dense inputs address the first parent directly. With allocation
            // gaps, count retained rows in skipped blocks in bounded pages.
            if driver.next_id != driver.root.rows {
                while self.block < block {
                    active()?;
                    let stop = (self.block + 64).min(block);
                    store.read(|tx, _| {
                        for i in self.block..stop {
                            self.skip =
                                self.skip.checked_add(driver.block(tx, i)?.rows).ok_or(Error::PlanStale)?;
                        }
                        Ok(())
                    })?;
                    self.block = stop;
                }
            }
            self.rows = store.read(|tx, _| {
                let page = driver.block(tx, block)?;
                let start = if driver.next_id == driver.root.rows { page.start } else { self.skip };
                let members = page.row_ids(tx)?;
                let positions = slots
                    .iter()
                    .map(|&r| members.get(r as usize).copied().ok_or(Error::PlanStale))
                    .collect::<Result<Vec<_>>>()?;
                let identities = read_ids(tx, driver, &positions)?;
                self.skip = start.checked_add(page.rows).ok_or(Error::PlanStale)?;
                self.block = block + 1;
                Ok(slots.iter().map(|r| start + r).zip(identities).collect::<Vec<_>>().into_iter().peekable())
            })?;
        }
        Ok(Some(self.rows.peek().ok_or(Error::PlanStale)?.0))
    }

    fn take(&mut self) -> Result<RowId> {
        self.consumed += 1;
        Ok(self.rows.next().ok_or(Error::PlanStale)?.1)
    }
}

pub(super) struct Splice<'a> {
    active: &'a (dyn Fn() -> Result<()> + Sync),
    driver: Table,
    picks: Picks<'a>,
    prior: Replay,
    undo: Option<(Picks<'a>, Replay)>,
    next: u64,
}

impl<'a> Splice<'a> {
    pub(crate) fn open<S>(
        unit: &'a WriteUnit,
        store: &Owner<S>,
        pending: &mut Parents,
        active: &'a (dyn Fn() -> Result<()> + Sync),
    ) -> Result<Option<Self>> {
        let Layout::Expansion { driver: Parent::Selected(root, replacement), .. } = &unit.layout else {
            return Ok(None);
        };
        store.read(|tx, _| {
            let driver = Table::open(tx, &root.content)?;
            if driver.root != *root || replacement.prior.coverage.scopes > root.rows {
                return Err(Error::PlanStale);
            }
            let prior = Replay::open(tx, &replacement.prior, pending, true)?;
            let picks = Picks::new(&replacement.selected);
            let undo = if let Some((original, positions)) = &replacement.undo {
                Some((Picks::new(positions), Replay::open(tx, original, pending, false)?))
            } else {
                None
            };
            Ok(Some(Self { active, driver, picks, prior, undo, next: 0 }))
        })
    }

    pub(crate) async fn advance<S: ObjectStore>(
        &mut self,
        store: &Owner<S>,
        unit: &WriteUnit,
        pending: &mut Parents,
    ) -> Result<Option<RowId>> {
        let pick = self.picks.peek(store, &self.driver, self.active)?;
        let end = pick.unwrap_or(self.prior.scopes);
        while let Some((undo, source)) = &mut self.undo
            && let Some(index) = undo.peek(store, &self.driver, self.active)?
            && index < end
        {
            if index < self.next {
                return Err(Error::PlanStale);
            }
            self.prior.copy(store, unit, pending, self.next..index, true, self.active).await?;
            undo.take()?;
            self.next = index + 1;
            while self.next < end && undo.peek(store, &self.driver, self.active)? == Some(self.next) {
                undo.take()?;
                self.next += 1;
            }
            source.copy(store, unit, pending, index..self.next, false, self.active).await?;
        }
        if pick.is_some() && self.next > end || end > self.next.max(self.prior.scopes) {
            return Err(Error::PlanStale);
        }
        self.prior.copy(store, unit, pending, self.next..end, true, self.active).await?;
        if pick.is_none() {
            self.next = self.next.max(end);
            return Ok(None);
        }
        self.next = end + 1;
        self.picks.take().map(Some)
    }

    pub(crate) fn finish<S>(self, store: &Owner<S>, assigned: u64) -> Result<u64> {
        if self.picks.positions.rows != assigned
            || self.next > self.driver.root.rows
            || !self.picks.positions.more && self.next != self.driver.root.rows
            || self.undo.as_ref().is_some_and(|(cursor, _)| cursor.positions.rows != cursor.consumed)
        {
            return Err(Error::PlanStale);
        }
        self.prior.finish(store)?;
        if let Some((_, undo)) = self.undo {
            undo.finish(store)?;
        }
        Ok(self.next)
    }
}
