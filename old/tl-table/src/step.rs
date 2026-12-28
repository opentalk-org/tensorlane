//! An accepted prefix is private to one run and cannot certify a table.
//! The store alone advances it after the corresponding grant is consumed.
use crate::{
    patch::Patch,
    positions::Positions,
    tables::Tables,
    writer::{Layout, Parent, Replacement},
};
use std::sync::Arc;
use tl_catalog::{Changes, Completion, SavedPrefix, TableRoot};
use tl_core::{Error, Hash, Result};
use tl_graph::OpNode;
use tl_owner::Writers;
use tl_work::{ChangedUnit, UnitKey, UnitReceipt, WorkIndex};

#[derive(Debug)]
pub struct MapPrefix {
    index: WorkIndex,
    consumed: u64,
    run: String,
    driver: Hash,
    node: tl_graph::NodeId,
    operation: Hash,
    dependencies: Hash,
    initial: Hash,
    last: UnitKey,
    owner: Writers,
    ports: tl_core::Map<String, TableRoot>,
    coverage: Option<tl_work::Coverage>,
    pub(super) changes: Option<Changes>,
    /// Whether this run wrote it. A retry takes over blocks of the failed run.
    issued: bool,
}

pub struct MapStep {
    index: WorkIndex,
    change: ChangedUnit,
    parts: Vec<ChangedUnit>,
    prefix: Option<Box<MapPrefix>>,
    /// Finished blocks before this one, when one of them failed. Its rows are
    /// only kept for a retry, so they follow no prefix and are not published.
    held: Option<u64>,
    owner: Writers,
}

impl<S> Tables<'_, S> {
    pub fn map_step(
        self,
        index: &WorkIndex,
        previous: Option<Box<MapPrefix>>,
        limit: usize,
    ) -> Result<MapStep> {
        if let Some(p) = &previous
            && (p.index != *index || !Arc::ptr_eq(&p.owner, self.owner.payloads().writers()))
        {
            return Err(Error::PlanStale);
        }
        let offset = previous.as_ref().map_or(0, |p| p.consumed);
        let mut parts = self.owner.changes(index, offset, limit)?;
        let change = if parts.len() <= 1 {
            parts.pop().ok_or(Error::PlanStale)?
        } else {
            // Bind only these logical units and masks, independent of
            // page packing, the catalog generation or a later assignment.
            let rows =
                parts.iter().try_fold(0u64, |sum, p| sum.checked_add(p.rows)).ok_or(Error::PlanStale)?;
            let units = tl_core::digest(
                "parent-units",
                parts.iter().flat_map(|p| [p.unit.key(), p.positions.as_str()]),
            );
            let positions = tl_core::digest("parent-masks", parts.iter().map(|p| &p.positions));
            ChangedUnit { unit: UnitKey::Chunk(units), positions, rows }
        };
        Ok(MapStep {
            index: index.clone(),
            change,
            parts,
            prefix: previous,
            held: None,
            owner: self.owner.payloads().writers().clone(),
        })
    }

    /// The block after `consumed` others, one of which failed.
    pub fn held_step(self, index: &WorkIndex, consumed: u64) -> Result<MapStep> {
        let change = self.owner.changes(index, consumed, 1)?.pop().ok_or(Error::PlanStale)?;
        Ok(MapStep {
            index: index.clone(),
            change,
            parts: Vec::new(),
            prefix: None,
            held: Some(consumed),
            owner: self.owner.payloads().writers().clone(),
        })
    }

    /// Continue after the blocks that a failed run finished. `None` if they do
    /// not belong to this selection or their change index has expired.
    pub fn saved_prefix(
        self,
        index: &WorkIndex,
        saved: &SavedPrefix,
        run: &str,
        op: &OpNode,
        (base, driver, dependencies): (&Completion, &TableRoot, &Hash),
    ) -> Result<Option<Box<MapPrefix>>> {
        let expired = saved.changes.as_ref().is_some_and(|c| c.selection.generation != index.generation);
        if saved.index != index.root || expired || saved.consumed == 0 || saved.consumed >= index.units {
            return Ok(None);
        }
        let last = self.owner.changes(index, saved.consumed - 1, 1)?.pop().ok_or(Error::PlanStale)?;
        Ok(Some(Box::new(MapPrefix {
            index: index.clone(),
            consumed: saved.consumed,
            run: run.into(),
            driver: driver.content.clone(),
            node: op.id.clone(),
            operation: op.op_hash.clone(),
            dependencies: dependencies.clone(),
            initial: base.execution.clone(),
            last: last.unit,
            owner: self.owner.payloads().writers().clone(),
            ports: [(String::new(), saved.root.clone())].into(),
            coverage: None,
            changes: saved.changes.clone(),
            issued: false,
        })))
    }
}

impl MapStep {
    /// Original ordered units to validate against the admitted cursor.
    pub fn parts(&self) -> &[ChangedUnit] {
        if self.parts.is_empty() { std::slice::from_ref(&self.change) } else { &self.parts }
    }

    pub fn change(&self) -> &ChangedUnit {
        &self.change
    }

    /// Whether an earlier step of this run is part of the same result.
    pub(super) fn continuation(&self) -> bool {
        self.prefix.as_ref().is_some_and(|p| p.issued)
    }

    pub(super) fn multiple(&self) -> bool {
        self.index.units > 1
    }

    /// How many blocks come before this step.
    pub(super) fn consumed(&self) -> u64 {
        self.held.or(self.prefix.as_ref().map(|p| p.consumed)).unwrap_or(0)
    }

    pub(super) fn index(&self) -> &WorkIndex {
        &self.index
    }

    pub fn held(&self) -> bool {
        self.held.is_some()
    }

    pub fn more(&self) -> bool {
        self.consumed() + (self.parts().len() as u64) < self.index.units
    }

    pub fn resume(
        &mut self,
        owner: &Writers,
        run: &str,
        op: &OpNode,
        base: &Completion,
        driver: &TableRoot,
        epoch: u64,
    ) -> Result<(Completion, Option<Changes>)> {
        if self.index.generation != epoch || !Arc::ptr_eq(owner, &self.owner) {
            return Err(Error::PlanStale);
        }
        let first = &self.parts().first().ok_or(Error::PlanStale)?.unit;
        let Some(p) = &self.prefix else {
            if !base.matches(op) || base.checked_epoch != epoch || base.available.len() != base.ports.len() {
                return Err(Error::PlanStale);
            }
            return Ok((base.clone(), None));
        };
        if p.run != run
            || p.node != op.id
            || p.operation != op.op_hash
            || p.initial != base.execution
            || p.driver != driver.content
            || &p.last >= first
        {
            return Err(Error::PlanStale);
        }
        let p = self.prefix.as_mut().ok_or(Error::PlanStale)?;
        let mut prior = base.clone();
        prior.ports = std::mem::take(&mut p.ports);
        if let Some(coverage) = p.coverage.take() {
            prior.coverage = coverage;
        }
        Ok((prior, p.changes.take()))
    }

    pub fn layout(
        &self,
        driver: &TableRoot,
        unit: &UnitKey,
        (prior, previous): (Completion, Option<Changes>),
        filter: Option<&TableRoot>,
        spliced: bool,
    ) -> Result<Layout> {
        if spliced {
            let replacement =
                Replacement { prior, selected: Arc::new(Positions::assigned(self, unit)?), undo: None };
            return Ok(Layout::Expansion {
                driver: Parent::Selected(driver.clone(), Box::new(replacement)),
                transient: false,
            });
        }
        if self.parts().len() != 1 {
            return Err(Error::PlanStale);
        }
        Ok(Layout::Patch(Box::new(Patch::bind(driver, unit, self, prior.ports, previous, filter)?)))
    }

    /// The complete selection, while this is its last step.
    pub fn completes(&self) -> Option<&WorkIndex> {
        (!self.held() && !self.more()).then_some(&self.index)
    }

    /// The complete selection, of which this was the last step.
    pub fn into_index(self) -> WorkIndex {
        self.index
    }

    pub fn check(&self, receipt: &UnitReceipt) -> Result<()> {
        if self.prefix.as_ref().is_some_and(|p| p.dependencies != receipt.dependencies) {
            return Err(Error::PlanStale);
        }
        Ok(())
    }

    pub fn advance(
        self,
        run: String,
        operation: Hash,
        receipt: UnitReceipt,
        binding: (Hash, Hash),
        written: crate::writer::Written,
    ) -> Box<MapPrefix> {
        let crate::writer::Written { roots: ports, merged: coverage, changes, .. } = written;
        let consumed = self.parts().len() as u64;
        let last = self.parts.last().map_or(self.change.unit, |part| part.unit.clone());
        if let Some(mut prefix) = self.prefix {
            prefix.consumed += consumed;
            prefix.ports = ports;
            prefix.coverage = coverage;
            prefix.last = last;
            prefix.changes = changes;
            prefix.issued = true;
            return prefix;
        }
        Box::new(MapPrefix {
            index: self.index,
            consumed,
            run,
            driver: binding.0,
            node: receipt.node,
            operation,
            dependencies: receipt.dependencies,
            initial: binding.1,
            last,
            owner: self.owner,
            ports,
            coverage,
            changes,
            issued: true,
        })
    }
}
