//! An accepted prefix is private to one run and cannot certify a table.
//! The store alone advances it after the corresponding grant is consumed.
use super::Writers;
use crate::Store;
use std::sync::Arc;
use tl_catalog::{Changes, Completion, TableRoot};
use tl_core::{Error, Hash, Result};
use tl_graph::OpNode;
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
    root: TableRoot,
    pub(super) changes: Option<Changes>,
}

pub struct MapStep {
    index: WorkIndex,
    change: ChangedUnit,
    prefix: Option<Box<MapPrefix>>,
    owner: Writers,
}

impl<S> Store<S> {
    pub fn map_step(&self, index: &WorkIndex, previous: Option<Box<MapPrefix>>) -> Result<MapStep> {
        if let Some(p) = &previous
            && (p.index != *index || !Arc::ptr_eq(&p.owner, &self.writers))
        {
            return Err(Error::PlanStale);
        }
        let offset = previous.as_ref().map_or(0, |p| p.consumed);
        let change = self.changes(index, offset, 1)?.pop().ok_or(Error::PlanStale)?;
        Ok(MapStep { index: index.clone(), change, prefix: previous, owner: self.writers.clone() })
    }
}

impl MapStep {
    pub fn change(&self) -> &ChangedUnit {
        &self.change
    }

    pub(super) fn continuation(&self) -> bool {
        self.prefix.is_some()
    }

    pub(super) fn multiple(&self) -> bool {
        self.index.units > 1
    }

    pub(crate) fn more(&self) -> bool {
        self.prefix.as_ref().map_or(0, |p| p.consumed) + 1 < self.index.units
    }

    pub(super) fn resume(
        &mut self,
        owner: &Writers,
        run: &str,
        op: &OpNode,
        base: &Completion,
        driver: &TableRoot,
        epoch: u64,
    ) -> Result<(TableRoot, Option<Changes>)> {
        let initial = base.ports.get("").ok_or(Error::PlanStale)?;
        if self.index.generation != epoch || !Arc::ptr_eq(owner, &self.owner) {
            return Err(Error::PlanStale);
        }
        let Some(p) = &mut self.prefix else {
            if !base.matches(op) || base.checked_epoch != epoch || !base.available.contains("") {
                return Err(Error::PlanStale);
            }
            return Ok((initial.clone(), None));
        };
        if p.run != run
            || p.node != op.id
            || p.operation != op.op_hash
            || p.initial != initial.content
            || p.driver != driver.content
            || p.last >= self.change.unit
        {
            return Err(Error::PlanStale);
        }
        Ok((p.root.clone(), p.changes.take()))
    }

    pub(crate) fn check(&self, receipt: &UnitReceipt) -> Result<()> {
        if self.prefix.as_ref().is_some_and(|p| p.dependencies != receipt.dependencies) {
            return Err(Error::PlanStale);
        }
        Ok(())
    }

    pub(crate) fn advance(
        self,
        run: String,
        operation: Hash,
        receipt: UnitReceipt,
        binding: (Hash, Hash),
        root: TableRoot,
        changes: Option<Changes>,
    ) -> Box<MapPrefix> {
        if let Some(mut prefix) = self.prefix {
            prefix.consumed += 1;
            prefix.root = root;
            prefix.last = self.change.unit;
            prefix.changes = changes;
            return prefix;
        }
        Box::new(MapPrefix {
            index: self.index,
            consumed: 1,
            run,
            driver: binding.0,
            node: receipt.node,
            operation,
            dependencies: receipt.dependencies,
            initial: binding.1,
            last: self.change.unit,
            owner: self.owner,
            root,
            changes,
        })
    }
}
