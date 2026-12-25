//! The earlier result and input of a call whose groups or windows are compared.
use crate::assignment::*;
use tl_catalog::{Completion, Projection};
use tl_graph::OutputDelivery;
use tl_history::Certificate;
use tl_stream::{ChangedScopes, EarlierColumn, EarlierOutput, ScopePlan};
use tl_table::Table;

/// Beyond this many groups or windows the call runs over everything again.
const SCOPES: u64 = 65_536;

impl<S> JobAccess<S> {
    /// Offer the worker the result and the input of `prior`, so it can keep
    /// every group or window that reads the same rows. Returns false if that
    /// input is unknown or gone, or if anything but its rows changed.
    pub fn compare_scopes(&mut self, node: &OpNode, prior: &Completion) -> Result<bool> {
        current(&self.state)?;
        if self.resuming_rows() || self.write.output.output.node != node.id {
            return Err(Error::PlanStale);
        }
        let plan = self.store.read(|tx, f| self.earlier(tx, f, node, prior))?;
        self.recovery.scopes = plan.map(Box::new);
        Ok(self.recovery.scopes.is_some())
    }

    fn earlier(
        &self,
        tx: &dyn tl_db::Transaction,
        f: &tl_owner::Fence,
        node: &OpNode,
        prior: &Completion,
    ) -> Result<Option<ScopePlan>> {
        let tl_graph::OpKind::Compute { call, .. } = &node.kind else { return Err(Error::PlanStale) };
        if !node.keeps_scopes() || prior.overrides || prior.coverage.scopes > SCOPES {
            return Ok(None);
        }
        let saved = Certificate::by_execution(tx, f, &node.id, &prior.execution)?;
        if saved.proof.ports != prior.ports || saved.executed_by(&node.op_hash).is_err() {
            return Ok(None);
        }
        let collected = call.collected();
        // A domain's own slot has the same table as its columns.
        let column = |slot: &SlotKey| collected.get(slot).and_then(|columns| columns.first()).cloned();
        let mut before = Map::<SlotKey, Table>::new();
        for (domain, slot) in collected.iter().flat_map(|(d, slots)| slots.iter().map(move |s| (*d, s))) {
            let Some(id) = saved.sources().get(slot) else { return Ok(None) };
            let table = match Table::open(tx, id) {
                Err(Error::VersionGone(_)) => return Ok(None),
                table => table?,
            };
            // A value gathered from an ancestor has its own order and length.
            let first = column(domain).and_then(|slot| before.get(&slot));
            if first.is_some_and(|t| t.root.domain != table.root.domain || t.root.rows != table.root.rows) {
                return Ok(None);
            }
            before.insert(slot.clone(), table);
        }
        // Constants and side inputs count for every scope. They are the same
        // only if the earlier rows beside the current ones prove `prior`.
        let dependencies = Projection::fingerprint(
            &node.id,
            Projection::ordered_domains(node),
            Projection::slots(node),
            |slot, _, _| {
                let earlier = before.get(slot).or_else(|| before.get(&column(&slot.to_owned())?));
                let root = earlier.map(|table| &table.root).or_else(|| Some(&self.slots.get(slot)?.root))?;
                Some(Projection { snapshot: &root.content, root: Some(root), ready: None })
            },
            None,
        )?;
        if dependencies != prior.dependencies {
            return Ok(None);
        }
        // The worker checks the decoded size. Refuse here what cannot fit, or
        // is no longer stored, before anything is read.
        let mut left = ScopePlan::INPUT_BYTES as u64;
        let mut inputs = Map::new();
        for (slot, table) in before {
            let column = node.inputs.get(&slot).and_then(|input| input.column).ok_or(Error::PlanStale)?;
            let Some(bytes) = table.stored_bytes(tx, column, left)? else { return Ok(None) };
            left -= bytes;
            inputs.insert(slot, EarlierColumn { root: table.root, schema: table.schema, column });
        }
        let mut ports = Map::new();
        let mut left = ScopePlan::RESULT_BYTES as u64;
        for (port, root) in &prior.ports {
            if root.blocks > ScopePlan::RESULT_PAGES as u64 {
                return Ok(None);
            }
            let table = Table::open(tx, &root.content)?;
            for column in 0..table.schema.len() {
                let Some(bytes) = table.stored_bytes(tx, column, left)? else { return Ok(None) };
                left -= bytes;
            }
            let ends = match call.output {
                OutputDelivery::Single => None,
                _ => Some(tl_history::parent_ends(tx, &saved, port)?.ok_or(Error::PlanStale)?),
            };
            let schema = node.outputs.get(port).ok_or(Error::PlanStale)?.clone();
            ports.insert(port.clone(), EarlierOutput { root: root.clone(), schema, ends });
        }
        Ok(Some(ScopePlan { ports, changed: ChangedScopes::Compare(inputs) }))
    }
}
