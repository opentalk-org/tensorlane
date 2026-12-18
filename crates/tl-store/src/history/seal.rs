//! Bind the writer's exact receipt to its active run before progress is
//! visible. The same transaction records the proof and acknowledged count.
use super::{proofs, publication};
use crate::{JobGrant, Store, db::Transaction, owner::Fence};
use tl_catalog::{Completion, Projection, TableRoot};
use tl_core::{Error, Map, Result, invalid};
use tl_graph::{OpNode, PortId};
use tl_work::{Coverage, UnitReceipt};

/// Only the final accepted unit produces a certificate.
#[derive(Debug)]
pub enum JobResult {
    Complete(Box<Completion>, Map<PortId, tl_catalog::Changes>),
    Continue(Box<crate::MapPrefix>),
}

impl<S> Store<S> {
    /// Seal dense roots supplied directly by the owner.
    pub fn seal(
        &self,
        node: &OpNode,
        dependencies: &str,
        ports: Map<PortId, TableRoot>,
        scopes: u64,
    ) -> Result<Completion> {
        let coverage = proofs::coverage(scopes, &ports)?;
        self.write(|tx, f| register(tx, f, node, dependencies, ports, coverage, None))
    }

    /// The owner validates already received metadata under the live epoch.
    /// The callback has no store or worker I/O.
    pub fn seal_job(
        &self,
        node: &OpNode,
        mut grant: JobGrant,
        accept: impl FnOnce(u64) -> Result<UnitReceipt>,
    ) -> Result<JobResult> {
        self.write(|tx, f| {
            let mut active = publication::active(tx, f, &grant.run)?;
            let receipt = accept(f.epoch)?;
            if !grant.matches(self, node, &receipt) {
                return Err(Error::PlanStale);
            }
            let rows = receipt
                .ports
                .values()
                .try_fold(0u64, |sum, p| sum.checked_add(p.rows))
                .ok_or(Error::PlanStale)?;
            let parent = grant.parent.take();
            let step = grant.step.take();
            let refresh = grant.refresh.take();
            let (mut ports, changed) = grant.accept(&receipt.ports, &receipt.coverage)?;
            let mut coverage = receipt.coverage.clone();
            if let Some((step, binding)) = step {
                step.check(&receipt)?;
                if step.more() {
                    let run = active.git.run_id.clone();
                    active.completed(tx, rows, false)?;
                    return Ok(JobResult::Continue(step.advance(
                        run,
                        node.op_hash.clone(),
                        receipt,
                        binding,
                        ports.remove("").ok_or(Error::PlanStale)?,
                        changed,
                    )));
                }
                // Selected work seals the merged table including untouched rows.
                let total = ports[""].rows;
                if rows != total {
                    coverage = proofs::coverage(total, &ports)?;
                }
            }
            let mut original = None;
            if let Some((deps, base)) = refresh {
                if deps != receipt.dependencies {
                    return Err(Error::PlanStale);
                }
                coverage = proofs::coverage(ports[""].rows, &ports)?;
                original = (ports[""] != base).then_some(base);
            }
            if let Some((_, expected)) = parent
                && expected.as_ref() != Some(&receipt.dependencies)
            {
                return Err(Error::PlanStale);
            }
            let proof = register(tx, f, node, &receipt.dependencies, ports, coverage, original)?;
            let changes = changed.into_iter().map(|delta| (String::new(), delta)).collect();
            if active.selection.is_some() {
                let receipts = if node.persist == tl_graph::PersistMode::Ephemeral {
                    &mut active.temporary
                } else {
                    &mut active.accepted
                };
                receipts.update(tx, Map::from([(super::index(&node.id), proof.execution.clone())]))?;
            }
            active.completed(tx, rows, true)?;
            Ok(JobResult::Complete(Box::new(proof), changes))
        })
    }
}

fn register(
    tx: &dyn Transaction,
    f: &Fence,
    node: &OpNode,
    dependencies: &str,
    ports: Map<PortId, TableRoot>,
    coverage: Coverage,
    original: Option<TableRoot>,
) -> Result<Completion> {
    if let tl_graph::OpKind::Input(tl_graph::InputSpec::Inline(rows)) = &node.kind {
        let root = TableRoot::inline(&node.id, rows.len() as u64);
        if root.content != dependencies || root.rows != coverage.scopes || ports.get("") != Some(&root) {
            return Err(invalid("invalid literal source coverage"));
        }
    }
    let proof = proofs::seal(tx, f, &node.id, dependencies, ports, coverage, Some((node, original)))?;
    if !proof.matches(node) {
        return Err(invalid("output coverage does not match operation"));
    }
    // Register index demand with the first real result. A read-only
    // preview must never alter how future edits are indexed.
    if let Some((source, columns)) = Projection::grouping(node) {
        super::groups::register(tx, source, columns, Projection::fields(node, source))?;
    }
    if let Some(row) = node.inputs.get(node.selection_slot().unwrap_or("row")) {
        super::groups::register_fields(tx, &row.node, Projection::fields(node, &row.node))?;
    }
    Ok(proof)
}
