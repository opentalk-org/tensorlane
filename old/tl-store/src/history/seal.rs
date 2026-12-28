//! Bind the writer's exact receipt to its active run before progress is
//! visible. The same transaction records the proof and acknowledged count.
use crate::{JobGrant, Store};
use tl_catalog::{Completion, Projection, TableRoot};
use tl_core::{Error, Map, Result, invalid};
use tl_db::Transaction;
use tl_graph::{OpNode, PortId};
use tl_history::{Certificate, Computed, entry_key, seal_proof};
use tl_owner::Fence;
use tl_work::{Coverage, UnitReceipt};

/// Only the final accepted unit produces a certificate.
#[derive(Debug)]
pub enum JobResult {
    Complete(Box<Completion>, Map<PortId, tl_catalog::Changes>),
    Continue(Box<tl_table::MapPrefix>),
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
        let coverage = tl_table::table_coverage(scopes, &ports)?;
        let transient = !node.persist.durable();
        self.owner
            .write(|tx, f| register(tx, f, dependencies, ports, coverage, Computed::plain(node, transient)))
    }

    /// The owner validates already received metadata under the live epoch.
    /// The callback has no store or worker I/O.
    pub fn seal_job(
        &self,
        node: &OpNode,
        grant: JobGrant,
        // Indexes the whole scope's result under its `ExecutionPlan::value_key`.
        value: Option<tl_core::Hash>,
        accept: impl FnOnce(u64) -> Result<UnitReceipt>,
    ) -> Result<JobResult> {
        self.seal_job_persisted(node, grant, value, |epoch| Ok((accept(epoch)?, None)))
    }

    /// Seal a job with optional worker-reported dynamic `PersistMode` (e.g.
    /// cold-start `Auto` pilot drop to `Ephemeral`), enforcing three-way
    /// agreement across grant authorization, writer state, and worker event.
    pub fn seal_job_persisted(
        &self,
        node: &OpNode,
        mut grant: JobGrant,
        value: Option<tl_core::Hash>,
        accept: impl FnOnce(u64) -> Result<(UnitReceipt, Option<tl_graph::PersistMode>)>,
    ) -> Result<JobResult> {
        self.owner.write(|tx, f| {
            let mut active = tl_owner::active_run(tx, f, &grant.run)?;
            let (receipt, persisted) = accept(f.epoch())?;
            if !grant.matches(self.owner.payloads(), node, &receipt) {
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
            let refreshed = grant.refreshed.take();
            let replaces = grant.replaces.take();
            let sources = std::mem::take(&mut grant.sources);
            let auto_droppable = grant.auto_droppable;
            let written = grant.accept(&receipt.ports, &receipt.coverage)?;
            let dropped = persisted == Some(tl_graph::PersistMode::Ephemeral);
            match (written.transient, node.persist, dropped) {
                (true, tl_graph::PersistMode::Ephemeral, _) => {}
                (true, tl_graph::PersistMode::Auto, true) if auto_droppable => {}
                (true, _, _) => return Err(invalid("unauthorized transient output")),
                (false, _, true) => return Err(invalid("persistence event disagrees with durable output")),
                (false, tl_graph::PersistMode::Ephemeral, _) => {
                    return Err(invalid("ephemeral output cannot be durable"));
                }
                (false, _, false) => {}
            }
            let transient = written.transient || !node.persist.durable();
            let single_patch = step.is_some() && written.merged.is_none();
            let mut patched = None;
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
                        *written,
                    )));
                }
                patched = Some((binding.1, Some(step.into_index())));
            }
            let mut coverage = written.merged.unwrap_or(receipt.coverage);
            let ports = written.roots;
            let changed = written.changes;
            // A change's previous and current roots describe one port. Key it
            // by that port. Several ports share no single change, so their
            // consumers propagate from the complete roots instead.
            let changed = match ports.keys().collect::<Vec<_>>().as_slice() {
                [only] => changed.map(|delta| ((*only).clone(), delta)),
                _ => None,
            };
            if single_patch && rows != ports[""].rows {
                coverage = tl_table::table_coverage(ports[""].rows, &ports)?;
            }
            let original = if let Some((deps, base)) = refresh {
                if deps != receipt.dependencies {
                    return Err(Error::PlanStale);
                }
                base.overlay(node, &ports, &mut coverage)?
            } else {
                written.original.map(tl_history::Original::Aligned)
            };
            if let Some((_, expected)) = parent
                && expected.as_ref() != Some(&receipt.dependencies)
            {
                return Err(Error::PlanStale);
            }
            let replaced = match replaces.filter(|_| original.is_none() && !transient) {
                Some((before, whole)) => {
                    let saved = Certificate::by_execution(tx, f, &node.id, &before)?;
                    let equal = saved.proof.ports == ports && saved.proof.coverage == coverage;
                    let first = whole && !equal && saved.proof.dependencies == receipt.dependencies;
                    saved.replaced().cloned().or_else(|| first.then_some(before))
                }
                None => None,
            };
            let computed = Computed { node, original, replaced, sources, transient };
            let proof = register(tx, f, &receipt.dependencies, ports, coverage, computed)?;
            // Only a complete, fresh scope is a reusable value: never a patch,
            // an override or a temporary result.
            if let Some(key) = value
                && !single_patch
                && !proof.overrides
                && !transient
            {
                super::value::record(tx, &active.head.authorization, &key, &node.id, &proof.execution)?;
            }
            let changes: Map<_, _> = changed.into_iter().collect();
            if let Some(before) = refreshed
                && !changes.is_empty()
            {
                patched = Some((before, None));
            }
            if let Some(key) = &active.selection {
                if transient && node.persist == tl_graph::PersistMode::Auto {
                    let mut selected: tl_owner::RunSelection = tl_owner::load_record(tx, key)?;
                    if selected.auto_drops.insert(node.id.clone(), node.op_hash.clone()).as_deref()
                        != Some(node.op_hash.as_str())
                    {
                        active.selection = Some(tl_owner::save_record(tx, &tl_db::encode(&selected)?)?);
                    }
                }
                let receipts = if transient { &mut active.temporary } else { &mut active.accepted };
                receipts.update(tx, Map::from([(entry_key(&node.id), proof.execution.clone())]))?;
                // A linked retry selects this result's readers from it.
                if let Some((before, mask)) = patched {
                    let saved = tl_catalog::Patched { before, mask, changes: changes.clone() };
                    let key = tl_owner::save_record(tx, &tl_db::encode(&saved)?)?;
                    active.patched.update(tx, Map::from([(entry_key(&node.id), key)]))?;
                }
            }
            active.completed(tx, rows, true)?;
            Ok(JobResult::Complete(Box::new(proof), changes))
        })
    }
}

pub(super) fn register(
    tx: &dyn Transaction,
    f: &Fence,
    dependencies: &str,
    ports: Map<PortId, TableRoot>,
    coverage: Coverage,
    computed: Computed<'_>,
) -> Result<Completion> {
    let node = computed.node;
    if let tl_graph::OpKind::Input(tl_graph::InputSpec::Inline(_)) = &node.kind {
        let root = TableRoot::literal(node)?;
        if root.content != dependencies || root.rows != coverage.scopes || ports.get("") != Some(&root) {
            return Err(invalid("invalid literal source coverage"));
        }
    }
    let proof = seal_proof(tx, f, &node.id, dependencies, ports, coverage, Some(computed))?;
    if !proof.matches(node) {
        return Err(invalid("output coverage does not match operation"));
    }
    // Register index demand with the first real result. A read-only
    // preview must never alter how future edits are indexed.
    for (source, columns) in Projection::groupings(node).into_iter().flatten() {
        let port =
            node.inputs.values().find(|r| r.node == *source).and_then(|r| r.port.as_deref()).unwrap_or("");
        tl_table::register_groups(tx, source, columns, Projection::port_fields(node, source, port))?;
    }
    if let Some(row) = node.inputs.get(node.selection_slot().unwrap_or("row")) {
        let port = row.port.as_deref().unwrap_or("");
        tl_table::register_fields(tx, &row.node, Projection::port_fields(node, &row.node, port))?;
    }
    Ok(proof)
}
