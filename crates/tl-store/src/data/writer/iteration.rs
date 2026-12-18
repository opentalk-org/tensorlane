//! Loop checkpoints are ordinary immutable tables. Keep a bounded ring of
//! checkpoint roots on the run, inherited only by an authenticated retry.
//! The lease stays outstanding until every final export can close together.
use super::{Buffer, WriteUnit, Written};
use crate::{
    ArtifactReader, Store,
    data::literal,
    db::{Relation, encode},
    history,
    pages::{self, Tree, ordinal},
};
use arrow_array::RecordBatch;
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use std::sync::{Arc, atomic::Ordering};
use tl_catalog::TableRoot;
use tl_core::{Error, Hash, Map, Result, digest, invalid, runtime};
use tl_graph::{InputSpec, LineageId, NodeId, OpKind, OpNode, Schema};
use tl_storage::ObjectStore;
use tl_work::{Scan, UnitKey};

type Literal = (Schema, Arc<Vec<Vec<String>>>);
pub(in crate::data) struct Loop {
    key: Hash,
    outputs: Map<String, Schema>,
    constants: Map<NodeId, Literal>,
    max: Option<u32>,
    conditional: bool,
    keep: u64,
}

#[derive(Default, Serialize, Deserialize)]
struct Ring {
    sealed: u32,
    slots: Tree,
}

#[derive(Serialize, Deserialize)]
struct Snapshot {
    unit: Hash,
    iteration: u32,
    roots: Map<String, TableRoot>,
}

impl Loop {
    pub fn bind(node: &OpNode, unit: &UnitKey) -> Result<Option<Box<Self>>> {
        let OpKind::Loop { body, max_iters, stop_cond, bindings } = &node.kind else { return Ok(None) };
        if bindings.exports.keys().ne(node.outputs.keys())
            || *max_iters == Some(0)
            || (max_iters.is_none() && stop_cond.is_none())
        {
            return Err(invalid("invalid loop exports or stop criteria"));
        }
        let keep = node
            .hints
            .get("keep_checkpoints")
            .map(|n| n.parse::<u64>().map_err(runtime))
            .transpose()?
            .unwrap_or(1);
        if keep == 0 {
            return Err(invalid("expected a positive checkpoint count"));
        }
        let mut constants = Map::new();
        for op in body.nodes.values() {
            if let OpKind::Input(InputSpec::Inline(rows)) = &op.kind {
                let schema = op.outputs.get("").ok_or(Error::PlanStale)?;
                constants.insert(op.id.clone(), (schema.clone(), rows.clone()));
            }
        }
        Ok(Some(Box::new(Self {
            key: digest("loop-history", [&node.id.0, &node.op_hash, unit.key()]),
            outputs: node.outputs.clone(),
            constants,
            max: *max_iters,
            conditional: stop_cond.is_some(),
            keep,
        })))
    }
    pub fn literal(&self, id: &NodeId) -> Result<RecordBatch> {
        let (schema, rows) = self.constants.get(id).ok_or_else(|| invalid("unassigned loop literal"))?;
        literal::decode(schema, rows)
    }

    fn ring(&self, tx: &dyn crate::db::Transaction, active: &history::Run) -> Result<Ring> {
        Ok(active.loops.get(tx, &self.key)?.map(|key| pages::load(tx, &key)).transpose()?.unwrap_or_default())
    }
    pub async fn resume<S: ObjectStore + Clone + 'static>(
        &self,
        write: &WriteUnit,
        store: &Store<S>,
        current: impl Fn() -> Result<()> + Sync,
    ) -> Result<Option<(u32, Map<String, RecordBatch>)>> {
        let saved = store.read(|tx, f| {
            current()?;
            let active = write.active(tx, f)?;
            let ring = self.ring(tx, &active)?;
            if ring.sealed == 0 {
                return Ok(None);
            }
            let key = ring.slots.at(tx, (u64::from(ring.sealed) - 1) % self.keep)?;
            let saved: Snapshot = pages::load_record(tx, &key)?;
            if saved.unit != self.key
                || saved.iteration != ring.sealed
                || saved.roots.keys().ne(self.outputs.keys())
            {
                return Err(Error::PlanStale);
            }
            Ok(Some(saved))
        })?;
        let Some(saved) = saved else { return Ok(None) };
        let mut restored = Map::new();
        let mut budget = 128usize << 20;
        for (port, root) in saved.roots {
            let schema = &self.outputs[&port];
            let projection = (0..schema.len()).collect::<Vec<_>>();
            let mut frames = store.scan(Scan { root: &root.content, schema, projection: &projection });
            let mut pages = Vec::new();
            while let Some(page) = frames.try_next().await? {
                current()?;
                if !write.authorized.load(Ordering::Acquire) {
                    return Err(Error::PlanStale);
                }
                budget = budget
                    .checked_sub(page.get_array_memory_size().saturating_add(256))
                    .ok_or_else(|| invalid("loop restoration exceeds capacity"))?;
                pages.push(page);
            }
            let batch = match pages.len() {
                0 => literal::decode(schema, &[])?,
                1 => pages.pop().unwrap(),
                _ => arrow_select::concat::concat_batches(&pages[0].schema(), &pages).map_err(runtime)?,
            };
            if batch.num_rows() as u64 != root.rows {
                return Err(Error::PlanStale);
            }
            restored.insert(port, batch);
        }
        current()?;
        write.live(store)?;
        Ok(Some((saved.iteration, restored)))
    }

    pub async fn seal<S: ObjectStore>(
        &self,
        write: &WriteUnit,
        store: &Store<S>,
        iteration: u32,
        snapshot: &Map<String, RecordBatch>,
        stop: bool,
        current: impl Fn() -> Result<()> + Sync,
    ) -> Result<Option<Written>> {
        if iteration == 0
            || snapshot.keys().ne(self.outputs.keys())
            || self.max.is_some_and(|max| iteration > max || iteration == max && !stop)
            || stop && !self.conditional && self.max != Some(iteration)
        {
            return Err(invalid("invalid iteration or incomplete loop exports"));
        }
        let mut tables = Map::new();
        for (port, batch) in snapshot {
            current()?;
            if !write.authorized.load(Ordering::Acquire) {
                return Err(Error::PlanStale);
            }
            let namespace = LineageId(digest("feedback-port", [&write.output.output.node.0, port]));
            let mut buffer = Buffer::open(write, store, &namespace, &self.outputs[port])?;
            buffer.push(write, store, batch.clone(), None).await?;
            tables.insert(port.clone(), buffer.finish(write, store).await?);
        }
        store.write(|tx, f| {
            current()?;
            let mut active = write.active(tx, f)?;
            let mut ring = self.ring(tx, &active)?;
            if ring.sealed.checked_add(1) != Some(iteration) {
                return Err(invalid("noncontiguous loop checkpoint"));
            }
            let mut ports = Map::new();
            let mut roots = Map::new();
            for (port, (table, changed)) in tables {
                let (receipt, root, _) = write.record(tx, f, table, changed, None)?;
                roots.insert(port.clone(), root);
                ports.insert(port, receipt);
            }
            if stop {
                let coverage = history::coverage(u64::from(iteration), &roots)?;
                tx.put(Relation::Lease, &write.key, &(write.generation, Some(&ports)))?;
                return Ok(Some(Written { ports, roots, coverage, changes: None }));
            }
            let snapshot = Snapshot { unit: self.key.clone(), iteration, roots };
            let key = pages::save_record(tx, &encode(&snapshot)?)?;
            let slot = ordinal((u64::from(iteration) - 1) % self.keep);
            ring.slots.update(tx, Map::from([(slot, key)]))?;
            ring.sealed = iteration;
            active.loops.update(tx, Map::from([(self.key.clone(), pages::save(tx, &ring)?)]))?;
            tx.put(Relation::Run, &write.run, &active)?;
            Ok(None)
        })
    }
}
