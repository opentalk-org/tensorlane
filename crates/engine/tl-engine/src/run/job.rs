//! What a stage gets: its inputs, its units and the calls that it can leave out.
use std::ops::Range;
use std::sync::Arc;

use tl_core::{Hash, Map, Result, digest, invalid};
use tl_graph::{InputSpec, NodeId, OpKind, OpNode, PersistMode};
use tl_types::{
    AutoDropRecord, MaskSpec, RowFilter, SliceAction, StageWork, TableHandle, TargetKey, WorkKind, WorkVolume,
};

use super::Run;
use super::follow::align::pick;
use super::follow::origins::answer;
use super::refresh::original;
use super::stage::{Mode, StageTask};
use super::units::{Assignment, Job, driver, follows, sources, split};
use crate::plan::{Prepared, SCOPE, port};
use crate::rows::read_bytes;
use crate::seams::UnitInput;

/// An actor state is one line of its journal.
fn last_state(journal: &[u8]) -> Option<Vec<u8>> {
    journal.split(|byte| *byte == b'\n').rfind(|line| !line.is_empty()).map(<[u8]>::to_vec)
}

impl Run {
    /// A table that a stage can read now.
    pub(super) fn table(&self, target: &TargetKey) -> Option<UnitInput> {
        let resolved = self.prepared.plan.resolved().nodes.get(&target.node)?;
        let output = port(target);
        let known = &resolved.tables.get(&output)?.schema;
        let origins = self.prepared.head.commit.origin_table.clone();
        let input = |root, schema, origins, persist| UnitInput {
            schema,
            root,
            rows: None,
            origins,
            persist,
            labels: None,
            picked: None,
        };
        if let Some((root, schema, origins)) = self.prepared.given.pinned.get(&target.node) {
            return Some(input(root.clone(), schema.clone(), origins.clone(), PersistMode::Stored));
        }
        if let Some(root) = self.prepared.given.sources.get(&target.node) {
            return Some(input(root.clone(), known.clone(), origins, PersistMode::Stored));
        }
        if !self.sealed(&target.node) {
            return None;
        }
        let root = self.results.get(&target.node)?.result.tables.get(&output)?;
        let node = self.prepared.plan.graph().nodes.get(&target.node);
        let persist = node.map_or(PersistMode::Stored, |node| node.persist);
        Some(input(root.clone(), known.clone(), origins, persist))
    }

    pub(super) fn handle(&self, target: &TargetKey) -> Option<&TableHandle> {
        self.prepared.plan.resolved().nodes.get(&target.node)?.tables.get(&port(target))?.root.as_ref()
    }

    /// Everything about a stage. `streamed` is an input whose rows it got while they were computed.
    pub(super) fn task(&self, index: usize, streamed: Option<&NodeId>) -> Result<StageTask> {
        let plan = &self.prepared.plan;
        let mut work = plan.assignment_stage(index)?;
        let id = work.node_id.clone();
        let op = plan.graph().nodes[&id].clone();
        let resolved = plan.resolved().nodes[&id].clone();
        let parent = driver(&op).and_then(|target| self.handle(&target).cloned());
        let calls = parent.as_ref().map_or(0, |parent| parent.rows);
        let mode = self.mode(index, &op, &mut work)?;
        bind(&mut work, &op, calls);
        let rows = op.inputs.iter().filter_map(|(slot, input)| {
            Some((slot.clone(), self.handle(&TargetKey::from(input.target()))?.rows))
        });
        let rows = rows.collect();
        let key = plan.unit_key(index)?.map_or_else(|| resolved.snapshot_hash.clone(), |key| key.0);
        let splits = split(&op, &work, calls);
        let mut job = self.job(index, work, key, splits, streamed)?;
        // The table lists the blocks of its units where they are. Rows that replace some of an earlier result
        // are merged with it, so that only their blobs and stored values stay.
        let blobs = op.outputs.values().flatten().any(|field| field.ty.contains_blob());
        let whole = matches!(mode, Mode::Whole { .. });
        if !whole && !blobs && job.assignment.work.value_policy.is_none() {
            job.assignment.scope.clone_from(&self.staging);
        }
        let journal = self.journal(&op)?;
        let scope = if op.persist.durable() { SCOPE.to_owned() } else { self.staging.clone() };
        let named = self.repeatable(index) && plan.unit_key(index)?.is_some();
        // Not the key itself, which differs between a run and its retry.
        let version = named.then(|| resolved.snapshot_hash.clone());
        let earlier = self.request.retry.as_ref().and_then(|retry| retry.unkept.get(&id));
        let earlier = earlier.filter(|(op_hash, _)| *op_hash == op.op_hash).map(|(_, unkept)| unkept.clone());
        Ok(StageTask {
            index,
            job,
            mode,
            resolved,
            parent,
            rows,
            scope,
            journal,
            questions: self.questions(&op)?,
            filters: self.filters(&op)?,
            before: self.before.clone(),
            version,
            earlier,
            delivered: None,
            kept: Map::new(),
        })
    }

    /// The units of a stage that computes its rows anew.
    pub(super) fn job(
        &self,
        index: usize,
        mut work: StageWork,
        key: Hash,
        splits: Vec<Range<u64>>,
        streamed: Option<&NodeId>,
    ) -> Result<Job> {
        let op = Arc::new(self.operation(index).clone());
        let durable = op.persist.durable();
        if !durable {
            // What nobody keeps cannot be found again either.
            work.value_policy = None;
        }
        let mut inputs = Map::new();
        for target in sources(&op).into_iter().filter(|target| Some(&target.node) != streamed) {
            let table = self.table(&target);
            inputs.insert(target, table.ok_or_else(|| invalid("a stage started without its inputs"))?);
        }
        let file_version = match &op.kind {
            OpKind::Input(InputSpec::External { uri, .. }) => {
                self.prepared.plan.read_set().external_etags.get(uri).cloned()
            }
            _ => None,
        };
        let declared = op.secret_names();
        let secrets = self.secrets.iter().filter(|(name, _)| declared.contains(name.as_str()));
        let secrets = secrets.map(|(name, grant)| (name.clone(), grant.clone())).collect();
        let emitted = follows(&op).then(|| self.emitted(&op));
        Ok(Job {
            engine: self.engine.clone(),
            secrets: Arc::new(secrets),
            run_id: self.id.clone(),
            stage: format!("{index}"),
            key,
            // Units write even what goes with the run: the next stage reads their rows after they are gone.
            persist: if durable { op.persist } else { PersistMode::Auto },
            selected: None,
            assignment: Assignment {
                splits,
                operation: op,
                work,
                scope: if durable { SCOPE.to_owned() } else { self.staging.clone() },
                inputs,
                picks: Map::new(),
                file_version,
                actor_state: None,
                emitted,
            },
            stop: self.stop.clone(),
        })
    }

    /// The table with the states of the actor that a call continues.
    fn journal(&self, op: &OpNode) -> Result<Option<tl_types::TableRoot>> {
        let mut parents = op.inputs.iter().filter(|(slot, _)| tl_graph::is_actor_slot(slot));
        let Some((_, input)) = parents.next().filter(|_| !op.actors.is_empty()) else { return Ok(None) };
        if parents.next().is_some() {
            return Err(invalid("a call can continue one actor only"));
        }
        let mut node = input.node.clone();
        if self.prepared.plan.loop_run(&node).is_some() {
            let actors = self.prepared.plan.loop_actors(&node)?;
            let own = op.actors.first().and_then(|actor| actors.get(actor)).cloned();
            node = own.ok_or_else(|| invalid("a loop does not know the actor that continues after it"))?;
        }
        Ok(self.results.get(&node).and_then(|node| node.result.journal.clone()))
    }

    fn mode(&self, index: usize, op: &OpNode, work: &mut StageWork) -> Result<Mode> {
        let plan = &self.prepared.plan;
        // Units compute all of the rows that they get.
        work.mask = MaskSpec::None;
        let filter = std::mem::take(&mut work.row_filter);
        let earlier = self.results.get(&op.id);
        if let Some((saved, omitted)) = self.saved(&op.id)? {
            if matches!(filter, RowFilter::Map(_)) {
                work.row_filter = filter;
            }
            return Ok(Mode::Missing { saved: Box::new(saved.clone()), omitted });
        }
        match &plan.stages()[index].mask {
            // What the planner knows about changed rows is what the versions of the inputs tell too. A result
            // that does not fit them is computed as a whole.
            MaskSpec::None | MaskSpec::Pages(_) => Ok(match self.patch(index) {
                Some((base, calls, stay)) => Mode::Moved { base: Box::new(base.clone()), calls, stay },
                None => Mode::Whole { original: None },
            }),
            MaskSpec::PushdownSql(actions) => {
                let same = &plan.resolved().nodes[&op.id].snapshot_hash;
                let earlier =
                    earlier.filter(|node| node.result.proof.dependencies == *same && node.is_stored());
                let Some(earlier) = earlier else { return Ok(Mode::Whole { original: None }) };
                let whole = |action: &SliceAction| matches!(action, SliceAction::Whole { undo: false });
                if plan.whole_call(index) || actions.last().is_some_and(whole) {
                    let original = original(&self.engine.stores().tables(), earlier)?;
                    return Ok(Mode::Whole { original: Some(Box::new(original)) });
                }
                Ok(Mode::Slices { base: Box::new(earlier.clone()), actions: actions.clone() })
            }
        }
    }
}

impl StageTask {
    /// Read what the units have to know besides their inputs: the state that an actor call continues, where
    /// rows come from, and which of them belong together.
    pub(super) async fn prepare(&mut self) -> Result<()> {
        let questions = std::mem::take(&mut self.questions);
        answer(&self.job.engine, &self.before, questions, &mut self.job.assignment).await?;
        pick(&mut self.job, &self.before, std::mem::take(&mut self.filters)).await?;
        if let Some(root) = &self.journal {
            let journal = read_bytes(&self.job.engine.stores().tables(), root).await?;
            self.job.assignment.actor_state = last_state(&journal);
        }
        Ok(())
    }
}

/// Name the unit of a stage that workers take as a whole.
fn bind(work: &mut StageWork, op: &OpNode, calls: u64) {
    let rows = match (&work.work, &work.volume) {
        (WorkKind::Loop, _) => 1,
        (WorkKind::Blocks(_), WorkVolume::Exact { rows_upper_bound, .. }) => (*rows_upper_bound).max(calls),
        _ => return,
    };
    let key = match &work.work {
        WorkKind::Blocks(roots) => digest("blocks-v1", roots),
        _ => digest("until-v1", [&op.id.0]),
    };
    work.work = WorkKind::Chunk { key, rows };
    work.volume = WorkVolume::Exact { chunks: 1, rows_upper_bound: rows };
}

impl Prepared {
    /// Results that this plan computes and does not keep.
    pub(super) fn auto_drops(&self, pricing: &tl_plan::Pricing) -> Vec<AutoDropRecord> {
        let drops = self.plan.report().auto_drops.iter();
        let ports = drops.flat_map(|(id, op_hash)| {
            let ports = self.plan.graph().nodes.get(id).into_iter().flat_map(|node| node.outputs.keys());
            ports.map(move |port| AutoDropRecord {
                node: id.clone(),
                op_hash: op_hash.clone(),
                port: port.clone(),
                reason: "computing it again costs less than keeping it".into(),
                estimated_bytes: pricing.history.get(op_hash).map_or(0, |cost| cost.sample.bytes),
            })
        });
        ports.collect()
    }
}
