//! What a stage gets: its inputs, its units and the calls that it can leave out.
use std::ops::Range;
use std::sync::Arc;

use tl_core::{Hash, Map, Result, digest, invalid};
use tl_graph::{InputSpec, NodeId, OpKind, OpNode, PersistMode};
use tl_types::{
    AutoDropRecord, MaskSpec, NodeResult, NodeState, RowFilter, SliceAction, StageWork, TableHandle,
    TargetKey, WorkKind, WorkVolume,
};

use super::Run;
use super::follow::align::pick;
use super::follow::origins::answer;
use super::loops::LOOP_STEP;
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

/// What a stage does with an earlier result of its operation.
enum Reuse<'a> {
    /// Complete the rows that a failed run saved. Those in the map stay open.
    Saved(&'a NodeState, Map<u64, String>),
    /// No statement selects rows. The versions of the inputs tell which of them changed.
    Unselected,
    /// There is none that fits the inputs.
    Nothing,
    /// Compute all rows anew, and remember the earlier ones.
    Replaced(&'a NodeState),
    /// Change only the rows that these actions select.
    Selected(&'a NodeState, &'a [SliceAction]),
}

impl Reuse<'_> {
    /// Whether a stage only brings rows back. The store has all of them, so it needs no row of its inputs, and the
    /// plan leaves temporary ones uncomputed.
    fn restores(&self) -> bool {
        matches!(self, Self::Selected(_, actions) if actions.iter().all(SliceAction::undo))
    }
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

    /// `Reuse::restores` for callers that do not need the decision itself.
    pub(super) fn restores(&self, index: usize) -> bool {
        self.reuse(index).is_ok_and(|reuse| reuse.restores())
    }

    /// The one decision about earlier rows, for the start of a stage as well as for what it then does.
    fn reuse(&self, index: usize) -> Result<Reuse<'_>> {
        let plan = &self.prepared.plan;
        let stage = &plan.stages()[index];
        if let Some((saved, omitted)) = self.saved(&stage.node_id)? {
            return Ok(Reuse::Saved(saved, omitted));
        }
        let MaskSpec::PushdownSql(actions) = &stage.mask else { return Ok(Reuse::Unselected) };
        let same = &plan.resolved().nodes[&stage.node_id].snapshot_hash;
        let fits = |node: &&NodeState| node.result.proof.dependencies == *same && node.is_stored();
        let Some(earlier) = self.results.get(&stage.node_id).filter(fits) else { return Ok(Reuse::Nothing) };
        let outdated = |original: &NodeResult| original.proof.dependencies != *same;
        if actions.iter().any(SliceAction::undo) && earlier.original.as_deref().is_some_and(outdated) {
            // Rows from before an edit would come back under the proof of the new inputs.
            return Ok(Reuse::Nothing);
        }
        let whole = matches!(actions.last(), Some(SliceAction::Whole { undo: false }));
        Ok(match whole || plan.whole_call(index) {
            true => Reuse::Replaced(earlier),
            false => Reuse::Selected(earlier, actions),
        })
    }

    /// Whether everything that a stage reads is there.
    pub(super) fn supplied(&self, index: usize) -> bool {
        let restores = self.restores(index);
        let there =
            |target: &TargetKey| self.table(target).is_some() || restores && self.sealed(&target.node);
        sources(self.operation(index)).iter().all(there)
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
        let reuse = self.reuse(index)?;
        let restores = reuse.restores();
        let mut mode = self.mode(index, reuse, &mut work)?;
        let groups = self.earlier_groups(index);
        if let (Some(_), Mode::Whole { original }) = (&groups, &mut mode) {
            // Groups that stay can come from a REFRESH, which an UNREFRESH still has to find. It computes them again,
            // so the rows from before belong to no inputs anymore, and nothing holds them.
            *original = self.results[&id].original.as_ref().map(|before| {
                let mut proof = before.proof.clone();
                proof.dependencies = digest("outdated-v1", [&proof.dependencies]);
                proof.execution = digest("outdated-v1", [&proof.execution]);
                Box::new(NodeResult { proof, ..NodeResult::default() })
            });
        }
        bind(&mut work, &op, calls);
        let rows = op.inputs.iter().filter_map(|(slot, input)| {
            Some((slot.clone(), self.handle(&TargetKey::from(input.target()))?.rows))
        });
        let rows = rows.collect();
        let key = plan.unit_key(index)?.map_or_else(|| resolved.snapshot_hash.clone(), |key| key.0);
        let splits = split(&op, &work, calls);
        let mut job = self.job(index, work, key, splits, streamed, restores)?;
        job.assignment.earlier = groups;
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
            // Without any call, nobody asks about the inputs.
            questions: if restores { Vec::new() } else { self.questions(&op)? },
            filters: if restores { Vec::new() } else { self.filters(&op)? },
            before: self.before.clone(),
            version,
            earlier,
            delivered: None,
            kept: Map::new(),
        })
    }

    /// The units of a stage that computes its rows anew. One that only `restores` rows can lack its inputs.
    pub(super) fn job(
        &self,
        index: usize,
        mut work: StageWork,
        key: Hash,
        splits: Vec<Range<u64>>,
        streamed: Option<&NodeId>,
        restores: bool,
    ) -> Result<Job> {
        let mut op = self.operation(index).clone();
        if let Some(step) = self.loop_step(&op)? {
            op.hints.insert(LOOP_STEP.into(), step);
        }
        let op = Arc::new(op);
        let durable = op.persist.durable();
        if !durable {
            // What nobody keeps cannot be found again either.
            work.value_policy = None;
        }
        let mut inputs = Map::new();
        for target in sources(&op).into_iter().filter(|target| Some(&target.node) != streamed) {
            match self.table(&target) {
                Some(table) => drop(inputs.insert(target, table)),
                None if restores => {}
                None => return Err(invalid("a stage started without its inputs")),
            }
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
                earlier: None,
            },
            stop: self.stop.clone(),
            live: self.live.clone(),
            limit: self.limit.clone(),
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

    fn mode(&self, index: usize, reuse: Reuse<'_>, work: &mut StageWork) -> Result<Mode> {
        // Units compute all of the rows that they get.
        work.mask = MaskSpec::None;
        let filter = std::mem::take(&mut work.row_filter);
        Ok(match reuse {
            Reuse::Saved(saved, omitted) => {
                if matches!(filter, RowFilter::Map(_)) {
                    work.row_filter = filter;
                }
                Mode::Missing { saved: Box::new(saved.clone()), omitted }
            }
            // What the planner knows about changed rows is what the versions of the inputs tell too. A result
            // that does not fit them is computed as a whole.
            Reuse::Unselected => match self.patch(index) {
                Some((base, calls, stay)) => Mode::Moved { base: Box::new(base.clone()), calls, stay },
                None => Mode::Whole { original: None },
            },
            Reuse::Nothing => Mode::Whole { original: None },
            Reuse::Replaced(earlier) => {
                let original = original(&self.engine.stores().tables(), earlier)?;
                Mode::Whole { original: Some(Box::new(original)) }
            }
            Reuse::Selected(earlier, actions) => {
                Mode::Slices { base: Box::new(earlier.clone()), actions: actions.to_vec() }
            }
        })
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
    pub(super) fn auto_drops(&self) -> Vec<AutoDropRecord> {
        let drops = self.plan.report().auto_drops.iter();
        let ports = drops.flat_map(|(id, op_hash)| {
            let ports = self.plan.graph().nodes.get(id).into_iter().flat_map(|node| node.outputs.keys());
            ports.map(move |port| AutoDropRecord {
                node: id.clone(),
                op_hash: op_hash.clone(),
                port: port.clone(),
                reason: "computing it again costs less than keeping it".into(),
                estimated_bytes: self.pricing.history.get(op_hash).map_or(0, |cost| cost.sample.bytes),
            })
        });
        ports.collect()
    }
}
