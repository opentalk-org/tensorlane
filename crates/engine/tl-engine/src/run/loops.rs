//! Loops run as the stages of their iterations. Closing one only names the results of the last iteration.
use serde::Serialize;
use tl_core::{Error, Map, Result, Set, digest, invalid, runtime};
use tl_graph::{LoopExport, NodeId, OpNode, PortId, Schema};
use tl_tables::Tables;
use tl_types::{
    CompletionProof, Coverage, LoopCheckpoint, NodeResult, NodeState, TableHandle, TableRoot, TargetKey,
};

use super::Run;
use super::merge::located;
use crate::plan::{EPOCH, SCOPE};
use crate::rows::TableWriter;
use crate::sql::{Relation, StoredView, View, lineage};

/// The hint of a stage that ends an iteration, with what its worker reports about that. It is no part of what the
/// stage computes.
pub(super) const LOOP_STEP: &str = "tl.loop";

/// What the owner of a run knows about an iteration.
#[derive(Serialize)]
struct LoopStep<'a> {
    project: &'a str,
    branch: &'a str,
    op: String,
    iteration: u32,
    metrics: Map<&'static str, f64>,
}

impl Run {
    /// Which iteration `op` ends and what that took, for a stage that decides whether another one follows.
    pub(super) fn loop_step(&self, op: &OpNode) -> Result<Option<String>> {
        if op.loop_stage().is_none() {
            return Ok(None);
        }
        let plan = &self.prepared.plan;
        let ends = |id: &NodeId| {
            let mut iterations = plan.loop_run(id)?.iterations().iter();
            let own = iterations.find(|it| it.until.as_ref().is_some_and(|until| until.id == op.id))?;
            Some((id.clone(), own))
        };
        let Some((id, iteration)) = plan.graph().nodes.keys().find_map(ends) else { return Ok(None) };
        let took = self.live.totals(iteration.nodes.keys());
        let metrics = [("calls", took.calls as f64), ("rows", took.rows as f64), ("worker_s", took.worker_s)];
        let step = LoopStep {
            project: &self.engine.config().store_id.0,
            branch: &self.request.branch,
            op: self.prepared.label(&id),
            iteration: iteration.number,
            metrics: metrics.into(),
        };
        serde_json::to_string(&step).map(Some).map_err(runtime)
    }

    pub(super) async fn close_loop(&mut self, index: usize) -> Result<()> {
        let op = self.operation(index).clone();
        let exports = self.prepared.plan.loop_exports(&op.id)?.clone();
        let last =
            self.prepared.plan.loop_run(&op.id).and_then(tl_plan::LoopRun::last).ok_or(Error::PlanStale)?;
        let (mut tables, mut ports) = (Map::new(), Map::new());
        for (name, export) in &exports {
            let schema = op.outputs.get(name).ok_or(Error::PlanStale)?;
            let (root, handle) = self.export(&op, export, schema).await?;
            tables.insert(name.clone(), root);
            ports.insert(name.clone(), handle);
        }
        self.checkpoints.insert(op.id.clone(), self.iterations(&op, Some((last, &tables))).await?);
        let resolved = &self.prepared.plan.resolved().nodes[&op.id];
        let contents = ports.iter().flat_map(|(name, table)| [name, &table.content]);
        let version = digest("loop-v1", contents);
        let proof = CompletionProof {
            execution: resolved
                .execution
                .clone()
                .unwrap_or_else(|| digest("execution-v1", [&self.id, &version])),
            dependencies: resolved.snapshot_hash.clone(),
            coverage: Coverage {
                root: version,
                scopes: u64::from(last),
                completed: u64::from(last),
                order: "input".into(),
                ..Coverage::default()
            },
            available: if op.persist.durable() { ports.keys().cloned().collect() } else { Set::new() },
            ports,
            overrides: false,
            checked_epoch: EPOCH,
        };
        let node = NodeState {
            op_hash: op.op_hash.clone(),
            canonical: resolved.canonical_op_hash.clone(),
            result: NodeResult { proof, tables, ..NodeResult::default() },
            ..NodeState::default()
        };
        self.complete(index, node, Map::new())?;
        self.live.complete(&op.id, false, self.outline());
        Ok(())
    }

    /// One result of an iteration. Columns of a single table are chosen without reading any.
    async fn export(
        &self,
        op: &OpNode,
        export: &LoopExport,
        schema: &Schema,
    ) -> Result<(TableRoot, TableHandle)> {
        let gone = || invalid("an iteration did not leave its result");
        let row = self.handle(&TargetKey::from(export.row.target())).ok_or_else(gone)?;
        let mut columns = Vec::new();
        let mut view = View { row: TargetKey::from(export.row.target()), columns: Vec::new() };
        for (field, input) in schema.iter().zip(&export.columns) {
            let (target, column) = (TargetKey::from(input.target()), input.column.ok_or_else(gone)?);
            let known = self.handle(&target).ok_or_else(gone)?;
            columns.push(known.columns.get(column).unwrap_or(&known.content).clone());
            view.columns.push((field.clone(), target, column));
        }
        let content = digest("table-content-v1", columns.iter().chain([&row.domain, &row.rows.to_string()]));
        let handle = TableHandle { content, columns, ..row.clone() };
        let sources: Set<_> = view.columns.iter().map(|(_, target, _)| target.clone()).collect();
        let tables = self.engine.tables_of(&self.prepared.head.commit);
        let single = sources.first().filter(|_| sources.len() == 1);
        if let Some(target) = single {
            let input = self.table(target).ok_or_else(gone)?;
            let picks: Vec<_> = view.columns.iter().map(|(_, _, column)| *column).collect();
            if picks.iter().copied().eq(0..input.schema.len()) {
                return Ok((input.root, handle));
            }
            return Ok((tables.project(&input.root, &picks).await?, handle));
        }
        // Columns of several tables are written side by side.
        let mut roots = Map::new();
        for target in view.sources() {
            let input = self.table(target).ok_or_else(gone)?;
            roots.insert(target.clone(), (input.root, input.schema));
        }
        let mut writer = TableWriter::new(&tables, SCOPE, schema, &lineage(&op.id, Some((&self.id, None))));
        for (i, (field, target, column)) in view.columns.iter().enumerate() {
            if field.ty.contains_blob() {
                let (root, source) = &roots[target];
                // Learns where the blobs are. The rows come from the view below.
                let mut one = TableWriter::new(&tables, SCOPE, &vec![source[*column].clone()], "");
                let root = tables.project(root, &[*column]).await?;
                drop(located(&tables, &root, &vec![source[*column].clone()], &mut one).await?);
                writer.take_places(i, one);
            }
        }
        let width = view.columns.len();
        let rows = 0..roots[&view.row].0.rows;
        let stored = StoredView { tables: tables.clone(), view, roots, rows, labels: None };
        let mut pages = Relation::Stored(stored.into()).read((0..width).collect());
        while let Some(page) = futures_util::TryStreamExt::try_next(&mut pages).await? {
            writer.push(page).await?;
        }
        Ok((writer.finish().await?.root, handle))
    }

    /// What each finished iteration of a loop exports.
    async fn iterations(
        &self,
        op: &OpNode,
        last: Option<(u32, &Map<PortId, TableRoot>)>,
    ) -> Result<Vec<LoopCheckpoint>> {
        let run = self.prepared.plan.loop_run(&op.id).ok_or(Error::PlanStale)?;
        let mut checkpoints = Vec::new();
        for iteration in run.iterations() {
            let done = |export: &LoopExport| {
                let targets = std::iter::once(&export.row).chain(&export.columns);
                targets.into_iter().all(|input| self.stored(&TargetKey::from(input.target())))
            };
            if !iteration.exports.values().all(done) {
                break;
            }
            let stopped = last.is_some_and(|(last, _)| last == iteration.number);
            let mut outputs = Map::new();
            for (name, export) in &iteration.exports {
                let root = match last.filter(|_| stopped).and_then(|(_, tables)| tables.get(name)) {
                    Some(root) => root.clone(),
                    None => self.export(op, export, &op.outputs[name]).await?.0,
                };
                outputs.insert(name.clone(), root);
            }
            checkpoints.push(LoopCheckpoint {
                loop_node: op.id.clone(),
                iter: iteration.number,
                outputs,
                stopped,
            });
            if stopped {
                break;
            }
        }
        Ok(checkpoints)
    }

    /// Note how far the loops got that did not finish.
    pub(super) async fn checkpoint_loops(&mut self) -> Result<()> {
        let open: Vec<NodeId> = self.prepared.plan.graph().nodes.keys().cloned().collect();
        for id in open {
            if self.prepared.plan.loop_run(&id).is_some() && !self.sealed(&id) {
                let op = self.prepared.plan.graph().nodes[&id].clone();
                let done = self.iterations(&op, None).await?;
                if !done.is_empty() {
                    self.checkpoints.insert(id, done);
                }
            }
        }
        Ok(())
    }
}
