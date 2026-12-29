//! One stage from its inputs to a proven result.
use std::sync::Arc;

use tl_core::{Error, Hash, Map, Result, digest, runtime};
use tl_graph::{OpNode, PortId};
use tl_plan::ResolvedNode;
use tl_storage::Storage;
use tl_tables::TableStore;
use tl_types::{Journal, NodeResult, NodeState, RowFilter, SliceAction, TableHandle, TableRoot, Unkept};

use super::collect::{Collected, Port, collect, missing};
use super::follow::align::Filters;
use super::follow::groups::group_rows;
use super::follow::moves::{Span, extend, split};
use super::follow::origins::Question;
use super::merge::{Sink, Source, follow, merge, source, steps, uneven};
use super::refresh::{self, Before, COMPUTE, KEEP, RESTORE};
use super::units::{Job, UNIT_ROWS, UnitRun, fatal};
use crate::plan::EPOCH;
use crate::rows::{Written, bytes_table, integers_table};

/// Which calls a stage makes, and what it does with those it leaves out.
pub(crate) enum Mode {
    Whole {
        /// What an UNREFRESH brings back.
        original: Option<Box<NodeResult>>,
    },
    /// Complete what a failed run saved. The rows in `omitted` stay open.
    Missing { saved: Box<NodeState>, omitted: Map<u64, String> },
    /// Repeat selected calls of an earlier result.
    Slices { base: Box<NodeState>, actions: Vec<SliceAction> },
    /// Make only the calls whose inputs changed. Those in `stay` keep what `base` has for them.
    Moved { base: Box<NodeResult>, calls: u64, stay: Vec<Span> },
}

pub(crate) struct StageTask {
    pub index: usize,
    pub job: Job,
    pub mode: Mode,
    pub resolved: ResolvedNode,
    /// The table with one row for each call.
    pub parent: Option<TableHandle>,
    /// Rows of the inputs with a fixed number of calls, by slot.
    pub rows: Map<String, u64>,
    /// Scope of the tables that remain.
    pub scope: String,
    /// States of the actor that the stage continues.
    pub journal: Option<TableRoot>,
    pub questions: Vec<Question>,
    /// Between the driving rows and those of other inputs.
    pub filters: Filters,
    /// The branch before the run.
    pub before: Arc<Before>,
    /// What an equal result would have as well: the version of a table that nobody keeps.
    pub version: Option<Hash>,
    /// The table that nobody keeps, as the failed run had it.
    pub earlier: Option<Unkept>,
    /// Units that already ran, as the end of a chain.
    pub delivered: Option<Vec<UnitRun>>,
    /// Rows that the result shares with the one that it replaces.
    pub kept: Map<PortId, Vec<Span>>,
}

pub(crate) struct StageEnd {
    pub index: usize,
    pub runs: Vec<UnitRun>,
    pub result: Result<NodeState>,
    pub kept: Map<PortId, Vec<Span>>,
}

impl StageTask {
    pub async fn run(mut self) -> StageEnd {
        let mut runs = Vec::new();
        let result = self.compute(&mut runs).await;
        StageEnd { index: self.index, runs, result, kept: self.kept }
    }

    /// Accept a stage whose rows are gone, because the next stage has already read them.
    pub async fn pass(self, runs: Vec<UnitRun>) -> StageEnd {
        let rows = runs.iter().filter_map(|run| Some(run.outcome.as_ref().ok()?.rows)).sum();
        let written =
            || Written { root: TableRoot { rows, ..Default::default() }, columns: vec![], blocks: 0 };
        let port = |port: &PortId| (port.clone(), Port { written: written(), counts: None });
        let ports = self.op().outputs.keys().map(port).collect();
        let result = self.state(Collected { ports, routes: None, kept: Map::new() }, &runs, None).await;
        let result = result.map(|mut node| {
            node.result.tables.clear();
            node
        });
        StageEnd { index: self.index, runs, result, kept: Map::new() }
    }

    pub(super) fn op(&self) -> Arc<OpNode> {
        self.job.assignment.operation.clone()
    }

    async fn compute(&mut self, runs: &mut Vec<UnitRun>) -> Result<NodeState> {
        self.prepare().await?;
        let mode = std::mem::replace(&mut self.mode, Mode::Whole { original: None });
        match mode {
            Mode::Whole { original } => {
                let scope = self.scope.clone();
                let collected = self.collect(runs, &scope, original.is_none()).await?;
                self.state(collected, runs, original).await
            }
            Mode::Missing { saved, omitted } => self.complete(runs, &saved, omitted).await,
            Mode::Slices { base, actions } => self.slices(runs, *base, &actions).await,
            Mode::Moved { base, calls, stay } => self.moved(runs, &base, calls, &stay).await,
        }
    }

    fn sink<'a>(&'a self, tables: &'a TableStore, op: &'a OpNode, scope: &'a str) -> Sink<'a> {
        Sink { tables, op, scope, run: &self.job.run_id }
    }

    /// Run the units of the selected calls and write their rows to a place that nobody keeps.
    async fn collect_some(&mut self, runs: &mut Vec<UnitRun>, calls: Vec<u64>) -> Result<Collected> {
        let all = self.parent.as_ref().ok_or(Error::PlanStale)?.rows;
        self.job.choose(calls, all);
        let staging = self.job.assignment.scope.clone();
        self.collect(runs, &staging, false).await
    }

    /// Run the units and write what they return. `alone` means that no earlier result has to outlive a failure.
    async fn collect(&mut self, runs: &mut Vec<UnitRun>, scope: &str, alone: bool) -> Result<Collected> {
        let tables = self.job.engine.stores().tables();
        let op = self.op();
        let delivered = self.delivered.take();
        *runs = match delivered {
            Some(runs) => runs,
            None => self.job.run().await?,
        };
        let calls = self.parent.as_ref().map(|parent| parent.rows);
        let errors = || runs.iter().filter_map(|run| run.outcome.as_ref().err());
        // Without calls that can fail one by one there is nothing to save from a failed unit. Neither is there
        // if every unit failed, and a large table then has too many calls to name each.
        let single = calls.is_none_or(|calls| calls == 0) || !op.actors.is_empty();
        let nothing = alone && calls.is_some_and(|calls| calls > UNIT_ROWS) && errors().count() == runs.len();
        if (single || nothing)
            && let Some(error) = errors().find(|error| fatal(error)).or_else(|| errors().next())
        {
            return Err(error.clone());
        }
        collect(self.sink(&tables, &op, scope), runs, calls).await
    }

    async fn complete(
        &mut self,
        runs: &mut Vec<UnitRun>,
        saved: &NodeState,
        omitted: Map<u64, String>,
    ) -> Result<NodeState> {
        let (op, tables) = (self.op(), self.job.engine.stores().tables());
        let gaps = saved.gaps.as_ref().ok_or(Error::PlanStale)?;
        let calls = self.parent.as_ref().ok_or(Error::PlanStale)?.rows;
        if matches!(self.job.assignment.work.row_filter, RowFilter::All) {
            let open = gaps.rows.iter().filter(|row| !omitted.contains_key(row));
            self.job.choose(open.copied().collect(), calls);
        }
        let earlier = source(&tables, &saved.result, calls).await?;
        let none = self.job.selected.as_ref().is_some_and(Vec::is_empty);
        let staging = self.job.assignment.scope.clone();
        let newer = if none { None } else { Some(self.collect(runs, &staging, false).await?) };
        let mut sources = vec![earlier];
        sources.extend(newer.map(Source::from));
        let mut steps = Vec::new();
        match sources.get(1).and_then(|newer| newer.counts.values().next()) {
            Some(newer) => {
                newer.runs().for_each(|(calls, rows)| follow(&mut steps, usize::from(rows >= 0), calls))
            }
            None => follow(&mut steps, 0, 0..calls),
        }
        let merged = merge(self.sink(&tables, &op, &self.scope), &sources, &steps).await?;
        // What an UNREFRESH brings back is still the result before the REFRESH that failed.
        let mut state = self.state(merged, runs, saved.original.clone()).await?;
        if let Some(open) = &mut state.gaps {
            // A call that did not run again keeps its message.
            let known: Map<_, _> = gaps.rows.iter().zip(&gaps.messages).collect();
            for (row, message) in open.rows.iter().zip(&mut open.messages) {
                if message.is_empty() {
                    let earlier = omitted.get(row).or_else(|| known.get(row).copied());
                    message.clone_from(earlier.unwrap_or(&gaps.message));
                }
            }
        }
        Ok(state)
    }

    /// Complete an earlier result whose inputs lost, got or moved some rows.
    async fn moved(
        &mut self,
        runs: &mut Vec<UnitRun>,
        base: &NodeResult,
        calls: u64,
        stay: &[Span],
    ) -> Result<NodeState> {
        let (op, tables) = (self.op(), self.job.engine.stores().tables());
        let (steps, open) = split(stay, self.parent.as_ref().ok_or(Error::PlanStale)?.rows);
        let mut sources = vec![source(&tables, base, calls).await?];
        if !open.is_empty() {
            sources.push(self.collect_some(runs, open).await?.into());
        }
        let mut merged = merge(self.sink(&tables, &op, &self.scope), &sources, &steps).await?;
        self.kept = std::mem::take(&mut merged.kept);
        self.state(merged, runs, None).await
    }

    async fn slices(
        &mut self,
        runs: &mut Vec<UnitRun>,
        base: NodeState,
        actions: &[SliceAction],
    ) -> Result<NodeState> {
        let (op, tables) = (self.op(), self.job.engine.stores().tables());
        let calls = self.parent.as_ref().map_or(1, |parent| parent.rows);
        let current = if self.parent.is_some() {
            source(&tables, &base.result, calls).await?
        } else {
            Source { tables: base.result.tables.clone(), ..Source::default() }
        };
        let choice = self.before.select(&self.job.engine, &op, actions, &current, calls as usize).await?;
        if base.original.is_none() && !choice.contains(&COMPUTE) {
            // Nothing was ever refreshed, so there is nothing to take back.
            return self.seal(base.result, None);
        }
        let all = |act: usize| choice.iter().all(|other| *other == act);
        if all(RESTORE) {
            // What was there before the first REFRESH, without copying anything.
            return self.seal(refresh::original(&tables, &base)?, None);
        }
        if all(COMPUTE) || self.parent.is_none() && choice.contains(&COMPUTE) {
            let scope = self.scope.clone();
            // Nothing of the earlier result stays, so the units can write the new table themselves.
            self.job.assignment.scope.clone_from(&scope);
            let collected = self.collect(runs, &scope, false).await?;
            return self.state(collected, runs, Some(Box::new(refresh::original(&tables, &base)?))).await;
        }
        if all(KEEP) {
            return self.seal(base.result, base.original);
        }
        let selected: Vec<_> = (0..calls).filter(|call| choice[*call as usize] == COMPUTE).collect();
        // The place of each source in the list. Nothing is read for a choice that no call made.
        let (mut sources, mut places) = (vec![current], [0; 3]);
        if !selected.is_empty() {
            let made = selected.len() as u64;
            let newer = self.collect_some(runs, selected).await?;
            // A call that failed has no row to draw, so the table is written again with a gap for it. A query that
            // could not leave out the others has rows that nobody asked for.
            let complete = !missing(&newer.ports).iter().any(|row| choice[*row as usize] == COMPUTE);
            if complete
                && refresh::can_overlay(&op, &choice)
                && let Some(patch) = newer.ports.get("").filter(|patch| patch.written.root.rows == made)
            {
                return self.draw(base, patch, &choice).await;
            }
            places[COMPUTE] = sources.len();
            sources.push(newer.into());
        }
        let original = refresh::original(&tables, &base)?;
        if choice.contains(&RESTORE) {
            places[RESTORE] = sources.len();
            sources.push(source(&tables, &original, calls).await?);
        }
        let choice: Vec<_> = choice.iter().map(|act| places[*act]).collect();
        let mut merged = merge(self.sink(&tables, &op, &self.scope), &sources, &steps(&choice)).await?;
        self.kept = std::mem::take(&mut merged.kept);
        self.state(merged, runs, Some(Box::new(original))).await
    }

    /// Draw refreshed rows over the stored ones.
    async fn draw(&mut self, base: NodeState, patch: &Port, choice: &[usize]) -> Result<NodeState> {
        let (op, tables, port) = (self.op(), self.job.engine.stores().tables(), PortId::new());
        let known = base.result.tables.get(&port).zip(base.result.proof.ports.get(&port));
        let (root, handle) =
            refresh::overlay(&tables, &op.outputs[&port], known.ok_or(Error::PlanStale)?, patch, choice)
                .await?;
        let mut spans = Vec::new();
        for row in (0..).zip(choice).filter(|(_, act)| **act == KEEP).map(|(row, _)| row) {
            extend(&mut spans, Span { before: row, after: row, len: 1 });
        }
        self.kept.insert(port.clone(), spans);
        let mut result = base.result.clone();
        let original = base.original.unwrap_or_else(|| {
            let mut original = Box::new(base.result);
            // The overlay keeps it.
            original.tables.remove(&port);
            original
        });
        result.tables.insert(port.clone(), root);
        result.proof.ports.insert(port, handle);
        self.seal(result, Some(original))
    }

    /// Put a new proof on a result.
    fn seal(&self, mut result: NodeResult, original: Option<Box<NodeResult>>) -> Result<NodeState> {
        let op = self.op();
        result.proof.execution = self.execution();
        result.proof.dependencies = self.resolved.snapshot_hash.clone();
        result.proof.overrides = original.is_some() && by_rows(&op);
        result.proof.checked_epoch = EPOCH;
        let canonical = self.resolved.canonical_op_hash.clone();
        Ok(NodeState { op_hash: op.op_hash.clone(), canonical, result, original, ..NodeState::default() })
    }

    pub(super) fn execution(&self) -> Hash {
        let new = || digest("execution-v1", [&self.job.run_id, &self.op().id.0, &self.job.key]);
        self.resolved.execution.clone().unwrap_or_else(new)
    }

    /// The state of the operation after its calls, with the calls that failed.
    async fn state(
        &self,
        mut collected: Collected,
        runs: &[UnitRun],
        original: Option<Box<NodeResult>>,
    ) -> Result<NodeState> {
        let (op, tables) = (self.op(), self.job.engine.stores().tables());
        let unkept = (!op.persist.durable()).then(|| self.name_unkept(&mut collected.ports));
        let gaps = self.gaps(&missing(&collected.ports), runs);
        let proof = self.prove(&op, &collected, gaps.is_none(), original.is_some() && by_rows(&op))?;
        // Whatever else belongs to the result goes into one pack.
        let (mut names, mut extras) = (Vec::new(), Vec::new());
        for (port, table) in &collected.ports {
            let grouped = group_rows(&op, runs, port);
            if let Some(counts) = uneven(&op, table).or(grouped.as_ref()) {
                names.push(port.clone());
                extras.push(integers_table(&self.scope, &counts.values().collect::<Vec<_>>())?);
            }
        }
        let journal = runs.iter().find_map(|run| run.outcome.as_ref().ok()?.details.journal.as_ref());
        let journal = match journal {
            Some(Journal::Inline(states)) => Some(bytes_table(&self.scope, states)?),
            Some(Journal::Stored(extent)) => {
                let states = tables.storage().read(std::slice::from_ref(extent)).await?;
                let states = states.first().ok_or_else(|| runtime("the actor states were not read"))?;
                Some(bytes_table(&self.scope, states)?)
            }
            None => None,
        };
        let turns = collected.routes.as_ref().filter(|_| self.parent.is_some());
        let turns = turns.map(|routes| integers_table(&self.scope, &routes.numbers())).transpose()?;
        let (continued, routed) = (journal.is_some(), turns.is_some());
        extras.extend(turns.into_iter().chain(journal));
        let mut stored = Vec::new();
        if !extras.is_empty() {
            stored = tables.write_bundle(&self.scope, extras, Vec::new()).await?.0;
        }
        let journal = if continued { stored.pop() } else { None };
        let routes = if routed { stored.pop() } else { None };
        let counts = names.into_iter().zip(stored).collect();
        let roots = collected.ports.into_iter().map(|(port, table)| (port, table.written.root));
        let result = NodeResult { proof, tables: roots.collect(), counts, routes, journal };
        let canonical = self.resolved.canonical_op_hash.clone();
        Ok(NodeState {
            op_hash: op.op_hash.clone(),
            canonical,
            result,
            original,
            gaps,
            unkept,
            ..NodeState::default()
        })
    }
}

/// Whether an UNREFRESH goes back call by call. Of other operations it brings back the whole result.
fn by_rows(op: &OpNode) -> bool {
    op.actors.is_empty() && (op.one_row_scope() || op.stream_driver() == Some("row"))
}
