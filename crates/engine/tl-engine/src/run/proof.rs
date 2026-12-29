//! What a stage proves about its result: the versions of its tables and the calls behind them.
use tl_core::{Error, Map, Result, Set, digest, invalid};
use tl_graph::{InvocationScope, OpKind, OpNode, OutputDelivery, PortId};
use tl_types::{CompletionProof, Coverage, Gaps, RowFilter, TableHandle, Unkept};

use super::collect::{Collected, Port};
use super::merge::aligned;
use super::stage::StageTask;
use super::units::{UnitRun, fatal};
use crate::plan::EPOCH;
use crate::rows::BLOCK_ROWS;

impl StageTask {
    /// Give tables that nobody keeps a version by what they were computed from. Their rows may never be together
    /// anywhere, and the version has to be the same whether they were or not. A retry has results that were
    /// computed from the earlier rows. They may only stay beside the same rows, so others get another version.
    pub(super) fn name_unkept(&self, ports: &mut Map<PortId, Port>) -> Unkept {
        let op = self.op();
        let columns = || ports.values().flat_map(|port| &port.written.columns);
        // The rows of a chain were never together, so they have no versions of their own here.
        let content = columns().next().is_some().then(|| digest("content-v1", columns()));
        let version = match &self.earlier {
            Some(earlier) if content.is_some() && earlier.content == content => earlier.version.clone(),
            Some(earlier) => digest("redrawn-v1", [&earlier.version, &self.job.run_id]),
            None => self.version.clone().unwrap_or_else(|| self.execution()),
        };
        for (port, Port { written, .. }) in ports {
            let columns = 0..op.outputs.get(port).map_or(0, Vec::len);
            let name = |column: usize| digest("unkept-v1", [&version, port, &column.to_string()]);
            written.columns = columns.map(name).collect();
            written.blocks = written.root.rows.div_ceil(BLOCK_ROWS as u64);
        }
        Unkept { version, content }
    }

    pub(super) fn prove(
        &self,
        op: &OpNode,
        found: &Collected,
        complete: bool,
        overrides: bool,
    ) -> Result<CompletionProof> {
        let ports = self.handles(op, &found.ports)?;
        let scopes = self.scopes(op, &ports)?;
        let contents = ports.iter().flat_map(|(port, table)| [port, &table.content]);
        let available: Set<_> =
            if op.persist.durable() { ports.keys().cloned().collect() } else { Set::new() };
        Ok(CompletionProof {
            execution: self.execution(),
            dependencies: self.resolved.snapshot_hash.clone(),
            coverage: Coverage {
                root: digest("coverage-v1", contents),
                scopes,
                completed: if complete { scopes } else { 0 },
                order: "input".into(),
                routes: found.routes.as_ref().map(|routes| routes.version(&found.ports)),
                ready: None,
            },
            available,
            overrides,
            checked_epoch: EPOCH,
            ports,
        })
    }

    /// The calls that failed, with what is known about each.
    pub(super) fn gaps(&self, rows: &[u64], runs: &[UnitRun]) -> Option<Gaps> {
        if rows.is_empty() {
            return None;
        }
        // Only the worker knows which rows the condition of a retry selects. A unit that failed did not tell.
        let told = matches!(self.job.assignment.work.row_filter, RowFilter::All);
        let mut known = Map::<u64, String>::new();
        for run in runs {
            match &run.outcome {
                Ok(receipt) => {
                    let attempts = run.earlier.iter().rev().chain([receipt]);
                    known.extend(attempts.flat_map(|receipt| receipt.details.failures.iter().cloned()));
                }
                Err(_) if !told => {}
                Err(error) => {
                    // Rows that nobody asked for keep what an earlier run said about them.
                    let asked = |row: &u64| {
                        let selected = self.job.selected.as_ref();
                        selected.is_none_or(|selected| selected.binary_search(row).is_ok())
                    };
                    let lost = run.rows.clone().into_iter().flatten();
                    let lost = lost.filter(|row| rows.binary_search(row).is_ok() && asked(row));
                    known.extend(lost.map(|row| (row, error.to_string())));
                }
            }
        }
        let messages: Vec<_> = rows.iter().map(|row| known.get(row).cloned().unwrap_or_default()).collect();
        Some(Gaps {
            rows: rows.to_vec(),
            message: messages
                .iter()
                .find(|message| !message.is_empty())
                .cloned()
                .or_else(|| runs.iter().find_map(|run| run.outcome.as_ref().err()).map(Error::to_string))
                .unwrap_or_default(),
            messages,
            dependencies: self.resolved.snapshot_hash.clone(),
            whole: !self.op().persist.durable(),
            fatal: runs.iter().any(|run| run.outcome.as_ref().is_err_and(fatal)),
            emitted: None,
        })
    }

    /// Versions of the tables. Rows that belong together get the same domain.
    fn handles(&self, op: &OpNode, ports: &Map<PortId, Port>) -> Result<Map<PortId, TableHandle>> {
        let columns = || ports.values().flat_map(|port| &port.written.columns);
        let together = match &op.kind {
            OpKind::Compute { call, .. } => {
                ports.len() > 1 && !op.routes_alternatives() && call.output != OutputDelivery::Independent
            }
            _ => false,
        };
        let shared = || digest("rows-v1", columns().chain([&op.id.0]));
        let mut handles = Map::new();
        for (port, Port { written, .. }) in ports {
            let known = self.resolved.tables.get(port).and_then(|table| table.root.clone());
            let handle = match (known, self.parent.as_ref().filter(|_| aligned(op))) {
                // The planner knows the version of an inline table already.
                (Some(known), _) if known.rows == written.root.rows => known,
                (Some(_), _) => return Err(invalid("a result has other rows than planned")),
                (None, Some(parent)) => {
                    let handle = written.handle(Some(parent.domain.clone()));
                    TableHandle { row_ids: parent.row_ids.clone(), ..handle }
                }
                (None, None) if together => written.handle(Some(shared())),
                (None, None) => written.handle(None),
            };
            handles.insert(port.clone(), handle);
        }
        Ok(handles)
    }

    /// Number of calls behind a result.
    fn scopes(&self, op: &OpNode, ports: &Map<PortId, TableHandle>) -> Result<u64> {
        if let Some(parent) = &self.parent {
            return Ok(parent.rows);
        }
        let rows = ports.values().map(|table| table.rows);
        let written =
            if op.routes_alternatives() { rows.sum::<u64>() } else { rows.max().unwrap_or_default() };
        let OpKind::Compute { call, .. } = &op.kind else { return Ok(written.max(1)) };
        Ok(match call.scope {
            InvocationScope::Once | InvocationScope::Global => 1,
            InvocationScope::Ranks { count, .. } => u64::from(count),
            InvocationScope::Window { keys: 0, count } if self.rows.contains_key("group:0") => {
                self.rows["group:0"].div_ceil(u64::from(count).max(1))
            }
            // Only the worker knows the groups. Each has a result, if it has to have one.
            _ => written,
        })
    }
}
