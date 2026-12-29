//! What a stage proves about its result: the versions of its tables and the calls behind them.
use tl_core::{Map, Result, Set, digest, invalid};
use tl_graph::{InvocationScope, OpKind, OpNode, OutputDelivery, PortId};
use tl_types::{CompletionProof, Coverage, TableHandle};

use super::collect::{Collected, Port};
use super::merge::aligned;
use super::stage::StageTask;
use crate::plan::EPOCH;
use crate::rows::BLOCK_ROWS;

impl StageTask {
    /// Give tables that nobody keeps a version by what they were computed from. Their rows may never be together
    /// anywhere, and the version has to be the same whether they were or not.
    pub(super) fn name_unkept(&self, ports: &mut Map<PortId, Port>) {
        let version = self.version.clone().unwrap_or_else(|| self.execution());
        let op = self.op();
        for (port, Port { written, .. }) in ports {
            let columns = 0..op.outputs.get(port).map_or(0, Vec::len);
            let name = |column: usize| digest("unkept-v1", [&version, port, &column.to_string()]);
            written.columns = columns.map(name).collect();
            written.blocks = written.root.rows.div_ceil(BLOCK_ROWS as u64);
        }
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
