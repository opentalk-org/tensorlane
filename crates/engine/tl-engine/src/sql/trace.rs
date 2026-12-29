//! The rows that one row came from, by what each result says about its rows. A join, an aggregate or a source ends
//! the path, and so does a table that has other rows by now.
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use futures_util::TryStreamExt;
use tl_api::{Permission, PythonInputs, Snapshot as Described, TraceRow, TracedColumn};
use tl_core::{Error, Map, Result, invalid};
use tl_graph::{Arg, Compilation, Delivery, OpKind, OpNode, PortRef, Projection, Runtime, TypeSpec};
use tl_run::Caller;
use tl_tables::{TableStore, table_version};
use tl_types::{Commit, CommitMeta, NodeState, RowOrigin, RowSource, TableRoot, TargetKey};

use super::inspect::operation;
use super::{RowIds, View, unknown};
use crate::access::{self, Access};
use crate::engine::LocalEngine;
use crate::plan::{Resolved, port};
use crate::rows::{integers, scan};

/// Rows on one path.
const STEPS: usize = 12;

/// One step up from a row.
struct Step<'a> {
    source: &'a RowSource,
    position: u64,
    relation: String,
    /// Place among the rows that the parent emitted.
    emission: Option<u64>,
}

/// The parent that emitted the row at `position`, and its place among those rows.
async fn emitter(tables: &TableStore, counts: &TableRoot, position: u64) -> Result<Option<(u64, u64)>> {
    let mut pages = scan(tables, counts, &integers(), None).await?;
    let (mut parent, mut left) = (0, position);
    while let Some(page) = pages.try_next().await? {
        for count in page.column(0).as_primitive::<Int64Type>().values() {
            // A negative count belongs to a call without a result.
            let count = u64::try_from(*count).unwrap_or(0);
            if left < count {
                return Ok(Some((parent, left)));
            }
            (parent, left) = (parent + 1, left - count);
        }
    }
    Ok(None)
}

async fn step<'a>(
    tables: &TableStore,
    node: &'a NodeState,
    at: &TargetKey,
    position: u64,
) -> Result<Option<Step<'a>>> {
    let step = |source, position, relation: &str, emission| {
        Some(Step { source, position, relation: relation.to_owned(), emission })
    };
    Ok(match &node.origin {
        RowOrigin::Own => None,
        RowOrigin::Same(source) => step(source, position, "Aligned input", None),
        RowOrigin::Each(source) => match node.result.counts.get(&port(at)) {
            None => step(source, position, "Aligned input", None),
            Some(counts) => emitter(tables, counts, position)
                .await?
                .and_then(|(parent, emission)| step(source, parent, "Emission parent", Some(emission))),
        },
        RowOrigin::Joined(sources) => {
            let mut left = position;
            let mut found = None;
            for (i, source) in sources.iter().enumerate() {
                if left < source.rows {
                    found = step(source, left, &format!("Union input {}", i + 1), None);
                    break;
                }
                left -= source.rows;
            }
            found
        }
    }
    .filter(|step| step.position < step.source.rows))
}

/// Whether two row indexes show the same rows.
async fn same_rows(tables: &TableStore, a: &TableRoot, b: &TableRoot) -> Result<bool> {
    Ok(a == b || a.rows == b.rows && tables.row_index(a).await?.runs == tables.row_index(b).await?.runs)
}

/// The table of this version that has the rows of a step. A table that only adds values to rows of another one has
/// the same, so what the calls read comes before the table that first had them. `None` if the calls read other values
/// than this version has: rows in the same places then say nothing about where these came from.
async fn reached(
    tables: &TableStore,
    (commit, meta): (&Commit, &CommitMeta),
    node: &NodeState,
    source: &RowSource,
) -> Result<Option<TargetKey>> {
    let mut outdated = false;
    for (target, read) in &node.reads {
        let Some(root) = commit.tables.get(target) else { continue };
        let parent = meta.nodes.get(&target.node);
        let shares = target.node == source.node
            || matches!(parent.map(|parent| &parent.origin), Some(RowOrigin::Same(own)) if own == source);
        let proven = parent.and_then(|parent| parent.result.proof.ports.get(&port(target)));
        let content = proven.map_or_else(|| table_version(root), |handle| Ok(handle.content.clone()))?;
        if shares && content == read.table.content && root.rows == source.rows {
            return Ok(Some(target.clone()));
        }
        outdated |= target.node == source.node;
    }
    if outdated {
        return Ok(None);
    }
    for (target, root) in commit.tables.iter().filter(|(target, _)| target.node == source.node) {
        let same = match &source.index {
            Some(index) => same_rows(tables, root, index).await?,
            None => root.rows == source.rows,
        };
        if same {
            return Ok(Some(target.clone()));
        }
    }
    Ok(None)
}

impl LocalEngine {
    /// Where the row at `position` of a table came from, or the value that it has in `column`.
    pub(crate) async fn trace_row(
        &self,
        caller: &Caller,
        reference: &str,
        table: &str,
        position: u64,
        column: Option<&str>,
    ) -> Result<Described> {
        let access = access::enter(&self.config().store_id, caller, Permission::Read)?;
        access.table(table)?;
        let Resolved { id, commit, .. } = self.resolve_for(&access, reference).await?;
        let (views, source) = (self.views(&commit).await?, self.source_of(&id, &commit).await);
        let cell = (table, position, column);
        let (lineage, traced) = self.lineage(&access, (&commit, &views), cell, source.as_deref()).await?;
        Ok(Described { commit: id, lineage: Some(lineage), traced, ..Described::default() })
    }

    pub(super) async fn lineage(
        &self,
        access: &Access<'_>,
        (commit, views): (&Commit, &Map<String, View>),
        (table, mut position, column): (&str, u64, Option<&str>),
        source: Option<&Compilation>,
    ) -> Result<(Vec<TraceRow>, Option<TracedColumn>)> {
        let view = views.get(table).ok_or_else(|| unknown(table, commit))?;
        if commit.tables.get(&view.row).is_none_or(|root| position >= root.rows) {
            return Err(Error::NotFound(format!("the table has no row {position}")));
        }
        let (mut at, mut traced) = (view.row.clone(), None);
        if let Some(name) = column {
            let found = view.columns.iter().find(|(field, ..)| field.name == name);
            at = found.ok_or_else(|| invalid(format!("{table} has no column {name}")))?.1.clone();
            traced = Some(TracedColumn {
                name: name.to_owned(),
                operation: operation(source, &at.node).unwrap_or_else(|| at.node.0.clone()),
                port: port(&at),
            });
        }
        let (meta, tables) = (self.meta(commit).await?, self.tables_of(commit));
        let mut rows = Vec::new();
        while rows.len() < STEPS
            && let Some(node) = meta.nodes.get(&at.node)
            && let Some(step) = step(&tables, node, &at, position).await?
            && let Some(parent) = reached(&tables, (commit, &meta), node, step.source).await?
        {
            let code = source.and_then(|source| Some((source, source.graph.nodes.get(&at.node)?)));
            let code = code.filter(|(_, op)| op.op_hash == node.op_hash);
            let replay =
                |name: &str| code.and_then(|(source, op)| python(op, source.names.tables.get(name)?));
            // Among the names that the caller may read, one with all that the call got.
            let names = views.iter().filter(|(name, view)| view.row == parent && access.sees(name));
            let named = names.map(|(name, view)| (name, view.columns.len(), replay(name)));
            let Some((name, _, python)) = named.min_by_key(|(_, width, python)| (python.is_none(), *width))
            else {
                break;
            };
            let filtered = |op: &OpNode| matches!(&op.kind, OpKind::Sql(spec) if spec.filtered());
            let relation = if code.is_some_and(|(_, op)| filtered(op)) {
                "Filtered input".into()
            } else {
                step.relation
            };
            let id = RowIds::read(&tables, step.source).await?.names(&[step.position])?.pop();
            rows.push(TraceRow {
                table: name.clone(),
                producer: parent.node.0.clone(),
                port: port(&parent),
                position: step.position,
                id: id.unwrap_or_default(),
                relation,
                emission: step.emission,
                python,
            });
            (at, position) = (parent, step.position);
        }
        Ok((rows, traced))
    }
}

/// The columns of `source` that a call took for each row, if it can be repeated from them alone.
fn python(op: &OpNode, source: &PortRef) -> Option<PythonInputs> {
    let OpKind::Compute { runtime: Runtime::Python, call, .. } = &op.kind else { return None };
    if !op.actors.is_empty() || !call.constructor.is_empty() || call.args.is_empty() {
        return None;
    }
    let (mut positional, mut named) = (Map::new(), Map::new());
    for (key, arg) in &call.args {
        let Arg::Input { value: Projection::Slot(slot), domain, delivery: Delivery::Row } = arg else {
            return None;
        };
        let input = op.inputs.get(slot).filter(|_| domain == "row")?;
        let field = source.schema.iter().find(|field| source.columns.get(&field.name) == Some(input))?;
        if !replayable(&field.ty) {
            return None;
        }
        if let Some(position) = key.strip_prefix("pos:") {
            positional.insert(position.parse::<usize>().ok()?, field.name.clone());
        } else {
            named.insert(key.strip_prefix("kw:")?.to_owned(), field.name.clone());
        }
    }
    positional.keys().copied().eq(0..positional.len()).then(|| PythonInputs {
        file: call.file.clone(),
        symbol: call.symbol.clone(),
        positional: positional.into_values().collect(),
        named,
    })
}

/// Types whose JSON is the value. A blob, a tensor or a record is more than that.
fn replayable(ty: &TypeSpec) -> bool {
    match ty {
        TypeSpec::Str | TypeSpec::Int | TypeSpec::Float | TypeSpec::Bool | TypeSpec::Bytes => true,
        TypeSpec::List(inner) | TypeSpec::Nullable(inner) => replayable(inner),
        _ => false,
    }
}
