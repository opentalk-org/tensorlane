//! Results per call: combining those of several sources, and keeping how many rows each call has.
use std::ops::Range;

use futures_util::TryStreamExt;
use tl_core::{Map, Result, invalid};
use tl_graph::{OpKind, OpNode, PortId, Schema};
use tl_tables::{BatchStream, TableStore};
use tl_types::{NodeResult, TableHandle, TableRoot};

use super::collect::{Collected, Port};
use super::moves::Span;
use super::routes::Routes;
use super::units::driver;
use crate::rows::{Cursor, TableWriter, read_integers, scan};
use crate::sql::lineage;

/// Where the tables of a stage go.
#[derive(Clone, Copy)]
pub(crate) struct Sink<'a> {
    pub tables: &'a TableStore,
    pub op: &'a OpNode,
    pub scope: &'a str,
    /// The run that writes them.
    pub run: &'a str,
}

/// A result over all of its calls.
#[derive(Default)]
pub(crate) struct Source {
    pub tables: Map<PortId, TableRoot>,
    pub counts: Map<PortId, Vec<i64>>,
    pub routes: Option<Routes>,
    /// Versions of the tables, for a result that a new one can continue.
    pub handles: Map<PortId, TableHandle>,
}

impl From<Collected> for Source {
    fn from(collected: Collected) -> Self {
        let mut source = Self { routes: collected.routes, ..Self::default() };
        for (port, Port { written, counts }) in collected.ports {
            source.counts.insert(port.clone(), counts.unwrap_or_default());
            source.tables.insert(port, written.root);
        }
        source
    }
}

/// Consecutive calls of one source, by the numbers that they have there.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Step {
    pub source: usize,
    pub calls: Range<u64>,
}

/// Take each call from the source that `choice` names. All sources have the same calls.
pub(crate) fn steps(choice: &[usize]) -> Vec<Step> {
    let mut start = 0;
    let step = |calls: &[usize]| {
        let end = start + calls.len() as u64;
        Step { source: calls[0], calls: std::mem::replace(&mut start, end)..end }
    };
    choice.chunk_by(|a, b| a == b).map(step).collect()
}

/// Rows of a source, call by call.
struct Side<'a> {
    rows: Cursor,
    counts: &'a [i64],
    /// The next call, and the first row that it has.
    call: u64,
    row: u64,
}

impl Side<'_> {
    /// The rows of the calls up to `call`.
    async fn pass(&mut self, call: u64, out: Option<&mut TableWriter>) -> Result<(u64, &[i64])> {
        let calls = usize::try_from(self.call).ok().zip(usize::try_from(call).ok());
        let counts = calls.and_then(|(from, to)| self.counts.get(from..to));
        let counts = counts.ok_or_else(|| invalid("a result does not have the calls that it should"))?;
        let rows = counts.iter().map(|rows| (*rows).max(0) as u64).sum();
        self.rows.take(rows, out).await?;
        (self.call, self.row) = (call, self.row + rows);
        Ok((rows, counts))
    }

    async fn end(mut self) -> Result<()> {
        self.pass(self.counts.len() as u64, None).await?;
        self.rows.end().await
    }
}

/// Put a result together from calls of several sources, each of which has its calls in the same order.
pub(crate) async fn merge(sink: Sink<'_>, sources: &[Source], steps: &[Step]) -> Result<Collected> {
    let Sink { tables, op, scope, run } = sink;
    let other = || invalid("the results belong to different calls");
    let (mut ports, mut kept) = (Map::new(), Map::new());
    for (port, schema) in &op.outputs {
        let mut writer = TableWriter::new(tables, scope, schema, &lineage(&op.id, Some((run, None))));
        // A table that only gets longer keeps its blocks.
        let known = |step: &&Step| {
            let source = &sources[step.source];
            let whole = 0..source.counts.get(port).map_or(0, |counts| counts.len() as u64);
            (step.source == 0 && step.calls == whole)
                .then(|| source.tables.get(port).zip(source.handles.get(port)))?
        };
        let extended = steps.first().and_then(|step| known(&step));
        if let Some((root, handle)) = extended {
            writer = writer.behind(root, handle);
        }
        let mut sides = Vec::with_capacity(sources.len());
        for (i, source) in sources.iter().enumerate() {
            let (root, counts) = source.tables.get(port).zip(source.counts.get(port)).ok_or_else(other)?;
            let rows: BatchStream = if i == 0 && extended.is_some() {
                Box::pin(futures_util::stream::empty())
            } else {
                located(tables, root, schema, &mut writer).await?
            };
            sides.push(Side { rows: Cursor::new(rows), counts, call: 0, row: 0 });
        }
        let (mut counts, mut spans, mut end) = (Vec::new(), Vec::new(), 0);
        for (i, Step { source, calls }) in steps.iter().enumerate() {
            let side = sides.get_mut(*source).ok_or_else(other)?;
            if i == 0
                && let Some((root, _)) = extended
            {
                counts.extend(side.counts);
                (side.call, side.row, end) = (calls.end, root.rows, root.rows);
                spans.push(Span { before: 0, after: 0, len: root.rows });
                continue;
            }
            side.pass(calls.start, None).await?;
            let before = side.row;
            let (rows, known) = side.pass(calls.end, Some(&mut writer)).await?;
            counts.extend(known);
            if *source == 0 && rows > 0 {
                spans.push(Span { before, after: end, len: rows });
            }
            end += rows;
        }
        for side in sides {
            side.end().await?;
        }
        ports.insert(port.clone(), Port { written: writer.finish().await?, counts: Some(counts) });
        kept.insert(port.clone(), spans);
    }
    let routes = if op.routes_alternatives() { Some(reroute(op, sources, steps)?) } else { None };
    Ok(Collected { ports, routes, kept })
}

/// The turns of the ports in the merged result.
fn reroute(op: &OpNode, sources: &[Source], steps: &[Step]) -> Result<Routes> {
    let gone = || invalid("a result does not tell how its ports take turns");
    let sides = sources.iter().map(|source| Some((source.routes.as_ref()?.turns(), 0)));
    let mut sides = sides.collect::<Option<Vec<_>>>().ok_or_else(gone)?;
    let mut routes = Routes::default();
    for Step { source, calls } in steps {
        let (turns, next) = sides.get_mut(*source).ok_or_else(gone)?;
        let rows = |calls: Range<u64>| {
            let rows = op.outputs.keys().map(|port| {
                let counts =
                    sources[*source].counts.get(port)?.get(calls.start as usize..calls.end as usize)?;
                Some(counts.iter().map(|rows| (*rows).max(0) as u64).sum())
            });
            rows.collect::<Option<Vec<u64>>>().ok_or_else(gone)
        };
        turns.take(rows(*next..calls.start)?, None)?;
        turns.take(rows(calls.clone())?, Some(&mut routes))?;
        *next = calls.end;
    }
    Ok(routes)
}

/// Rows of a table that go to `writer`, which first learns where their blobs are.
pub(crate) async fn located(
    tables: &TableStore,
    root: &TableRoot,
    schema: &Schema,
    writer: &mut TableWriter,
) -> Result<BatchStream> {
    for column in (0..schema.len()).filter(|&i| schema[i].ty.contains_blob()) {
        let mut pages = scan(tables, root, schema, Some(vec![column])).await?;
        while let Some(page) = pages.try_next().await? {
            writer.locate(&tables.pass_through_blobs(tables, root, column, page.column(0)).await?);
        }
    }
    scan(tables, root, schema, None).await
}

/// A stored result with the rows of each call. A map has one for each.
pub(crate) async fn source(tables: &TableStore, result: &NodeResult, calls: u64) -> Result<Source> {
    let mut counts = Map::new();
    for port in result.tables.keys() {
        let known = match result.counts.get(port) {
            Some(root) => read_integers(tables, root).await?,
            None => vec![1; calls as usize],
        };
        counts.insert(port.clone(), known);
    }
    let routes = match &result.routes {
        Some(root) => Some(Routes::from_numbers(&read_integers(tables, root).await?)),
        None => None,
    };
    Ok(Source { tables: result.tables.clone(), counts, routes, handles: result.proof.ports.clone() })
}

/// Counts of a port that the number of rows alone does not tell.
pub(crate) fn uneven<'a>(op: &OpNode, port: &'a Port) -> Option<&'a Vec<i64>> {
    let counts = port.counts.as_ref().filter(|_| driver(op).is_some())?;
    let expands = matches!(op.kind, OpKind::Compute { .. }) && !aligned(op);
    (expands || counts.iter().any(|count| *count != 1)).then_some(counts)
}

/// Whether every call returns exactly one row, in the order of the calls.
pub(crate) fn aligned(op: &OpNode) -> bool {
    match &op.kind {
        OpKind::Sql(spec) => spec.aligned,
        OpKind::Compute { shape, call, .. } => {
            *shape == tl_graph::ComputeShape::Map1To1
                && call.scope == tl_graph::InvocationScope::Row
                && call.output == tl_graph::OutputDelivery::Single
                && !op.routes_alternatives()
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use tl_source::InMemoryVfs;

    use super::*;

    #[test]
    fn calls_of_two_sources_keep_their_own_turns() {
        let mut vfs = InMemoryVfs::default();
        vfs.add("ops.py", "def double(x: int) -> int: return x * 2\n");
        vfs.add("a.tlane", "from \"ops.py\" import double\nlet n = [1]\nlet a = double(n.value)\n");
        let compiled = crate::engine::compile(&vfs).unwrap();
        let mut op = compiled.graph.nodes[&compiled.names.tables["a.tlane:a"].row.node].clone();
        let schema = op.outputs.pop_first().unwrap().1;
        op.outputs = ["a", "b"].map(|port| (PortId::from(port), schema.clone())).into();
        let source = |turns: &[i64], a: [i64; 3], b: [i64; 3]| Source {
            counts: [("a".into(), a.to_vec()), ("b".into(), b.to_vec())].into(),
            routes: Some(Routes::from_numbers(turns)),
            ..Source::default()
        };
        // Calls return A B A, then A A B, then B.
        let old = source(&[0, 1, 1, 1, 0, 3, 1, 2], [2, 2, 0], [1, 1, 1]);
        // The same calls return B, then B A A, then A.
        let new = source(&[1, 2, 0, 3], [0, 2, 1], [1, 1, 0]);
        let sources = [old, new];
        let merged = |choice: &[usize]| reroute(&op, &sources, &steps(choice)).unwrap().numbers();
        assert_eq!(merged(&[0, 1, 0]), [0, 1, 1, 1, 0, 1, 1, 1, 0, 2, 1, 1]);
        assert_eq!(merged(&[1, 0, 1]), [1, 1, 0, 2, 1, 1, 0, 1]);
        assert_eq!(merged(&[0, 0, 0]), [0, 1, 1, 1, 0, 3, 1, 2]);
    }
}
