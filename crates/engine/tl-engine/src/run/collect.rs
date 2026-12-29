//! From the receipts of units to the tables of a stage. Workers describe the blocks that they store, so a table
//! usually lists them where they are.
use std::ops::Range;

use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use tl_columns::{decode_column, project_batch};
use tl_core::{Map, Result, invalid};
use tl_graph::{OpNode, PortId, Schema};
use tl_storage::Storage;
use tl_tables::{AdoptRequest, BlobRefs, StoredBlocks, TableStore, pack_scope};
use tl_types::{BlockMeta, Extent, PackReceipt, ParentOffset, RouteRun};

use super::merge::{Sink, Source, merge, steps};
use super::moves::Span;
use super::routes::Routes;
use super::units::UnitRun;
use crate::rows::{TableWriter, Written, column_versions, hex};
use crate::sql::lineage;

/// Blocks of a receipt that are fetched ahead.
const READ_AHEAD: usize = 4;
/// Marks a call without a complete result.
pub(crate) const MISSING: i64 = -1;

/// The table of one port. `counts` has the rows of each call, for operations with a call per row.
pub(crate) struct Port {
    pub written: Written,
    pub counts: Option<Vec<i64>>,
}

/// What the units of a stage delivered.
pub(crate) struct Collected {
    pub ports: Map<PortId, Port>,
    pub routes: Option<Routes>,
    /// Rows that an earlier version of the table has as well.
    pub kept: Map<PortId, Vec<Span>>,
}

/// Rows of one port in a receipt, page by page.
fn pages<'a>(
    storage: &'a dyn Storage,
    extents: &'a [Extent],
    schema: &'a Schema,
) -> impl futures_util::Stream<Item = Result<arrow_array::RecordBatch>> + 'a {
    let block = move |extents: &'a [Extent]| async move {
        let data: Vec<Bytes> = storage.read(extents).await?;
        let mut columns = Vec::with_capacity(data.len());
        for data in data {
            columns.push(decode_column(data).await?);
        }
        project_batch(schema, &(0..schema.len()).collect::<Vec<_>>(), columns)
    };
    stream::iter(extents.chunks(schema.len().max(1))).map(block).buffered(READ_AHEAD)
}

struct Delivered<'a> {
    extents: &'a [Extent],
    blocks: &'a [BlockMeta],
    rows: u64,
    parents: &'a [ParentOffset],
    runs: &'a [RouteRun],
}

impl Delivered<'_> {
    /// Whether the blocks are durable, described, in the place of the table, and without rows to leave out.
    fn is_table(&self, scope: &str, width: usize, receipt: &PackReceipt) -> bool {
        let whole = match kept(self.parents, self.rows).as_slice() {
            [] => self.rows == 0,
            [all] => *all == (0..self.rows),
            _ => false,
        };
        whole
            && receipt.durable
            && self.extents.len() == self.blocks.len() * width
            && self.blocks.iter().map(|block| block.rows).sum::<u64>() == self.rows
            && self.extents.iter().all(|extent| pack_scope(&extent.key) == Some(scope))
    }
}

fn delivered<'a>(receipt: &'a PackReceipt, port: &str) -> Result<Delivered<'a>> {
    match receipt.union_routes.get(port) {
        Some(output) => Ok(Delivered {
            extents: &output.extents,
            blocks: &output.blocks,
            rows: output.rows,
            parents: &output.routes.parent_offsets,
            runs: &output.routes.runs,
        }),
        None if receipt.union_routes.is_empty() => Ok(Delivered {
            extents: &receipt.extents,
            blocks: &receipt.blocks,
            rows: receipt.rows,
            parents: &receipt.parent_offsets,
            runs: &[],
        }),
        None => Err(invalid(format!("a receipt says nothing about the output {port}"))),
    }
}

/// Ranges of rows that belong to complete calls.
fn kept(parents: &[ParentOffset], rows: u64) -> Vec<Range<u64>> {
    if parents.is_empty() {
        return std::iter::once(0..rows).collect();
    }
    let mut kept: Vec<Range<u64>> = Vec::new();
    for parent in parents.iter().filter(|parent| parent.completed && parent.child_len > 0) {
        let range = parent.child_start..parent.child_start + parent.child_len;
        match kept.last_mut() {
            Some(last) if last.end == range.start => last.end = range.end,
            _ => kept.push(range),
        }
    }
    kept
}

/// Write the results of units in order. `calls` is the number of driving rows of the whole stage.
pub(crate) async fn collect(sink: Sink<'_>, runs: &[UnitRun], calls: Option<u64>) -> Result<Collected> {
    let depth = runs.iter().map(|run| run.earlier.len()).max().unwrap_or_default();
    let newest: Vec<_> = runs.iter().map(|run| (run.rows.clone(), run.outcome.as_ref().ok())).collect();
    let newest = layer(sink, &newest, calls).await?;
    if depth == 0 {
        return Ok(newest);
    }
    // Several attempts of a unit finished different calls. Each call comes from the latest one that has it.
    let mut sources = vec![Source::from(newest)];
    for attempt in 0..depth {
        let receipts: Vec<_> = runs.iter().map(|run| (run.rows.clone(), run.earlier.get(attempt))).collect();
        sources.push(layer(sink, &receipts, calls).await?.into());
    }
    let has = |source: &Source, call: usize| {
        source.counts.values().all(|counts| counts.get(call).is_some_and(|count| *count >= 0))
    };
    let choose = |call| sources.iter().position(|source| has(source, call)).unwrap_or(0);
    let choice: Vec<_> = (0..calls.unwrap_or_default() as usize).map(choose).collect();
    merge(sink, &sources, &steps(&choice)).await
}

/// One receipt of each unit, with the driving rows of the unit.
type Layer<'a> = [(Option<Range<u64>>, Option<&'a PackReceipt>)];

async fn layer(sink: Sink<'_>, units: &Layer<'_>, calls: Option<u64>) -> Result<Collected> {
    let Sink { op, scope, .. } = sink;
    let mut ports = Map::new();
    for (port, schema) in &op.outputs {
        let mut counts = calls.map(|calls| vec![MISSING; calls as usize]);
        let mut parts = Vec::with_capacity(units.len());
        for (rows, receipt) in units {
            let Some(receipt) = receipt else { continue };
            let part = delivered(receipt, port)?;
            if let Some(counts) = &mut counts {
                count(counts, rows.clone(), part.rows, part.parents)?;
            }
            parts.push((*receipt, part));
        }
        let ready = TableStore::adopts(schema)
            && parts.iter().all(|(receipt, part)| part.is_table(scope, schema.len(), receipt));
        let written =
            if ready { adopt(sink, schema, &parts).await? } else { copy(sink, schema, &parts).await? };
        ports.insert(port.clone(), Port { written, counts });
    }
    let routes = if op.routes_alternatives() { Some(turns(op, units)?) } else { None };
    Ok(Collected { ports, routes, kept: Map::new() })
}

/// How the rows of complete calls take turns.
fn turns(op: &OpNode, units: &Layer<'_>) -> Result<Routes> {
    let mut routes = Routes::default();
    for receipt in units.iter().filter_map(|(_, receipt)| *receipt) {
        let ports = op.outputs.keys().map(|port| delivered(receipt, port)).collect::<Result<Vec<_>>>()?;
        let unit = Routes::of(&ports.iter().map(|port| port.runs).collect::<Vec<_>>())?;
        let mut turns = unit.turns();
        // Every port lists the same calls.
        let calls = ports.first().map_or(0, |port| port.parents.len());
        for call in 0..calls {
            let parents = ports.iter().map(|port| port.parents.get(call)).collect::<Option<Vec<_>>>();
            let parents = parents.ok_or_else(|| invalid("the ports of a receipt have different calls"))?;
            let done = parents.iter().all(|parent| parent.completed);
            let rows = parents.iter().map(|parent| parent.child_len).collect();
            turns.take(rows, done.then_some(&mut routes))?;
        }
        if calls == 0 {
            turns.take(ports.iter().map(|port| port.rows).collect(), Some(&mut routes))?;
        }
    }
    Ok(routes)
}

/// Who wrote blocks: one unit, or several of a run.
fn writer(sink: Sink<'_>, parts: &[(&PackReceipt, Delivered<'_>)]) -> String {
    let partition = match parts {
        [(receipt, _)] => Some(receipt.partition),
        _ => None,
    };
    lineage(&sink.op.id, Some((sink.run, partition)))
}

/// List the blocks of the units in a table. Nothing is read or written but the manifest.
async fn adopt(sink: Sink<'_>, schema: &Schema, parts: &[(&PackReceipt, Delivered<'_>)]) -> Result<Written> {
    let mut blobs = BlobRefs::new();
    let mut columns = vec![Vec::new(); schema.len()];
    for (receipt, part) in parts {
        blobs.extend(receipt.details.blobs.iter().map(|(key, place)| (*key, place.clone())));
        for block in part.blocks {
            for (versions, column) in columns.iter_mut().zip(&block.columns) {
                versions.push(hex(&column.col_id));
            }
        }
    }
    let writer = |receipt: &PackReceipt| lineage(&sink.op.id, Some((sink.run, Some(receipt.partition))));
    let writers: Vec<_> = parts.iter().map(|(receipt, _)| writer(receipt)).collect();
    let stored = parts.iter().zip(&writers).map(|((_, part), lineage)| StoredBlocks {
        extents: part.extents,
        blocks: part.blocks,
        lineage,
    });
    let stored: Vec<_> = stored.collect();
    let request = AdoptRequest { scope: sink.scope, schema, parts: &stored, blobs: &blobs };
    let root = sink.tables.adopt_blocks(request).await?;
    let blocks = stored.iter().map(|part| part.blocks.len() as u64).sum();
    Ok(Written { root, columns: column_versions(&columns), blocks })
}

/// Write the rows of complete calls once more, for a table that cannot list the blocks as they are.
async fn copy(sink: Sink<'_>, schema: &Schema, parts: &[(&PackReceipt, Delivered<'_>)]) -> Result<Written> {
    let mut writer = TableWriter::new(sink.tables, sink.scope, schema, &writer(sink, parts));
    for (receipt, part) in parts {
        writer.locate(&receipt.details.blobs);
        let mut kept = kept(part.parents, part.rows).into_iter().peekable();
        let mut start = 0;
        let mut pages = std::pin::pin!(pages(sink.tables.storage(), part.extents, schema));
        while let Some(page) = pages.try_next().await? {
            let end = start + page.num_rows() as u64;
            while let Some(range) = kept.peek().filter(|range| range.start < end) {
                let (from, to) = (range.start.max(start), range.end.min(end));
                writer.push(page.slice((from - start) as usize, (to - from) as usize)).await?;
                if range.end > end {
                    break;
                }
                kept.next();
            }
            start = end;
        }
        if start != part.rows {
            return Err(invalid("a receipt counts other rows than its chunks hold"));
        }
    }
    writer.finish().await
}

fn count(counts: &mut [i64], split: Option<Range<u64>>, rows: u64, parents: &[ParentOffset]) -> Result<()> {
    let outside = || invalid("a receipt names calls that its unit does not have");
    if parents.is_empty() {
        // A complete unit with one row per call.
        let split = split.unwrap_or(0..counts.len() as u64);
        if split.end - split.start != rows {
            return Err(invalid("a receipt does not tell which calls it covers"));
        }
        counts.get_mut(split.start as usize..split.end as usize).ok_or_else(outside)?.fill(1);
    }
    for parent in parents {
        let count = counts.get_mut(parent.parent_row as usize).ok_or_else(outside)?;
        *count = if parent.completed { i64::try_from(parent.child_len).unwrap_or(i64::MAX) } else { MISSING };
    }
    Ok(())
}

/// Calls without a result on every port.
pub(crate) fn missing(ports: &Map<PortId, Port>) -> Vec<u64> {
    let first = ports.values().next().and_then(|port| port.counts.as_ref());
    let rows = first.into_iter().flatten().enumerate();
    rows.filter(|(_, count)| **count < 0).map(|(row, _)| row as u64).collect()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::Int64Array;
    use tl_objects::{InputFiles, LocalObjects, LocalObjectsConfig};
    use tl_refs::ObjectRefs;
    use tl_run::StoreId;
    use tl_source::InMemoryVfs;
    use tl_storage::{SlabConfig, StorageConfig};
    use tl_tables::encode_chunk;

    use super::*;
    use crate::EngineStores;
    use crate::plan::SCOPE;
    use crate::rows::read_integers;
    use crate::stores::StoresConfig;

    fn stores(dir: &std::path::Path) -> EngineStores {
        let config = LocalObjectsConfig { root: dir.join("store"), lock_dir: dir.join("locks") };
        let objects = Arc::new(LocalObjects::open(config).unwrap());
        let slab = SlabConfig {
            dir: dir.join("slab"),
            store_id: StoreId("store".into()),
            max_bytes: 0,
            ring_files: 1,
            segment_bytes: 4 << 20,
        };
        EngineStores::open(StoresConfig {
            refs: Arc::new(ObjectRefs::new(objects.clone())),
            objects,
            storage: StorageConfig { slab },
            peers: None,
            inputs: InputFiles::default(),
            scratch: dir.join("scratch"),
        })
        .unwrap()
    }

    /// What an attempt leaves that finished the calls with a value.
    async fn receipt(tables: &TableStore, calls: &[Option<i64>]) -> PackReceipt {
        let values: Vec<_> = calls.iter().flatten().copied().collect();
        let rows = values.len() as u64;
        let chunk = encode_chunk(Arc::new(Int64Array::from(values))).await.unwrap();
        let mut pack = tables.storage().pack(SCOPE);
        let extents = vec![pack.push(chunk.data, chunk.hash).unwrap()];
        pack.finish().await.unwrap();
        let mut start = 0;
        let parents = calls.iter().enumerate().map(|(row, value)| {
            let child_len = u64::from(value.is_some());
            start += child_len;
            ParentOffset {
                parent_row: row as u64,
                child_start: start - child_len,
                child_len,
                completed: value.is_some(),
            }
        });
        PackReceipt {
            extents,
            blocks: vec![BlockMeta { rows, columns: vec![chunk.meta] }],
            rows,
            parent_offsets: parents.collect(),
            durable: true,
            run_id: "run".into(),
            stage: "0".into(),
            partition: 0,
            attempt: 1,
            pack_id: 0,
            scope: SCOPE.into(),
            union_routes: Map::new(),
            details: Default::default(),
        }
    }

    #[tokio::test]
    async fn attempts_that_finished_different_calls_complete_each_other() {
        let dir = tempfile::tempdir().unwrap();
        let tables = stores(dir.path()).tables();
        let mut vfs = InMemoryVfs::default();
        vfs.add("ops.py", "def double(x: int) -> int: return x * 2\n");
        vfs.add("a.tlane", "from \"ops.py\" import double\nlet n = [1]\nlet a = double(n.value)\n");
        let source = crate::engine::compile(&vfs).unwrap();
        let op = &source.graph.nodes[&source.names.tables["a.tlane:a"].row.node];
        let sink = Sink { tables: &tables, op, scope: SCOPE, run: "run" };
        let run = |outcome, earlier| UnitRun {
            partition: 0,
            attempt: 2,
            worker: "a".into(),
            rows: Some(0..4),
            call_key: Default::default(),
            outcome: Ok(outcome),
            earlier,
            worker_s: None,
            wait_s: None,
        };
        let newest = receipt(&tables, &[None, Some(20), None, Some(40)]).await;
        let first = receipt(&tables, &[Some(1), Some(2), None, None]).await;
        let runs = [run(newest.clone(), vec![first])];
        let found = collect(sink, &runs, Some(4)).await.unwrap();
        // The newest attempt wins, and only what no attempt finished stays open.
        assert_eq!(missing(&found.ports), [2]);
        assert_eq!(read_integers(&tables, &found.ports[""].written.root).await.unwrap(), [1, 20, 40]);
        assert_eq!(found.ports[""].counts, Some(vec![1, 1, MISSING, 1]));

        // Rows that are not in the store for good are copied into the table.
        let whole = receipt(&tables, &[Some(1), Some(2), Some(3), Some(4)]).await;
        let adopted = collect(sink, &[run(whole.clone(), vec![])], Some(4)).await.unwrap();
        let lost = PackReceipt { durable: false, ..whole };
        let copied = collect(sink, &[run(lost, vec![])], Some(4)).await.unwrap();
        let version = |found: &Collected| found.ports[""].written.columns.clone();
        assert_eq!(version(&adopted), version(&copied), "equal rows have equal versions");
        assert_ne!(adopted.ports[""].written.root, copied.ports[""].written.root);
    }
}
