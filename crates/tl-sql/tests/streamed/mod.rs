//! Inputs beyond the dense budget stream through sorted key partitions. The
//! result equals a fresh query, an unchanged rerun computes nothing and an
//! edit of a few keys recomputes only their partitions.
use crate::{DataFusion, PartitionCache, View};
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::compute::concat_batches;
use futures::{StreamExt, TryStreamExt, stream};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering::Relaxed},
};
use std::time::Instant;
use tl_core::{Map, Result, runtime};
use tl_graph::{Field, Schema, SqlSpec, TypeSpec};

/// The worker disk cache stores at most one MiB per partition.
const ENTRY: usize = 1 << 20;
const POOL: usize = 32 << 20;
/// DataFusion's own plan needs more: a 32 MiB pool fails its final sort
/// after a large aggregate. The reference only has to be right.
const FRESH: usize = 1 << 30;

fn spec(query: &str, columns: &[&[&str]]) -> SqlSpec {
    SqlSpec {
        query: query.into(),
        incremental: true,
        volatile: false,
        mask: false,
        computed_filter: false,
        aligned: false,
        columns: columns.iter().map(|c| c.iter().map(|n| n.to_string()).collect()).collect(),
        system_inputs: Default::default(),
        provenance: Default::default(),
    }
}

fn nullable(ty: TypeSpec) -> TypeSpec {
    TypeSpec::Nullable(Box::new(ty))
}

/// `(id, k, v)` generated page by page, so the harness never holds the table.
/// Row `i < hot` has key -1; one row in 997 has a NULL key. `v` is 96 bytes
/// and differs, at the same length, for keys in `edited`. `reshaped` deletes
/// key 5000, lengthens the values of key 12345 and duplicates key 700's rows.
#[derive(Clone)]
struct Table {
    rows: usize,
    keys: i64,
    hot: usize,
    edited: Vec<i64>,
    reshaped: bool,
    read: Arc<AtomicU64>,
}

impl Table {
    fn schema() -> Schema {
        vec![
            Field::new("id", TypeSpec::Int),
            Field::new("k", nullable(TypeSpec::Int)),
            Field::new("v", TypeSpec::Str),
        ]
    }

    fn stream(&self) -> impl futures::Stream<Item = Result<RecordBatch>> + Send + 'static {
        let table = self.clone();
        stream::iter((0..table.rows).step_by(4096)).map(move |start| {
            let end = (start + 4096).min(table.rows);
            let (mut ids, mut keys, mut values) = (Vec::new(), Vec::new(), Vec::new());
            for i in start..end {
                let id = i as i64;
                let key = if i < table.hot {
                    Some(-1)
                } else if i % 997 == 0 {
                    None
                } else {
                    Some(id.wrapping_mul(7919) % table.keys)
                };
                let salt = if key.is_some_and(|k| table.edited.contains(&k)) { 7 } else { 3 };
                let mut value = format!("{:0>96}", id * salt);
                if table.reshaped {
                    match key {
                        // A deleted key, a longer value and inserted rows.
                        Some(5_000) => continue,
                        Some(12_345) => value.push_str(&"x".repeat(40)),
                        Some(700) => {
                            ids.push(id + 10_000_000);
                            keys.push(key);
                            values.push(value.clone());
                        }
                        _ => {}
                    }
                }
                ids.push(id);
                keys.push(key);
                values.push(value);
            }
            let columns: Vec<ArrayRef> = vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(Int64Array::from(keys)),
                Arc::new(StringArray::from(values)),
            ];
            let page =
                RecordBatch::try_new(crate::arrow_schema(&Self::schema())?, columns).map_err(runtime)?;
            table.read.fetch_add(page.get_array_memory_size() as u64, Relaxed);
            Ok(page)
        })
    }
}

/// `(k, w)`: a smaller right side for joins, every key 0..keys once or twice.
fn right(keys: i64, edited: i64) -> (Schema, RecordBatch) {
    let schema = vec![Field::new("k", nullable(TypeSpec::Int)), Field::new("w", TypeSpec::Int)];
    let k = (0..keys).chain((0..keys).step_by(5)).map(Some).collect::<Vec<_>>();
    let w = k.iter().map(|k| k.unwrap() * if k == &Some(edited) { 11 } else { 1 }).collect::<Vec<_>>();
    let columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(k)), Arc::new(Int64Array::from(w))];
    let page = RecordBatch::try_new(crate::arrow_schema(&schema).unwrap(), columns).unwrap();
    (schema, page)
}

struct Accelerated {
    sql: DataFusion,
    reused: Arc<AtomicU64>,
    computed: Arc<AtomicU64>,
    computed_rows: Arc<AtomicU64>,
}

impl Accelerated {
    fn new(tag: &str) -> Result<Self> {
        Self::with_pool(tag, POOL)
    }

    fn with_pool(tag: &str, pool: usize) -> Result<Self> {
        let [reused, computed, computed_rows] = [(); 3].map(|_| Arc::new(AtomicU64::new(0)));
        let store = Arc::new(Mutex::new(Map::new()));
        let (count, rows) = (computed.clone(), computed_rows.clone());
        let disk: PartitionCache = Arc::new(move |key, put: Option<Vec<RecordBatch>>| {
            let (store, count, rows) = (store.clone(), count.clone(), rows.clone());
            Box::pin(async move {
                let mut store = store.lock().unwrap();
                let Some(pages) = put else { return store.get(&key).cloned() };
                count.fetch_add(1, Relaxed);
                rows.fetch_add(pages.iter().map(|p| p.num_rows() as u64).sum(), Relaxed);
                // Mirror the worker cache: oversized entries are not kept.
                if pages.iter().map(|p| p.get_array_memory_size()).sum::<usize>() <= ENTRY {
                    store.insert(key, pages);
                }
                None
            })
        });
        let scope = tl_core::digest("streamed-key-partitions-test", [tag.as_bytes()]);
        let sql =
            DataFusion::with_spill(pool, 2, 4 << 30)?.with_key_partitions(scope, reused.clone(), Some(disk));
        Ok(Self { sql, reused, computed, computed_rows })
    }

    fn counters(&self) -> [u64; 3] {
        [&self.reused, &self.computed, &self.computed_rows].map(|c| c.load(Relaxed))
    }
}

type Inputs = Vec<(Schema, futures::stream::BoxStream<'static, Result<RecordBatch>>)>;

fn single(table: Table) -> impl Fn() -> Inputs {
    move || vec![(Table::schema(), table.stream().boxed())]
}

async fn collect(sql: &DataFusion, spec: &SqlSpec, inputs: Inputs) -> Result<RecordBatch> {
    let batches = sql.view(spec, inputs)?;
    let schema = batches.schema().clone();
    let pages = batches.try_collect::<Vec<_>>().await?;
    concat_batches(&schema, &pages).map_err(runtime)
}

/// Peak resident set since the last reset, in MiB.
fn peak_mib(reset: bool) -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let kib = status
        .lines()
        .find_map(|l| l.strip_prefix("VmHWM:"))
        .and_then(|v| v.trim().trim_end_matches("kB").trim().parse::<u64>().ok())
        .unwrap_or(0);
    if reset {
        // "5" resets VmHWM to the current RSS on Linux.
        std::fs::write("/proc/self/clear_refs", "5").expect("reset peak RSS");
    }
    kib >> 10
}

/// Run accelerated and fresh, check equality and return the work done:
/// (recomputed partitions, rows neither reused nor cached, output rows).
async fn step(
    engine: &Accelerated,
    spec: &SqlSpec,
    inputs: impl Fn() -> Inputs,
    label: &str,
) -> Result<(u64, u64)> {
    let before = engine.counters();
    peak_mib(true);
    let started = Instant::now();
    let rows = collect(&engine.sql, spec, inputs()).await?;
    let elapsed = started.elapsed();
    let peak = peak_mib(false);
    eprintln!("{label}: accelerated {elapsed:?}, peak RSS {peak} MiB");
    let fresh_started = Instant::now();
    let fresh = collect(&DataFusion::with_spill(FRESH, 2, 4 << 30)?, spec, inputs()).await?;
    let fresh_elapsed = fresh_started.elapsed();
    assert_eq!(rows, fresh, "{label}: accelerated result differs from a fresh query");
    let [reused, computed, computed_rows] = engine.counters();
    let (reused, computed, computed_rows) =
        (reused - before[0], computed - before[1], computed_rows - before[2]);
    let uncached = rows.num_rows() as u64 - reused - computed_rows;
    eprintln!(
        "{label}: {} rows out, {computed} partitions recomputed, {reused} rows reused, {uncached} rows \
         uncached, {elapsed:?} (fresh {fresh_elapsed:?}), peak RSS {peak} MiB",
        rows.num_rows()
    );
    Ok((computed, uncached))
}

const AGGREGATE: &str = r#"SELECT k, COUNT(*) AS n, MAX(v) AS m, SUM(id) AS s FROM "$in0"
    GROUP BY k ORDER BY k DESC NULLS FIRST"#;

#[tokio::test]
async fn streamed_partitions_replay_only_edited_keys() -> Result<()> {
    // About 13 MiB of input: three times the dense budget. Key -1 alone holds
    // about 5 MiB, above the largest buffered key, so it streams uncached.
    let read = Arc::new(AtomicU64::new(0));
    let mut table = Table {
        rows: 100_000,
        keys: 20_000,
        hot: 40_000,
        edited: vec![],
        reshaped: false,
        read: read.clone(),
    };
    let spec = spec(AGGREGATE, &[&["id", "k", "v"]]);
    let engine = Accelerated::new("aggregate")?;
    let (first, hot) = step(&engine, &spec, single(table.clone()), "aggregate first").await?;
    assert!(first > 8, "a 13 MiB input forms many partitions, got {first}");
    assert_eq!(hot, 1, "only the hot key's single group is evaluated without reuse");
    let (again, _) = step(&engine, &spec, single(table.clone()), "aggregate unchanged").await?;
    assert_eq!(again, 0, "an unchanged input recomputes no partition");
    table.edited = vec![17, 9_001, 19_998];
    let (edited, _) = step(&engine, &spec, single(table.clone()), "aggregate edited").await?;
    assert!((1..=3).contains(&edited), "three edited keys recompute at most three partitions, got {edited}");
    // Changed key sizes may move a cut, so allow each change its partition
    // plus one neighbour. The other ten partitions must still be reused.
    table.reshaped = true;
    let (reshaped, _) = step(&engine, &spec, single(table.clone()), "aggregate reshaped").await?;
    assert!(
        (1..=6).contains(&reshaped),
        "three reshaped keys recompute at most six partitions, got {reshaped}"
    );
    assert!(read.load(Relaxed) > 4 * (12 << 20), "every run reads its complete input");
    Ok(())
}

#[tokio::test]
async fn streamed_join_replays_only_the_partition_of_an_edited_right_key() -> Result<()> {
    let query = r#"SELECT a.id, a.k, b.w FROM "$in0" a JOIN "$in1" b ON a.k = b.k
        ORDER BY a.k NULLS LAST, a.id, b.w"#;
    let spec = spec(query, &[&["id", "k", "v"], &["k", "w"]]);
    let table =
        Table { rows: 60_000, keys: 20_000, hot: 0, edited: vec![], reshaped: false, read: Arc::default() };
    let engine = Accelerated::new("join")?;
    let inputs = |edited: i64| {
        let table = table.clone();
        move || -> Inputs {
            let (schema, page) = right(20_000, edited);
            vec![(Table::schema(), table.stream().boxed()), (schema, stream::iter([Ok(page)]).boxed())]
        }
    };
    let (first, _) = step(&engine, &spec, inputs(-5), "join first").await?;
    assert!(first > 4, "got {first}");
    let (edited, uncached) = step(&engine, &spec, inputs(4_321), "join edited").await?;
    assert_eq!(edited, 1, "one edited right key recomputes exactly its partition");
    assert_eq!(uncached, 0);
    Ok(())
}

#[tokio::test]
async fn a_pool_too_small_for_buffered_partitions_runs_the_plain_plan() -> Result<()> {
    // 16 MiB cannot hold back half for the sorts and still buffer two 4 MiB
    // partitions, so the query must run unpartitioned rather than fail.
    let table =
        Table { rows: 60_000, keys: 20_000, hot: 0, edited: vec![], reshaped: false, read: Arc::default() };
    let spec = spec(AGGREGATE, &[&["id", "k", "v"]]);
    let engine = Accelerated::with_pool("small-pool", 16 << 20)?;
    let (computed, uncached) = step(&engine, &spec, single(table.clone()), "small pool").await?;
    assert_eq!((computed, engine.counters()[0]), (0, 0), "no partition is computed or reused");
    assert!(uncached > 0);
    Ok(())
}

/// A small run by default. For the measurement at about 110 MiB of input,
/// run alone in release with `TL_SQL_MEASURE_ROWS=800000`:
/// `cargo test --release -p tl-sql streamed_measure -- --nocapture`.
#[tokio::test]
async fn streamed_measure() -> Result<()> {
    let read = Arc::new(AtomicU64::new(0));
    // Peak memory must not grow with the table: compare separate processes
    // at TL_SQL_MEASURE_ROWS=400000 and 800000.
    let rows = std::env::var("TL_SQL_MEASURE_ROWS").map_or(Ok(20_000), |v| v.parse()).map_err(runtime)?;
    let pool = std::env::var("TL_SQL_MEASURE_POOL").map_or(Ok(POOL), |v| v.parse()).map_err(runtime)?;
    let mut table =
        Table { rows, keys: rows as i64 / 5, hot: 0, edited: vec![], reshaped: false, read: read.clone() };
    let shape = std::env::var("TL_SQL_MEASURE_QUERY").unwrap_or_else(|_| "aggregate".into());
    if shape == "join" {
        let query = r#"SELECT a.id, a.k, b.w FROM "$in0" a JOIN "$in1" b ON a.k = b.k
            ORDER BY a.k NULLS LAST, a.id, b.w"#;
        let spec = spec(query, &[&["id", "k", "v"], &["k", "w"]]);
        let engine = Accelerated::with_pool("measure-join", pool)?;
        let keys = rows as i64 / 5;
        for (label, edited) in [("first", -5), ("unchanged", -5), ("edited", keys / 2)] {
            read.store(0, Relaxed);
            let inputs = || -> Inputs {
                let (schema, page) = right(keys, edited);
                vec![(Table::schema(), table.stream().boxed()), (schema, stream::iter([Ok(page)]).boxed())]
            };
            step(&engine, &spec, inputs, label).await?;
        }
        return Ok(());
    }
    let query = match shape.as_str() {
        "aggregate" => AGGREGATE,
        "distinct" => {
            r#"SELECT k, COUNT(DISTINCT v) AS d FROM "$in0" GROUP BY k ORDER BY k DESC NULLS FIRST"#
        }
        "median" => r#"SELECT k, MEDIAN(id) AS m FROM "$in0" GROUP BY k ORDER BY k DESC NULLS FIRST"#,
        "window" => {
            r#"SELECT id, k, SUM(id) OVER (PARTITION BY k ORDER BY id) AS s FROM "$in0"
            ORDER BY k DESC NULLS FIRST, id"#
        }
        other => panic!("unknown TL_SQL_MEASURE_QUERY {other}"),
    };
    let spec = spec(query, &[&["id", "k", "v"]]);
    let engine = Accelerated::with_pool(&format!("measure-{shape}"), pool)?;
    let keys = rows as i64 / 5;
    for (label, edited) in
        [("first", vec![]), ("unchanged", vec![]), ("edited", vec![17, keys / 2 + 1, keys - 2])]
    {
        table.edited = edited;
        read.store(0, Relaxed);
        step(&engine, &spec, single(table.clone()), label).await?;
        eprintln!("{label}: bytes read by accelerated and fresh {} MiB", read.load(Relaxed) >> 20);
    }
    Ok(())
}
