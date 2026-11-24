//! Reading a table whose fragments overlap in `_pos`, as a `by=` output's do
//! (`docs/features/tables.md`, "Table order"): N rows over 1 000 buckets, `_pos` =
//! [bucket, i], written in commits of 4 rows per bucket, each spanning every bucket, with a
//! compaction every `COMPACT_AFTER` commits as the node runtime runs them. Prints the
//! fragments and chains (the most fragments that overlap, which a read merges), a full scan
//! of every column, the same scan of the same rows written in `_pos` order, and the same after
//! compacting until the fragments stop changing (its time and the process's peak RSS).
//!
//! `cargo bench -p fg-benches --bench by_order` (`FG_BENCH_ROWS`, default
//! 1000000).

use std::sync::Arc;
use std::time::Instant;

use arrow::array::{ArrayRef, AsArray, Int64Array, RecordBatch};
use fg_benches::{RUNS, header, peak_rss_mb, report_rate};
use fg_store::tables::{COMPACT_AFTER, Compaction, SystemColumns, Tables, with_system_columns};
use futures::TryStreamExt;
use lance::Dataset;

const BUCKETS: u64 = 1000;
const PER_COMMIT: u64 = 4;

fn rows(positions: Vec<(u64, u64)>) -> RecordBatch {
    let x = Int64Array::from_iter_values(positions.iter().map(|(b, i)| (b * 1_000_000 + i) as i64));
    let user = RecordBatch::try_from_iter([("x", Arc::new(x) as ArrayRef)]).unwrap();
    with_system_columns(
        SystemColumns {
            ids: positions.iter().map(|(b, i)| format!("b{b}-{i}")).collect(),
            positions: positions.iter().map(|(b, i)| vec![*b, *i]).collect(),
            job: Some("job-bench".into()),
            parents: None,
            call: None,
        },
        &user,
    )
    .unwrap()
}

/// Fragments with rows, and chains: fragments sorted by first `_pos`, each in the first
/// chain that ends before it starts.
async fn layout(ds: &Dataset) -> (usize, usize) {
    let projection = ds.schema().project(&["_pos"]).unwrap();
    let mut spans = Vec::new();
    for f in ds.get_fragments() {
        let n = f.count_rows(None).await.unwrap();
        if n == 0 {
            continue;
        }
        let b = f.take(&[0, n as u32 - 1], &projection).await.unwrap();
        let pos = b.column(0).as_list::<i32>();
        let at = |i: usize| {
            pos.value(i)
                .as_primitive::<arrow::datatypes::Int64Type>()
                .values()
                .to_vec()
        };
        spans.push((at(0), at(1)));
    }
    spans.sort();
    let mut ends: Vec<Vec<i64>> = Vec::new();
    for (first, last) in &spans {
        match ends.iter_mut().find(|e| **e < *first) {
            Some(e) => *e = last.clone(),
            None => ends.push(last.clone()),
        }
    }
    (spans.len(), ends.len())
}

async fn scans(tables: &Tables, table: &str, n: u64, what: &str) {
    let ds = tables.latest(table).await.unwrap().unwrap();
    let (fragments, chains) = layout(&ds).await;
    println!("by_order   {table}, {what}: fragments {fragments}, chains {chains}");
    let mut rates = Vec::new();
    for _ in 0..RUNS {
        let t = Instant::now();
        let mut s = tables.scan_stream(&ds, None, None, 8192).await.unwrap();
        let mut read = 0;
        while let Some(b) = s.try_next().await.unwrap() {
            read += b.num_rows() as u64;
        }
        assert_eq!(read, n);
        rates.push(n as f64 / t.elapsed().as_secs_f64() / 1e6);
    }
    report_rate(
        "by_order",
        &format!("scan {table}, {what}"),
        "Mrows/s",
        rates,
    );
}

fn main() {
    header("by_order");
    let n: u64 = std::env::var("FG_BENCH_ROWS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1_000_000);
    let rt = tokio::runtime::Runtime::new().unwrap();
    let tmp = fg_testing::TempStore::new();
    rt.block_on(async {
        let store = fg_store::Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let tables = Tables::new(store);
        let per_bucket = n / BUCKETS;
        let t = Instant::now();
        for (k, from) in (0..per_bucket).step_by(PER_COMMIT as usize).enumerate() {
            let to = (from + PER_COMMIT).min(per_bucket);
            let b = rows(
                (0..BUCKETS)
                    .flat_map(|b| (from..to).map(move |i| (b, i)))
                    .collect(),
            );
            tables.upsert_rows("by", vec![b]).await.unwrap();
            if (k as u32 + 1).is_multiple_of(COMPACT_AFTER) {
                tables.compact("by", Compaction::Merge).await.unwrap();
            }
        }
        println!(
            "by_order   wrote {n} rows in {} commits in {:.1} s",
            per_bucket.div_ceil(PER_COMMIT),
            t.elapsed().as_secs_f64()
        );
        for from in (0..BUCKETS).step_by(100) {
            let b = rows(
                (from..from + 100)
                    .flat_map(|b| (0..per_bucket).map(move |i| (b, i)))
                    .collect(),
            );
            tables.append_rows("flat", vec![b]).await.unwrap();
        }
        scans(&tables, "flat", n, "in order").await;
        scans(&tables, "by", n, "as written").await;
        let t = Instant::now();
        let mut compactions = 0;
        let mut fragments = tables
            .latest("by")
            .await
            .unwrap()
            .unwrap()
            .fragments()
            .len();
        while compactions < 8
            && tables
                .compact("by", Compaction::Merge)
                .await
                .unwrap()
                .is_some()
        {
            compactions += 1;
            let now = tables
                .latest("by")
                .await
                .unwrap()
                .unwrap()
                .fragments()
                .len();
            if now == fragments {
                break;
            }
            fragments = now;
        }
        println!(
            "by_order   {compactions} compactions in {:.1} s, peak RSS {:.0} MB",
            t.elapsed().as_secs_f64(),
            peak_rss_mb()
        );
        scans(&tables, "by", n, "compacted").await;
    });
}
