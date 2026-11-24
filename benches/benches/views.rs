//! Reading a stored filter view: its materialized rows vs position references into its
//! input at a fixed version (design §8, `fg_store::tables::read_refs`). The input has 1M rows of
//! 256 B plus an integer, written in 10 appends; each materialized view is one commit. The
//! view keeps 10%, 50% or 90% of the rows as one contiguous range or spread through the
//! table, or half of them in runs of a fixed length: the run length a view needs to be
//! kept as references (`MIN_RUN_ROWS` in the view stage).
//!
//! `cargo bench -p fg-benches --bench views` (`FG_BENCH_ROWS`, default 1000000).

use std::sync::Arc;
use std::time::Instant;

use arrow::array::{ArrayRef, AsArray, BinaryArray, Int64Array, RecordBatch};
use fg_benches::{RUNS, header, report_rate};
use fg_store::tables::{
    ROWADDR_COLUMN, RefTarget, RunBuilder, SystemColumns, Tables, read_refs, with_system_columns,
};
use futures::TryStreamExt;

const ROW_BYTES: usize = 256;

/// Which input rows a view keeps, by their `x`.
type Keep = Box<dyn Fn(u64) -> bool>;
const APPEND: u64 = 100_000;

fn rows(start: u64, end: u64, keep: &dyn Fn(u64) -> bool) -> Option<RecordBatch> {
    let ids: Vec<u64> = (start..end).filter(|i| keep(*i)).collect();
    if ids.is_empty() {
        return None;
    }
    let payload = BinaryArray::from_iter_values(ids.iter().map(|i| {
        let mut v = vec![(i % 251) as u8; ROW_BYTES];
        v[..8].copy_from_slice(&i.to_le_bytes());
        v
    }));
    let x = Int64Array::from_iter_values(ids.iter().map(|i| *i as i64));
    let user = RecordBatch::try_from_iter([
        ("payload", Arc::new(payload) as ArrayRef),
        ("x", Arc::new(x) as ArrayRef),
    ])
    .unwrap();
    Some(
        with_system_columns(
            SystemColumns {
                ids: ids.iter().map(|i| format!("{i:012}")).collect(),
                positions: ids.iter().map(|i| vec![*i]).collect(),
                job: Some("job-bench".into()),
                parents: None,
                call: None,
            },
            &user,
        )
        .unwrap(),
    )
}

/// A deterministic spread of `pct` percent of the rows.
fn spread(i: u64, pct: u64) -> bool {
    (i.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32) % 100 < pct
}

fn main() {
    header("views");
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
        for start in (0..n).step_by(APPEND as usize) {
            let b = rows(start, (start + APPEND).min(n), &|_| true).unwrap();
            tables.append_rows("base", vec![b]).await.unwrap();
        }
        let base = tables.latest("base").await.unwrap().unwrap();
        let mut patterns: Vec<(String, Keep)> = Vec::new();
        for pct in [10u64, 50, 90] {
            patterns.push((
                format!("{pct}% contiguous"),
                Box::new(move |i| i < n * pct / 100),
            ));
            patterns.push((format!("{pct}% spread"), Box::new(move |i| spread(i, pct))));
        }
        for run in [512u64, 1024, 4096, 16384] {
            patterns.push((
                format!("50% in runs of {run}"),
                Box::new(move |i| (i / run) % 2 == 0),
            ));
        }
        for (k, (pattern, keep)) in patterns.iter().enumerate() {
            let view = format!("m{k}");
            let batches: Vec<RecordBatch> = (0..n)
                .step_by(APPEND as usize)
                .filter_map(|start| rows(start, (start + APPEND).min(n), keep))
                .collect();
            tables.append_rows(&view, batches).await.unwrap();
            let m = tables.latest(&view).await.unwrap().unwrap();
            let mut runs = RunBuilder::new(base.clone());
            let mut scan = tables.scan_addressed(&base, None, 8192).await.unwrap();
            while let Some(b) = scan.try_next().await.unwrap() {
                let a = b.column_by_name(ROWADDR_COLUMN).unwrap();
                let a = a.as_primitive::<arrow::datatypes::UInt64Type>();
                let x = b
                    .column_by_name("x")
                    .unwrap()
                    .as_primitive::<arrow::datatypes::Int64Type>();
                for i in 0..b.num_rows() {
                    if keep(x.value(i) as u64) {
                        runs.push(a.value(i)).await.unwrap();
                    }
                }
            }
            let (selected, n_runs) = (runs.rows(), runs.runs());
            let target = RefTarget {
                table: "base".into(),
                version: base.version().version,
                columns: vec![
                    ("payload".into(), "payload".into()),
                    ("x".into(), "x".into()),
                ],
                job: "job-bench".into(),
            };
            let refs_view = format!("r{k}");
            tables
                .write_refs(&refs_view, runs.finish().unwrap(), &target)
                .await
                .unwrap();
            let refs = tables.latest(&refs_view).await.unwrap().unwrap();
            let (mut mat, mut by_ref) = (Vec::new(), Vec::new());
            for _ in 0..RUNS {
                let t = Instant::now();
                let mut s = m.scan().try_into_stream().await.unwrap();
                let mut got = 0;
                while let Some(b) = s.try_next().await.unwrap() {
                    got += b.num_rows() as u64;
                }
                assert_eq!(got, selected);
                mat.push(selected as f64 / t.elapsed().as_secs_f64() / 1e6);
                let t = Instant::now();
                let (_, s) = read_refs(refs.clone(), base.clone(), target.clone(), None).unwrap();
                let mut s = std::pin::pin!(s);
                let mut got = 0;
                let mut last = -1i64;
                while let Some(b) = s.try_next().await.unwrap() {
                    let x = b
                        .column_by_name("x")
                        .unwrap()
                        .as_primitive::<arrow::datatypes::Int64Type>();
                    assert!(x.value(0) > last, "rows come back in input order");
                    last = x.value(x.len() - 1);
                    got += b.num_rows() as u64;
                }
                assert_eq!(got, selected);
                by_ref.push(selected as f64 / t.elapsed().as_secs_f64() / 1e6);
            }
            let input = format!("{pattern}, {selected} rows in {n_runs} runs");
            report_rate("views", &format!("materialized, {input}"), "Mrows/s", mat);
            report_rate("views", &format!("references, {input}"), "Mrows/s", by_ref);
        }
    });
}
