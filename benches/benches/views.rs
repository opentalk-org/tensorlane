//! Reading a stored filter view: materialized rows vs row references into its input at a
//! fixed version (design §8). The input has rows of 256 B plus an integer; the view keeps
//! 10%, 50% or 90% of them, either as one contiguous range or spread through the table.
//! Readers, all columns:
//! - materialized: a scan of the view's own dataset;
//! - take by address: the input's row addresses at that version, `take_rows` per `CHUNK`;
//! - address ranges: runs of consecutive addresses, read per fragment (`read_ranges`);
//! - filter at version: the view's filter again over the input at that version, late
//!   materialized.
//!
//! `cargo bench -p fg-benches --bench views` (`FG_BENCH_ROWS`, default 1000000).

use std::sync::Arc;
use std::time::Instant;

use arrow::array::{ArrayRef, AsArray, BinaryArray, Int64Array, RecordBatch};
use fg_benches::{RUNS, header, report_rate};
use fg_tables::{ROWADDR_COLUMN, SystemColumns, Tables, with_system_columns};
use futures::{StreamExt, TryStreamExt};

const ROW_BYTES: usize = 256;
const APPEND: u64 = 100_000;
const CHUNK: usize = 8192;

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
    let bucket = Int64Array::from_iter_values(ids.iter().map(|i| bucket(*i) as i64));
    let user = RecordBatch::try_from_iter([
        ("payload", Arc::new(payload) as ArrayRef),
        ("x", Arc::new(x) as ArrayRef),
        ("bucket", Arc::new(bucket) as ArrayRef),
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
    bucket(i) < pct
}

fn bucket(i: u64) -> u64 {
    (i.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32) % 100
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
        let schema = base.schema().clone();
        for pct in [10u64, 50, 90] {
            for (pattern, keep) in [
                (
                    "contiguous",
                    Box::new(move |i: u64| i < n * pct / 100) as Box<dyn Fn(u64) -> bool>,
                ),
                ("spread", Box::new(move |i: u64| spread(i, pct))),
            ] {
                let view = format!("m{pct}{pattern}");
                // One write, as a view's full computation commits its rows.
                let batches: Vec<RecordBatch> = (0..n)
                    .step_by(APPEND as usize)
                    .filter_map(|start| rows(start, (start + APPEND).min(n), &keep))
                    .collect();
                tables.append_rows(&view, batches).await.unwrap();
                let m = tables.latest(&view).await.unwrap().unwrap();
                let (mut addrs, mut xs) = (Vec::new(), Vec::new());
                let mut scan = tables.scan_addressed(&base, CHUNK).await.unwrap();
                while let Some(b) = scan.try_next().await.unwrap() {
                    let a = b.column_by_name(ROWADDR_COLUMN).unwrap();
                    let a = a.as_primitive::<arrow::datatypes::UInt64Type>();
                    let x = b
                        .column_by_name("x")
                        .unwrap()
                        .as_primitive::<arrow::datatypes::Int64Type>();
                    for i in 0..b.num_rows() {
                        if keep(x.value(i) as u64) {
                            addrs.push(a.value(i));
                            xs.push(x.value(i));
                        }
                    }
                }
                let selected = addrs.len() as f64;
                // Without stable row ids, row ids are row addresses at the version read.
                let first = base
                    .take_rows(&addrs[..CHUNK.min(addrs.len())], schema.clone())
                    .await
                    .unwrap();
                let got = first
                    .column_by_name("x")
                    .unwrap()
                    .as_primitive::<arrow::datatypes::Int64Type>();
                assert_eq!(got.values(), &xs[..got.len()]);
                let mut mat = Vec::new();
                let mut refs = Vec::new();
                let (mut refilter, mut ranged) = (Vec::new(), Vec::new());
                let mut ranges: Vec<(u64, Vec<std::ops::Range<u64>>)> = Vec::new();
                for a in &addrs {
                    let (f, o) = (a >> 32, a & 0xffff_ffff);
                    match ranges.last_mut() {
                        Some((lf, rs)) if *lf == f => match rs.last_mut() {
                            Some(r) if r.end == o => r.end += 1,
                            _ => rs.push(o..o + 1),
                        },
                        _ => ranges.push((f, std::iter::once(o..o + 1).collect())),
                    }
                }
                let n_ranges: usize = ranges.iter().map(|(_, r)| r.len()).sum();
                let input = format!(
                    "{pct}% {pattern}, {} rows in {n_ranges} ranges",
                    addrs.len()
                );
                let filter = match pattern {
                    "contiguous" => format!("x < {}", n * pct / 100),
                    _ => format!("bucket < {pct}"),
                };
                for _ in 0..RUNS {
                    let t = Instant::now();
                    let mut s = m.scan().try_into_stream().await.unwrap();
                    let mut got = 0;
                    while let Some(b) = s.try_next().await.unwrap() {
                        got += b.num_rows();
                    }
                    assert_eq!(got, addrs.len());
                    mat.push(selected / t.elapsed().as_secs_f64() / 1e6);
                    let t = Instant::now();
                    let mut got = 0;
                    for chunk in addrs.chunks(CHUNK) {
                        got += base
                            .take_rows(chunk, schema.clone())
                            .await
                            .unwrap()
                            .num_rows();
                    }
                    assert_eq!(got, addrs.len());
                    refs.push(selected / t.elapsed().as_secs_f64() / 1e6);
                    let t = Instant::now();
                    let mut got = 0;
                    for (f, r) in &ranges {
                        let frag = base.get_fragment(*f as usize).unwrap();
                        let reader = frag
                            .open(
                                base.schema(),
                                lance::dataset::fragment::FragReadConfig::default(),
                            )
                            .await
                            .unwrap();
                        let mut st = reader
                            .read_ranges(r.clone().into(), CHUNK as u32)
                            .await
                            .unwrap();
                        while let Some(b) = st.next().await {
                            got += b.await.unwrap().num_rows();
                        }
                    }
                    assert_eq!(got, addrs.len());
                    ranged.push(selected / t.elapsed().as_secs_f64() / 1e6);
                    let t = Instant::now();
                    let mut sc = base.scan();
                    sc.filter(&filter).unwrap();
                    sc.materialization_style(
                        lance::dataset::scanner::MaterializationStyle::AllLate,
                    );
                    let mut st = sc.try_into_stream().await.unwrap();
                    let mut got = 0;
                    while let Some(b) = st.try_next().await.unwrap() {
                        got += b.num_rows();
                    }
                    assert_eq!(got, addrs.len());
                    refilter.push(selected / t.elapsed().as_secs_f64() / 1e6);
                }
                for (reader, rates) in [
                    ("materialized", mat),
                    ("take by address", refs),
                    ("address ranges", ranged),
                    ("filter at version", refilter),
                ] {
                    report_rate("views", &format!("{reader}, {input}"), "Mrows/s", rates);
                }
            }
        }
    });
}
