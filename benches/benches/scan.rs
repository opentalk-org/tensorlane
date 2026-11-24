//! Sequential scan of a stored table with computed columns, as a trainer reads it
//! (checklist C-PERF-007): base rows of 1 KB plus two computed columns written as cells, so
//! the columns are data files in the rows' fragments (design §8). The cold run evicts the
//! dataset's files from the page cache first.
//!
//! `cargo bench -p fg-benches --bench scan` (`FG_BENCH_ROWS`, default 1000000).

use std::sync::Arc;

use arrow::array::{ArrayRef, BinaryArray, Float64Array, RecordBatch, StringArray};
use fg_benches::{RUNS, evict, header, report_rate, time};
use fg_store::tables::{CellWrite, SystemColumns, Tables, with_system_columns};
use futures::TryStreamExt;

const ROW_BYTES: usize = 1024;
const CHUNK: u64 = 100_000;

fn main() {
    header("scan");
    let n: u64 = std::env::var("FG_BENCH_ROWS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1_000_000);
    let rt = tokio::runtime::Runtime::new().unwrap();
    let tmp = fg_testing::TempStore::new();
    let tables = rt.block_on(async {
        let store = fg_store::Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let tables = Tables::new(store);
        for start in (0..n).step_by(CHUNK as usize) {
            let end = (start + CHUNK).min(n);
            let payload = BinaryArray::from_iter_values((start..end).map(|i| {
                let mut v = vec![(i % 251) as u8; ROW_BYTES];
                v[..8].copy_from_slice(&i.to_le_bytes());
                v
            }));
            let user =
                RecordBatch::try_from_iter([("audio", Arc::new(payload) as ArrayRef)]).unwrap();
            let batch = with_system_columns(
                SystemColumns {
                    ids: (start..end).map(|i| format!("{i:012}")).collect(),
                    positions: (start..end).map(|i| vec![i]).collect(),
                    job: Some("job-bench".into()),
                    parents: None,
                    call: None,
                },
                &user,
            )
            .unwrap();
            tables.append_rows("t", vec![batch]).await.unwrap();
        }
        for start in (0..n).step_by(CHUNK as usize * 5) {
            let end = (start + CHUNK * 5).min(n);
            let ids = StringArray::from_iter_values((start..end).map(|i| format!("{i:012}")));
            let cells = RecordBatch::try_from_iter([
                ("_id", Arc::new(ids) as ArrayRef),
                (
                    "mos",
                    Arc::new(Float64Array::from_iter_values(
                        (start..end).map(|i| i as f64),
                    )) as ArrayRef,
                ),
                (
                    "text",
                    Arc::new(StringArray::from_iter_values(
                        (start..end).map(|i| format!("transcript of row {i}")),
                    )) as ArrayRef,
                ),
            ])
            .unwrap();
            tables
                .write_cells("t", vec![CellWrite { batch: cells }])
                .await
                .unwrap();
        }
        tables
    });
    let dir = tmp.store().join("tables/t.lance");
    let mut cold = Vec::new();
    let mut warm = Vec::new();
    for _ in 0..RUNS {
        for (out, evicted) in [(&mut cold, true), (&mut warm, false)] {
            if evicted {
                evict(&dir);
            }
            let (bytes, s) = time(|| {
                rt.block_on(async {
                    let ds = tables.latest("t").await.unwrap().unwrap();
                    let mut stream = tables.scan_stream(&ds, None, None, 8192).await.unwrap();
                    let mut bytes = 0usize;
                    while let Some(b) = stream.try_next().await.unwrap() {
                        bytes += b.get_array_memory_size();
                    }
                    bytes
                })
            });
            out.push(bytes as f64 / s / 1e9);
        }
    }
    let input = format!("{n} rows × ~{} KB, 2 computed columns", ROW_BYTES / 1024);
    report_rate("scan", &format!("cold, {input}"), "GB/s", cold);
    report_rate("scan", &format!("warm, {input}"), "GB/s", warm);
}
