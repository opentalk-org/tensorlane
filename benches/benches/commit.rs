//! Commit throughput, node → Lance on a local-dir store (checklist C-PERF-005): new rows of
//! about 100 bytes appended in commits of 64 MB (the commit size of design §7), the same
//! rows upserted by `_id` (the idempotent path a job's commit sink takes), and a computed
//! column written as cells of existing rows.
//!
//! `cargo bench -p fg-benches --bench commit` (`FG_BENCH_ROWS`, default 1000000).

use std::sync::Arc;

use arrow::array::{ArrayRef, BinaryArray, RecordBatch, StringArray};
use fg_benches::{RUNS, header, report_rate, time};
use fg_tables::{CellWrite, SystemColumns, Tables, internal_key_column, with_system_columns};

/// Payload bytes per row; with `_id`, `_pos` and `_job` a row is about 100 bytes.
const PAYLOAD: usize = 64;
/// Rows per commit: about 64 MB of rows.
const COMMIT_ROWS: u64 = 640_000;

fn rows(start: u64, end: u64) -> RecordBatch {
    let payload: Vec<Vec<u8>> = (start..end)
        .map(|i| {
            let mut v = vec![0u8; PAYLOAD];
            v[..8].copy_from_slice(&i.to_le_bytes());
            v
        })
        .collect();
    let user = RecordBatch::try_from_iter([(
        "payload",
        Arc::new(BinaryArray::from_iter_values(payload)) as ArrayRef,
    )])
    .unwrap();
    with_system_columns(
        SystemColumns {
            ids: (start..end).map(|i| format!("{i:012}")).collect(),
            positions: (start..end).map(|i| vec![i]).collect(),
            job: Some("job-bench".into()),
            parents: None,
            call: None,
        },
        &user,
    )
    .unwrap()
}

fn cells(start: u64, end: u64) -> CellWrite {
    let batch = RecordBatch::try_from_iter([
        (
            "_id",
            Arc::new(StringArray::from_iter_values(
                (start..end).map(|i| format!("{i:012}")),
            )) as ArrayRef,
        ),
        (
            "c",
            Arc::new(StringArray::from_iter_values(
                (start..end).map(|i| format!("value-{i}")),
            )) as ArrayRef,
        ),
        (
            internal_key_column("c").as_str(),
            Arc::new(StringArray::from_iter_values(
                (start..end).map(|i| fg_core::Key::of(&i.to_le_bytes()).to_hex()),
            )) as ArrayRef,
        ),
    ])
    .unwrap();
    CellWrite { batch }
}

fn main() {
    header("commit");
    let n: u64 = std::env::var("FG_BENCH_ROWS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1_000_000);
    let rt = tokio::runtime::Runtime::new().unwrap();
    let batches: Vec<RecordBatch> = (0..n)
        .step_by(COMMIT_ROWS as usize)
        .map(|s| rows(s, (s + COMMIT_ROWS).min(n)))
        .collect();
    let bytes: usize = batches.iter().map(|b| b.get_array_memory_size()).sum();
    let mut append = (Vec::new(), Vec::new());
    let mut upsert = (Vec::new(), Vec::new());
    let mut cell = Vec::new();
    let mut small_cells = Vec::new();
    for _ in 0..RUNS {
        let tmp = fg_testing::TempStore::new();
        let tables = rt.block_on(async {
            let store = fg_store::Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
                .await
                .unwrap();
            Tables::new(store)
        });
        let (_, s) = time(|| {
            rt.block_on(async {
                for b in &batches {
                    tables.append_rows("a", vec![b.clone()]).await.unwrap();
                }
            })
        });
        append.0.push(n as f64 / s / 1e6);
        append.1.push(bytes as f64 / s / 1e6);
        // Upsert: the commit sink's path. New rows probe the `_id` index and append.
        let (_, s) = time(|| {
            rt.block_on(async {
                for b in &batches {
                    tables.upsert_rows("u", vec![b.clone()]).await.unwrap();
                }
            })
        });
        upsert.0.push(n as f64 / s / 1e6);
        upsert.1.push(bytes as f64 / s / 1e6);
        let (_, s) = time(|| {
            rt.block_on(async {
                for start in (0..n).step_by(COMMIT_ROWS as usize) {
                    let end = (start + COMMIT_ROWS).min(n);
                    tables
                        .write_cells("a", vec![cells(start, end)])
                        .await
                        .unwrap();
                }
            })
        });
        cell.push(n as f64 / s / 1e6);
        // Cells in small commits over the whole table: the commit rate of a short commit
        // interval, where each commit must cost about its own cells, not the table.
        let small = 16_384u64;
        let (_, s) = time(|| {
            rt.block_on(async {
                for start in (0..n).step_by(small as usize) {
                    let end = (start + small).min(n);
                    tables
                        .write_cells("u", vec![cells(start, end)])
                        .await
                        .unwrap();
                }
            })
        });
        small_cells.push(n as f64 / s / 1e6);
    }
    let input = format!("{n} rows of ~{} B", bytes as u64 / n);
    report_rate("commit", &format!("append, {input}"), "M rows/s", append.0);
    report_rate("commit", &format!("append, {input}"), "MB/s", append.1);
    report_rate(
        "commit",
        &format!("upsert new rows, {input}"),
        "M rows/s",
        upsert.0,
    );
    report_rate(
        "commit",
        &format!("upsert new rows, {input}"),
        "MB/s",
        upsert.1,
    );
    report_rate(
        "commit",
        &format!("cells of a column, {n} rows"),
        "M rows/s",
        cell,
    );
    report_rate(
        "commit",
        &format!("cells in 16k-row commits, {n} rows"),
        "M rows/s",
        small_cells,
    );
}
