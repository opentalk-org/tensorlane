//! Edges between stages (checklist C-PERF-011): rows a stage hands to the next, in table
//! order, on a 64 MB node budget. In memory, a reader keeping up with its producer; spilled,
//! a reader that lags, so the stored edge writes the batches past the budget to a local
//! Arrow IPC file and the reader reads them back in order.
//! Reordering for ordered readers is measured by the `reorder` bench.
//!
//! `cargo bench -p fg-benches --bench edge` (`FG_BENCH_ROWS`, default 2000000).

use std::sync::Arc;

use arrow::array::{ArrayRef, BinaryArray, RecordBatch, StringArray};
use fg_benches::{RUNS, header, peak_rss_mb, report_rate, time};
use fg_node::execution::{EdgeKind, Msg, edge};

const BATCH_ROWS: u64 = 1024;
/// The node budget the edge draws on: 64 MB, so the lagging reader's edge spills.
fn budget() -> fg_core::Budget {
    fg_core::Budget::new(64 << 20)
}

/// A batch of rows of about 100 bytes: an `_id` and a 64-byte payload.
fn batch(start: u64) -> RecordBatch {
    RecordBatch::try_from_iter([
        (
            "_id",
            Arc::new(StringArray::from_iter_values(
                (start..start + BATCH_ROWS).map(|i| format!("{i:012}")),
            )) as ArrayRef,
        ),
        (
            "payload",
            Arc::new(BinaryArray::from_iter_values(
                (start..start + BATCH_ROWS).map(|i| {
                    let mut v = vec![0u8; 64];
                    v[..8].copy_from_slice(&i.to_le_bytes());
                    v
                }),
            )) as ArrayRef,
        ),
    ])
    .unwrap()
}

fn main() {
    header("edge");
    let n: u64 = std::env::var("FG_BENCH_ROWS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(2_000_000)
        / BATCH_ROWS
        * BATCH_ROWS;
    let rt = tokio::runtime::Runtime::new().unwrap();
    let batches: Vec<RecordBatch> = (0..n).step_by(BATCH_ROWS as usize).map(batch).collect();
    let bytes: usize = batches.iter().map(|b| b.get_array_memory_size()).sum();
    let mut mem_rows = Vec::new();
    let mut spill_rows = Vec::new();
    let mut spill_mb = Vec::new();
    for _ in 0..RUNS {
        let (_, s) = time(|| {
            rt.block_on(async {
                let (tx, mut rx) = edge(EdgeKind::Stored, &budget());
                let send = {
                    let batches = batches.clone();
                    tokio::spawn(async move {
                        for b in batches {
                            tx.send(Msg::rows(b, true)).await.unwrap();
                        }
                    })
                };
                let mut rows = 0u64;
                while let Some(m) = rx.recv().await.unwrap() {
                    rows += m.batch.num_rows() as u64;
                }
                send.await.unwrap();
                assert_eq!(rows, n);
            })
        });
        mem_rows.push(n as f64 / s / 1e6);
        let (_, s) = time(|| {
            rt.block_on(async {
                let (tx, mut rx) = edge(EdgeKind::Stored, &budget());
                for b in &batches {
                    tx.send(Msg::rows(b.clone(), true)).await.unwrap();
                }
                drop(tx);
                let mut next = 0u64;
                while let Some(m) = rx.recv().await.unwrap() {
                    let ids = m
                        .batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap();
                    assert_eq!(ids.value(0), format!("{next:012}"), "in order");
                    next += m.batch.num_rows() as u64;
                }
                assert_eq!(next, n);
            })
        });
        spill_rows.push(n as f64 / s / 1e6);
        spill_mb.push(bytes as f64 / s / 1e6);
    }
    let input = format!("{n} rows of ~{} B", bytes as u64 / n);
    report_rate("edge", &format!("in memory, {input}"), "M rows/s", mem_rows);
    report_rate("edge", &format!("spilled, {input}"), "M rows/s", spill_rows);
    report_rate("edge", &format!("spilled, {input}"), "MB/s", spill_mb);
    println!(
        "edge       {:<44} peak RSS {:.0} MB (the rows themselves: {:.0} MB)",
        input,
        peak_rss_mb(),
        bytes as f64 / 1e6
    );
}
