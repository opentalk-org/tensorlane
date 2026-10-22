//! The reorder buffer in front of ordered readers (checklist C-PERF-011, C-EXEC-018).
//! In memory: batches finish in swapped pairs (1, 0, 3, 2, ...), the common case of a few
//! batches in flight. Spilled: batch 0 finishes last, so every other batch waits; past the
//! 64 MB bound (`Config::reorder_bytes`) they go to disk and come back in order.
//!
//! `cargo bench -p fg-benches --bench reorder` (`FG_BENCH_ROWS`, default 2000000).

use std::sync::Arc;

use arrow::array::{ArrayRef, BinaryArray, RecordBatch, StringArray};
use fg_benches::{RUNS, header, peak_rss_mb, report_rate, time};
use fg_execution::{Msg, ReorderBuffer};

const BATCH_ROWS: u64 = 1024;
const BOUND: usize = 64 << 20;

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

fn check(out: &[Msg], next: &mut u64) {
    for m in out {
        let ids = m
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(ids.value(0), format!("{next:012}"), "in order");
        *next += m.batch.num_rows() as u64;
    }
}

fn main() {
    header("reorder");
    let n: u64 = std::env::var("FG_BENCH_ROWS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(2_000_000)
        / (2 * BATCH_ROWS)
        * (2 * BATCH_ROWS);
    let batches: Vec<RecordBatch> = (0..n).step_by(BATCH_ROWS as usize).map(batch).collect();
    let bytes: usize = batches.iter().map(|b| b.get_array_memory_size()).sum();
    let mut mem_rows = Vec::new();
    let mut spill_rows = Vec::new();
    let mut spill_mb = Vec::new();
    for _ in 0..RUNS {
        let (_, s) = time(|| {
            let mut rb = ReorderBuffer::new(BOUND);
            let mut next = 0u64;
            for pair in (0..batches.len()).step_by(2) {
                for i in [pair + 1, pair] {
                    let out = rb
                        .insert(i as u64, Some(Msg::rows(batches[i].clone(), true)))
                        .unwrap();
                    check(&out, &mut next);
                }
            }
            assert_eq!(next, n);
        });
        mem_rows.push(n as f64 / s / 1e6);
        let (_, s) = time(|| {
            let mut rb = ReorderBuffer::new(BOUND);
            let mut next = 0u64;
            for (i, b) in batches.iter().enumerate().skip(1) {
                assert!(
                    rb.insert(i as u64, Some(Msg::rows(b.clone(), true)))
                        .unwrap()
                        .is_empty()
                );
            }
            let out = rb
                .insert(0, Some(Msg::rows(batches[0].clone(), true)))
                .unwrap();
            check(&out, &mut next);
            assert_eq!(next, n);
        });
        spill_rows.push(n as f64 / s / 1e6);
        spill_mb.push(bytes as f64 / s / 1e6);
    }
    let input = format!("{n} rows of ~{} B", bytes as u64 / n);
    report_rate(
        "reorder",
        &format!("pairs swapped, {input}"),
        "M rows/s",
        mem_rows,
    );
    report_rate(
        "reorder",
        &format!("first batch last, {input}"),
        "M rows/s",
        spill_rows,
    );
    report_rate(
        "reorder",
        &format!("first batch last, {input}"),
        "MB/s",
        spill_mb,
    );
    println!(
        "reorder    {:<44} peak RSS {:.0} MB (the rows themselves: {:.0} MB, bound {} MB)",
        input,
        peak_rss_mb(),
        bytes as f64 / 1e6,
        BOUND >> 20
    );
}
