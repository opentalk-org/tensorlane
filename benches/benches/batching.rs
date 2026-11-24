//! Dynamic batching queue (checklist C-PERF-010): rows submitted in table-stage batches,
//! packed by cost into batches of `max_items` and dispatched to a worker that returns at
//! once, so the figure is the queue's own packing rate.
//!
//! `cargo bench -p fg-benches --bench batching` (`FG_BENCH_ROWS`, default 2000000).

use std::sync::Arc;
use std::time::Duration;

use arrow::array::{ArrayRef, Int64Array, RecordBatch};
use fg_benches::{RUNS, header, report_rate, time};
use fg_node::batching::{Batcher, Dispatch, Fit, Outcome, Policy};
use futures::FutureExt;

struct Done;

impl Outcome for Done {
    fn fit(&self, _rows: usize) -> Fit {
        Fit::Ran
    }
}

const SUBMIT_ROWS: usize = 8192;

fn main() {
    header("batching");
    let n: usize = std::env::var("FG_BENCH_ROWS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(2_000_000);
    let rt = tokio::runtime::Runtime::new().unwrap();
    let input = RecordBatch::try_from_iter([(
        "x",
        Arc::new(Int64Array::from_iter_values(0..SUBMIT_ROWS as i64)) as ArrayRef,
    )])
    .unwrap();
    let costs: Vec<f64> = (0..SUBMIT_ROWS)
        .map(|i| ((i * 7919) % 1000) as f64)
        .collect();
    for max_items in [32usize, 256] {
        let mut rates = Vec::new();
        for _ in 0..RUNS {
            let (_, s) = time(|| {
                rt.block_on(async {
                    let dispatch: Dispatch<Done> =
                        Arc::new(|_b: RecordBatch| async { Ok(Done) }.boxed());
                    let batcher = Batcher::spawn(
                        Policy {
                            max_items,
                            max_cost: Some(max_items as f64 * 500.0),
                            max_wait: Duration::from_millis(50),
                            inflight: 8,
                        },
                        dispatch,
                    );
                    let mut tasks = Vec::new();
                    for _ in 0..n / SUBMIT_ROWS {
                        let (b, input, costs) = (batcher.clone(), input.clone(), costs.clone());
                        tasks.push(tokio::spawn(async move { b.submit(input, costs).await }));
                    }
                    for t in tasks {
                        t.await.unwrap().unwrap();
                    }
                })
            });
            rates.push((n / SUBMIT_ROWS * SUBMIT_ROWS) as f64 / s / 1e6);
        }
        report_rate(
            "batching",
            &format!("{n} rows, max_items={max_items}, cost-sorted"),
            "M rows/s",
            rates,
        );
    }
}
