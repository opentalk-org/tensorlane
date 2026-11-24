//! Queries of one job's rows in `fg.calls`, as `fg ui` and `fg sql` run them, over a history
//! of `JOBS` jobs written in order through `SystemWriter`, as a node runtime writes them,
//! with the BTREE on `job` a project host gives them (`fg_store::system::index_by_job`).
//! Job ids are hex that look random, as `fg_core::new_job_id` makes them, but the same in
//! every run: zone maps prune by the ids' order. In the `interleaved` history
//! one continuous job owns every 10th call from the first to the last. Each query reads the
//! middle job; `op = …` matches half of all calls, a filter no index narrows.
//!
//! `cargo bench -p fg-benches --bench system` (`FG_BENCH_ROWS`, default 1000000,10000000).

use std::sync::Arc;

use fg_benches::{RUNS, header, report_latency, time};
use fg_store::catalog::Catalog;
use fg_store::sql::{Params, Snapshot, SqlEngine};
use fg_store::system::{CallEvent, SystemWriter};
use fg_store::tables::Tables;
use futures::TryStreamExt;

const JOBS: u64 = 100;
const FLUSH: u64 = 100_000;

fn main() {
    header("system");
    let sizes: Vec<u64> = std::env::var("FG_BENCH_ROWS")
        .unwrap_or_else(|_| "1000000,10000000".into())
        .split(',')
        .map(|s| s.parse().unwrap())
        .collect();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let ids: Vec<String> = (0..=JOBS).map(job_id).collect();
    let (middle, continuous) = (&ids[JOBS as usize / 2], &ids[JOBS as usize]);
    for n in sizes {
        for interleaved in [false, true] {
            let tmp = fg_testing::TempStore::new();
            let mut flushes = Vec::new();
            let sql = rt.block_on(async {
                let store = fg_store::Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
                    .await
                    .unwrap();
                let catalog = Catalog::open(&tmp.catalog_url(), "p", store.uri())
                    .await
                    .unwrap();
                let tables = Arc::new(Tables::new(store));
                fg_store::system::index_by_job(&tables).await.unwrap();
                let writer = SystemWriter::new(tables.clone(), None);
                for start in (0..n).step_by(FLUSH as usize) {
                    for i in start..(start + FLUSH).min(n) {
                        let job = match interleaved && i % 10 == 0 {
                            true => continuous,
                            false => &ids[(i * JOBS / n) as usize],
                        };
                        writer.call(call(i, job));
                    }
                    let started = std::time::Instant::now();
                    writer.flush().await.unwrap();
                    flushes.push(started.elapsed().as_secs_f64() * 1e3);
                }
                SqlEngine::new(tables, catalog, fg_core::Budget::new(1 << 30))
            });
            let history = match interleaved {
                true => "interleaved",
                false => "jobs in turn",
            };
            report_latency(
                "system",
                &format!("{n} calls, {history}, flush of {FLUSH}"),
                "ms",
                flushes,
            );
            for (what, query) in [
                (
                    "ops per worker",
                    format!(
                        "SELECT op, worker, count(*) FROM fg.calls WHERE job = '{middle}' \
                         GROUP BY op, worker"
                    ),
                ),
                (
                    "500 newest of an op",
                    format!(
                        "SELECT worker, status, started FROM fg.calls WHERE job = '{middle}' \
                         AND op = 'op0' ORDER BY started DESC LIMIT 500"
                    ),
                ),
                (
                    "positions",
                    format!("SELECT max(_pos) FROM fg.calls WHERE job = '{middle}'"),
                ),
                (
                    "SELECT *, 10 rows",
                    format!("SELECT * FROM fg.calls WHERE job = '{middle}' LIMIT 10"),
                ),
                (
                    "op = (no index)",
                    "SELECT count(*) FROM fg.calls WHERE op = 'op0'".to_string(),
                ),
            ] {
                let mut samples = Vec::new();
                for _ in 0..RUNS {
                    let (rows, s) = time(|| {
                        rt.block_on(async {
                            let stream = sql
                                .query(&query, &Params::None, &Snapshot::default())
                                .await
                                .unwrap();
                            let batches: Vec<_> = stream.try_collect().await.unwrap();
                            batches.iter().map(|b| b.num_rows()).sum::<usize>()
                        })
                    });
                    assert!(rows > 0, "{query}");
                    samples.push(s * 1e3);
                }
                let input = format!("{n} calls, {history}, {what}");
                report_latency("system", &input, "ms", samples);
            }
        }
    }
}

/// `job-` and 12 hex digits, scrambled from `i` (SplitMix64).
fn job_id(i: u64) -> String {
    let mut z = i.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    format!("job-{:012x}", (z ^ (z >> 31)) >> 16)
}

fn call(i: u64, job: &str) -> CallEvent {
    CallEvent {
        id: format!("c{i:010}"),
        job: job.to_string(),
        op: format!("op{}", i % 2),
        op_key: "k".into(),
        call_key: None,
        partition: 0,
        worker: format!("w{}", i % 4),
        attempt: 0,
        started: i as i64,
        finished: Some(i as i64 + 1),
        status: "succeeded".into(),
        rows_in: 64,
        rows_out: 64,
        rows_cached: 0,
        cursor: None,
        gpu_seconds: 0.0,
        times: None,
        args: None,
    }
}
