//! The coordinator's commit sequence (checklist C-PERF-006): 10 concurrent committers each
//! record commits in the catalog, the way node runtimes report durable commits. SQLite by
//! default; `FG_BENCH_POSTGRES=postgres://…` adds Postgres.
//!
//! `cargo bench -p fg-benches --bench catalog`

use std::sync::Arc;
use std::time::Instant;

use fg_benches::{RUNS, header, report_latency, report_rate};
use fg_store::catalog::Catalog;

const COMMITTERS: usize = 10;
const PER_COMMITTER: usize = 200;

fn main() {
    header("catalog");
    let rt = tokio::runtime::Runtime::new().unwrap();
    let tmp = fg_testing::TempStore::new();
    let mut urls = vec![("sqlite", tmp.catalog_url())];
    if let Ok(pg) = std::env::var("FG_BENCH_POSTGRES") {
        urls.push(("postgres", pg));
    }
    for (kind, url) in urls {
        let cat = Arc::new(
            rt.block_on(Catalog::open(&url, "bench", "/tmp/bench"))
                .unwrap(),
        );
        let mut rates = Vec::new();
        let mut latencies = Vec::new();
        for run in 0..RUNS {
            let t = Instant::now();
            let lat: Vec<Vec<f64>> = rt.block_on(async {
                let tasks: Vec<_> = (0..COMMITTERS)
                    .map(|c| {
                        let cat = cat.clone();
                        tokio::spawn(async move {
                            let mut lat = Vec::with_capacity(PER_COMMITTER);
                            for i in 0..PER_COMMITTER {
                                let t = Instant::now();
                                cat.record_commit(
                                    &format!("t{c}"),
                                    (run * PER_COMMITTER + i) as u64,
                                    Some("job-bench"),
                                    1000,
                                    None,
                                )
                                .await
                                .unwrap();
                                lat.push(t.elapsed().as_secs_f64() * 1e3);
                            }
                            lat
                        })
                    })
                    .collect();
                let mut out = Vec::new();
                for t in tasks {
                    out.push(t.await.unwrap());
                }
                out
            });
            rates.push((COMMITTERS * PER_COMMITTER) as f64 / t.elapsed().as_secs_f64());
            latencies.extend(lat.into_iter().flatten());
        }
        let input = format!("{kind}, {COMMITTERS} committers");
        report_rate("catalog", &input, "commits/s", rates);
        report_latency("catalog", &format!("{input}, ack latency"), "ms", latencies);
    }
}
