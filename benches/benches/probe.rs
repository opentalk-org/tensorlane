//! Cache-probe merge (design §7, checklist C-PERF-002): a table's stored cell keys are read
//! from Lance in position order and merged against the keys computed for the same rows.
//! Half the rows hit. Runs once per input size in a child process, so each size reports its
//! own peak memory; the single-core figure pins the child to one CPU with `taskset`.
//!
//! `cargo bench -p fg-benches --bench probe` (sizes: `FG_BENCH_ROWS=1000000,10000000`).

use std::sync::Arc;
use std::time::Instant;

use arrow::array::{ArrayRef, AsArray, Int64Array, RecordBatch, StringArray};
use fg_benches::{RUNS, header, peak_rss_mb, report_rate};
use fg_cache::{cell_keys, merge_probe};
use fg_core::Key;
use fg_tables::{
    SystemColumns, Tables, internal_key_column, internal_recipe_column, with_system_columns,
};
use futures::TryStreamExt;

const CHUNK: u64 = 65_536;

fn main() {
    if let Ok(n) = std::env::var("FG_BENCH_PROBE_CHILD") {
        let threads: usize = std::env::var("FG_BENCH_THREADS").unwrap().parse().unwrap();
        child(n.parse().unwrap(), threads);
        return;
    }
    header("probe");
    let sizes = std::env::var("FG_BENCH_ROWS").unwrap_or_else(|_| "1000000,10000000".into());
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    let exe = std::env::current_exe().unwrap();
    for n in sizes.split(',') {
        for (threads, pin) in [(1, true), (cores, false)] {
            let mut cmd = if pin {
                let mut c = std::process::Command::new("taskset");
                c.args(["-c", "0"]).arg(&exe);
                c
            } else {
                std::process::Command::new(&exe)
            };
            let status = cmd
                .env("FG_BENCH_PROBE_CHILD", n)
                .env("FG_BENCH_THREADS", threads.to_string())
                .status()
                .unwrap();
            assert!(status.success());
        }
    }
}

fn child(n: u64, threads: usize) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async move {
        let tmp = fg_testing::TempStore::new();
        let store = fg_store::Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let tables = Arc::new(Tables::new(store));
        let base = Key::of(b"bench-op");
        write_table(&tables, n, &base).await;
        let ds = Arc::new(tables.latest("t").await.unwrap().unwrap());
        let frags = ds.get_fragments();
        let mut e2e = Vec::new();
        let mut merge_only = Vec::new();
        for _ in 0..RUNS {
            let t = Instant::now();
            let groups: Vec<Vec<_>> = (0..threads)
                .map(|g| {
                    frags
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| i % threads == g)
                        .map(|(_, f)| f.metadata().clone())
                        .collect()
                })
                .collect();
            let tasks: Vec<_> = groups
                .into_iter()
                .filter(|g| !g.is_empty())
                .map(|g| {
                    let ds = ds.clone();
                    tokio::spawn(async move { probe(&ds, g, &base).await })
                })
                .collect();
            let (mut hits, mut busy) = (0u64, 0f64);
            for task in tasks {
                let (h, b) = task.await.unwrap();
                hits += h;
                busy += b;
            }
            let secs = t.elapsed().as_secs_f64();
            assert_eq!(hits, n / 2, "half the rows hit");
            e2e.push(n as f64 / secs / 1e6);
            merge_only.push(n as f64 / (busy / threads as f64) / 1e6);
        }
        let input = format!("{n} rows, 50% hits, {threads} thread(s)");
        report_rate(
            "probe",
            &format!("{input}, scan+key+merge"),
            "M keys/s",
            e2e,
        );
        report_rate(
            "probe",
            &format!("{input}, key+merge"),
            "M keys/s",
            merge_only,
        );
        println!("probe      {input:<44} peak RSS {:.0} MB", peak_rss_mb());
    });
}

/// Probe the rows of some fragments: (hits, seconds spent keying and merging).
async fn probe(
    ds: &lance::Dataset,
    frags: Vec<lance::table::format::Fragment>,
    base: &Key,
) -> (u64, f64) {
    let kc = internal_key_column("c");
    let rc = internal_recipe_column("c");
    let mut sc = ds.scan();
    sc.with_fragments(frags);
    sc.project(&["x", kc.as_str(), rc.as_str()]).unwrap();
    sc.batch_size(CHUNK as usize);
    let mut stream = sc.try_into_stream().await.unwrap();
    let (mut hits, mut busy) = (0u64, 0f64);
    while let Some(b) = stream.try_next().await.unwrap() {
        let t = Instant::now();
        let x: ArrayRef = b.column(0).clone();
        let keys = cell_keys(base, &[x], &[], b.num_rows());
        let found = merge_probe(
            &keys,
            b.column(1).as_string::<i32>(),
            b.column(2).as_string::<i32>(),
            "r1",
        );
        hits += found.iter().filter(|h| **h).count() as u64;
        busy += t.elapsed().as_secs_f64();
    }
    (hits, busy)
}

/// `n` rows with an argument column `x` and the stored keys of a computed column `c`: even
/// rows hold the key their `x` gives (hits), odd rows another key (misses).
async fn write_table(tables: &Tables, n: u64, base: &Key) {
    let mut start = 0;
    while start < n {
        let end = (start + 1_000_000).min(n);
        let x = Int64Array::from_iter_values((start..end).map(|i| i as i64));
        let keys = cell_keys(base, &[Arc::new(x.clone()) as ArrayRef], &[], x.len());
        let stored: StringArray = keys
            .iter()
            .enumerate()
            .map(|(i, k)| {
                Some(if (start as usize + i) % 2 == 0 {
                    k.to_hex()
                } else {
                    Key::of(&k.0).to_hex()
                })
            })
            .collect();
        let user = RecordBatch::try_from_iter([
            ("x", Arc::new(x) as ArrayRef),
            (
                internal_key_column("c").as_str(),
                Arc::new(stored) as ArrayRef,
            ),
            (
                internal_recipe_column("c").as_str(),
                Arc::new(StringArray::from(vec!["r1"; (end - start) as usize])) as ArrayRef,
            ),
        ])
        .unwrap();
        let batch = with_system_columns(
            SystemColumns {
                ids: (start..end).map(|i| i.to_string()).collect(),
                positions: (start..end).map(|i| vec![i]).collect(),
                job: Some("job-bench".into()),
                parents: None,
                call: None,
            },
            &user,
        )
        .unwrap();
        tables.append_rows("t", vec![batch]).await.unwrap();
        start = end;
    }
}
