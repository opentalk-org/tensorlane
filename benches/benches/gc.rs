//! Retention's referenced-blob set (`fg gc`, design §8): a table of N rows, each holding a
//! distinct blob hash, and a collection that keeps the latest version. The hashes the kept
//! versions reference go to an external sorted set (`fg_store::cache::KeySet`, 64 MB in memory,
//! runs on disk past it), so peak memory should stop growing with them; the bench reports
//! the growth per referenced blob. Each size is collected in its own
//! child process, so each figure is that collection's own peak.
//!
//! `cargo bench -p fg-benches --bench gc` (sizes: `FG_BENCH_ROWS=1000000,10000000`).

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{ArrayRef, RecordBatch, StringArray};
use arrow::datatypes::{Field, Schema};
use fg_benches::{header, peak_rss_mb, time};
use fg_core::Key;
use fg_store::catalog::Catalog;
use fg_store::tables::{SystemColumns, Tables, with_system_columns};

const CHUNK: u64 = 1_000_000;

fn main() {
    if let (Ok(dir), Ok(n)) = (std::env::var("FG_BENCH_DIR"), std::env::var("FG_BENCH_N")) {
        let n: u64 = n.parse().unwrap();
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(child(
            Path::new(&dir),
            n,
            std::env::var("FG_BENCH_COLLECT").is_ok(),
        ));
        return;
    }
    header("gc");
    let sizes = std::env::var("FG_BENCH_ROWS").unwrap_or_else(|_| "1000000,10000000".into());
    let exe = std::env::current_exe().unwrap();
    let mut peaks = Vec::new();
    for n in sizes.split(',') {
        let tmp = tempfile_dir();
        let run = |collect: bool| {
            let mut cmd = std::process::Command::new(&exe);
            cmd.env("FG_BENCH_DIR", &tmp).env("FG_BENCH_N", n);
            if collect {
                cmd.env("FG_BENCH_COLLECT", "1");
            }
            let out = cmd.output().unwrap();
            assert!(
                out.status.success(),
                "{}",
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8(out.stdout).unwrap()
        };
        run(false);
        let line = run(true);
        print!("{line}");
        let peak: f64 = line
            .split("peak RSS ")
            .nth(1)
            .unwrap()
            .split(' ')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        peaks.push((n.parse::<f64>().unwrap(), peak));
        std::fs::remove_dir_all(&tmp).unwrap();
    }
    if let [(n0, p0), .., (n1, p1)] = peaks.as_slice() {
        println!(
            "gc         {:<44} {:.0} bytes per referenced blob",
            "growth of peak RSS",
            (p1 - p0) * 1024.0 * 1024.0 / (n1 - n0)
        );
    }
}

fn tempfile_dir() -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!("fg-bench-gc-{}", std::process::id()));
    std::fs::create_dir_all(&d).unwrap();
    d
}

async fn child(dir: &Path, n: u64, collect: bool) {
    let store_dir = dir.join("store");
    let store = fg_store::Store::open(store_dir.to_str().unwrap(), &dir.join("cache"))
        .await
        .unwrap();
    let tables = Tables::new(store);
    let url = format!("sqlite://{}", dir.join("catalog.db").display());
    let catalog = Catalog::open(&url, "bench", store_dir.to_str().unwrap())
        .await
        .unwrap();
    if !collect {
        write_table(&tables, &catalog, n).await;
        return;
    }
    let (report, s) = time(|| {
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(fg_store::cache::collect(
                &tables,
                &catalog,
                Duration::ZERO,
                &Default::default(),
            ))
        })
    });
    report.unwrap();
    println!(
        "gc         {:<44} {:>8.2} s   peak RSS {:.0} MB",
        format!("{n} referenced blobs, collect"),
        s,
        peak_rss_mb()
    );
}

/// `n` rows, each with a distinct blob hash in a blob field.
async fn write_table(tables: &Tables, catalog: &Catalog, n: u64) {
    catalog.ensure_table("t", "editable").await.unwrap();
    let blob_field = Field::new("file", arrow::datatypes::DataType::Utf8, true)
        .with_metadata(HashMap::from([("fg.blob".to_string(), "1".to_string())]));
    let mut start = 0;
    while start < n {
        let end = (start + CHUNK).min(n);
        let hashes =
            StringArray::from_iter_values((start..end).map(|i| Key::of(&i.to_le_bytes()).to_hex()));
        let user = RecordBatch::try_new(
            Arc::new(Schema::new(vec![blob_field.clone()])),
            vec![Arc::new(hashes) as ArrayRef],
        )
        .unwrap();
        let batch = with_system_columns(
            SystemColumns {
                ids: (start..end).map(|i| i.to_string()).collect(),
                positions: (start..end).map(|i| vec![i]).collect(),
                job: None,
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
