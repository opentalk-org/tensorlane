//! Blob writes and reads (design §7, §8): 1 KB blobs put one by one, each durable on return
//! (`put_bytes`, as call results are); 10 000 blobs of 1 KB and 100 of 64 MB put for one
//! commit (`put_file_later`, then `settle`); and the latency of reading one blob into a fresh
//! disk cache.
//!
//! `cargo bench -p fg-benches --bench blobs` (counts: `FG_BENCH_EACH=1000` durable puts,
//! `FG_BENCH_BIG=100` 64 MB blobs).

use std::path::Path;
use std::time::Instant;

use fg_benches::header;
use fg_store::Store;

fn main() {
    header("blobs");
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(run());
}

async fn run() {
    let big: usize = std::env::var("FG_BENCH_BIG").map_or(100, |v| v.parse().unwrap());
    let each: u32 = std::env::var("FG_BENCH_EACH").map_or(1000, |v| v.parse().unwrap());
    let tmp = tempfile::tempdir().unwrap();
    let files = tmp.path().join("files");
    std::fs::create_dir_all(&files).unwrap();

    let store = open(tmp.path(), "a").await;
    let t = Instant::now();
    for i in 0..each {
        let mut b = vec![0u8; 1024];
        b[..4].copy_from_slice(&i.to_le_bytes());
        store.blobs().put_bytes(b).await.unwrap();
    }
    let n = each as usize;
    report(
        &format!("{n} x 1 KB, each durable"),
        n,
        n << 10,
        t.elapsed().as_secs_f64(),
    );

    let store = open(tmp.path(), "b").await;
    let paths: Vec<_> = (0..10_000u32)
        .map(|i| {
            let p = files.join(format!("s{i}"));
            let mut b = vec![1u8; 1024];
            b[..4].copy_from_slice(&i.to_le_bytes());
            std::fs::write(&p, b).unwrap();
            p
        })
        .collect();
    let t = Instant::now();
    let mut hashes = Vec::new();
    for p in &paths {
        hashes.push(store.blobs().put_file_later(p).await.unwrap());
    }
    store.blobs().settle().await.unwrap();
    report(
        "10k x 1 KB, one commit",
        10_000,
        10_000 << 10,
        t.elapsed().as_secs_f64(),
    );
    println!(
        "  store files after: {}",
        count_files(&tmp.path().join("store-b"))
    );

    let big_paths: Vec<_> = (0..big)
        .map(|i| {
            let p = files.join(format!("b{i}"));
            let mut b = vec![(i % 251) as u8; 64 << 20];
            b[..8].copy_from_slice(&(i as u64).to_le_bytes());
            std::fs::write(&p, b).unwrap();
            p
        })
        .collect();
    let store = open(tmp.path(), "c").await;
    let t = Instant::now();
    for p in &big_paths {
        store.blobs().put_file_later(p).await.unwrap();
    }
    store.blobs().settle().await.unwrap();
    report(
        &format!("{big} x 64 MB, one commit"),
        big,
        big << 26,
        t.elapsed().as_secs_f64(),
    );
    for p in big_paths {
        std::fs::remove_file(p).unwrap();
    }

    // One blob, read through a node's fresh disk cache: the median of 21 reads.
    let mut lat = Vec::new();
    for (k, h) in hashes.iter().step_by(476).take(21).enumerate() {
        let reader = Store::open(
            tmp.path().join("store-b").to_str().unwrap(),
            &tmp.path().join(format!("cache-read-{k}")),
        )
        .await
        .unwrap();
        let t = Instant::now();
        let p = reader.blobs().path(h).await.unwrap();
        let bytes = std::fs::read(p).unwrap();
        lat.push(t.elapsed().as_secs_f64() * 1e3);
        assert_eq!(bytes.len(), 1024);
    }
    lat.sort_by(f64::total_cmp);
    println!(
        "read one 1 KB blob, fresh cache: median {:.3} ms, max {:.3} ms",
        lat[10], lat[20]
    );
}

async fn open(tmp: &Path, name: &str) -> Store {
    Store::open(
        tmp.join(format!("store-{name}")).to_str().unwrap(),
        &tmp.join(format!("cache-{name}")),
    )
    .await
    .unwrap()
}

fn report(what: &str, n: usize, bytes: usize, secs: f64) {
    println!(
        "{what}: {:.2} s, {:.0} blobs/s, {:.1} MB/s",
        secs,
        n as f64 / secs,
        bytes as f64 / secs / 1e6
    );
}

fn count_files(dir: &Path) -> usize {
    let mut n = 0;
    for e in std::fs::read_dir(dir).unwrap() {
        let p = e.unwrap().path();
        n += if p.is_dir() { count_files(&p) } else { 1 };
    }
    n
}
