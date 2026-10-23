//! Blob writes and reads (design §7, §8):
//! - `durable`: 1 KB blobs put one by one, each durable on return (`put_bytes`, as call
//!   results are);
//! - `small`, `big`: 10 000 blobs of 1 KB and 100 of 64 MB put for one commit
//!   (`put_file_later`, then `settle`);
//! - `read`: one 1 KB blob read into an empty disk cache, through a freshly opened store
//!   (cold) and through one already open (warm);
//! - `packs`: the cost of a commit as packs accumulate, without and with `fg gc` merging
//!   small packs every 250 commits.
//!
//! `cargo bench -p fg-benches --bench blobs`. `FG_BENCH_PHASES=durable,small,big,read,packs`
//! picks phases; `FG_BENCH_EACH=1000` durable puts, `FG_BENCH_BIG=100` 64 MB blobs,
//! `FG_BENCH_PACKS=2000` commits. `FG_BENCH_STORE=s3://bucket/prefix` runs on a bucket
//! (credentials and endpoint from `AWS_*`); the default is a local temp dir.

use std::path::{Path, PathBuf};
use std::time::Instant;

use fg_benches::header;
use fg_store::Store;

fn main() {
    header("blobs");
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(run());
}

fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name).map_or(default, |v| v.parse().ok().unwrap())
}

struct Bench {
    tmp: tempfile::TempDir,
    root: Option<String>,
}

impl Bench {
    fn uri(&self, name: &str) -> String {
        match &self.root {
            Some(r) => format!("{r}/{name}-{}", std::process::id()),
            None => self
                .tmp
                .path()
                .join(format!("store-{name}"))
                .display()
                .to_string(),
        }
    }

    async fn open(&self, name: &str, cache: &str) -> Store {
        Store::open(
            &self.uri(name),
            &self.tmp.path().join(format!("cache-{cache}")),
        )
        .await
        .unwrap()
    }

    fn file(&self, name: &str, bytes: &[u8]) -> PathBuf {
        let dir = self.tmp.path().join("files");
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join(name);
        std::fs::write(&p, bytes).unwrap();
        p
    }
}

fn blob(i: u32, len: usize) -> Vec<u8> {
    let mut b = vec![(i % 251) as u8; len];
    b[..4].copy_from_slice(&i.to_le_bytes());
    b
}

async fn run() {
    let phases: String = env(
        "FG_BENCH_PHASES",
        "durable,small,big,read,packs".to_string(),
    );
    let on = |p: &str| phases.split(',').any(|x| x == p);
    let b = Bench {
        tmp: tempfile::tempdir().unwrap(),
        root: std::env::var("FG_BENCH_STORE").ok(),
    };
    println!("store: {}", b.root.as_deref().unwrap_or("local temp dir"));

    if on("durable") {
        let n: u32 = env("FG_BENCH_EACH", 1000);
        let store = b.open("a", "a").await;
        let t = Instant::now();
        for i in 0..n {
            store.blobs().put_bytes(blob(i, 1024)).await.unwrap();
        }
        let n = n as usize;
        report(
            &format!("{n} x 1 KB, each durable"),
            n,
            n << 10,
            t.elapsed().as_secs_f64(),
        );
    }

    let mut hashes = Vec::new();
    if on("small") || on("read") {
        let store = b.open("b", "b").await;
        let paths: Vec<_> = (0..10_000u32)
            .map(|i| b.file(&format!("s{i}"), &blob(i, 1024)))
            .collect();
        let t = Instant::now();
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
        if b.root.is_none() {
            println!(
                "  store files after: {}",
                count_files(Path::new(&b.uri("b")))
            );
        }
    }

    if on("big") {
        let n: usize = env("FG_BENCH_BIG", 100);
        let paths: Vec<_> = (0..n as u32)
            .map(|i| b.file(&format!("b{i}"), &blob(i, 64 << 20)))
            .collect();
        let store = b.open("c", "c").await;
        let t = Instant::now();
        for p in &paths {
            store.blobs().put_file_later(p).await.unwrap();
        }
        store.blobs().settle().await.unwrap();
        report(
            &format!("{n} x 64 MB, one commit"),
            n,
            n << 26,
            t.elapsed().as_secs_f64(),
        );
        drop(store);
        for p in paths {
            std::fs::remove_file(p).unwrap();
        }
        let _ = std::fs::remove_dir_all(b.tmp.path().join("cache-c"));
        if b.root.is_none() {
            let _ = std::fs::remove_dir_all(b.uri("c"));
        }
    }

    if on("read") {
        // The median of 21 reads, each of a blob not in the reader's disk cache.
        let picks: Vec<&String> = hashes.iter().step_by(476).take(21).collect();
        let mut cold = Vec::new();
        for (k, h) in picks.iter().enumerate() {
            let reader = b.open("b", &format!("cold-{k}")).await;
            let t = Instant::now();
            let bytes = std::fs::read(reader.blobs().path(h).await.unwrap()).unwrap();
            cold.push(t.elapsed().as_secs_f64() * 1e3);
            assert_eq!(bytes.len(), 1024);
        }
        let reader = b.open("b", "warm").await;
        reader.blobs().exists(picks[0]).await.unwrap();
        let mut warm = Vec::new();
        for h in &picks {
            let t = Instant::now();
            let bytes = std::fs::read(reader.blobs().path(h).await.unwrap()).unwrap();
            warm.push(t.elapsed().as_secs_f64() * 1e3);
            assert_eq!(bytes.len(), 1024);
        }
        for (what, mut v) in [("fresh store", cold), ("open store", warm)] {
            v.sort_by(f64::total_cmp);
            println!(
                "read one 1 KB blob, {what}: median {:.3} ms, max {:.3} ms",
                v[10], v[20]
            );
        }
    }

    if on("packs") {
        let n: u32 = env("FG_BENCH_PACKS", 2000);
        for (what, gc_every) in [("no gc", 0u32), ("gc every 250", 250)] {
            let store = b
                .open(&format!("p{gc_every}"), &format!("p{gc_every}"))
                .await;
            let mut window = Vec::new();
            let mut line = format!("commit of one blob as packs accumulate, {what}:");
            for i in 1..=n {
                let t = Instant::now();
                store.blobs().put_bytes(blob(i, 1024)).await.unwrap();
                window.push(t.elapsed().as_secs_f64() * 1e3);
                if i % (n / 4) == 0 {
                    window.sort_by(f64::total_cmp);
                    line += &format!(" {i}: {:.1} ms", window[window.len() / 2]);
                    window.clear();
                }
                if gc_every > 0 && i % gc_every == 0 {
                    store.blobs().remove_many(&[], 0).await.unwrap();
                }
            }
            println!("{line}");
        }
    }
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
