//! Shared harness of the benchmarks: repeated runs, median and p99, the machine they ran on,
//! peak memory, and evicting files from the page cache for cold reads.

use std::path::Path;
use std::time::Instant;

/// Runs of each measurement (C-PERF rules: median and p99 over at least 5).
pub const RUNS: usize = 5;

/// CPU model and core count, from `/proc/cpuinfo`.
pub fn hardware() -> String {
    let info = std::fs::read_to_string("/proc/cpuinfo").unwrap_or_default();
    let model = info
        .lines()
        .find_map(|l| l.strip_prefix("model name"))
        .map(|l| l.trim_start_matches([' ', '\t', ':']).to_string())
        .unwrap_or_else(|| "unknown cpu".into());
    let cores = std::thread::available_parallelism().map_or(0, |n| n.get());
    format!("{model}, {cores} cores")
}

/// Peak resident memory of this process in MB (`VmHWM`).
pub fn peak_rss_mb() -> f64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    status
        .lines()
        .find_map(|l| l.strip_prefix("VmHWM:"))
        .and_then(|v| v.trim().trim_end_matches(" kB").trim().parse::<f64>().ok())
        .map_or(0.0, |kb| kb / 1024.0)
}

/// Drop every file under `dir` from the page cache (`dd iflag=nocache`, no root needed), so
/// the next read comes from the disk.
pub fn evict(dir: &Path) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for e in entries.flatten() {
        let p = e.path();
        if p.is_dir() {
            evict(&p);
        } else {
            let _ = std::process::Command::new("dd")
                .arg(format!("if={}", p.display()))
                .args(["iflag=nocache", "count=0", "status=none"])
                .status();
        }
    }
}

/// Median and p99 of samples.
pub fn stats(mut samples: Vec<f64>) -> (f64, f64) {
    samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let median = samples[samples.len() / 2];
    let p99 = samples[((samples.len() as f64 * 0.99).ceil() as usize).saturating_sub(1)];
    (median, p99)
}

/// Print one result line. `rates` are per-run throughputs (higher is better), so the p99
/// reported is the slowest 1% (the low end).
pub fn report_rate(bench: &str, input: &str, unit: &str, rates: Vec<f64>) {
    let mut low = rates.clone();
    low.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let (median, _) = stats(rates);
    let p99_low = low[((low.len() as f64 * 0.01).floor()) as usize];
    println!(
        "{bench:<10} {input:<44} median {median:>12.3} {unit}   p99(low) {p99_low:>12.3} {unit}   runs {}",
        low.len()
    );
}

/// Print one latency line (lower is better).
pub fn report_latency(bench: &str, input: &str, unit: &str, samples: Vec<f64>) {
    let n = samples.len();
    let (median, p99) = stats(samples);
    println!(
        "{bench:<10} {input:<44} median {median:>12.3} {unit}   p99 {p99:>12.3} {unit}   samples {n}"
    );
}

pub fn header(bench: &str) {
    println!("# {bench} on {}", hardware());
}

/// Time `f`, in seconds.
pub fn time<T>(f: impl FnOnce() -> T) -> (T, f64) {
    let t = Instant::now();
    let out = f();
    (out, t.elapsed().as_secs_f64())
}
