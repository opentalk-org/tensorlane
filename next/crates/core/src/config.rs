use std::path::Path;
use std::time::Duration;

use crate::Result;

/// Runtime tuning. Placement and speed only: nothing here enters a key or changes a result.
#[derive(Clone, Debug)]
pub struct Config {
    /// A commit sink flushes after this long (design §7: ~10 s; `FG_COMMIT_INTERVAL_MS`).
    pub commit_interval: Duration,
    /// A commit sink flushes after the write that takes its buffer to this many bytes, so a
    /// commit can exceed it by one batch (design §7: 64 MB).
    pub commit_bytes: u64,
    /// Rows per batch read from storage and sent between stages.
    pub batch_rows: usize,
}

impl Default for Config {
    fn default() -> Self {
        let commit_interval = std::env::var("FG_COMMIT_INTERVAL_MS")
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .map(Duration::from_millis)
            .unwrap_or(Duration::from_secs(10));
        Config {
            commit_interval,
            commit_bytes: 64 << 20,
            batch_rows: 8192,
        }
    }
}

impl Config {
    /// Test mode keeps the same semantics but commits often so tests see rows quickly.
    pub fn test_mode() -> Self {
        Config {
            commit_interval: Duration::from_millis(200),
            ..Config::default()
        }
    }
}

/// The file in a state dir that holds the last measured store rtt, in ms as decimal text
/// (spec 3.16).
pub const STORE_RTT_FILE: &str = "store-rtt-ms";

/// Writes `rtt` to `<state_dir>/STORE_RTT_FILE` through a temp file and a rename, so a reader
/// never sees half a number.
pub fn save_store_rtt(state_dir: &Path, rtt: Duration) -> Result<()> {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    std::fs::create_dir_all(state_dir)?;
    let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let tmp = state_dir.join(format!("{STORE_RTT_FILE}.{}.{seq}.tmp", std::process::id()));
    let res = (|| -> std::io::Result<()> {
        std::fs::write(&tmp, format!("{}", rtt.as_secs_f64() * 1000.0))?;
        std::fs::rename(&tmp, state_dir.join(STORE_RTT_FILE))
    })();
    if res.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    res?;
    Ok(())
}

/// Link speed in bytes/s: the highest `/sys/class/net/<iface>/speed` (Mbit/s) over the
/// interfaces other than `lo`; 1.25 GB/s (10 Gbit/s) when none is readable (spec 3.13).
pub fn link_speed() -> u64 {
    let mut best: u64 = 0;
    if let Ok(dir) = std::fs::read_dir("/sys/class/net") {
        for entry in dir.flatten() {
            if entry.file_name() == "lo" {
                continue;
            }
            // A down interface reads as an error or -1.
            let Ok(text) = std::fs::read_to_string(entry.path().join("speed")) else {
                continue;
            };
            if let Ok(mbit) = text.trim().parse::<i64>()
                && mbit > 0
            {
                best = best.max(mbit as u64 * 1_000_000 / 8);
            }
        }
    }
    if best == 0 { 1_250_000_000 } else { best }
}

/// Env settings `fg node` and `fg server` set before any Lance call (spec 3.16, 3.10):
/// 8 MiB first upload part, k = ⌈link speed × store rtt / 3 MiB⌉ ≥ 1 parts in flight, no
/// version hint. The rtt is the one the last run saved; 150 ms when there is none.
pub fn lance_settings(state_dir: &Path) -> Vec<(&'static str, String)> {
    let rtt_ms = std::fs::read_to_string(state_dir.join(STORE_RTT_FILE))
        .ok()
        .and_then(|s| s.trim().parse::<f64>().ok())
        .filter(|ms| ms.is_finite() && *ms >= 0.0)
        .unwrap_or(150.0);
    let k = (link_speed() as f64 * rtt_ms / 1000.0 / (3u64 << 20) as f64).ceil();
    let k = (k as u64).max(1);
    vec![
        ("LANCE_INITIAL_UPLOAD_SIZE", "8388608".to_string()),
        ("LANCE_UPLOAD_CONCURRENCY", k.to_string()),
        ("LANCE_USE_VERSION_HINT", "0".to_string()),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saved_store_rtt_sets_the_upload_concurrency() {
        let dir = tempfile::tempdir().unwrap();
        let k_of = |dir: &Path| {
            lance_settings(dir)
                .into_iter()
                .find(|(name, _)| *name == "LANCE_UPLOAD_CONCURRENCY")
                .unwrap()
                .1
                .parse::<u64>()
                .unwrap()
        };
        let speed = link_speed() as f64;
        let first = k_of(dir.path());
        assert_eq!(
            first,
            ((speed * 0.150 / (3u64 << 20) as f64).ceil() as u64).max(1)
        );
        save_store_rtt(dir.path(), Duration::from_millis(20)).unwrap();
        assert_eq!(
            k_of(dir.path()),
            ((speed * 0.020 / (3u64 << 20) as f64).ceil() as u64).max(1)
        );
        save_store_rtt(dir.path(), Duration::from_micros(200)).unwrap();
        assert!(k_of(dir.path()) >= 1);
        assert!(lance_settings(dir.path()).contains(&("LANCE_USE_VERSION_HINT", "0".to_string())));
    }
}
