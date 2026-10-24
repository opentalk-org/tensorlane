use std::time::Duration;

/// Runtime tuning. Placement and speed only: nothing here enters a key or changes a result.
#[derive(Clone, Debug)]
pub struct Config {
    /// A commit sink flushes after this long (design §7: ~10 s).
    pub commit_interval: Duration,
    /// A commit sink flushes after the write that takes its buffer to this many bytes, so a
    /// commit can exceed it by one batch (design §7: 64 MB).
    pub commit_bytes: usize,
    /// Rows per batch read from storage and sent between stages.
    pub batch_rows: usize,
    /// Batches in flight per table pipeline (bounded by the reorder window).
    pub inflight_batches: usize,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            commit_interval: Duration::from_secs(10),
            commit_bytes: 64 << 20,
            batch_rows: 1024,
            inflight_batches: 4,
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
