use std::time::Duration;

/// Runtime tuning. Placement and speed only: nothing here enters a key or changes a result.
#[derive(Clone, Debug)]
pub struct Config {
    /// A commit sink flushes after this long (design §7: ~10 s).
    pub commit_interval: Duration,
    /// A commit sink flushes after this many buffered bytes (design §7: 64 MB).
    pub commit_bytes: usize,
    /// Rows per batch read from storage and sent between stages.
    pub batch_rows: usize,
    /// In-memory capacity of an edge (and of a live log) before it spills (stored) or
    /// blocks its sender (`store=False`).
    pub edge: QueueBound,
    /// Batches in flight per table pipeline (bounded by the reorder window).
    pub inflight_batches: usize,
    /// Bytes of finished batches a reorder buffer keeps in memory while an earlier batch is
    /// still running; the rest spills to disk.
    pub reorder_bytes: usize,
}

/// A bound on rows held in memory, in rows and in bytes (design §7: "bounded in-memory
/// queue (rows and bytes)"). A single batch over either bound is still admitted alone, so
/// one huge batch moves instead of blocking forever.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QueueBound {
    pub rows: usize,
    pub bytes: usize,
}

impl QueueBound {
    /// Whether a batch of `rows` and `bytes` fits next to `held_rows`/`held_bytes`; an
    /// empty queue always takes one.
    pub fn admits(&self, held_rows: usize, held_bytes: usize, rows: usize, bytes: usize) -> bool {
        (held_rows == 0 && held_bytes == 0)
            || (held_rows + rows <= self.rows && held_bytes + bytes <= self.bytes)
    }
}

impl Default for Config {
    fn default() -> Self {
        Config {
            commit_interval: Duration::from_secs(10),
            commit_bytes: 64 << 20,
            batch_rows: 1024,
            edge: QueueBound {
                rows: 64 << 10,
                bytes: 64 << 20,
            },
            inflight_batches: 4,
            reorder_bytes: 64 << 20,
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
