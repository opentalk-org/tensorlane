use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::Hasher;

/// System columns, in their fixed order (design §8, reading contract): every table has the
/// first six; tables with sources also have `_source`.
pub const SYSTEM_COLUMNS: [&str; 7] = [
    "_id",
    "_pos",
    "_job",
    "_parent",
    "_call",
    "_cursor",
    SOURCE_COLUMN,
];

/// The source a row of a table with sources came from (`t.sources`).
pub const SOURCE_COLUMN: &str = "_source";

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn unique_hex(kind: &str, len: usize) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let key = Hasher::new(kind)
        .field(&nanos.to_le_bytes())
        .field(&std::process::id().to_le_bytes())
        .field(&COUNTER.fetch_add(1, Ordering::Relaxed).to_le_bytes())
        .finish();
    key.to_hex()[..len].to_string()
}

/// `job-<12 hex>`: also a valid Lance tag name.
pub fn new_job_id() -> String {
    format!("job-{}", unique_hex("job", 12))
}

/// A store root's identity in its `_fieldgraph.json` (design §8): 32 hex.
pub fn new_store_id() -> String {
    unique_hex("store", 32)
}

/// `call-<16 hex>`: also a valid Lance tag name.
pub fn new_call_id() -> String {
    format!("call-{}", unique_hex("call", 16))
}

#[cfg(test)]
mod tests {
    #[test]
    fn ids_are_unique_and_shaped() {
        let a = super::new_job_id();
        let b = super::new_job_id();
        assert_ne!(a, b);
        assert!(a.starts_with("job-") && a.len() == 16);
        assert!(super::new_call_id().starts_with("call-"));
    }
}
