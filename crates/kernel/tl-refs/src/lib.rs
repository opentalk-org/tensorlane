//! Atomic CAS ref pointers and disposable KV acceleration (`ObjectRefs` default, optional 3-table `PostgresRefs`).
#![forbid(unsafe_code)]

mod cbor;
mod object;
mod postgres;

use async_trait::async_trait;
use bytes::Bytes;
use tl_core::{Result, raw_hash};
use tl_types::CasToken;

pub use object::ObjectRefs;
pub use postgres::{PostgresRefs, PostgresRefsConfig};

/// Current state of one ref key, including its `CasToken` even on tombstones (`body: None`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RefState {
    pub body: Option<Bytes>,
    pub generation: u64,
    pub token: Option<CasToken>,
}

/// Paginated `Refs::list` entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RefListEntry {
    pub key: String,
    pub state: RefState,
    /// When the ref was last written, by the clock of the store or database that holds it.
    pub modified_ms: u64,
}

/// Selectable refs backend (identical immutable payload layout under both).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RefsBackend {
    Object,
    Postgres,
}

/// Atomic Compare-And-Swap ref store plus disposable KV cache probes.
#[async_trait]
pub trait Refs: Send + Sync {
    async fn get(&self, key: &str) -> Result<RefState>;
    /// Atomically create (`expected: None`), update, or tombstone (`value: None`) a ref.
    async fn cas(&self, key: &str, expected: Option<&CasToken>, value: Option<Bytes>) -> Result<bool>;
    /// Paginated listing over live refs (tombstones filtered by default).
    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<RefListEntry>>;
    /// Probe the disposable acceleration cache. Any entry may be missing.
    async fn batch_get(&self, keys: &[&str]) -> Result<Vec<Option<Bytes>>>;
    async fn batch_put(&self, entries: &[(&str, Bytes)]) -> Result<()>;
}

/// Canonical `refs/*` and `inbox/*` key builders matching `docs/storage.md`.
pub struct RefKeys;

impl RefKeys {
    pub fn config() -> &'static str {
        "refs/config"
    }

    pub fn head(branch: &str) -> String {
        format!("refs/heads/{branch}")
    }

    pub fn tag(name: &str) -> String {
        format!("refs/tags/{name}")
    }

    pub fn pin(pin_id: &str) -> String {
        format!("refs/pins/{pin_id}")
    }

    pub fn run(run_id: &str) -> String {
        format!("refs/runs/{run_id}")
    }

    pub fn failed(run_id: &str) -> String {
        format!("refs/failed/{run_id}")
    }

    pub fn share(share_id: &str) -> String {
        format!("refs/shares/{share_id}")
    }

    pub fn actor(lifetime: &str) -> String {
        format!("refs/actors/{lifetime}")
    }

    pub fn pending_blob(blake3_hex: &str) -> String {
        format!("refs/pending-blob/{blake3_hex}")
    }

    pub fn cache_units() -> &'static str {
        "refs/cache/units"
    }

    pub fn git(run_id: &str) -> String {
        format!("refs/git/{run_id}")
    }

    pub fn peer(peer_id: &str) -> String {
        format!("refs/peers/{peer_id}")
    }

    pub fn control(kind: &str) -> String {
        format!("refs/control/{kind}")
    }

    pub fn migrated_to() -> &'static str {
        "refs/_migrated_to"
    }

    /// Hashed branch prefix for `inbox/` fallback entries (avoids `/` collisions).
    pub fn inbox_entry(branch: &str, peer_id: &str, seq: u64) -> String {
        let digest = raw_hash(branch.as_bytes());
        let mut branch_hash = String::with_capacity(16);
        for byte in &digest[..8] {
            branch_hash.push_str(&format!("{byte:02x}"));
        }
        format!("inbox/{branch_hash}/{peer_id}-{seq}.cbor")
    }
}
