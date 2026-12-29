//! Atomic CAS ref pointers and disposable KV acceleration (`ObjectRefs` default, optional 3-table `PostgresRefs`).
#![forbid(unsafe_code)]

mod cbor;
mod commits;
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
    /// Atomically create (`expected: None`), update, or tombstone (`value: None`) a ref. Returns the token of
    /// the new version, or `None` if `expected` is not the current one.
    async fn swap(
        &self,
        key: &str,
        expected: Option<&CasToken>,
        value: Option<Bytes>,
    ) -> Result<Option<CasToken>>;
    /// `swap` for a writer that does not go on from its own version.
    async fn cas(&self, key: &str, expected: Option<&CasToken>, value: Option<Bytes>) -> Result<bool> {
        Ok(self.swap(key, expected, value).await?.is_some())
    }
    /// Paginated listing over live refs (tombstones filtered by default).
    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<RefListEntry>>;
    /// Probe the disposable acceleration cache. Any entry may be missing.
    async fn batch_get(&self, keys: &[&str]) -> Result<Vec<Option<Bytes>>>;
    async fn batch_put(&self, entries: &[(&str, Bytes)]) -> Result<()>;
}

/// Canonical `refs/*` and `inbox/*` key builders matching `docs/storage.md`.
pub struct RefKeys;

impl RefKeys {
    /// Where all refs are.
    pub fn all() -> &'static str {
        "refs/"
    }

    pub fn config() -> &'static str {
        "refs/config"
    }

    /// Where the refs of all branches are.
    pub fn heads() -> &'static str {
        "refs/heads/"
    }

    pub fn head(branch: &str) -> String {
        format!("{}{branch}", Self::heads())
    }

    /// Where the refs of all tags are.
    pub fn tags() -> &'static str {
        "refs/tags/"
    }

    pub fn tag(name: &str) -> String {
        format!("{}{name}", Self::tags())
    }

    /// Where the refs of all pins are.
    pub fn pins() -> &'static str {
        "refs/pins/"
    }

    pub fn pin(pin_id: &str) -> String {
        format!("{}{pin_id}", Self::pins())
    }

    /// Where the refs of all active runs are.
    pub fn runs() -> &'static str {
        "refs/runs/"
    }

    pub fn run(run_id: &str) -> String {
        format!("{}{run_id}", Self::runs())
    }

    /// Where the refs of all failed runs are.
    pub fn failures() -> &'static str {
        "refs/failed/"
    }

    pub fn failed(run_id: &str) -> String {
        format!("{}{run_id}", Self::failures())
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

    /// Where the refs of all peers are.
    pub fn peers() -> &'static str {
        "refs/peers/"
    }

    pub fn peer(peer_id: &str) -> String {
        format!("{}{peer_id}", Self::peers())
    }

    pub fn control(kind: &str) -> String {
        format!("refs/control/{kind}")
    }

    pub fn migrated_to() -> &'static str {
        "refs/_migrated_to"
    }

    /// Where the `inbox/` entries of all branches are.
    pub fn inboxes() -> &'static str {
        "inbox/"
    }

    /// Where the `inbox/` entries of a branch are. The hash avoids collisions of `/` in branch names.
    pub fn inbox(branch: &str) -> String {
        let digest = raw_hash(branch.as_bytes());
        let branch_hash: String = digest[..8].iter().map(|byte| format!("{byte:02x}")).collect();
        format!("{}{branch_hash}/", Self::inboxes())
    }

    /// One `inbox/` fallback entry. Its number has a fixed width, so that keys list in the order of numbers.
    pub fn inbox_entry(branch: &str, peer_id: &str, seq: u64) -> String {
        format!("{}{peer_id}-{seq:020}.cbor", Self::inbox(branch))
    }

    /// The writer and the number of an `inbox_entry` of this branch.
    pub fn parse_inbox_entry(branch: &str, key: &str) -> Option<(String, u64)> {
        let name = key.strip_prefix(&Self::inbox(branch))?;
        let (peer, seq) = name.strip_suffix(".cbor")?.rsplit_once('-')?;
        Some((peer.to_owned(), seq.parse().ok()?))
    }
}
