//! What the engine needs from its host: a place to run units, and ways to open other stores.
use std::fmt;
use std::ops::Range;
use std::sync::{Arc, Mutex};

use crate::sql::RowLabels;
use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tl_core::{Hash, Map, Result, digest, invalid};
use tl_exec::Feed;
use tl_graph::{Compilation, OpNode, PersistMode, PortId, Schema};
use tl_objects::Objects;
use tl_refs::{ObjectRefs, PostgresRefs, RefListEntry, Refs, RefsBackend};
use tl_run::{GitRun, StoreId};
use tl_types::{
    ActorCheckpoint, CasToken, Emitted, LogLine, OriginId, PackReceipt, StageWork, TableRoot, TargetKey,
    WorkUnit,
};

/// A secret value, for the process that runs a unit or an actor. It never prints, is never stored, and is wiped
/// from memory when it is dropped.
#[derive(Clone, PartialEq, Eq)]
pub struct SecretGrant {
    value: Vec<u8>,
    /// Changes whenever somebody sets the secret, even to the same value.
    pub version: Hash,
    /// Encrypts the states of actors that read this secret.
    checkpoint_key: Option<CheckpointKey>,
}

/// The granted secrets of a run or an actor, by name.
pub type SecretGrants = Map<String, SecretGrant>;

/// A key for the states of an actor. It changes with each secret that the actor reads.
#[derive(Clone, PartialEq, Eq)]
pub struct CheckpointKey([u8; 32]);

/// Overwrite a value that nobody may find in memory later.
fn wipe(bytes: &mut [u8]) {
    bytes.fill(0);
    // Keeps the compiler from leaving out a write that nothing reads.
    std::hint::black_box(bytes);
}

impl SecretGrant {
    pub fn new(value: String, version: Hash) -> Self {
        Self { value: value.into_bytes(), version, checkpoint_key: None }
    }

    #[must_use]
    pub fn with_checkpoint_key(mut self, key: CheckpointKey) -> Self {
        self.checkpoint_key = Some(key);
        self
    }

    pub fn value(&self) -> &str {
        std::str::from_utf8(&self.value).unwrap_or_default()
    }

    pub fn checkpoint_key(&self) -> Option<&CheckpointKey> {
        self.checkpoint_key.as_ref()
    }
}

impl CheckpointKey {
    pub fn new(key: [u8; 32]) -> Self {
        Self(key)
    }

    pub fn bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Names the key without giving it away.
    pub(crate) fn fingerprint(&self) -> Hash {
        digest("actor-checkpoint-key-v1", [self.0])
    }
}

impl Drop for SecretGrant {
    fn drop(&mut self) {
        wipe(&mut self.value);
    }
}

impl Drop for CheckpointKey {
    fn drop(&mut self) {
        wipe(&mut self.0);
    }
}

impl fmt::Debug for SecretGrant {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str("SecretGrant(..)")
    }
}

impl fmt::Debug for CheckpointKey {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str("CheckpointKey(..)")
    }
}

/// One input table of a unit. `rows` limits the rows that calls get one by one. Arguments that all calls share are
/// always whole.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct UnitInput {
    pub schema: Schema,
    pub root: TableRoot,
    pub rows: Option<Range<u64>>,
    /// Origin table of the commit that lists the table. Empty means the local store.
    pub origins: Vec<OriginId>,
    pub persist: PersistMode,
    /// Where its rows come from, for an operation that asks. Only `_pos` and `_id` are per row, see
    /// `RowLabels::page`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub labels: Option<RowLabels>,
    /// The rows that belong to the calls one by one, if the driving rows come from a filter of this table.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub picked: Option<Vec<Range<u64>>>,
}

/// What a grouped or windowed unit replaces, and the versions of its inputs that this was computed from. The unit
/// makes no call for a group that reads the same rows as before.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EarlierResult {
    /// Only those whose rows are grouped. All others have not changed.
    pub inputs: Map<TargetKey, UnitInput>,
    pub ports: Map<PortId, EarlierPort>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EarlierPort {
    pub rows: UnitInput,
    /// A table with the number of rows of each group, unless each has one.
    pub counts: Option<UnitInput>,
}

/// Lines that the calls of one unit wrote.
pub type UnitLogs = Arc<Mutex<Vec<LogLine>>>;

/// What earlier runs left of a call that failed, and then what this one leaves.
pub type UnitEvidence = Arc<Mutex<Emitted>>;

/// A unit together with everything that its stage needs, so that an executor keeps no run state.
#[derive(Clone, Debug)]
pub struct UnitRequest {
    pub unit: WorkUnit,
    pub operation: Arc<OpNode>,
    pub work: StageWork,
    /// Scope of the packs that the unit writes.
    pub scope: String,
    pub inputs: Map<TargetKey, UnitInput>,
    /// Version of the file outside the store that the unit reads, if its operation is one. The executor has to
    /// read exactly this version.
    pub file_version: Option<CasToken>,
    /// State of the operation's actor before this unit, if an earlier call left one.
    pub actor_state: Option<Vec<u8>>,
    pub earlier: Option<EarlierResult>,
    /// Values of the secrets that the operation declares.
    pub secrets: Arc<SecretGrants>,
    /// Gets what user code writes to stdout and stderr, also if the unit fails.
    pub logs: UnitLogs,
    /// Present for a unit with one iterator call, which has to repeat what earlier runs left of it.
    pub evidence: Option<UnitEvidence>,
}

/// One call of an actor method.
#[derive(Clone, Debug)]
pub struct ActorTurn {
    /// The tip before this call, with the epoch and sequence number that the call will get.
    pub checkpoint: ActorCheckpoint,
    /// State after the previous call. `None` before the first one.
    pub state: Option<Bytes>,
    pub method: String,
    pub payload: Vec<u8>,
    /// Values of the secrets that the actor declares.
    pub secrets: Arc<SecretGrants>,
}

/// What an actor call leaves behind. The engine stores the state before anybody sees the reply.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActorOutcome {
    pub state: Vec<u8>,
    pub reply: Vec<u8>,
}

/// Runs units and actor calls. The binary plugs a worker in here, since the engine cannot depend on one.
#[async_trait]
pub trait UnitExecutor: Send + Sync {
    /// Run one unit. An error means that the unit left no result at all. The receipt describes the stored
    /// blocks, and `PackReceipt::details` tells what else the unit left.
    async fn execute(&self, request: UnitRequest) -> Result<PackReceipt>;
    /// Whether `execute_fused` hands rows from one unit to the next in memory. If not, the engine stores
    /// what a stage returns before it starts the next one.
    fn fuses(&self) -> bool {
        false
    }
    /// Run a chain in which every unit reads the rows of the one before it. No request lists that table among
    /// its inputs, and an ephemeral unit stores nothing. Returns a receipt for each unit, or an error if any
    /// row of any unit failed. An executor that does not fuse runs one after another.
    async fn execute_fused(&self, chain: Vec<UnitRequest>) -> Result<Vec<PackReceipt>> {
        let mut receipts = Vec::with_capacity(chain.len());
        for request in chain {
            receipts.push(self.execute(request).await?);
        }
        Ok(receipts)
    }
    /// Whether this process may run units of `op`. One that keeps the code of projects out says no to compute
    /// operations, and refuses actor calls.
    fn accepts(&self, _op: &OpNode) -> bool {
        true
    }
    /// The next units of `run_id` come from another peer, which owns the run. They have to stop if it falls
    /// silent.
    fn own_run(&self, _run_id: &str, _owner: &str) {}
    /// No unit of `run_id` is left here, so nobody waits for its owner.
    fn finish_run(&self, _run_id: &str) {}
    async fn invoke_actor(&self, turn: ActorTurn) -> Result<ActorOutcome>;
    /// Do the same while the values of one argument arrive. What the method yields goes to the feed.
    async fn feed_actor(&self, _turn: ActorTurn, _feed: Feed) -> Result<ActorOutcome> {
        Err(invalid("this executor takes no streamed arguments"))
    }
    /// Abort the active units of a run. Returns how many there were.
    async fn cancel_run(&self, run_id: &str) -> u64;
}

/// Another store, opened for `fetch`, `pull` and `push`.
#[derive(Clone)]
pub struct RemoteStore {
    pub objects: Arc<dyn Objects>,
    pub refs: Arc<dyn Refs>,
    /// What the store says it is, which no other one at the same address does. An opener that cannot tell leaves it out.
    pub store_id: Option<StoreId>,
}

#[async_trait]
pub trait RemoteOpener: Send + Sync {
    async fn open(&self, url: &str) -> Result<RemoteStore>;
}

/// Refs that a cutover can fill and close.
#[async_trait]
pub trait MigratableRefs: Refs {
    fn backend(&self) -> RefsBackend;
    /// Refuse every further write but `migrate_in` and the removal of the fence. Repeating this is fine, but
    /// not with another target.
    async fn close(&self, target: &str) -> Result<()>;
    /// `Refs::cas` for the cutover itself, which goes on behind the fence of `close`. The entry gets exactly
    /// this generation.
    async fn migrate_in(
        &self,
        key: &str,
        expected: Option<&CasToken>,
        value: Option<Bytes>,
        generation: u64,
    ) -> Result<bool>;
    /// Every ref after `after` in order, also deleted ones, whose generations have to go on.
    async fn versions(&self, after: Option<&str>, limit: usize) -> Result<Vec<RefListEntry>>;
    /// A commit from wherever this backend keeps it.
    async fn read_commit(&self, id: &str) -> Result<Option<Bytes>>;
    /// Store a commit wherever this backend and the readers of the store look for it.
    async fn mirror_commit(&self, id: &str, cbor: Bytes) -> Result<()>;
}

#[async_trait]
pub trait RefsOpener: Send + Sync {
    /// Open a backend of this store, without caches that could hide a write of somebody else.
    async fn open(&self, backend: RefsBackend) -> Result<Arc<dyn MigratableRefs>>;
}

/// A Git pack and its index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourcePack {
    pub pack: Bytes,
    pub index: Bytes,
}

/// The sources behind runs.
#[async_trait]
pub trait RunArchive: Send + Sync {
    /// The commit of the run, or `None` if the run has no source of its own.
    async fn pack(&self, run: &GitRun) -> Result<Option<SourcePack>>;
    /// Compile the source of an earlier run again. `KEEP` needs it.
    async fn compile(&self, run: &GitRun) -> Result<Compilation>;
    /// The lines of a diff between the sources of two runs, or `None` if this archive cannot compare them.
    async fn diff(&self, _before: &GitRun, _after: &GitRun) -> Result<Option<Vec<String>>> {
        Ok(None)
    }
    /// Give up the source of a run that no commit of the store needs any more.
    async fn release(&self, run_id: &str) -> Result<()>;
}

#[async_trait]
impl MigratableRefs for ObjectRefs {
    fn backend(&self) -> RefsBackend {
        RefsBackend::Object
    }

    async fn close(&self, target: &str) -> Result<()> {
        self.fence(target).await
    }

    async fn migrate_in(
        &self,
        key: &str,
        expected: Option<&CasToken>,
        value: Option<Bytes>,
        generation: u64,
    ) -> Result<bool> {
        self.migrate_in(key, expected, value, generation).await
    }

    async fn versions(&self, after: Option<&str>, limit: usize) -> Result<Vec<RefListEntry>> {
        self.versions(after, limit).await
    }

    async fn read_commit(&self, id: &str) -> Result<Option<Bytes>> {
        self.get_commit(id).await
    }

    async fn mirror_commit(&self, id: &str, cbor: Bytes) -> Result<()> {
        self.put_commit(id, cbor).await
    }
}

#[async_trait]
impl MigratableRefs for PostgresRefs {
    fn backend(&self) -> RefsBackend {
        RefsBackend::Postgres
    }

    async fn close(&self, target: &str) -> Result<()> {
        crate::migrate::write_fence(self, target).await
    }

    async fn migrate_in(
        &self,
        key: &str,
        expected: Option<&CasToken>,
        value: Option<Bytes>,
        generation: u64,
    ) -> Result<bool> {
        self.migrate_in(key, expected, value, generation).await
    }

    async fn versions(&self, after: Option<&str>, limit: usize) -> Result<Vec<RefListEntry>> {
        self.versions(after, limit).await
    }

    async fn read_commit(&self, id: &str) -> Result<Option<Bytes>> {
        self.get_commit(id).await
    }

    async fn mirror_commit(&self, id: &str, cbor: Bytes) -> Result<()> {
        self.put_commit(id, cbor).await
    }
}
