# Signatures of fg-core, fg-protocol and fg-graph (2026-11-25)

Every item a coder writes in `next/crates/core`, `next/crates/protocol` and `next/crates/graph`,
with its exact Rust signature, so no interface has to be invented. Nothing was run to write it.

**Sources and order.** `plan/spec.md` decides (rules 2.x, 3.x, 4.x, and 6.x/7.x where they name
a type of these crates). This file adds what spec leaves to the signatures (private items,
helpers, return types spec does not give) and follows `plan/dedup.md` items H1, H2, H3, H5,
H10, C1–C7, C13, C21, C22, D14, D22 (2026-11-25). `plan/interfaces.md` (§2.1, §2.2, §2.4,
§3) and today's code (`crates/core`, `crates/protocol`, `crates/graph`) are the sources of every
item marked kept or reused. Each item cites its rule.

**Notation.**

- `[~N]`: estimated lines of the item (body, or the type with its hand-written impls), code
  without tests, docs included.
- **new:** the item or field is defined here, not copied. **kept:** copied from today's code at
  the cited line. **reused:** the whole file is copied.
- Paths: `K/` `crates/core/src/`, `P/` `crates/protocol/src/`, `G/` `crates/graph/src/`,
  `C/` `crates/coordinator/src/`, `N/` `crates/node/src/`, `E/` `crates/node/src/execution/`,
  `S/` `crates/store/src/`.
- Types from another crate use their full path (`fg_core::Key`, `arrow_array::RecordBatch`).
  `Result<T>` is `fg_core::Result<T>`; `BoxFuture` is `futures::future::BoxFuture`.
- **Budgets** are spec §2–§4 and §13. A reused file's budget is its whole line count with
  tests (for example `memory.rs` 372 = whole file, 322 before tests), so a reused file sits
  under budget with no code missing.
- **Locks.** Every `Mutex`/`RwLock` here is `parking_lot` (spec 7.25: no poisoning, no guard
  across `.await`); `parking_lot` is added to fg-protocol and fg-graph dependencies.
- **Derives.** spec 3.31 gives `Serialize, Deserialize, Clone`. Every wire type here also
  derives `Debug`, because `Message` derives `Debug` (`P/message.rs:75`).

---

## Part 1. fg-core (`next/crates/core/src/`)

All files reused except `error.rs`, `config.rs` (one field deleted) and the new `seal.rs`
(spec §2). Dependencies stay as `K/../Cargo.toml`: `fg-deps-dylib`, `blake3`, `serde`,
`thiserror`, `tokio`, `tracing-subscriber`.

### 1.1 `lib.rs` (from `K/lib.rs:1-29`)

```rust
#[cfg(debug_assertions)] extern crate fg_deps_dylib;              // dylib trick (AGENTS.md "mold links") [~2]
mod config; mod error; mod hash; mod ids; mod logging; mod memory; mod partition; pub mod seal; pub mod update; // [~8]
pub use config::{Config, STORE_RTT_FILE, lance_settings, link_speed, save_store_rtt};
pub use error::{Error, Result};
pub use hash::{Hasher, Key, StoredKey};
pub use ids::{SOURCE_COLUMN, SYSTEM_COLUMNS, new_call_id, new_job_id, new_store_id};
pub use logging::init_logging;
pub use memory::{Budget, FLOOR_BATCHES, Holder, MEMORY_SETTINGS, MIN_BUFFERS, STORED_WINDOW, headroom,
                 machine_gpus, machine_memory, parse_limit, parse_memory, parse_size, thread_stack};
pub use partition::{PART_SPACE, PartitionRange, fragment_class, partition_hash, partition_of}; // [~12]
pub use seal::{seal, unseal};                                                                  // [~2]
/// Bytes of one piece of a blob as written, read or sent (spec 3.26). [~3]
pub const BLOB_CHUNK: usize = 8 << 20;
```

Sum ≈ 31 against 29.

### 1.2 `error.rs` (rewritten from `K/error.rs`, 132; spec 2.1, 2.2)

```rust
/// Errors every layer raises. Derives `Debug, thiserror::Error` (not Clone: `Io` holds an
/// io::Error). Kept variants (K/error.rs:6-34) keep their `#[error]` texts. `Withdrawn` is
/// deleted (spec 6.31: a rebalance takes nothing back). [~63]
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("RecipeConflict: {0}")]   RecipeConflict(String),      // kept
    #[error("VersionGone: {0}")]      VersionGone(String),         // kept
    #[error("PermissionDenied: {0}")] PermissionDenied(String),    // kept
    #[error("invalid definition: {0}")] Definition(String),        // kept
    #[error("planning error: {0}")]   Planning(String),            // kept; PlanError lands here (3.5)
    #[error("not found: {0}")]        NotFound(String),            // kept
    #[error("storage: {0}")]          Storage(String),             // kept
    #[error("catalog: {0}")]          Catalog(String),             // kept
    #[error("sql: {0}")]              Sql(String),                 // kept
    #[error("worker: {0}")]           Worker(String),              // kept
    #[error("protocol: {0}")]         Protocol(String),            // kept
    #[error("cancelled")]             Cancelled,                   // kept
    #[error("io: {0}")]               Io(#[from] std::io::Error),  // kept
    /// A publish or lease of a fenced generation (spec 2.1, 6.5).
    #[error("Fenced")]                Fenced,
    /// `_id`s already in the table or twice in one append; first 10 ids (spec 2.1, 5.18).
    #[error("DuplicateId: {table}: {}", ids.join(", "))]
    DuplicateId { table: String, ids: Vec<String> },
    /// The node's publish spill reached its disk budget (spec 2.1, 3.8, 7.15).
    #[error("PublishBufferFull: publish buffer full")] PublishBufferFull,
    /// `fg secret rm` reached a running job; the secret name (spec 2.1, 7.7).
    #[error("SecretRevoked: {0}")]    SecretRevoked(String),
    /// A part's or edit's column type or value kind does not unify with the stored one (spec
    /// 2.1, 5.16, 5.17). `detail` is the whole text that names both types or kinds, e.g.
    /// "column c of t holds X values but the table stores Y values".
    #[error("TypeConflict: {detail}")]
    TypeConflict { table: String, column: String, detail: String },
    /// Blob hashes whose `blobs.lance` Delete already committed; hex (spec 2.1, 5.41).
    #[error("BlobGone: {}", ids.join(", "))] BlobGone { ids: Vec<String> },
    /// `submit` named a bundle the store lacks: the client uploads it and submits once more (spec 2.1).
    #[error("BundleMissing: {hash}")] BundleMissing { hash: crate::Key },
    /// A failure a retry may cure: connection lost, timed out, HTTP 429 or 503 (spec 2.2).
    /// `status` is the HTTP status when there was one; the `Pipe` halves its window on
    /// 429/503 (spec 3.1). Built where store and socket errors are converted (fg-store, transport).
    #[error("transient: {message}")]  Transient { status: Option<u16>, message: String },
}
pub type Result<T, E = Error> = std::result::Result<T, E>;                    // kept [~1]

impl Error {
    pub fn storage(e: impl std::fmt::Display) -> Self;   // kept: Storage(e.to_string()) [~3]
    pub fn catalog(e: impl std::fmt::Display) -> Self;   // kept [~3]
    pub fn sql(e: impl std::fmt::Display) -> Self;       // kept [~3]
    pub fn worker(e: impl std::fmt::Display) -> Self;    // kept [~3]
    pub fn protocol(e: impl std::fmt::Display) -> Self;  // kept [~3]
    pub fn transient(status: Option<u16>, e: impl std::fmt::Display) -> Self;  // [~3]
    /// The kind as it travels in `Message::Error.kind` and `WireError.error_type`: the variant
    /// name ("DuplicateId", ...). kept (K/error.rs:57) plus the new names. [~27]
    pub fn kind(&self) -> &'static str;
    /// Text without the kind prefix; kept (K/error.rs:77). DuplicateId: the table; BlobGone,
    /// Fenced: ""; TypeConflict: detail; BundleMissing: the hex hash; Transient:
    /// message. [~27]
    pub fn text(&self) -> String;
    /// Spec 2.2: true for Transient{..}, and Io whose kind is ConnectionReset,
    /// ConnectionAborted, BrokenPipe, UnexpectedEof, NotConnected or TimedOut. [~10]
    pub fn is_transient(&self) -> bool;
    /// True for Transient{status: Some(429 | 503)} (spec 3.1 "A 503 or 429 halves the window"). [~4]
    pub fn is_overload(&self) -> bool;
}
// The wire conversion (kind, message, ids ↔ Error) is `WireError::from(&Error)` and
// `WireError::to_error()` in fg-protocol (spec 2.1); today's `from_wire` (K/error.rs:97) goes.
```

Sum ≈ 63 + 1 + 18 + 27 + 27 + 10 + 4 + imports 3 = 153 against 157.

`Transient` is not in spec 2.1's list of added kinds, but spec 2.2 needs a status code that no
kept variant carries (today store errors become `Storage(String)`), so it is defined here.
`TypeConflict.detail` carries the text spec 2.1 asks for ("the message names both types or
kinds"); on the wire `table` and `column` go in `ids` (2.1) and `detail` is the message.

### 1.3 `hash.rs` (reused, `K/hash.rs:1-111`, `Key::stored` deleted)

```rust
/// BLAKE3 key; serde as 64-char hex. [~4]
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)] pub struct Key(pub [u8; 32]);
impl Key {
    pub fn of(bytes: &[u8]) -> Key;                        // BLAKE3 of bytes [~5]
    pub fn call_base(op_key: &Key, rest: &str) -> Key;     // call-site key base [~4]
    pub fn to_hex(&self) -> String;                        // [~4]
    pub fn hex_eq(&self, s: &str) -> bool;                 // [~3]
    pub fn from_hex(s: &str) -> Option<Key>;               // None on bad hex [~4]
}
/// First 16 bytes of a Key, as stored in caches (`__fg_key`). [~2]
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Debug)] pub struct StoredKey(pub [u8; 16]);
/// The one Key → StoredKey conversion (dedup D22: `Key::stored()` deleted; its 25 callers
/// write `StoredKey::from(k)`). [~5]
impl From<Key> for StoredKey { fn from(k: Key) -> StoredKey; }
impl StoredKey { pub fn to_hex(&self) -> String; }                            // [~5]
impl fmt::Debug for Key; impl fmt::Display for Key;                          // hex [~12]
impl Serialize for Key; impl<'de> Deserialize<'de> for Key;                  // hex string; bad hex = serde error [~14]
/// Domain-separated, length-prefixed hasher. [~2]
pub struct Hasher(blake3::Hasher);
impl Default for Hasher;                                                      // [~5]
impl Hasher {
    pub fn new(domain: &str) -> Hasher;                    // [~6]
    pub fn field(&mut self, bytes: &[u8]) -> &mut Self;    // length-prefixed [~6]
    pub fn raw(&mut self, bytes: &[u8]) -> &mut Self;      // no prefix [~5]
    pub fn finish(&self) -> Key;                           // [~4]
}
```

Sum ≈ 107 against 128 (budget includes tests).

### 1.4 `ids.rs` (reused, `K/ids.rs:1-50`)

```rust
pub const SYSTEM_COLUMNS: [&str; 7] = ["_id","_pos","_job","_parent","_call","_cursor",SOURCE_COLUMN]; // [~10]
pub const SOURCE_COLUMN: &str = "_source";                         // [~2]
static COUNTER: AtomicU64;                                         // private [~1]
fn unique_hex(kind: &str, len: usize) -> String;                   // private: time ‖ pid ‖ counter [~12]
pub fn new_job_id() -> String;                                     // "job-<12 hex>" [~4]
pub fn new_store_id() -> String;                                   // 32 hex [~4]
pub fn new_call_id() -> String;                                    // "call-<16 hex>" [~4]
```

Sum ≈ 51 against 61 (budget includes tests).

### 1.5 `config.rs` (from `K/config.rs:1-36`; spec §2)

```rust
/// Runtime tuning; nothing here enters a key. [~11]
#[derive(Clone, Debug)]
pub struct Config { pub commit_interval: std::time::Duration, pub commit_bytes: u64, pub batch_rows: usize }
impl Default for Config { fn default() -> Self; }   // 10 s (FG_COMMIT_INTERVAL_MS), 64 MiB, 1024 [~10]
impl Config { pub fn test_mode() -> Self; }         // commit_interval 200 ms [~8]

/// The file in a state dir that holds the last measured store rtt, in ms as decimal text
/// (spec 3.16 "the store rtt the last run stored in the state dir"). [~2]
pub const STORE_RTT_FILE: &str = "store-rtt-ms";
/// Writes `rtt` to `<state_dir>/STORE_RTT_FILE` (temp file + rename), so writer and reader
/// share one name. Caller: the process that measures the store rtt (fg-store `Store`). E: Io. [~10]
pub fn save_store_rtt(state_dir: &std::path::Path, rtt: std::time::Duration) -> Result<()>;
/// Link speed in bytes/s: the highest `/sys/class/net/<iface>/speed` (Mbit/s) over the
/// interfaces other than `lo`; 1.25 GB/s (10 Gbit/s) when none is readable (spec 3.13).
/// Moved here from `PipeBudget` so core and protocol read it in one place. [~16]
pub fn link_speed() -> u64;
/// Env settings `fg node` and `fg server` set before any Lance call (spec 3.16, §10):
/// `LANCE_INITIAL_UPLOAD_SIZE` = 8388608; `LANCE_UPLOAD_CONCURRENCY` = k =
/// ⌈link_speed() × rtt / 3 MiB⌉ ≥ 1 (spec 3.10), rtt read from `<state_dir>/STORE_RTT_FILE`,
/// 150 ms when the file is missing or unreadable; `LANCE_USE_VERSION_HINT` = "0". Reads
/// one file; never fails. Caller: fg CLI `lance_env` (`plan/signatures-runtime.md`). [~20]
pub fn lance_settings(state_dir: &std::path::Path) -> Vec<(&'static str, String)>;
```

Sum ≈ 33 + 48 (store rtt, link speed, `lance_settings`; spec 3.16) + 4 imports = 85 against 36. `inflight_batches` is deleted (spec §2, dedup C22): its only reader,
the chunk lanes of `E/stages/table.rs:1186-1201`, is replaced by the `WorkerBatch` window of
the links table (spec 3). `commit_bytes` is `u64` as spec §2 writes it.

### 1.6 `memory.rs` (reused, `K/memory.rs:1-321`)

```rust
pub const FLOOR_BATCHES: usize = 4;           // batches an edge keeps in memory whatever their size [~2]
pub const STORED_WINDOW: usize = 64 << 20;    // stored queue memory; the rest spills [~2]
pub const MEMORY_SETTINGS: &[(&str, &str)];   // LANCE_MEM_POOL_SIZE, MIMALLOC_PURGE_DELAY / MALLOC_MMAP_THRESHOLD_ [~20]
pub fn machine_gpus() -> Vec<u64>;            // GPU memory per GPU (nvidia-smi, else /dev/nvidia*) [~4]
fn detect_gpus() -> Vec<u64>;                 // private [~27]
fn nvidia_smi(args: &[&str]) -> Option<String>; // private [~20]
pub fn machine_memory() -> usize;             // cgroup memory.max, else MemTotal, else 8 GiB [~28]
pub fn parse_size(s: &str) -> Result<u64>;    // "4GB" → bytes; Definition error on bad text [~20]
pub fn parse_limit(s: &str, machine: u64) -> Result<u64>; // size or percent; Definition error on bad/0 [~19]
pub const MIN_BUFFERS: u64 = 256 << 20;       // [~2]
pub fn headroom(limit: usize) -> usize;       // min(10%, 4 GB) [~3]
#[derive(Clone)] pub struct Budget(Arc<Shared>);                  // [~2]
struct Shared { limit: AtomicUsize, used: AtomicUsize, room: tokio::sync::Notify } // private [~6]
pub struct Holder { budget: Budget, held: AtomicUsize, cap: usize } // [~6]
impl Budget {
    pub fn new(limit: usize) -> Budget;  pub fn of_machine() -> Budget;  // [~14]
    pub fn limit(&self) -> usize;  pub fn used(&self) -> usize;  pub fn set_limit(&self, limit: usize); // [~14]
    pub fn holder(&self) -> Holder;  pub fn holder_within(&self, cap: usize) -> Holder;               // [~12]
}
impl Holder {
    pub fn take_floor(&self, bytes: usize);           // always granted [~5]
    pub fn try_take(&self, bytes: usize) -> bool;     // granted under cap and limit [~18]
    pub fn held(&self) -> usize;  pub fn release(&self, bytes: usize);  // [~10]
    pub fn room(&self) -> tokio::sync::futures::Notified<'_>;           // register before checking [~4]
}
impl Drop for Holder;                                  // gives held bytes back [~7]
pub fn parse_memory(s: &str) -> Result<u64>;           // `memory=` text [~4]
pub fn thread_stack() -> Option<usize>;                // 2 MiB + glibc static TLS tunable [~10]
fn parse_tunable(n: &str) -> Option<usize>;            // private [~6]
```

Sum ≈ 322 against 372 (budget includes tests). `Budget`/`Holder` are also the byte counters
of the `Pipe` (publish streams, edge bytes; 2.6, dedup C21).

### 1.7 `partition.rs` (reused, `K/partition.rs:1-63`)

```rust
pub const PART_SPACE: u32 = 1 << 16;                  // [~2]
pub fn partition_hash(root: &str) -> u32;             // blake3(root) mod PART_SPACE [~4]
pub fn fragment_class(id: u64) -> u32;                // Fibonacci hash >> 48 (spec 6.30, 7.8) [~3]
pub fn partition_of(root: &str, count: u32) -> u32;   // [~3]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionRange { pub count: u32, pub lo: u32, pub hi: u32 }   // [~6]
impl PartitionRange {
    pub fn contains_fragment(&self, id: u64) -> bool;      // [~4]
    pub fn contains_hash(&self, hash: u32) -> bool;        // [~5]
    pub fn overlaps(&self, other: &PartitionRange) -> bool;// [~5]
    pub fn split(count: u32, n: u32) -> Vec<PartitionRange>; // n contiguous ranges [~12]
}
```

Sum ≈ 64 against 96 (budget includes 32 test lines).

### 1.8 `logging.rs` (reused, `K/logging.rs:1-15`)

```rust
/// `tracing` subscriber filtered by FG_LOG (default warn); safe to call twice. [~15]
pub fn init_logging();
```

Sum 15 against 15.

### 1.9 `update.rs` (reused, `K/update.rs:1-152`)

```rust
pub const VERSION: &str = env!("CARGO_PKG_VERSION");         // [~2]
const RESTARTED_FOR: &str = "FG_UPDATED_TO";                 // private [~2]
#[derive(Clone, Debug, PartialEq, Eq)] pub enum Wanted { Latest, Exact(String) } // [~6]
impl Wanted { pub fn parse(s: &str) -> Wanted; }             // "latest" or a version [~10]
pub fn own_python() -> Result<std::path::PathBuf>;           // the interpreter fg was installed with; error for a cargo binary [~15]
pub fn install(python: &Path, wanted: &Wanted) -> Result<String>;              // uv pip install; returns installed version [~4]
fn install_with(uv: &OsStr, python: &Path, wanted: &Wanted) -> Result<String>; // private [~44]
fn installed_version(python: &Path) -> Result<String>;       // private [~20]
pub fn update_to(version: &str) -> Result<std::convert::Infallible>; // install then exec self [~7]
fn check_not_restarted_for(version: &str, restarted_for: Option<&str>) -> Result<()>; // private [~10]
pub fn restart(version: &str) -> Error;                      // exec self with FG_UPDATED_TO; returns the exec error [~12]
```

Sum ≈ 153 against 222 (budget includes 69 test lines).

### 1.10 `seal.rs` (new file; moved from `C/secrets.rs:98-183`; spec 6.47)

```rust
/// `hex(nonce).hex(ct).hex(mac)`: 32-byte nonce (urandom ‖ time ‖ pid, BLAKE3), BLAKE3 keyed
/// XOF keystream, MAC over name ‖ 0 ‖ nonce ‖ ct, so a sealed value cannot move to another
/// name. Used by the coordinator at rest (its key) and per lease (the node's `seal_key`). [~28]
pub fn seal(key: &[u8; 32], name: &str, value: &str) -> String;
/// The value. E: Error::Catalog("secret <name> cannot be opened with this key") on a bad
/// format or MAC; Error::Catalog("secret <name> is not UTF-8") (the check of
/// `C/secrets.rs:51-54` moves here). [~24]
pub fn unseal(key: &[u8; 32], name: &str, sealed: &str) -> Result<String>;
fn keystream(key: &[u8; 32], nonce: &[u8; 32], len: usize) -> Vec<u8>;   // private [~9]
fn mac(key: &[u8; 32], name: &str, nonce: &[u8; 32], ct: &[u8]) -> blake3::Hash; // private [~9]
fn hex(b: &[u8]) -> String;  fn unhex(s: &str) -> Option<Vec<u8>>;       // private [~14]
```

Sum ≈ 84 with imports and docs against 45. The helpers are 86 lines today
(`C/secrets.rs:98-183`); spec 6.47 cites `:58-145`, which also holds `key_path` and
`load_or_create_key`, and those stay in the coordinator (only the coordinator reads its key
file).

### 1.11 fg-core totals

| File | Estimate | Budget (spec §2) | Off |
|---|---|---|---|
| lib.rs | 31 | 29 | +7% |
| error.rs | 153 | 157 | −3% |
| hash.rs | 107 | 128 | −16% |
| ids.rs | 51 | 61 | −16% |
| config.rs | 85 | 36 | +136% (`lance_settings`, `link_speed`, `save_store_rtt` of spec 3.16 have no budget line) |
| memory.rs | 322 | 372 | −13% |
| partition.rs | 64 | 96 | −33% (budget includes tests) |
| logging.rs | 15 | 15 | 0 |
| update.rs | 153 | 222 | −31% (budget includes tests) |
| seal.rs | 84 | 45 | +87% (the moved helpers are 86 lines today) |
| **Total** | **1,065** | **1,161** | **−8%** |

---

## Part 2. fg-protocol (`next/crates/protocol/src/`)

Dependencies: today's (`P/../Cargo.toml`) minus `base64` (spec 3.23: no base64), plus
`parking_lot`, `bytes`, and `serde_json` with the `raw_value` feature (2.2, dedup C1). No
datafusion, no lance, no fg-store: fg-protocol sits under fg-graph and fg-store
(interfaces.md §1.1 "Dependency direction"). File order: spec §3, plus the module file
`transport.rs`.

### 2.1 `lib.rs` (from `P/lib.rs`, 27)

```rust
mod control; mod frame; mod graph; mod message; mod pipe; pub mod transport;   // [~6]
pub use control::{BatchMode, BlobLoc, Body, BodyBuilder, BodyIdx, CacheHead, CallRecord, CallStatus,
    Chunk, Committed, ControlPlane, Covered, Declared, DependsOn, EdgeId, FileRef, FirstError, FragmentRef,
    GpuDevice, Ids, IndexPages, InputHead, LeaseReport, LeaseRoute, LeaseSpec, LeasedRange, LeasedSet, Msg,
    Notice, OutputHead, Params, Part, PartKind, Peers, Placement, PosRange, ProducerRange, Progress, Publish,
    PublishAck, RankPlace, Resources, RowKind, Sealed, SetRange, ShrunkUnits, SplitMode, StreamStart, Added,
    TailKeys, VersionRef, WireDataFile, WireError, YieldPoint};                                // [~9]
pub use frame::{BodyKind, Frame, FrameSplitter, HANDLES, PRODUCER, RawFrame, SEED, decode_raw, encode_frame,
    encode_raw, ipc_bytes, ipc_decode, seed, split_handles, worker_body};                      // [~3]
pub use graph::{ArgSpec, ArgValue, BY_BUCKETS, BatchSpec, CallPlan, CodeRef, ColumnSpec, Cost, DEFAULT_WORKER,
    GraphSpec, IndexKind, IndexSpec, InitValue, JobPlan, LoopPlan, NodeKind, NodeSpec, OpOptions, OpSpec,
    ParamSpec, RunRequest, Shape, SliceSpec, SourceArm, StoreUse, TableSource, TableSpec, Target,
    WorkerSpec, Writer, WriterRows, worker_specs};                                                // [~5]
pub use message::{Env, HELLO_MAX, Message, PROTOCOL, parse_args, to_raw};                       // [~1]
pub use pipe::{AckCredit, BULK_CHUNK, CHUNK_PAYLOAD, CONTROL_FLOOR, EDGE_GRACE, NODE_CONTROL_CAP, PATH_CONNS,
    PATH_MAX, Pipe, PipeBudget, PipeOpts, PipeRecv, PipeSend, Reassembly, Retry, Window, split_chunks}; // [~3]
```

Sum ≈ 31 (with the crate doc) against 20: the crate now exports every wire type.

### 2.2 `message.rs` (from `P/message.rs`, 337; interfaces.md §3.2; spec 3.34)

The kept worker types (`BatchMode`, `StreamStart`, `RankPlace`, `WireError`, `Resources`) move to
`control.rs` (spec 3.31 lists them among the control and wire types). Every variant is header
JSON tagged `{"type": ...}` (spec 3.22).

```rust
use crate::control::*;  use crate::graph::BatchSpec;  use serde_json::value::RawValue;

/// `env` of every message on an ordered stream (spec 3.18). pipe: random 64 bits per stream
/// per sender process; key: 1, 2, ... no gaps; from: lowest unacked key at send time. [~6]
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub struct Env { pub pipe: u64, pub key: u64, pub from: u64 }

/// The protocol version a `Hello` carries; a mismatch gets one `Error` naming both and only
/// `update` is served (spec 3.34). [~1]
pub const PROTOCOL: u32 = 1;
/// A `Hello` is at most 1 MiB (spec 3.24; today `P/transport/net.rs:216`, private). [~1]
pub const HELLO_MAX: usize = 1 << 20;

#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(tag = "type")]
pub enum Message {
    /// + graphs, protocol, process_start, leases (spec 3.34). `serde(default)` on the new
    /// fields so an older peer's Hello still parses and gets the version error. [~22]
    Hello { process: String, role: String, project: String, worker: Option<String>, ops: Vec<String>,
            language: String, resources: Resources, transports: Vec<String>, host: String,
            labels: Vec<String>, listen: Option<String>, token: Option<String>,
            #[serde(default)] code: BTreeMap<String, String>,
            #[serde(default)] graphs: Vec<fg_core::Key>,
            #[serde(default)] protocol: u32,
            #[serde(default)] process_start: u64,
            #[serde(default)] leases: Vec<LeaseReport>,
            /// spec 3.9: in the acceptor's answer to a first connection, the new session; in a
            /// dialer's Hello of a further connection, the session it joins (`bulk`: which set). [~2]
            #[serde(default)] session: Option<String>, #[serde(default)] bulk: bool },
    /// kept (P/message.rs:105); op_key, bundle, entry are hashes typed as Key (dedup C4: Key
    /// serializes as the same hex, so worker.py is unchanged). [~4]
    Assign { job: String, op: String, op_key: fg_core::Key, bundle: Option<fg_core::Key>, entry: fg_core::Key,
             init: String, batch: Option<BatchSpec>, workdir: Option<String> },
    /// kept (:115); body: input columns without `_id`. [~5]
    Batch { seq: u64, job: String, op: String, node: String, mode: BatchMode,
            #[serde(default)] process: Option<u32>, #[serde(default)] stream: Option<StreamStart>,
            #[serde(default)] feed: bool },
    /// kept (:128) + gpu_seconds (spec 3.34, 7.26). [~3]
    Result { seq: u64, errors: Vec<WireError>, worker: String, #[serde(default)] seconds: Option<f64>,
             #[serde(default)] gpu_seconds: Option<f64> },
    /// kept (:135). [~3]
    Read { seq: u64, call: u64, param: String, #[serde(default)] pass: u64, from: u64, max_rows: u32 },
    Rows { seq: u64, call: u64, param: String, end: bool },                              // kept [~1]
    /// kept + gpu_seconds (spec 3.34). [~3]
    Yield { seq: u64, call: u64, errors: Vec<WireError>, #[serde(default)] positions: Option<String>,
            #[serde(default)] gpu_seconds: Option<f64> },
    Return { seq: u64, call: u64, errors: Vec<WireError> },                              // kept [~1]
    /// + loc (spec 3.34); hash typed as Key (dedup C4). [~3]
    Fetch { seq: u64, hash: fg_core::Key, offset: u64, len: Option<u64>, #[serde(default)] loc: Option<BlobLoc> },
    Blob { seq: u64, hash: fg_core::Key, offset: u64, path: Option<String> },            // kept; hash Key [~1]
    Log { job: String, op: String, stream: String, line: String },                       // kept [~1]
    /// Cumulative ack of one ordered stream; key = PipeRecv::released() (spec 3.19). [~1]
    Ack { pipe: u64, key: u64 },
    /// Always one whole message (spec 3.30); a higher generation of the same job replaces the
    /// node's lease of it (spec 3.17, 6.26); the lease ends only by the list of spec 3.8. [~1]
    Lease { env: Env, lease: Box<LeaseSpec> },
    /// One frame of a split message: path messages over 14,336 B, bulk messages over 16 MiB
    /// (spec 3.9, 3.12); payload: bytes of the encoded inner frame. [~1]
    Chunk { chunk: Chunk },
    /// Rebalance: give up to `give` unread units (spec 6.31, 7.5); answered by `Publish.shrunk`
    /// on that lease's publish stream (`Shrunk` is deleted). [~1]
    Shrink { env: Env, job: String, generation: u64, set: String, give: u32 },
    /// The node drops its sealed copy (spec 7.7). [~1]
    SecretRevoked { env: Env, project: String, name: String },
    /// The job's whole route table, replacing the node's (spec 6.29, 6.31, 7.8). [~1]
    Peers { env: Env, peers: Peers },
    /// env on coordinator → node only (None to a worker); calls: a DDP group or one call;
    /// lease: one generation to end (spec 3.34, 6.29). [~4]
    Cancel { #[serde(default)] env: Option<Env>, job: String,
             #[serde(default)] calls: Option<Vec<String>>, #[serde(default)] lease: Option<u64> },
    /// Job ended; the node drops the job's state (spec 6.23). [~1]
    JobDone { env: Env, job: String },
    /// After each commit; control body (spec 3.36). [~1]
    Committed { env: Env, committed: Committed },
    /// Page lookup of a new index segment, own stream on bulk connections; no env: a node waits
    /// for it by segment name, so no `PipeRecv` (spec 3.17). [~1]
    IndexPages { project: String, table: String, pages: IndexPages },
    /// A node's publish; control body (inline parts, ids, schema, known) (spec 3.27). [~1]
    Publish { env: Env, publish: Publish },
    /// Reply to the publish whose stream key is `key` on stream `pipe` (spec 3.34 "env.key of
    /// the publish"); a reply is on no ordered stream, so it carries the two numbers bare. [~1]
    Published { pipe: u64, key: u64, ack: PublishAck },
    /// Edge batch; body: rows, cells, or (hash, bytes) blobs per `kind` (spec 3.34). [~3]
    Push { env: Env, job: String, generation: u64, edge: EdgeId, kind: RowKind, end: bool,
           #[serde(default)] fragment: Option<FragmentRef> },
    /// Once a second on the node uplink stream; also the liveness signal (spec 6.26). ops: the
    /// latest cumulative `Progress` per op of the lease ("" = lease total); units_left: leased
    /// unread units, per rebalanceable stage set (spec 3.34, 6.31, 7.5). [~4]
    Progress { env: Env, job: String, generation: u64, node: String, ops: BTreeMap<String, Progress>,
               #[serde(default)] edges_down: Vec<EdgeId>, units_left: BTreeMap<String /* set */, u32> },
    /// env + end (spec 3.34) and the `sql` request's seq: `Peer` routes a streamed reply by its
    /// request seq (`P/transport/peer.rs:183-187`). [~1]
    SqlRows { seq: u64, env: Env, end: bool },
    /// args are the JSON text as received (dedup C1): each handler parses it once into its own
    /// argument struct with `parse_args`; optional control body. env: Some on the two ordered
    /// streams made of requests, `upload` chunks and `actor_call`s (spec 3.17, 3.18); None on
    /// every other request. [~2]
    Request { seq: u64, method: String, args: Box<RawValue>, #[serde(default)] env: Option<Env> },
    Reply { seq: u64, value: Box<RawValue> },                        // as Request [~1]
    Release { offset: u64 },                                         // kept (shm) [~1]
    Discard {},                                                      // kept; body: handle column [~1]
    Unref { lend: u64 },                                             // kept [~1]
    /// + ids (spec 2.1, 3.34): DuplicateId ids, BlobGone hashes, BundleMissing hash,
    /// [table, column] of TypeConflict, [name] of SecretRevoked. [~2]
    Error { seq: u64, kind: String, message: String, #[serde(default)] ids: Option<Vec<String>> },
}
// Deleted (spec 3.34): Heartbeat, Commit, CallDone; Lease's catalog/home/chunked/given fields.

impl Message {
    /// Seq a reply carries: Result, Yield, Return, Blob, Reply, Rows, Error, SqlRows. kept
    /// minus Ack (now per stream). [~14]
    pub fn reply_seq(&self) -> Option<u64>;
    /// Seq a request carries: Batch, Read, Fetch, Request. kept minus Commit, CallDone. [~9]
    pub fn request_seq(&self) -> Option<u64>;
    /// Variant name for traces. kept with the new variants. [~37]
    pub fn name(&self) -> &'static str;
    /// The envelope of a message on an ordered stream (Lease, Shrink, SecretRevoked,
    /// Peers, Cancel with env, JobDone, Committed, Publish, Push, Progress, SqlRows, Request
    /// with env); None otherwise. Used by PipeRecv callers. [~17]
    pub fn env(&self) -> Option<Env>;
    /// `Error{seq, kind, message, ids}` from `WireError::from(e)` (spec 2.1). [~6]
    pub fn error(seq: u64, e: &fg_core::Error) -> Message;
    /// The error of an `Error` message through `WireError::to_error()`; None for others. [~6]
    pub fn as_error(&self) -> Option<fg_core::Error>;
}
/// The one argument helpers (dedup C1), used by every Request handler and caller.
/// E: Error::Protocol("bad arguments: <serde error>"). [~6]
pub fn parse_args<T: serde::de::DeserializeOwned>(args: &RawValue) -> Result<T>;
/// E: Error::Protocol on a value serde cannot write. [~5]
pub fn to_raw<T: serde::Serialize>(value: &T) -> Result<Box<RawValue>>;
```

Sum ≈ imports 8 + Env 7 + consts 4 + enum 106 + docs on variants 42 + impl 87 + helpers 11 =
265 against 295 (`Request.env`, spec 3.18; `Shrunk` and its `name`/`env` arms deleted, spec 6.31).

### 2.3 `control.rs` (from `P/control.rs`, 164; spec 3.23, 3.31, 3.32, 3.35)

All types derive `Serialize, Deserialize, Clone, Debug` unless shown. JSON header only; every
binary field is a `BodyIdx` row of the control body.

```rust
use std::collections::{BTreeMap, BTreeSet}; use std::ops::Range; use std::sync::Arc;
use arrow_array::{RecordBatch, LargeBinaryArray}; use bytes::Bytes; use fg_core::{Key, Result};
use futures::future::BoxFuture;

// ---- control body (spec 3.23)
/// Row index into the body's `b` column. Also Copy, PartialEq, Eq. [~3]
pub struct BodyIdx(pub u32);
/// The body of a control message: one batch, one column `b: LargeBinary`. Clone, Debug only. [~4]
pub struct Body { batch: RecordBatch }
impl Body {
    /// Row i's bytes. E: Error::Protocol("control body has n rows, asked i") past the batch. [~10]
    pub fn get(&self, i: BodyIdx) -> Result<&[u8]>;
    pub fn builder() -> BodyBuilder;                        // [~3]
    /// Wraps a received frame body; E: Protocol when the schema is not `b: LargeBinary`. [~8]
    pub fn from_batch(batch: RecordBatch) -> Result<Body>;
    pub fn into_batch(self) -> RecordBatch;                 // the batch to put in a Frame [~3]
    pub fn empty() -> Body;                                 // 0 rows [~3]
}
/// Rows pushed so far. [~2]
pub struct BodyBuilder { rows: Vec<Bytes> }
impl BodyBuilder {
    pub fn push(&mut self, bytes: impl Into<Bytes>) -> BodyIdx;   // next index [~5]
    pub fn finish(self) -> Body;                                  // builds the LargeBinary column [~10]
}

// ---- publish (spec 3.27, 3.31)
/// A node's publish. Part identity: (generation, table, Part.seq); a generation names one
/// lease of one job (spec 6.26). The Published reply is matched by the stream key. [~13]
pub struct Publish { pub job: String, pub generation: u64, pub node: String, pub parts: Vec<Part>,
    pub ranges: Vec<ProducerRange>, pub calls: Vec<CallRecord>, pub covered: Vec<Covered>,
    pub lease_done: bool, pub now: bool, pub error: Option<WireError>, pub first_errors: Vec<FirstError>,
    #[serde(default)] pub shrunk: Option<ShrunkUnits> }   // the answer to this lease's Shrink (spec 6.31) [+1]
/// Per op the first failed row's type and message, message ≤ 1 KB (spec 6.40). [~3]
pub struct FirstError { pub op: String, pub error_type: String, pub message: String }
/// One part (spec 3.31). seq: per (generation, table), from 1, no gaps, publish order. [~16]
pub struct Part { pub table: String, pub seq: u64, pub kind: PartKind, pub files: Vec<FileRef>,
    pub inline: Option<BodyIdx>, pub pack: Option<String>, pub deletes: Vec<PosRange>,
    pub ids: Option<Ids>, pub schema: Option<BodyIdx>, pub schema_version: u64,
    pub depends_on: Vec<DependsOn>, pub known: Option<BodyIdx> }
/// A body row, or `_fg/ids/<uuid>.arrow` under the table when over 4 MiB (spec 3.27). [~3]
pub enum Ids { Inline(BodyIdx), File(String) }
/// Also Copy, PartialEq, Eq, PartialOrd, Ord. [~7]
pub enum PartKind { Append, OpFiles, Delete, Update }
/// Files of one fragment; pos: first and last `_pos` of a base file, None for op files. [~6]
pub struct FileRef { pub files: Vec<WireDataFile>, pub rows: u64, pub fragment: FragmentRef,
    pub pos: Option<(Vec<i64>, Vec<i64>)> }
/// lance-table DataFile field for field; fields/column_indices empty from the node, filled at
/// take (spec 5.11). fg-protocol has no lance dependency, so the conversion (spec 3.31) is
/// two free functions in fg-store: `tables/write.rs::to_wire` and `commit.rs::to_data_file(f,
/// schema)` (`plan/signatures-store.md`); the orphan rule forbids `From` impls. [~10]
pub struct WireDataFile { pub path: String, pub fields: Vec<i32>, pub column_indices: Vec<i32>,
    pub columns: Vec<String>, pub file_major_version: u32, pub file_minor_version: u32,
    pub file_size_bytes: u64, pub base_id: Option<u32> }
/// Also Copy, PartialEq, Eq, Hash, PartialOrd, Ord. Job{g, n}: base file
/// `data/g<g>-n<n>-<uuid>.lance` (spec 5.1, 6.8). [~6]
pub enum FragmentRef { Id(u64), Job { generation: u64, n: u32 } }
/// Rows with lo ≤ `_pos` < hi (lexicographic list<int64>) and `_call` = call when set. Also
/// PartialEq, Eq. [~2]
pub struct PosRange { pub lo: Vec<i64>, pub hi: Vec<i64>, pub call: Option<String> }
/// A producer's top-level `_pos` interval [lo, hi) in a table (spec 3.35). Also PartialEq, Eq. [~2]
pub struct ProducerRange { pub table: String, pub producer: String, pub lo: u64, pub hi: u64 }
/// kept (P/control.rs:91-104) + table; fragment a FragmentRef resolved when it applies (spec
/// 5.36); spec is the consumer's reads as field ids, the JSON of `fg_store::coverage::Spec`,
/// carried as a JSON value, not escaped text (dedup C7). [~13]
pub struct Covered { pub table: String, pub consumer: String, pub fragment: FragmentRef, pub base: String,
    pub digest: String, pub version: u64, pub spec: serde_json::Value }
/// What a part waits for (spec 3.31, 6.15). [~6]
pub enum DependsOn { BlobPack { pack: String }, Rows { table: String, producer: String, pos: u64 },
    Call { call: String }, Cells { table: String, column: String, fragments: Vec<FragmentRef> } }
/// The `Published` reply (spec 3.31). versions: per part the version that took it, None =
/// dropped (6.27); budget_full: write inline parts as files (6.9); errors: per part
/// TypeConflict (5.17), BlobGone (5.41), DuplicateId (5.18). [~5]
pub struct PublishAck { pub versions: Vec<Option<u64>>, pub budget_full: bool, pub errors: Vec<Option<WireError>> }

// ---- node control (spec 3.30, 3.31, 3.36)
/// Pushed after each commit (spec 6.14). fragments: zstd `fg_store::pb::ManifestDelta` bytes
/// (None past 256 KiB, and always None in test mode, 3.36); rows: new rows ≤ 256 KiB or
/// calls_recent pending records (5.50); schema: (IPC schema, schema_version); jobs: jobs whose
/// parts this version took (5.49 `fg.jobs`). [~9]
pub struct Committed { pub project: String, pub table: String, pub version: u64,
    pub ranges: Vec<ProducerRange>, pub jobs: Vec<String>, pub fragments: Option<BodyIdx>,
    pub rows: Option<BodyIdx>, pub schema: Option<(BodyIdx, u64)>,
    #[serde(default)] pub added: Option<Added> }   // fg.calls/fg.errors/fg.logs to live readers only (spec 3.38) [+1]
/// Rows a system-table version added (spec 3.38): inline when ≤ 256 KiB in total, else the
/// Lance ids of the fragments its Append parts made (the reader reads them in full). [~3]
pub struct Added { pub rows: Option<BodyIdx>, pub fragments: Vec<u64> }
/// One node's lease of one job (spec 3.31 field for field, sizes 3.30). The node holds the
/// graph by `graph_hash` beside the plan (dedup C6: `JobPlan` has no graph). [~30]
pub struct LeaseSpec { pub project: String, pub store: String, pub job: String, pub generation: u64,
    pub plan: Box<crate::JobPlan>,                         // ≤ 16 KB
    pub graph_hash: Key,                                   // hash of GraphSpec + CodeRef
    pub graph: Option<Box<crate::GraphSpec>>,              // only when the node lacks graph_hash (6.37)
    pub bundle: Option<BodyIdx>,                           // code bundle, same condition (6.37)
    pub sets: Vec<LeasedSet>,                              // every stage set of the job on this node (6.26)
    pub partitions: u32,                                   // P (6.30)
    pub routes: Vec<LeaseRoute>,                           // every running lease of the job, this one included (7.8)
    pub inputs: BTreeMap<String, InputHead>, pub outputs: BTreeMap<String, OutputHead>,
    pub files: BTreeMap<String, Vec<WireDataFile>>, pub caches: BTreeMap<String, CacheHead>,
    pub coverage: BTreeMap<String, Vec<u64>>, pub positions: BTreeMap<String, Vec<LeasedRange>>,
    pub rerun: bool, pub replace_children: BTreeMap<String, Vec<u64>>, pub placement: Vec<Placement>,
    pub credentials: Option<BTreeMap<String, String>>, pub secrets: BTreeMap<String, Sealed>,
    pub values: BTreeMap<String, Key>, pub blobs: Vec<Key>,
    pub orphans: BTreeSet<String> }  // 1→N child tables whose parent had a Delete/Update since the last orphan check (spec 7.2)
/// One stage set of the job on this lease; its id is the graph node id of its first stage in
/// GraphSpec order; fragments: fragment mode's leased fragments per input table; its
/// partition range is this lease's entry in `routes` (spec 3.31). [~7]
pub struct LeasedSet { pub set: String, pub stages: Vec<String>, pub mode: SplitMode,
    pub fragments: BTreeMap<String, Vec<u64>> }
/// Also Copy, PartialEq, Eq (spec 6.30). [~2]
pub enum SplitMode { Home, Fragments, Rows }
/// One running lease as others address it; home sets hold [0, P − 1] (spec 3.31, 7.8). [~3]
pub struct LeaseRoute { pub node: String, pub generation: u64, pub address: String, pub sets: Vec<SetRange> }
/// Partitions [lo, hi] of one stage set; after: a row-mode rebalance lease holds only rows
/// with `_pos` > after (spec 6.31). Also PartialEq, Eq. [~4]
pub struct SetRange { pub set: String, pub lo: u32, pub hi: u32, pub after: Option<Vec<i64>> }
/// A leased `_pos` range with the producer id it is published under; committed: prefix end. [~2]
pub struct LeasedRange { pub producer: String, pub range: Range<u64>, pub committed: u64 }
/// In Hello.leases when the same node process reconnects to the same coordinator process (6.29). [~2]
pub struct LeaseReport { pub job: String, pub generation: u64 }
/// The job's whole route table; replaces the one the node holds (spec 6.29, 6.31). [~2]
pub struct Peers { pub job: String, pub routes: Vec<LeaseRoute> }
/// What `Publish.shrunk` gives back (spec 6.31): partitions [lo, hi] of one set, and in row
/// mode the last `_pos` the holder's reader handed on; range None = nothing given. [~4]
pub struct ShrunkUnits { pub set: String, pub range: Option<(u32, u32)>, pub after: Option<Vec<i64>> }
/// A secret sealed with the node's `seal_key` by `fg_core::seal` (spec 6.47), a body row. [~2]
pub struct Sealed(pub BodyIdx);
/// manifest: zstd pb::Manifest with only the leased fragments, None in test mode = "use the
/// shared head" (3.36); manifest_size: know_size before open; index_section: manifest bytes
/// from index_section to end; rows: coordinator-written uncovered rows (6.35). [~7]
pub struct InputHead { pub version: u64, pub manifest: Option<BodyIdx>, pub manifest_size: u64,
    pub index_section: Option<BodyIdx>, pub rows: Option<BodyIdx> }
/// Stored Arrow IPC schema (empty for a new table) and the version of its last change. [~3]
pub struct OutputHead { pub schema: BodyIdx, pub schema_version: u64 }
/// manifest_size: know_size, no GET to open (spec 3.31). [~3]
pub struct CacheHead { pub version: u64, pub manifest_size: u64, pub unindexed: Vec<u64>, pub tail: Vec<TailKeys> }
pub struct TailKeys { pub fragment: u64, pub keys: BodyIdx }   // sorted 16 B keys, zstd [~2]
pub struct IndexPages { pub segment: String, pub lookup: BodyIdx }  // page_lookup.lance, zstd [~2]
pub struct BlobLoc { pub pack: String, pub offset: u64, pub len: u64 }  // pack: object path [~2]
/// The `declare` reply: kind None = editable, else "op"/"view" (spec 3.31, 3.33). [~3]
pub struct Declared { pub kind: Option<String>, pub disk_cache: bool }

// ---- shared wire types (fg-graph and fg-store re-export them, spec §3)
/// `FOR VERSION AS OF` targets and `head(at)`. Also PartialEq, Eq. [~2]
pub enum VersionRef { Version(u64), Job(String), Call(String), Tag(String) }
/// Last committed yield of a call per bucket; fragment: its manifest entry row. [~3]
pub struct YieldPoint { pub call: String, pub bucket: u32, pub pos: u64, pub yields_version: u64,
    pub fragment: Option<BodyIdx> }
/// Also PartialEq, Eq, Hash, PartialOrd, Ord (edge maps are keyed by it). [~2]
pub struct EdgeId { pub from: String, pub to: String, pub table: String }
/// Kinds of an edge message (spec 3.31). Also PartialEq, Eq. [~4]
pub enum RowKind { Fresh, Replayed, Deleted, Settled(u64), ParentEnded { call: String },
    Cells { fragment: FragmentRef }, FragmentEnd { fragment: FragmentRef, rows: u64 }, Blobs }
/// One frame of a split message. Also Copy, PartialEq, Eq. [~2]
pub struct Chunk { pub pipe: u64, pub key: u64, pub index: u16, pub count: u16 }
/// SQL parameters. Values are JSON (`serde_json::Value`), as today (`S/sql/engine.rs:38`);
/// fg-store turns each into a DataFusion literal when it binds. Spec 3.31 writes
/// `ScalarValue`, which needs datafusion here and has no serde impl. [~2]
pub enum Params { Positional(Vec<serde_json::Value>), Named(BTreeMap<String, serde_json::Value>) }
/// An edge message: rows and their kind, and the fragment they belong to (spec 3.31 last
/// paragraph, R `Msg`). Lives here because fg-graph `LiveLog::push` and fg-node edges both
/// use it; fg-node does `pub use fg_protocol::{Msg, RowKind as Kind}`. Clone, Debug only. [~3]
pub struct Msg { pub batch: RecordBatch, pub kind: RowKind, pub fragment: Option<FragmentRef> }

// ---- kept types (spec 3.31)
/// kept (P/control.rs:17-46), + PartialEq, Eq, Copy, rename_all snake_case. [~30]
pub enum CallStatus { Running, Succeeded, Failed, Partial, Cancelled }
impl CallStatus { pub fn as_str(self) -> &'static str; pub fn parse(s: &str) -> CallStatus; }
/// kept (:50-66) + rows_cached, gpu_seconds (spec 3.31, 6.41, 7.26). [~17]
pub struct CallRecord { pub id: String, pub job_id: String, pub op: String, pub call_key: Key,
    pub table: Option<String>, pub status: CallStatus, pub rows_out: u64,
    pub result_blob: Option<String>, pub cursor: Option<String>, #[serde(default)] pub base: Option<Key>,
    #[serde(default)] pub rows_cached: u64, #[serde(default)] pub gpu_seconds: f64 }
/// kept (:71-87) unchanged: cumulative counts of one op in one lease (spec 3.31); the op is
/// the key of `Message::Progress.ops`, units_left is on the message. Default, PartialEq, Eq. [~14]
pub struct Progress { pub rows_in: u64, pub done: u64, pub cached: u64, pub failed: u64,
    #[serde(default)] pub starved_us: u64, #[serde(default)] pub saturated_us: u64,
    #[serde(default)] pub blocked_us: u64, #[serde(default)] pub read: u64 }
/// kept: sums the latest Progress of each lease into a job's per-op total (`job.progress()`). [~12]
impl std::ops::AddAssign for Progress { fn add_assign(&mut self, d: Progress); }
/// kept (:154-165) + start, devices (spec 6.39, 7.21): start: build the env and spawn at lease
/// arrival, else at the first probe miss; devices: GPU indexes for CUDA_VISIBLE_DEVICES. [~14]
pub struct Placement { pub worker: String, pub node: String, pub host: String, pub addr: Option<String>,
    pub count: u32, #[serde(default, skip_serializing_if = "Option::is_none")] pub unplaced: Option<String>,
    #[serde(default)] pub start: bool, #[serde(default)] pub devices: Vec<u32> }
/// kept (P/message.rs:46-54) + ids (spec 3.31): a per-row or lease-level failure, and the one
/// wire form of an `fg_core::Error` (spec 2.1). [~10]
pub struct WireError { pub row: u32, pub attempt: u32, pub error_type: String, pub message: String,
    pub traceback: String, pub out_of_memory: bool, #[serde(default)] pub ids: Option<Vec<String>> }
/// error_type = e.kind(), message = e.text(), ids per spec 2.1 (DuplicateId ids, BlobGone
/// hashes, [hash hex] of BundleMissing, [table, column] of TypeConflict, [name] of
/// SecretRevoked); row 0, attempt 0, traceback "", out_of_memory false. [~20]
impl From<&fg_core::Error> for WireError { fn from(e: &fg_core::Error) -> WireError; }
impl WireError {
    /// Rebuilds the Error from error_type, message and ids; no field is parsed out of the
    /// message. An unknown kind (a row error's Python exception name) → Worker(message) for a row error (row > 0 or traceback set), else
    /// Protocol(message). [~30]
    pub fn to_error(&self) -> fg_core::Error;
}
/// kept (P/message.rs:56-63), + Default, PartialEq; `gpu_memory: Vec<u64>` → `gpus` per
/// device (spec 3.31 "per-GPU {index, memory_total, memory_free}"). [~9]
pub struct Resources { pub cpu: f64, pub gpu: f64, pub memory_bytes: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")] pub gpus: Vec<GpuDevice> }
/// One GPU of a node (spec 3.31, 6.39). + PartialEq, Default. memory_free comes from the
/// node's own nvidia-smi query (fg-node), not from fg-core's `machine_gpus`. [~3]
pub struct GpuDevice { pub index: u32, pub memory_total: u64, pub memory_free: u64 }
/// kept (P/message.rs:7-15); Costs kept (spec 3.31). [~9]
pub enum BatchMode { Rows, Expand, Source, Costs, Stream }
/// kept (:17-25). [~9]
pub struct StreamStart { pub call_id: String, pub seed: u64, pub starts: Vec<(String, u64, u64)>,
    pub rank: u32, pub ranks: u32, pub group: Option<RankPlace> }
/// kept (:27-32). [~6]
pub struct RankPlace { pub master: String, pub local_rank: u32, pub local_ranks: u32 }

// ---- ControlPlane (spec 3.32)
/// One notice type for every sender and receiver of `Committed` (coordinator, CoordLink,
/// followers, actors); the body holds its BodyIdx rows (None for header-only). [~3]
pub type Notice = Arc<(Committed, Option<Body>)>;
/// The node runtime's only path to the coordinator: ProjectHost in test mode, CoordLink on a cluster. [~16]
pub trait ControlPlane: Send + Sync {
    /// inline: per part its rows (None for file parts); body: `ids`, `schema`, `known` rows.
    /// Only CoordLink encodes inline batches into body rows (and sets Part.inline); test mode
    /// passes them as they are. Resolves with the `Published` ack. E: Fenced; Transient only
    /// past the deadline (the Pipe resends).
    fn publish(&self, p: Publish, inline: Vec<Option<RecordBatch>>, body: Body) -> BoxFuture<'_, Result<PublishAck>>;
    /// Cumulative totals of one op in this lease ("" = the lease total); the latest replaces
    /// the earlier one; CoordLink sends the latest per op once a second.
    fn progress(&self, job: &str, generation: u64, op: &str, p: Progress);
    fn committed(&self) -> tokio::sync::broadcast::Receiver<Notice>;   // in node-control order
    /// Head of a table at a version or job ref (spec 3.33 `head`, 6.19). E: VersionGone, NotFound.
    fn head(&self, table: &str, at: Option<&VersionRef>) -> BoxFuture<'_, Result<(InputHead, Body)>>;
    /// A job's status string, None for an unknown job (spec 3.33 `job_status`).
    fn job_status(&self, job: &str) -> BoxFuture<'_, Result<Option<String>>>;
    fn is_cancelled(&self, job: &str) -> tokio::sync::watch::Receiver<bool>;
}
// Deleted (spec 3.31, 3.32): CommitRecord, ControlPlane::{reserve, secret, committed(record),
// find_call, record_call, latest_call, index_cache, report_produced, produced, cover}.
```

Sum ≈ imports 10 + body 51 + publish 92 + node control 92 + shared 20 + kept 183 + notice and
trait 19 + one derive line per type ≈ 50 = 517, + `Publish.shrunk` 1, `Committed.added` 1,
`Added` 4 (spec 3.38, 6.31) = 523 against 355 (+47%). With `message.rs` the
two files are 783 against 650 (+20%): the five kept worker types (≈ 42 lines) and the
`WireError` conversion that replaces `Error::from_wire` (≈ 50 lines, spec 2.1) moved here
from `message.rs` and fg-core, and the lease types of spec 3.31 (`LeasedSet`, `LeaseRoute`,
`SetRange`, `ShrunkUnits`, `Declared`) are new.

### 2.4 `graph.rs` (from `P/graph.rs`, 749; spec 3.37)

All derive `Clone, Debug, Serialize, Deserialize` as today (`P/graph.rs` cites).

```rust
// kept unchanged (spec 3.37)
pub struct GraphSpec { pub ops: Vec<OpSpec>, pub nodes: Vec<NodeSpec>, pub tables: Vec<TableSpec>,
    #[serde(default)] pub workers: Vec<WorkerSpec> }                                  // :8-15, Default [~8]
impl GraphSpec {
    pub fn op(&self, name: &str) -> Option<&OpSpec>;
    pub fn node(&self, id: &str) -> Option<&NodeSpec>; pub fn table(&self, name: &str) -> Option<&TableSpec>; // :17-27 [~11]
    /// The actor this graph runs (`p.actor`): the table of its Actor call node. Moved from
    /// `JobPlan::actor` (P/graph.rs:643), which read `self.graph` (dedup C6); callers
    /// N/node/leases.rs:325, N/node/actors.rs:43, C/server/actors.rs:70. [~15]
    pub fn actor(&self) -> Option<&str>;
}
/// − legacy_op_key (spec 3.37). [~32]
pub struct OpSpec { pub name: String, pub op_key: fg_core::Key, pub code_hash: String,
    pub packages: BTreeMap<String, String>, pub reaches: Vec<String>, pub init: String,
    pub doc: Option<String>, pub is_class: bool, pub is_async: bool, pub is_generator: bool,
    pub params: Vec<ParamSpec>, pub options: OpOptions, #[serde(default)] pub location: Option<String>,
    #[serde(default)] pub init_values: Vec<InitValue>, #[serde(default)] pub yield_schema: Option<String> }
pub struct InitValue { pub param: String, pub node: String }                          // :62-67 [~6]
pub struct ParamSpec { pub name: String, pub stream: bool, #[serde(default)] pub annotation: Option<String> } // [~8]
pub struct OpOptions { pub batch: Option<BatchSpec>, pub by: Option<String>, pub key: Option<String>,
    pub store: bool, pub concurrency: u32, pub retries: u32, pub timeout: Option<f64>, pub resume: Option<String> } // [~11]
pub struct BatchSpec { pub max_items: u32, pub max_cost: Option<f64>, pub cost: Option<Cost>, pub max_wait_ms: u64 } // [~7]
pub enum Cost { Column(String), Callable }                                            // + PartialEq, Eq [~8]
pub enum Shape { Row, Expand, Source, Stream, Reduce, RowStream, ExpandStream, Value, Actor } // + Copy, PartialEq, Eq [~24]
impl Shape { pub fn is_per_row(self) -> bool; pub fn is_single_call(self) -> bool;
    pub fn has_stream(self) -> bool; pub fn yields_rows(self) -> bool; }               // :135-158 [~24]
pub struct NodeSpec { pub id: String, #[serde(flatten)] pub kind: NodeKind }        // [~6]
/// Call − legacy_key_base, legacy_key_rest (spec 3.37). [~45]
pub enum NodeKind {
    Call { op: String, shape: Shape, key_base: fg_core::Key, #[serde(default)] key_rest: Option<String>,
           args: Vec<ArgSpec>, row_table: Option<String> },
    View { sql: String, params: BTreeMap<String, serde_json::Value>, store: bool, inputs: Vec<String>,
           #[serde(default)] sources: Vec<SourceArm> },
    Of { table: String, type_name: String, fields: Option<Vec<String>>, #[serde(default)] schema: Option<String> },
    Graph { name: String, key: fg_core::Key, inner: Vec<String>, #[serde(default)] doc: Option<String> } }
pub struct ArgSpec { pub param: String, #[serde(flatten)] pub value: ArgValue }      // [~6]
pub enum ArgValue { Const { hash: fg_core::Key, text: String },
    Column { table: String, column: String, fields: Vec<String> }, Rows { table: String },
    Stream { table: String, #[serde(default)] column: Option<String>, #[serde(default)] fields: Vec<String> },
    Value { node: String }, Secret { name: String } }                                // [~30]
impl ArgValue { pub fn table(&self) -> Option<&str>; }                                // [~11]
/// `index` stays the column list of `index=` (BTree indexes), as today; `declare` takes it
/// (spec 3.33). [~23]
pub struct TableSpec { pub name: String, #[serde(flatten)] pub source: TableSource, pub columns: Vec<ColumnSpec>,
    pub named: bool, #[serde(default)] pub index: Vec<String>, #[serde(default)] pub location: Option<String>,
    #[serde(default)] pub doc: Option<String>, #[serde(default)] pub disk_cache: bool }  // :272-294
pub enum TableSource { Editable, Existing, Node { node: String }, Writers { writers: Vec<Writer> } } // [~15]
impl TableSource { pub fn nodes(&self) -> Vec<&str>; }                                // [~15]
pub struct Writer { pub name: String, #[serde(flatten)] pub rows: WriterRows, #[serde(default)] pub rank: Option<u64> } // + PartialEq, Eq [~10]
pub enum WriterRows { Node { node: String }, Table { table: String, #[serde(default)] column: Option<String> } } // [~13]
pub struct SourceArm { pub name: String, pub table: String, #[serde(default)] pub column: Option<String>, pub rank: u64 } // [~9]
pub struct ColumnSpec { pub name: String, pub node: String, pub stored: bool }        // [~8]
pub struct WorkerSpec { pub name: String, pub ops: Vec<String>, pub env: Option<String>, pub cpu: f64,
    pub gpu: f64, pub memory: String, pub count: u32, pub hosts: Vec<String>, #[serde(default)] pub fused: bool } // [~14]
pub enum Target { Table { table: String }, Column { table: String, column: String }, Node { node: String } } // [~7]
pub struct SliceSpec { pub sql: String, #[serde(default)] pub params: serde_json::Value } // Default [~6]
pub struct CodeRef { pub entry: String, pub root: String, pub paths: Vec<String>, pub host: String, pub python: String } // [~13]

/// One user index (spec §5 types, 5.28). Defined here because `RunRequest.index` needs it and
/// fg-protocol cannot depend on fg-store; fg-store does `pub use fg_protocol::{IndexSpec,
/// IndexKind}`. + PartialEq, Eq. [~4]
pub struct IndexSpec { pub column: String, pub kind: IndexKind }
pub enum IndexKind { BTree, Zone }                                                  // + Copy, PartialEq, Eq [~2]

/// − keys_v2; bundle: Key (hash only); blobs: body rows of `submit`; + index, docs, stores
/// (spec 3.37). [~30]
pub struct RunRequest { pub graph: GraphSpec, pub targets: Vec<Target>, pub follow: bool,
    pub refresh: Vec<String>, #[serde(default)] pub slices: BTreeMap<String, SliceSpec>,
    #[serde(default)] pub keep: Vec<String>, pub limit: Option<u64>, pub name: Option<String>,
    pub git_commit: Option<String>, pub git_dirty_hash: Option<String>, pub bundle: fg_core::Key,
    #[serde(default)] pub blobs: BTreeMap<String, crate::BodyIdx>, pub client_host: String,
    pub code: CodeRef, #[serde(default)] pub idle_ms: Option<u64>,
    /// table → its `index=` list.
    #[serde(default)] pub index: BTreeMap<String, Vec<IndexSpec>>,
    /// table → `doc=`; None keeps the earlier doc.
    #[serde(default)] pub docs: BTreeMap<String, Option<String>>,
    /// table → `store=` location URI.
    #[serde(default)] pub stores: BTreeMap<String, String> }

/// Spec 3.37's field list without `graph` (dedup C6: the graph travels once, as
/// `LeaseSpec.graph`, and the node keeps `(Arc<GraphSpec>, JobPlan)` by `graph_hash`).
/// heads/manifests/files/blobs/cache_versions/coverage moved to LeaseSpec; codes,
/// partition, split_rows, sizes, partitions, new_tables, split deleted; `declared` kept
/// (`P/graph.rs:496-499`, spec 7.27). [~45]
pub struct JobPlan { pub job_id: String, pub listed: BTreeSet<String>,
    pub live_tables: BTreeSet<String>, pub fixed: BTreeMap<String, u64>, pub recipes: BTreeMap<String, String>,
    pub refresh: BTreeSet<String>, #[serde(default)] pub slices: BTreeMap<String, Vec<String>>,
    pub limit: Option<u64>, pub follow: bool, #[serde(default)] pub calls: BTreeMap<String, CallPlan>,
    #[serde(default)] pub loops: Vec<LoopPlan>, pub bundle: fg_core::Key, #[serde(default)] pub code: Option<CodeRef>,
    #[serde(default)] pub idle_ms: Option<u64>, #[serde(default)] pub stores: BTreeMap<String, StoreUse>,
    /// op → the code version its worker's processes declared last before planning (spec 7.27).
    #[serde(default)] pub declared: BTreeMap<String, String> }
pub struct StoreUse { pub id: String, pub datasets: BTreeSet<String> }                // kept :556-562, Default [~8]
impl JobPlan {
    pub fn refreshes(&self, op: &str) -> bool;                       // kept :586 (spec 3.37) [~3]
    pub fn loop_of(&self, node: &str) -> Option<&LoopPlan>;         // kept :660 (spec 3.37) [~3]
    pub fn cap(&self, table: &str) -> Option<u64>;                   // kept :673 (spec 3.37) [~3]
    /// kept :666; callers N/execution/runtime.rs:318 and the table stages. [~5]
    pub fn recipe(&self, table: &str, column: &str) -> Option<&str>;
    /// new (spec 7.27; was `E/stages/table.rs:351-359`, :1109, :1126 through
    /// `WorkerPool::code_version`): `key` extended by `Hasher::new("fg-code").raw(key).field(v)`
    /// when `declared` names `op` with v, else `key`. The node's callers: `RowOp::new` (its
    /// `key_base` and the op key `Hits::record` writes) and every coverage digest over an op's
    /// key. [~6]
    pub fn coded(&self, op: &str, key: fg_core::Key) -> fg_core::Key;
}
pub const BY_BUCKETS: u32 = 4096;                                    // kept [~2]
/// + resume, replaces, hits (spec 3.37, 6.42). resume: last committed yield per by= bucket (0
/// without by=), recomputed on every re-lease; replaces: (old call id, lo, hi) `_pos` bounds
/// of the previous call's committed yields, deleted by the new call's first part as
/// `PosRange{lo, hi, call: Some(id)}`; hits: by= buckets whose call key hit at planning. [~28]
pub struct CallPlan { pub call_key: fg_core::Key, pub base: fg_core::Key, pub ranks: u32, pub by: Option<u32>,
    #[serde(default)] pub streams: Vec<fg_core::Key>,
    #[serde(default)] pub resume: BTreeMap<u32, crate::YieldPoint>,
    #[serde(default)] pub replaces: Option<(String, Vec<i64>, Vec<i64>)>,
    #[serde(default)] pub hits: BTreeSet<u32> }
pub struct LoopPlan { pub key: fg_core::Key, pub nodes: BTreeSet<String> }            // kept [~6]
pub const DEFAULT_WORKER: &str = "default";                          // kept [~2]
/// kept (:682): worker definitions plus the implicit default worker; takes the graph, since
/// JobPlan holds none (dedup C6). Caller: placement. [~28]
pub fn worker_specs(graph: &GraphSpec) -> Vec<WorkerSpec>;
// Deleted: SplitPlan, JobPlan::{producer_part, is_listed (no caller), actor (→ GraphSpec)},
// encode_file, decode_file, mod base64_files, group_op_key (→ fg-graph keys.rs, 3.4).
```

Sum ≈ 610 with docs and imports against 500 (+22%): the kept types are ≈ 430 lines today
with docs, and spec 3.37 keeps them unchanged; `JobPlan.declared` and `JobPlan::coded` (spec
7.27) add 7.

### 2.5 `frame.rs` (reused, `P/frame.rs:1-209` and `:234-280`)

```rust
#[derive(Clone, Debug)] pub struct Frame { pub message: Message, pub body: Option<RecordBatch> } // [~5]
impl Frame { pub fn new(message: Message) -> Frame; pub fn with_body(message: Message, body: RecordBatch) -> Frame; } // [~12]
#[derive(Clone, Copy, Debug, PartialEq, Eq)] #[repr(u8)]
pub enum BodyKind { None = 0, Inline = 1, Shm = 2, Buffers = 3 }                        // [~13]
impl BodyKind { fn from_u8(b: u8) -> Result<BodyKind>; }   // private; E: Protocol on an unknown byte [~10]
pub struct RawFrame { pub message: Message, pub kind: BodyKind, pub payload: arrow_buffer::Buffer } // [~5]
pub fn ipc_bytes(batch: &RecordBatch) -> Result<Vec<u8>>;  // Arrow IPC stream; E: Protocol [~10]
/// Seed column name; also exported by `_native` at module init for `worker.py` (dedup D14). [~2]
pub const SEED: &str = "__fg_seed";
pub fn seed(key: &fg_core::Key) -> u64;                     // per-row seed column value [~6]
pub fn worker_body(input: &RecordBatch) -> RecordBatch;     // drops `_id`, adds seed column [~15]
/// GPU handle column prefix; exported by `_native` for `tensors.py` (dedup D14). [~4]
pub const HANDLES: &str = "__fg_cuda_";  pub const PRODUCER: &str = "fg.producer";
pub fn split_handles(input: &RecordBatch) -> (RecordBatch, Vec<(ArrayRef, String)>); // GPU handle columns [~22]
pub fn ipc_decode(buf: arrow_buffer::Buffer) -> Result<RecordBatch>;   // E: Protocol [~13]
/// u32 len ‖ u8 kind ‖ u32 hlen ‖ JSON ‖ body (spec 3.22); returns header bytes only
/// (everything before the payload), so the payload is written beside it with no copy
/// (`Tx::send_raw`, spec 3.12). [~16]
pub fn encode_raw(message: &Message, kind: BodyKind, payload_len: usize) -> Result<Vec<u8>>;
pub fn encode_frame(frame: &Frame) -> Result<bytes::Bytes>; // whole frame; E: Protocol when > u32::MAX [~26]
pub fn decode_raw(bytes: arrow_buffer::Buffer) -> Result<RawFrame>;  // E: Protocol on short/bad frames [~42]
/// Splits a byte stream into whole frames (P/frame.rs:234-280). [~5]
pub struct FrameSplitter { buf: Vec<u8>, /* kept fields */ }
impl FrameSplitter { pub fn push(&mut self, bytes: &[u8]); pub fn buffer(&mut self) -> &mut Vec<u8>;
    fn frame_len(&self) -> Option<usize>; pub fn next_frame(&mut self) -> Option<arrow_buffer::Buffer>; } // [~40]
```

Sum ≈ 256 against 210 (+22%): `FrameSplitter`, which spec §3 lists in this file, is at
`P/frame.rs:234-280`, after a `#[cfg(test)]` item at `:210`; both ranges are copied.

A `Chunk` frame is `encode_raw(&Message::Chunk{chunk}, BodyKind::Inline, part.len())` followed
by `part`, a `Bytes::slice` of the inner frame's `encode_frame` bytes; the receiver never
IPC-decodes a `Chunk` payload (it reassembles the bytes and calls `decode_raw`).

### 2.6 `pipe.rs` (new; spec 3.1-3.21)

```rust
use std::{sync::Arc, time::{Duration, Instant}, collections::{BTreeMap, VecDeque}};
use futures::{future::BoxFuture, Stream};  use fg_core::{Budget, Error, Holder, Result};

/// One kind of request to one peer; one impl per link (spec 3 links table). Copied. [~12]
pub trait PipeSend: Send + Sync + 'static {
    type Req: Clone + Send + Sync + 'static;   // Clone: `unacked` hands back copies (spec 3)
    type Resp: Send + 'static;
    /// Bytes the request puts in flight; counted against Window::Bytes.
    fn bytes(&self, req: &Self::Req) -> u64;
    /// Sends req; a resend after an error or reconnect passes the same key.
    fn send<'a>(&'a self, key: u64, req: &'a Self::Req) -> BoxFuture<'a, Result<Self::Resp>>;
    fn retryable(&self, err: &fg_core::Error) -> bool { err.is_transient() }
}
/// What frees the window (spec 3.1-3.3). Clone, Copy, Debug. [~6]
pub enum Window { Count(usize), Bytes { floor: u64, cap: u64 } }
pub const CONTROL_FLOOR: u64 = 16 << 20;                // spec 3.4 [~1]
/// Names for spec numbers. [~8]
pub const CHUNK_PAYLOAD: usize = 14_336;                // message bytes per path Chunk (spec 3.9)
pub const PATH_CONNS: usize = 19;                       // m (spec 3.9)
pub const PATH_MAX: usize = 256 << 10;                  // largest path message (spec 3.12)
pub const BULK_CHUNK: usize = 16 << 20;                 // largest whole bulk frame, and bulk Chunk payload (spec 3.12)
pub const EDGE_GRACE: Duration = Duration::from_secs(60); // spec 3.8
/// Node-control window cap per node: Bytes{CONTROL_FLOOR, NODE_CONTROL_CAP}; past it only the
/// newest header-only Committed per table is kept (spec 3 links table `NodeControl`). [~2]
pub const NODE_CONTROL_CAP: u64 = 64 << 20;

/// Clone, Copy, Debug (spec 3.7). [~6]
pub struct Retry { pub attempts: Option<u32>, pub first: Duration, pub max: Duration, pub deadline: Option<Duration> }
impl Retry {                                                                             // spec 3.7-3.8 [~16]
    pub const STORE: Retry;     // {None, 100 ms, 30 s, Some(600 s)}: StoreRead, StorePut, BlobFetch, store LIST/DELETE
    pub const EDGE: Retry;      // {None, 100 ms, 5 s, Some(DEAD_PEER + EDGE_GRACE)}
    pub const PUBLISH: Retry;   // {None, 100 ms, 5 s, None}: PublishLink and every redial (spec 3.7: BACKOFF is PUBLISH)
    pub const ONCE: Retry;      // {Some(1), 100 ms, 5 s, None}: WorkerBatch, SqlStream, Upload
    /// Backoff before attempt n (1-based): first × 2^(n−1), capped at max. [~4]
    pub fn delay(&self, attempt: u32) -> Duration;
    /// The one retry loop for work outside a Pipe (redial, rejoin, actor restart, store LIST
    /// and DELETE; spec 3.7, 3.8, dedup C13): calls f until Ok, a non-transient error, the
    /// attempts or the deadline; returns the last error. [~20]
    pub async fn run<T>(&self, f: impl FnMut() -> BoxFuture<'_, Result<T>>) -> Result<T>;
}
/// Clone, Debug. Copied (spec 3.6, 3.9-3.12). `link`: the link kind's name of spec 3's links
/// table (`"EdgePush"`, `"PublishLink"`, ...): the key of the 3.6 `start` memory
/// (`PipeBudget::last_limit`) and the prefix `<link>: ` of every error the pipe returns past
/// its retries (spec 3.7 "its last error and link name"). [~7]
pub struct PipeOpts { pub window: Window, pub retry: Retry, pub start: Option<u64>, pub stripe: bool, pub link: &'static str }

/// One per process: BW, k and k_open per peer, edge bytes ≤ 2 × BW × L (spec 3.10-3.13). The
/// byte counters are `fg_core::Budget`s (dedup C21): `edge` limited to 2 × BW × L (its limit
/// follows `observe`), `publish` to CONTROL_FLOOR (spec 3.4). [~10]
pub struct PipeBudget { bw: AtomicU64, peers: Mutex<BTreeMap<String, PeerShare>>, edge: Budget, publish: Budget }
struct PeerShare { rtt: Duration, streaming: bool, last_limit: BTreeMap<&'static str, u64> } // private [~4]
impl PipeBudget {
    /// BW in bytes/s; callers pass `fg_core::link_speed()` (spec 3.13). [~8]
    pub fn new(bw: u64) -> Arc<PipeBudget>;
    /// Raises BW to the highest rate any pipe measured (spec 3.13); resets the edge limit. [~6]
    pub fn observe(&self, rate: u64);
    pub fn bw(&self) -> u64;                                                       // [~2]
    /// Marks `peer` as streamed to (or not); BW_p = BW / peers streamed to. [~8]
    pub fn streaming(&self, peer: &str, on: bool, rtt: Duration);
    /// k = ⌈BW_p × rtt / 3 MiB⌉ ≥ 1 (spec 3.10). [~6]
    pub fn k(&self, peer: &str) -> usize;
    /// This peer's share of k_open = max(k, ⌈BW × rtt / (14,480 × 16)⌉) (spec 3.11). [~10]
    pub fn k_open(&self, peer: &str) -> usize;
    /// The edge cap for this peer: its share of 2 × BW × rtt (Window::Bytes.cap for edges);
    /// `u64::MAX` while the peer has no rtt sample (accepting side, spec 3.1). The edge budget's
    /// limit is max(2 × BW × the largest rtt of peers streamed to, STORED_WINDOW). [~8]
    pub fn edge_cap(&self, peer: &str) -> u64;
    /// A holder on the process edge budget, one per edge pipe. [~3]
    pub fn edge_holder(&self) -> Holder;
    /// A holder on the node's one 16 MiB publish counter, one per publish pipe (spec 3.4). [~3]
    pub fn publish_holder(&self) -> Holder;
    /// PipeOpts.start memory: last limit() per (peer, link kind) (spec 3.6). [~8]
    pub fn last_limit(&self, peer: &str, link: &'static str) -> Option<u64>;
    pub fn set_last_limit(&self, peer: &str, link: &'static str, limit: u64);
}

/// State behind one internal lock, so every method takes &self and a Pipe is shared by Arc;
/// no caller wraps it in a task or a Mutex (spec 3 `Pipe`, dedup H5). [~14]
pub struct Pipe<S: PipeSend> { connect: Arc<dyn Fn() -> BoxFuture<'static, Result<Arc<S>>> + Send + Sync>,
    opts: PipeOpts, state: Mutex<PipeState<S>>, room: tokio::sync::Notify, ready: tokio::sync::Notify,
    shared: Option<Holder>, budget: Option<(Arc<PipeBudget>, String)> }
struct PipeState<S: PipeSend> { conns: Vec<Arc<S>>, next_key: u64, waiting: VecDeque<Waiting<S>>,
    in_flight: VecDeque<InFlight<S>>, win: WindowState }                    // private [~6]
/// A request pushed while the window was full, admitted in push order. [~4]
struct Waiting<S: PipeSend> { req: S::Req, admitted: tokio::sync::oneshot::Sender<Result<u64>> }
struct InFlight<S: PipeSend> { key: u64, bytes: u64, req: Arc<S::Req>, first_sent: Instant,
    task: tokio::task::JoinHandle<Result<S::Resp>>, taken: bool }          // private [~6]
struct WindowState { limit: u64, in_flight: u64, count: usize, rtt: Duration, done_in_rtt: u64,
    rtt_started: Instant }                                                   // private [~8]
impl<S: PipeSend> Pipe<S> {
    /// connect dials one more connection when the peer's k grows. [~18]
    pub fn new(connect: Arc<dyn Fn() -> BoxFuture<'static, Result<Arc<S>>> + Send + Sync>, opts: PipeOpts) -> Self;
    /// Counts this pipe's bytes also on a shared holder (publish streams: PipeBudget::publish_holder). [~4]
    pub fn with_shared(self, holder: Holder) -> Self;
    /// Caps an edge pipe by `budget.edge_cap(peer)` and the process edge budget; stripes over
    /// `budget.k(peer)` connections. [~6]
    pub fn with_budget(self, budget: Arc<PipeBudget>, peer: String) -> Self;
    /// Admits req once the window has room (never waits for a reply); key 1, 2, 3, ... E: the
    /// pipe's terminal error, Error::Cancelled
    /// when the pipe is dropped. [~35]
    pub async fn push(&self, req: S::Req) -> Result<u64>;
    /// Next result in push order not taken by `call`; None when nothing is pushed and not
    /// taken. E: the request's last error with its link name (spec 3.7). [~22]
    pub async fn next(&self) -> Option<Result<S::Resp>>;
    /// push + await this request's own result (the window is taken inside); for request/reply
    /// links (`Control`, `WorkerBatch`, `ActorCall`): a long call never blocks the others. [~15]
    pub async fn call(&self, req: S::Req) -> Result<S::Resp>;
    /// Pushes every request of reqs and yields results in order. [~20]
    pub fn run(self, reqs: impl Stream<Item = S::Req> + Send + 'static) -> impl Stream<Item = Result<S::Resp>> + Send;
    /// Waits for every pushed request; results in order; first error ends it. [~10]
    pub async fn drain(&self) -> Result<Vec<S::Resp>>;
    /// Requests pushed and not freed, in key order: what a new pipe pushes after a coordinator
    /// restart (spec 3.20). Clones (publish requests are references into the spill). [~6]
    pub fn unacked(&self) -> Vec<S::Req>;
    pub fn limit(&self) -> u64;                                               // [~3]
    pub fn rtt(&self) -> Duration;  // WindowState.rtt, the smoothed request time (spec 3.1); read by Store::save_rtt [~3]
    // private
    /// Spawns one request with Retry: same key every attempt; retryable() decides; deadline from first send. [~45]
    fn spawn(&self, st: &mut PipeState<S>, key: u64, req: Arc<S::Req>, bytes: u64) -> InFlight<S>;
    /// Admission: Count(n) ≤ n in flight; Bytes: in_flight + bytes ≤ limit or nothing in
    /// flight; and the shared/edge holder grants it (take_floor when nothing is in flight). [~14]
    fn has_room(&self, st: &PipeState<S>, bytes: u64) -> bool;
    /// rtt ← 7/8 rtt + 1/8 took; rate per rtt; limit = min(max(2 × rate × rtt, floor), cap);
    /// +1 request's bytes per rtt on success (spec 3.1). [~20]
    fn on_reply(&self, st: &mut PipeState<S>, bytes: u64, took: Duration);
    /// 429/503 (Error::is_overload): halve limit, not below one request (spec 3.1). [~6]
    fn on_overload(&self, st: &mut PipeState<S>);
    /// Connection for key (stripe: key mod conns; grows to k via connect). [~15]
    fn conn_for(&self, key: u64) -> BoxFuture<'_, Result<Arc<S>>>;
}
impl<S: PipeSend> Drop for Pipe<S> { fn drop(&mut self); }                  // aborts every in-flight task (spec 3.5) [~6]

/// Receiving half of every framed pipe (spec 3.18-3.20). [~5]
pub struct PipeRecv<M> { next: u64, held: BTreeMap<u64, (M, u64)>, held_bytes: u64, since_ack: u64, last_ack: Instant }
impl<M> PipeRecv<M> {
    /// Empty; next is set from the first message's `from`. [~4]
    pub fn new() -> Self;
    /// Copied. `from` is the message's `env.from`: next = max(next, from) first, and for an
    /// unseen pipe next = from (spec 3.18, 3.20); then a key < next or already held is
    /// dropped; returns the messages now contiguous from next, in key order. [~28]
    pub fn accept(&mut self, key: u64, from: u64, msg: M, bytes: u64) -> Vec<M>;
    /// Highest key k with every key ≤ k released (the only Ack value). [~3]
    pub fn released(&self) -> u64;
    pub fn held_bytes(&self) -> u64;                                          // for the coordinator Budget report (3.4) [~2]
    /// Some(released()) when an Ack is due (spec 3.19): PerMiB after ≥ 1 MiB released since
    /// the last ack or on `end`; Every100ms when ≥ 100 ms passed and something was released. [~18]
    pub fn ack_due(&mut self, credit: AckCredit, end: bool, now: Instant) -> Option<u64>;
}
/// Clone, Copy, Debug. PerMiB: edge and SQL streams; Every100ms: the others (spec 3.19). [~2]
pub enum AckCredit { PerMiB, Every100ms }

/// Splits an encoded frame into Chunk payloads of ≤ max (CHUNK_PAYLOAD on path, BULK_CHUNK on
/// bulk) as `Bytes::slice`s, no copy (spec 3.12); count ≤ u16::MAX, else E: Protocol. [~18]
pub fn split_chunks(pipe: u64, key: u64, frame: bytes::Bytes, max: usize) -> Result<Vec<(crate::Chunk, bytes::Bytes)>>;
/// Reassembles Chunk payloads by (pipe, key, index) into whole encoded frames. [~6]
pub struct Reassembly { parts: HashMap<(u64, u64), (u16, Vec<Option<bytes::Bytes>>)> }
impl Reassembly { pub fn new() -> Self;
    /// Some(whole frame bytes) when the last piece arrived; E: Protocol on index ≥ count or a count change. [~25]
    pub fn add(&mut self, c: crate::Chunk, payload: bytes::Bytes) -> Result<Option<bytes::Bytes>>; }
```

`DEAD_PEER` stays `pub(crate)` in `transport/liveness.rs` (reused); `Retry::EDGE` uses it.

Sum ≈ PipeSend 12 + Window/consts 15 + Retry 46 + PipeOpts 6 + PipeBudget 92 + Pipe structs 38
+ pub methods 144 + private 106 + Drop 6 + PipeRecv 62 (`from` folded into `accept`) + AckCredit 2 + chunks 49 + imports and
docs 15 = 593 against 510 (+16%; `link_speed` moved to fg-core; `withdraw` deleted, spec 6.31): `call`, `Retry::run` and the waiting queue (≈ 58
lines) are spec 3 additions that took no budget; the `Budget` counters saved 26.

### 2.7 `transport.rs` (module file; from `P/transport.rs`, 31)

```rust
#[allow(unsafe_code)] mod arena; mod buffers; mod conn; mod data; #[allow(unsafe_code)] mod liveness;
mod net; mod peer; pub mod shareable; #[allow(unsafe_code)] mod shm; pub mod tls;          // [~12]
pub use buffers::body_bytes;
pub use conn::{Conn, Remote, Rx, Tx, TransportKind, in_process_pair, supported};
pub use data::{DataConn, Upload, UploadChunk, UploadFile, data_peer, fetch_chunks, fetch_to, identity_from, node_peer}; // UploadFile: review-15 (the node's `UploadIn` names it)
pub use net::{Address, Incoming, Listener, client_hello, dial, dial_through, raise_nofile};
pub use peer::{Lane, Peer, Replies, Sessions};
pub use shm::{SHM_MIN_BYTES, shm_dir};                                                      // [~8]
```

Sum ≈ 25 (with the module doc); spec §3 gives it no budget line.

### 2.8 `transport/conn.rs` (from `P/transport/conn.rs`, 583; spec 3.12, 3.14, 3.22, 3.24, 3.36)

```rust
/// `Direct` (as_str "direct", the name `docs/features/transport.md` and `fg.workers.transport`
/// show) is now the in-process link (spec 3.36, dedup H10): test-mode worker links move
/// `Frame` values over an mpsc channel, no bytes; today's direct-call path goes (spec §3).
/// Also Copy, PartialEq, Eq, Ord, Hash. [~10]
pub enum TransportKind { Shm, Unix, Tcp, Direct }
impl TransportKind { pub const ALL: [TransportKind; 4]; pub fn as_str(self) -> &'static str;
    pub fn parse(s: &str) -> Option<TransportKind>; }                     // kept [~18]
pub fn supported() -> Vec<TransportKind>;                                // kept: shm when /dev/shm works [~10]
/// Sending half; Clone. [~8]
#[derive(Clone)] pub struct Tx { inner: TxInner, kind: TransportKind, conn: u64 }
#[derive(Clone)] enum TxInner { Stream(Arc<StreamTx>), Local(tokio::sync::mpsc::UnboundedSender<Frame>) } // private [~3]
struct StreamTx { writer: tokio::sync::Mutex<Box<dyn AsyncWrite + Send + Unpin>>, arena: ArenaSlot,
    lending: Arc<Lending>, shm_dir: Option<PathBuf> }                    // private [~8]
#[derive(Default)] struct Lending { next: AtomicU64, held: Mutex<HashMap<u64, arrow_buffer::Buffer>> } // kept [~5]
impl Lending { fn lend(&self, b: &arrow_buffer::Buffer) -> Option<Ref>; fn take_back(&self, lend: u64); } // kept [~20]
impl Tx {
    /// Encodes and writes one frame; bodies ≥ SHM_MIN_BYTES go to the arena on Shm (spec
    /// 3.24); Local sends the Frame as it is. E: Io/Transient on a closed socket; Protocol on encode. [~72]
    pub async fn send(&self, frame: Frame) -> Result<()>;
    /// Writes a frame header and its payload (a whole encoded frame's `Bytes`, or a Chunk's
    /// slice) in one vectored write, no copy (spec 3.12, dedup H2). E: Protocol on Local. [~10]
    pub async fn send_raw(&self, header: &[u8], payload: bytes::Bytes) -> Result<()>;
    pub async fn send_message(&self, message: Message) -> Result<()>;     // kept [~4]
    pub async fn close(&self);                                            // kept [~6]
}
pub struct Rx { inner: RxInner, conn: u64 }                               // [~4]
enum RxInner { Stream(StreamRx), Local(tokio::sync::mpsc::UnboundedReceiver<Frame>) }   // private [~3]
struct StreamRx { splitter: FrameSplitter, reader: Box<dyn AsyncRead + Send + Unpin>, kind: TransportKind,
    shm_dir: Option<PathBuf>, mapped: Mapped, release: Option<mpsc::UnboundedSender<Back>> } // private [~8]
impl Rx {
    /// Next decoded frame; None at EOF. E: Protocol on a bad frame; Io on the socket. [~42]
    pub async fn recv(&mut self) -> Result<Option<Frame>>;
    /// Next frame undecoded (Chunk frames are never IPC-decoded); a Local frame is returned
    /// decoded through `recv` instead (no Chunk on Direct). [~20]
    pub async fn recv_raw(&mut self) -> Result<Option<RawFrame>>;
    /// Decodes a RawFrame that recv_raw returned (body via shm/arena/IPC). [~6]
    pub fn decode(&mut self, raw: RawFrame) -> Result<Frame>;
}
/// Two connected Conns of kind Direct (test-mode worker pool, spec 3.36). [~10]
pub fn in_process_pair() -> (Conn, Conn);
fn decode(raw: RawFrame, shm_dir: Option<&PathBuf>, mapped: &mut Mapped,
          release: Option<&mpsc::UnboundedSender<Back>>) -> Result<Frame>;  // kept, private [~35]
fn trace(conn: u64, dir: &str, kind: TransportKind, m: &Message, frame: usize, body: (&str, usize)); // label from kind (spec §3 "fix the unix trace label") [~15]
/// kept (the `Assign` half of today's per-field printer): an `Assign` line also carries its
/// fields (job, op, op_key, bundle, entry, batch, workdir; `init` as its byte count), as
/// `docs/features/transport.md:35` says. [~8]
fn trace_assign(conn: u64, dir: &str, m: &Message);
pub struct Conn { pub tx: Tx, pub rx: Rx, pub kind: TransportKind, pub remote: Remote,
    pub rtt: Option<Duration> }   // kept; + rtt: the Hello round trip `dial` measured (None on accept; spec 3.1) [~7]
#[derive(Clone, Debug, Default)] pub struct Remote { pub addr: Option<SocketAddr>, pub cert: Option<Vec<u8>> } // kept [~5]
impl Conn {
    pub fn over_stream<S: AsyncRead + AsyncWrite + Send + Unpin + 'static>(stream: S, kind: TransportKind) -> Conn; // kept [~30]
    pub(crate) fn trace_hello(&self, dir: &str, hello: &Message);       // kept [~5]
    pub(crate) fn settle(&mut self, kind: TransportKind);               // kept: switch to shm after Hello [~30]
}
fn next_conn() -> u64;                                                   // kept [~4]
```

Sum ≈ 403 against 220 (+83%): the kept shm send path (arena, lending, segments,
`P/transport/conn.rs:147-241`) and `recv`/`decode` are ≈ 200 lines; only the direct-call
path, the per-field trace printer but its `Hello` and `Assign` lines (32 of 40 go) and
`direct_pair` go, and the mpsc `Direct` link adds ≈ 20.

### 2.9 `transport/net.rs` (from `P/transport/net.rs`, 463; spec 3.10, 3.14, 3.24)

```rust
#[derive(Clone, Debug, PartialEq, Eq)] pub enum Address { Unix(PathBuf), Tcp { host: String, port: u16 } } // kept [~5]
impl Address { pub fn parse(s: &str) -> Result<Address>; }   // "unix:/p" or "host:port"; E: Definition [~20]
impl std::fmt::Display for Address;                            // kept [~8]
fn hello_parts(m: &Message) -> Result<(&[String], &str)>;      // kept private: (transports, role) [~12]
fn with_transports(m: Message, list: Vec<String>) -> Message;  // kept private [~8]
fn offered(addr: &Address) -> Result<Vec<String>>;             // kept private [~15]
/// Dials, sends Hello, reads the peer's Hello. E: Transient on refused/reset; Protocol on a
/// bad Hello; the Error the peer refused with (protocol mismatch names both versions). [~26]
pub async fn dial(addr: &Address, hello: Message, tls: Option<Arc<rustls::ClientConfig>>) -> Result<(Conn, Message)>;
/// Dials `to` through a relay (the coordinator) when direct fails (spec 3.33 `actor_open`, data.rs). [~40]
pub async fn dial_through(relay: &Address, relay_hello: Message, to: &Address, hello: Message,
                          tls: Arc<rustls::ClientConfig>) -> Result<(Conn, Message)>;
async fn connect_tcp(addr: &Address) -> Result<TcpStream>;     // TCP_NODELAY only, no buffer sizes; liveness::watch (spec 3.14) [~12]
async fn secure<S: AsyncRead + AsyncWrite + Send + Unpin + 'static>(s: S, host: &str,
    tls: Arc<rustls::ClientConfig>, addr: &Address) -> Result<Stream>;   // kept private [~9]
/// Sends Hello on a fresh stream, reads the reply, settles the transport (spec §3 `introduce`). [~18]
pub(crate) async fn introduce(stream: Stream, addr: &Address, hello: Message) -> Result<(Conn, Message)>;
type Stream = Box<dyn ByteStream>; trait ByteStream: AsyncRead + AsyncWrite + Send + Unpin {} // kept [~5]
async fn read_message(s: &mut Stream) -> Result<Option<Message>>;  // ≤ HELLO_MAX; E: Protocol past it [~14]
async fn write_message(s: &mut Stream, m: &Message) -> Result<()>; // [~4]
async fn connect_unix(path: &Path) -> std::io::Result<UnixStream>; // kept (short sun_path) [~8]
fn sun_path(path: &Path) -> std::io::Result<(PathBuf, Option<std::fs::File>)>; // kept [~12]
pub enum Listener { Unix(UnixListener, PathBuf), Tcp(TcpListener, TlsAcceptor) }  // kept [~4]
impl Listener {
    pub fn unix(path: PathBuf) -> Result<Listener>;                                   // [~9]
    pub async fn tcp(bind: &str, tls: Arc<rustls::ServerConfig>) -> Result<Listener>; // [~8]
    pub fn address(&self, public_host: &str) -> Result<Address>;                      // [~20]
    /// Accepts forever; runs `handler` per handshaken connection. [~35]
    pub fn serve<F, Fut>(self, hello: Message, handler: F) -> tokio::task::JoinHandle<()>
        where F: Fn(Incoming) -> Fut + Send + Sync + 'static, Fut: Future<Output = ()> + Send + 'static;
}
enum Pending { Unix(UnixStream), Tcp(TcpStream, TlsAcceptor) }                         // private [~4]
pub struct Incoming { stream: Stream, remote: Remote, peer: Message, reply: Message, chosen: TransportKind } // [~7]
impl Incoming {
    pub fn hello(&self) -> &Message;  pub fn remote(&self) -> &Remote;                // [~8]
    pub async fn accept(self) -> Result<(Conn, Message)>;                             // [~10]
    pub async fn refuse(self, e: Error);                                              // sends Error{seq:0} [~10]
    pub async fn pass_through(self, to: &Address) -> Result<()>;                      // relay bytes [~14]
}
/// Server side of the Hello exchange (spec §3 `handshake`); TCP_NODELAY on accepted sockets. [~45]
pub(crate) async fn handshake(p: Pending, hello: Message) -> Result<Incoming>;
/// Raises RLIMIT_NOFILE soft → hard; returns (soft, hard) after (spec 3.10). E: Io. [~15]
pub fn raise_nofile() -> Result<(u64, u64)>;
/// The `Hello` of a client process (`fg` CLI, `_native`), built in one place so the spec 3.34
/// fields are always filled: process = `fg_core::new_call_id()` once per process, role,
/// project, token, language; transports = `supported()`; host = `tls::hostname()` (else
/// ""); protocol = PROTOCOL; process_start = a random u64 drawn once per process
/// (`OnceLock`); resources default; worker, listen None; ops, labels, code, graphs, leases
/// empty. Never fails. [~24]
pub fn client_hello(role: &str, project: &str, token: Option<String>, language: &str) -> Message;
```

Sum ≈ 494 against 290 (+70%): every kept function is needed (dial, relay, listeners,
handshake, Unix path shortening ≈ 440 today); only buffer-size code goes; `raise_nofile`
and `client_hello` (24) are added.

### 2.10 `transport/peer.rs` (from `P/transport/peer.rs`, 293; spec 3.9-3.12, 3.19, 3.21)

```rust
/// Which connection set a message uses. Clone, Copy, Debug, PartialEq. [~2]
pub enum Lane { Path, Bulk }
/// One fg peer: reply routing by seq over m path connections plus bulk connections. acks: per
/// pipe one watch of the highest acked key (dedup H5), not one oneshot per message. [~12]
pub struct Peer { path: RwLock<Vec<Tx>> /* grows by add_path, spec 3.9 */, bulk: RwLock<Vec<Tx>>,
    rtt: Mutex<Option<Duration>> /* Conn.rtt, then pipe samples, spec 3.1 */, waiting: Waiters, next: AtomicU64,
    acks: Mutex<HashMap<u64 /*pipe*/, tokio::sync::watch::Sender<u64>>>,
    closed_tx: Arc<watch::Sender<bool>>, closed: watch::Receiver<bool>, pub kind: TransportKind, pub hello: Message }
type Waiters = Arc<Mutex<HashMap<u64, mpsc::Sender<Frame>>>>;          // kept [~1]
pub type Tap = Arc<dyn Fn(&Frame) + Send + Sync>;                       // kept [~1]
/// Replies of one streaming request (sql). kept. [~6]
pub struct Replies { rx: mpsc::Receiver<Frame>, seq: u64, tx: Tx, state: StreamState }
impl Replies { pub async fn next(&mut self) -> Result<Frame>; }        // kept; E: the Error message's error [~18]
impl Drop for Replies { fn drop(&mut self); }                          // kept: removes the waiter [~8]
impl Peer {
    /// `conns[0]` carried the Hello; the rest are the other path connections (up to
    /// PATH_CONNS). Returns the peer and the stream of frames that are not replies. [~4]
    pub fn start(conns: Vec<Conn>, hello: Message) -> (Arc<Peer>, mpsc::Receiver<Frame>);
    pub fn start_with_tap(conns: Vec<Conn>, hello: Message, tap: Tap) -> (Arc<Peer>, mpsc::Receiver<Frame>); // kept [~4]
    /// One reader task per connection: Chunk frames reassembled (pipe::Reassembly), Ack frames
    /// raise the pipe's watch, replies by seq, the rest to the receiver. [~50]
    fn start_inner(conns: Vec<Conn>, hello: Message, tap: Option<Tap>) -> (Arc<Peer>, mpsc::Receiver<Frame>);
    /// Adds a bulk connection (k grows, PipeBudget::k). Until the first, bulk frames use the
    /// path connections with the bulk rule (spec 3.12). [~5]
    pub fn add_bulk(&self, conn: Conn);
    /// Adds a further path connection of the session (spec 3.9; `path` is a lock now). [~5]
    pub fn add_path(&self, conn: Conn);
    /// The peer's rtt: the dialer's Hello round trip, then each pipe's samples (spec 3.1). [~6]
    pub fn rtt(&self) -> Option<Duration>;
    pub fn bulk_len(&self) -> usize;                                     // [~2]
    pub fn seq(&self) -> u64;                                            // kept [~3]
    pub async fn request(&self, frame: Frame) -> Result<Frame>;          // kept [~4]
    pub async fn request_stream(&self, frame: Frame) -> Result<Replies>; // kept [~12]
    /// Typed call (dedup C1): args written once to RawValue, the reply parsed once. E: the
    /// peer's Error; Protocol on a bad reply. [~10]
    pub async fn call<A: serde::Serialize, R: serde::de::DeserializeOwned>(&self, method: &str, args: &A) -> Result<R>;
    /// As call, with a control body both ways. [~12]
    pub async fn call_frame<A: serde::Serialize>(&self, method: &str, args: &A, body: Option<RecordBatch>) -> Result<Frame>;
    /// Path lane: a frame ≤ CHUNK_PAYLOAD goes whole on one path connection, larger ones (≤
    /// PATH_MAX) as Chunk frames over all path connections. Bulk lane (Lane::Bulk or >
    /// PATH_MAX): a frame ≤ BULK_CHUNK goes whole on one bulk connection, key mod k; a larger
    /// one as Chunk frames ≤ BULK_CHUNK (spec 3.12, dedup H1). Chunks are slices written with
    /// `Tx::send_raw`. [~28]
    pub async fn send(&self, frame: Frame, lane: Lane, env: Option<Env>) -> Result<()>;
    pub async fn send_message(&self, m: Message) -> Result<()>;          // kept: path lane, whole [~3]
    /// The acked key of `pipe`, raised by each Ack{pipe, key} (spec 3.19); a sender waits on
    /// it with `wait_for(|k| *k >= key)`. The sender is dropped when the peer closes, so a
    /// waiter sees an error (map to Transient). [~10]
    pub fn acked(&self, pipe: u64) -> tokio::sync::watch::Receiver<u64>;
    pub async fn reply<T: serde::Serialize>(&self, seq: u64, r: Result<T>) -> Result<()>;  // kept, typed (C1) [~5]
    pub async fn reply_frame<T: serde::Serialize>(&self, seq: u64, r: Result<(T, Option<RecordBatch>)>) -> Result<()>; // kept; Error via WireError [~16]
    pub fn abort(&self); pub fn is_closed(&self) -> bool; pub async fn wait_closed(&self); pub async fn close(&self); // kept; closed when any connection ends (spec 3.9) [~18]
}
/// The acceptor's open sessions (spec 3.9): session → its peer while open. One per listener
/// (node data port, coordinator). [~4]
pub struct Sessions { open: Mutex<HashMap<String, std::sync::Weak<Peer>>> }
impl Sessions {
    /// A new session for a peer started on a first connection: 24 random hex, put in the
    /// answering Hello. [~6]
    pub fn open(&self, peer: &Arc<Peer>) -> String;
    /// Adds `conn` to the session's peer (`add_path`, or `add_bulk` when `bulk`).
    /// E: PermissionDenied "unknown or closed session". [~10]
    pub fn join(&self, session: &str, conn: Conn, bulk: bool) -> Result<()>;
}
fn is_last(m: &Message) -> bool;                                         // kept private [~5]
```

Sum ≈ 258 + `Sessions` 20, `add_path` 5, `rtt` 6 (spec 3.9, 3.1) = 289 against 140 (+106%): the kept reply routing and streaming replies are ≈ 230 lines
today; chunking, acks and two connection sets come on top; "windows move to `Pipe`" removes
only `REPLIES`/`SQL_WINDOW`.

### 2.11 `transport/data.rs` (from `P/transport/data.rs`, 231; spec 3 links `Upload`, 3.12)

```rust
const DIRECT: Duration = Duration::from_secs(3);      // kept [~1]
const RELAY_AFTER: Duration = Duration::from_secs(1); // kept [~1]
/// A data-node connection for the client: races direct and relay. kept. [~8]
pub async fn data_peer(coord: &Peer, coord_addr: &Address, ca_pem: &str, project: &str) -> Result<Arc<Peer>>;
/// kept: ticket from `method` on the coordinator, then dial direct ∥ relay after RELAY_AFTER;
/// the node's answering Hello names the session; then the other PATH_CONNS − 1 path and the
/// k_open bulk connections are dialled at once by the way the first went (direct, or relay
/// with the same ticket), each `Hello{session, bulk}`, and added as they open (spec 3.9,
/// 3.12); no further ticket. E: the dial error of both. [~85]
pub async fn node_peer<A: serde::Serialize>(coord: &Peer, coord_addr: &Address, ca_pem: &str, project: &str,
                       method: &str, args: &A) -> Result<Arc<Peer>>;
pub fn identity_from(v: &serde_json::Value) -> Result<tls::Identity>;   // kept; E: Protocol on a missing field [~8]
fn text(v: &serde_json::Value, name: &str) -> Result<String>;           // kept private [~6]
/// One upload chunk (≤ BLOB_CHUNK; many small files joined). Clone, Debug. [~3]
pub struct UploadChunk { pub upload: u64, pub offset: u64, pub bytes: bytes::Bytes, pub end: bool,
    /// on the first chunk only: the files of the upload in byte order (spec 5.59)
    #[serde(default)] pub files: Vec<UploadFile> }
/// hash None = a directory value, hashed by the data node over what it receives (spec 5.59). [~2]
pub struct UploadFile { pub hash: Option<Key>, pub len: u64 }
/// PipeSend impl of the Upload link (client → data node or coordinator). [~3]
pub struct Upload { peer: Arc<Peer>, pipe: u64 }
impl PipeSend for Upload { type Req = UploadChunk; type Resp = ();
    fn bytes(&self, req: &UploadChunk) -> u64;                                       // [~3]
    fn send<'a>(&'a self, key: u64, req: &'a UploadChunk) -> BoxFuture<'a, Result<()>>; } // `Request{method: "upload", env: Some(Env{pipe, key, from})}` on Lane::Bulk; resolves on Peer::acked [~15]
impl Upload { pub fn new(peer: Arc<Peer>) -> Upload; }                          // random pipe id [~4]

/// One lazy data-node connection, reopened after a drop (dedup D7: replaces the copies in
/// the ui `Cluster`, `_native` `Cluster` and `fg sql`). coord: the coordinator peer, replaced
/// by the caller's redial, read here for the `data_node` ticket. [~6]
pub struct DataConn { coord: Arc<parking_lot::Mutex<Arc<Peer>>>, address: Address, ca_pem: String,
    project: String, peer: tokio::sync::Mutex<Option<Arc<Peer>>> }
impl DataConn {
    pub fn new(coord: Arc<parking_lot::Mutex<Arc<Peer>>>, address: Address, ca_pem: String, project: String) -> DataConn; // [~4]
    /// The open data peer, or a new one through `data_peer` when there is none or it is
    /// closed (`Peer::is_closed`); the dial runs inside `Retry::PUBLISH.run` with a 30 s
    /// deadline (spec 3.7: the one retry loop). One dial at a time (async lock). E: the last
    /// dial error. [~16]
    pub async fn get(&self) -> Result<Arc<Peer>>;
}
/// Blob `hash` from `peer`: one `Fetch{seq, hash, offset, len: Some(BLOB_CHUNK), loc: None}`
/// after another, a plain request (client → data node, worker link over TCP; not
/// `Pipe<BlobFetch>`, which is node → node in fg-store); a reply shorter than BLOB_CHUNK is
/// the last. Kept from `P/transport/data.rs:43-66` (dedup D8), hash a Key, chunks `Bytes`.
/// E: the peer's Error (NotFound for an unknown hash). [~24]
pub fn fetch_chunks(peer: Arc<Peer>, hash: fg_core::Key) -> impl futures::Stream<Item = Result<bytes::Bytes>> + Send;
/// The path of blob `hash` under `dir`: `dir/<hex>` when it exists, else downloads it with
/// `fetch_chunks` into a temp file in `dir` and renames it there, so a reader never sees a
/// part (dedup D8: one downloader and cache for the ui, `_native` and the worker link).
/// E: Io; the fetch error. [~22]
pub async fn fetch_to(peer: Arc<Peer>, hash: &fg_core::Key, dir: &std::path::Path) -> Result<std::path::PathBuf>;
/// The bytes of a `Blob` reply: its body's one LargeBinary row. kept (`:98-107`), private.
/// E: Protocol when the body is missing or has no bytes column. [~10]
fn blob_bytes(reply: &Frame) -> Result<bytes::Bytes>;
// Deleted: bytes_batch, read_range (blob serving is fg-store's), upload (replaced by Pipe<Upload>).
```

Sum ≈ 155 (`node_peer` +15 for the session's further connections, spec 3.9) + 82 (`DataConn` 26, `fetch_chunks` 24, `fetch_to` 22, `blob_bytes` 10) = 237
against 60 (+270%): `node_peer` alone is 65 lines today (dial race, tickets, TLS); the
`Upload` link the links table places here adds ≈ 30; `DataConn`, `fetch_chunks` and `fetch_to`
are added by dedup D7/D8 and remove ≈ 58 lines from the ui, `_native` and the worker link.

### 2.12 Reused transport files

| File | Items (kept as in today's file) | Estimate | Budget |
|---|---|---|---|
| `tls.rs` (`:1-213`) | `CA_NAME`, `tls_err`, `provider`, `Identity {cert_pem, key_pem, ca_pem}` (Clone, Debug), `ca_params`, `Authority {..}`, `Authority::load_or_create(dir: &Path) -> Result<Authority>`, `Authority::issue(&self, common_name: &str, names: &[String]) -> Result<Identity>`, `restrict`, `cert_der(pem: &str) -> Result<Vec<u8>>`, `certs`, `key`, `roots`, `ClientAuth<'a>`, `server_config(id: &Identity, client_auth: ClientAuth) -> Result<Arc<ServerConfig>>`, `client_config(ca_pem: &str, id: Option<&Identity>) -> Result<Arc<ClientConfig>>`, `server_name(host: &str) -> Result<ServerName<'static>>`, `local_names(extra: &[String]) -> Vec<String>`, `hostname() -> Result<String>` (19) | 213 | 213 |
| `arena.rs` (`:1-319`) | `ARENA_BYTES`, `arena_bytes`, `ALIGN`, `COUNTER`, `Arena`, `Arena::create(dir: &Path) -> Result<Arena>`, `reserve`, `Arena::release(&self, offset: usize)`, `Arena::write(..)`, `impl RegionWriter for Arena`, `Drop`, `Back` (Clone, Copy, Debug, PartialEq, Eq), `MappedFile`, `remove_dead_arenas(dir: &Path)`, `Mapped` (Default) + `Drop`, `Held` + `Drop`, `Mapped::{file, buffer, view, lent}` (20) | 319 | 320 |
| `buffers.rs` (`:1-311`, one change) | `ALIGN`, `COPIED`, `NAMED`, `body_bytes() -> (u64, u64)`, `Ref` (pub(crate)), `BodyHandle`, `RegionWriter` trait (`arena`, `alloc`), `Loc`, `Node`, `Header`, `Layout` + `loc`, `node`, `encode`, `child_types`, `build`, `decode`. Changed (dedup H3): `schema_hex`/`schema_from_hex` (`:135-160`, used at `:182`, `:291`) are replaced by the raw IPC schema bytes written after the JSON header with a u32 length prefix, kept per `Arc<Schema>` by the sender; both ends are Rust (`_native`), `worker.py` never reads it (spec 3.29) (17) | 301 | 311 |
| `shm.rs` (`:1-79`) | `SHM_MIN_BYTES = 64 KiB`, `COUNTER`, `shm_dir() -> PathBuf`, `available(dir) -> bool`, `write_segment(dir, bytes) -> Result<String>`, `read_segment(dir, name, len) -> Result<Buffer>` (6) | 79 | 79 |
| `shareable.rs` (`:1-71`) | `REF_MIN_BYTES`, `Entry`, `KNOWN`, `IDS`, `Registration` + `Drop`, `register(start, len, file, file_offset) -> Registration`, `lookup(b) -> Option<(String, u64)>`, `valid_name(name) -> bool` (8) | 71 | 71 |
| `liveness.rs` (`:1-54`) | `pub(crate) DEAD_PEER = 10 s`, `pub(crate) watch(s: &TcpStream) -> io::Result<()>`, `set(..)` (3) | 54 | 54 |

### 2.13 fg-protocol totals

| File | Estimate | Budget (spec §3) | Off |
|---|---|---|---|
| lib.rs | 31 | 20 | +55% (11 lines: the crate exports every wire type) |
| message.rs | 267 | 295 | −9% (`Hello.session`/`bulk`, spec 3.9) |
| control.rs | 523 | 355 | +47% (with message.rs +20%: worker types and the `WireError` conversion moved here; new lease types) |
| graph.rs | 610 | 500 | +22% (kept types ≈ 430 today; `JobPlan.declared` and `coded`, spec 7.27) |
| frame.rs | 256 | 210 | +22% (`FrameSplitter` at `:234-280`) |
| pipe.rs | 596 | 510 | +17% (`call`, `Retry::run` of spec 3; `PipeOpts.link`, start values of 3.1) |
| transport.rs | 25 | – | module file, no spec line |
| transport/conn.rs | 404 | 220 | +84% (kept shm path; the mpsc `Direct` link; `trace_assign`; `Conn.rtt`) |
| transport/net.rs | 494 | 290 | +70% (every function kept; `client_hello`) |
| transport/peer.rs | 289 | 140 | +106% (kept reply routing + chunks, acks; `Sessions`, `add_path`, `rtt` of spec 3.9, 31) |
| transport/data.rs | 241 | 60 | +302% (`node_peer` 80 with the session's further connections, `Upload` + `UploadFile` 34, `DataConn`/`fetch_chunks`/`fetch_to` 72 of dedup D7/D8) |
| transport/tls.rs | 213 | 213 | 0 |
| transport/arena.rs | 319 | 320 | 0 |
| transport/buffers.rs | 301 | 311 | −3% |
| transport/shm.rs | 79 | 79 | 0 |
| transport/shareable.rs | 71 | 71 | 0 |
| transport/liveness.rs | 54 | 54 | 0 |
| **Total** | **4,773** | **3,648** | **+31%** |

The four rewritten transport files (`conn.rs`, `net.rs`, `peer.rs`, `data.rs`: 1,428 against
710, the sum of their rows below; + 47 on 2026-11-25 for the sessions of spec 3.9) carry 718 of the 1,125 lines over: spec §3 cuts them to 710 against 1,570 today without
naming what goes, and every function listed above has a caller in a feature (dial, relay,
TLS, shm bodies, streamed SQL replies). 106 of those lines are `client_hello`, `DataConn`,
`fetch_chunks` and `fetch_to`, which other crates asked for (dedup D7, D8) and which remove
about as many lines there.

---

## Part 3. fg-graph (`next/crates/graph/src/`)

Pure graph code, no I/O (spec §4 "Requests: none"). Dependencies as `G/../Cargo.toml`: arrow,
arrow-ipc, serde, serde_json, tempfile, tokio, fg-core, fg-protocol, + parking_lot. It cannot
call fg-store (`normalized_sql`, `ref_shape`, `classify`, `policy_rejects`) or DataFusion, so
every fact that needs them comes in as data: `ViewFacts` (one map, held by `GraphIndex`) and
`Recorded`. File order: spec §4, plus the module file `streaming.rs`.

### 3.1 `lib.rs` (from `G/lib.rs`, 12)

```rust
mod checks; mod diagram; mod index; mod keys; mod loops; pub mod streaming;            // [~6]
pub use checks::{APPENDED_TABLES, PlanError, Recorded, RecordedColumn, StaleStep, check};
pub use diagram::{BoxKind, Described, Diagram, Edge, Flow, GraphGroup, NodeBox, Sample, StepStatus, describe, merge};
pub use index::{GraphIndex, Input, InputKind, ViewFacts, stage_sets};
pub use keys::{Identities, Inputs, derive, group_op_key, ranks, result_call_key};
pub use fg_protocol::YieldPoint;                                                       // spec §4 lib.rs [~8]
```

Sum ≈ 17 (with the crate doc) against 15.

### 3.2 `index.rs` (from `G/index.rs`, 761; spec §4, 4.3)

```rust
/// What a node reads, by kind. kept (G/index.rs:10-22). Clone, Copy, Debug, PartialEq, Eq. [~12]
pub enum InputKind { Rows, Stream, Sql, Of, Value }
/// kept (:24-31): (table, kind, columns read by a per-row read); spec §4 "inputs (table,
/// column?, stream?)": the kind says stream, columns the column. Clone, Debug, PartialEq, Eq. [~8]
pub struct Input { pub table: String, pub kind: InputKind, pub columns: Vec<String> }
/// Facts about one view's SQL that only fg-store can compute. The coordinator fills one per
/// view node id before planning (`fg_store::sql::{normalized_sql, ref_shape, classify}`, the
/// view-SQL check) and hands them to `GraphIndex::with_views`; identities, checks and the
/// diagram all read this one map (dedup D22). Clone, Debug, Default. [~14]
pub struct ViewFacts {
    pub normalized: String,                 // normalized SQL (enters code and call keys)
    pub passes_through: bool,               // `SELECT * FROM t` with no params (loops add nothing)
    pub set_based: Option<String>,          // Some(reason) when set-based by SQL shape (classify); under follow=True the
                                            // coordinator counts fg.calls/fg.errors/fg.logs among live inputs (spec 4.8)
    pub reads: BTreeSet<String>,            // identifiers named, `*` included (loop keys)
    pub sql_error: Option<String>,          // ViewSql reason (spec 4.1)
    pub external: Vec<(String, Option<String>, Option<String>)>, // (SQL name, pinned snapshot, current snapshot if resolvable) (6.38)
}
/// Lookups over one GraphSpec. [~12]
pub struct GraphIndex<'a> { pub spec: &'a GraphSpec, nodes: HashMap<&'a str, &'a NodeSpec>,
    tables: HashMap<&'a str, &'a TableSpec>, ops: HashMap<&'a str, &'a OpSpec>,
    column_of: HashMap<&'a str, (&'a str, &'a str)>, table_of: HashMap<&'a str, &'a str>,
    writer_of: HashMap<&'a str, (&'a str, u64)>, producers: HashMap<&'a str, Vec<String>>,
    members: HashMap<&'a str, HashSet<&'a str>>, views: BTreeMap<String, ViewFacts> }
impl<'a> GraphIndex<'a> {
    /// Builds the maps and checks references. E: Error::Definition naming the bad reference
    /// (unknown op, table, node, writer); two ops with one name is PlanError::DuplicateOp,
    /// raised by `check`. Views start with no facts. [~120]
    pub fn new(spec: &'a GraphSpec) -> Result<Self>;
    /// Sets the view facts (one per view node id). [~4]
    pub fn with_views(self, views: BTreeMap<String, ViewFacts>) -> Self;
    /// The facts of a view node; a default ViewFacts when none were given. [~4]
    pub fn view(&self, id: &str) -> &ViewFacts;
    /// Spec §4. Panics on an id not in the spec (ids come from the spec itself). [~3]
    pub fn node(&self, id: &str) -> &NodeSpec;
    /// The Result form of `node`, for ids from outside the spec (targets, `loops.rs:146`). E: NotFound. [~6]
    pub fn try_node(&self, id: &str) -> Result<&'a NodeSpec>;
    /// kept (:245): E: NotFound "table <name> is not defined here". [~6]
    pub fn table(&self, name: &str) -> Result<&'a TableSpec>;
    pub fn has_table(&self, name: &str) -> bool;                       // kept [~3]
    /// kept (:256): by op name; E: NotFound. [~7]
    pub fn op(&self, name: &str) -> Result<&'a OpSpec>;
    pub fn op_of(&self, id: &str) -> Option<&OpSpec>;                  // spec §4: the op a Call node runs [~5]
    pub fn table_of(&self, id: &str) -> Option<&str>;                  // table a node's rows go to [~4]
    pub fn column_of(&self, id: &str) -> Option<(&str, &str)>;         // (table, column) a node computes [~4]
    /// Spec §4: node ids writing `table`, in writer-rank order. [~4]
    pub fn producers(&self, table: &str) -> &[String];
    pub fn produced(&self, table: &str) -> bool;                       // kept [~4]
    pub fn writer_of(&self, id: &str) -> Option<(&str, u64)>;          // kept: (table, rank) [~4]
    pub fn derives_from(&self, table: &str, ancestor: &str) -> bool;   // kept (diagram) [~18]
    pub fn column_node(&self, table: &str, column: &str) -> Option<&'a NodeSpec>; // kept [~6]
    /// kept (:277): tables with `disk_cache=True`; the set itself (dedup D22: the `DiskCached`
    /// wrapper goes). [~12]
    pub fn disk_cached(&self) -> BTreeSet<String>;
    /// Spec §4: what node `id` reads. [~60]
    pub fn inputs(&self, id: &str) -> Vec<Input>;
    /// Spec §4, one walk of the targets (kept form, `G/index.rs:470`; dedup D22): (node ids
    /// the targets compute, graphs expanded and Graph nodes dropped = JobPlan.listed;
    /// editable tables the targets list = JobPlan.live_tables). E: Planning "<table> is not
    /// defined here, so it cannot be run" (kept text, G/index.rs:463). [~50]
    pub fn listed(&self, targets: &[Target]) -> Result<(BTreeSet<String>, BTreeSet<String>)>;
    fn list_table(&self, table: &str, listed: &mut BTreeSet<String>, live: &mut BTreeSet<String>) -> Result<()>; // kept private [~25]
    /// Editable tables read by listed nodes, also inside listed graphs (spec 4.3). [~18]
    pub fn editable_reads(&self, listed: &BTreeSet<String>) -> BTreeSet<String>;
    pub fn unstored_columns(&self, table: &str) -> Vec<&'a NodeSpec>;  // kept [~14]
    pub fn projects_unstored(&self, node: &NodeSpec) -> bool;          // kept [~5]
    /// Spec §4: a Call node's shape; None for views, of() and graphs, which have none (kept
    /// form, `G/index.rs:624`, now by id). [~8]
    pub fn shape(&self, id: &str) -> Option<Shape>;
    /// Spec §4: whether a node's output is stored (design §4 "Which ops store"). [~8]
    pub fn stored(&self, id: &str) -> bool;
}
fn whole_rows(node: &NodeSpec) -> Vec<&str>;                           // kept private (:33) [~18]
/// The stage sets of a job (grouping rule spec 4.9): set id (graph node id of its first stage
/// in GraphSpec order) → (stages, nodes placed),
/// moved from the coordinator (`C/coordinator.rs` `stage_sets`) so the coordinator cuts leases
/// and the node's `Wiring` finds a remote stage's set with one function (spec 6.26, 7.8). [~30]
pub fn stage_sets(graph: &GraphSpec, plan: &JobPlan, placement: &[Placement])
    -> BTreeMap<String, (Vec<String>, Vec<String>)>;
```

Sum ≈ 523 + `stage_sets` 30 = 553 (types 52, `new` 120, views 8, lookups 66, inputs/listing 135, rest 70, imports and
docs 72) against 300 (+74%): today's file is 632 lines of code; `loops.rs` (reused),
`diagram.rs` and the coordinator still call the kept lookups (`table`, `op`, `derives_from`,
`column_node`, `disk_cached`, `writer_of`, `produced`), and `new`'s reference checks are kept.

### 3.3 `loops.rs` (reused, `G/loops.rs:1-253`, one line changed)

```rust
impl<'a> GraphIndex<'a> {
    pub fn reads_column(&self, node: &NodeSpec, table: &str, column: &str) -> bool; // kept [~24]
    /// (table, Some(columns) for a per-row read) per input. kept [~90]
    pub fn reads(&self, node: &'a NodeSpec) -> Vec<(&'a str, Option<Vec<&'a str>>)>;
    /// Node ids `node` depends on. kept; line 146 calls `self.try_node(node)` (3.2). [~28]
    pub fn deps(&self, node: &'a NodeSpec) -> BTreeSet<&'a str>;
    /// Feedback loops: strongly connected sets of ≥ 2 nodes (Tarjan). kept (:157); this
    /// method is spec §4's `loops(index)` (dedup D22: no free wrapper). [~80]
    pub fn loops(&self) -> Vec<BTreeSet<String>>;
}
fn selects_all(sql: &str) -> bool;            // kept private [~9]
fn names(sql: &str, name: &str) -> bool;      // kept private [~8]
```

Sum ≈ 253 against 300 (budget includes tests).

### 3.4 `keys.rs` (from `C/streaming.rs:33-326`, `E/stages/stream.rs:166`, `E/stages/source.rs:38`; spec §4, 4.2)

```rust
/// What identities depend on outside the graph. Spec §4's four fields, plus the three facts
/// `Identities::new(index, inputs)` needs and gets from no other argument (spec §4 gives it no
/// JobPlan; today's identities read them, `C/streaming.rs:18-30`). Clone, Debug, Default. [~20]
pub struct Inputs {
    pub versions: BTreeMap<String, u64>,            // unlisted inputs and live tables at job start; pinned external snapshots under their SQL name (6.38)
    pub written_by: BTreeMap<String, Vec<String>>,  // table with writers → writer names the catalog records (any script); a writer this graph lacks makes it "foreign"
    pub limit: Option<u64>,                         // limit=
    pub tombstones: BTreeMap<String, u64>,          // op → tombstone counter, and refresh:<op> (5.53; spec 4.2)
    pub listed: BTreeSet<String>,                   // = JobPlan.listed (GraphIndex::listed .0); BTreeSet, as spec §4
    pub live_tables: BTreeSet<String>,              // = JobPlan.live_tables (GraphIndex::listed .1)
    pub recorded: BTreeMap<String, BTreeMap<String, fg_core::Key>>, // table → ("" rows | column) → identity a succeeded earlier job wrote, unchanged since
}
/// Call keys and input identities of one plan, memoised. [~8]
pub struct Identities<'a> { index: &'a GraphIndex<'a>, inputs: &'a Inputs, nodes: HashMap<String, fg_core::Key>,
    visiting: HashSet<String>, loops: Option<Vec<(BTreeSet<String>, fg_core::Key)>> }
impl<'a> Identities<'a> {
    pub fn new(index: &'a GraphIndex<'a>, inputs: &'a Inputs) -> Self;       // spec §4 [~6]
    /// Call key: "fg-in-loop"(loop key ‖ self key) inside a loop, else "fg-node"(self key ‖
    /// identity of each input table ‖ each Value argument's node key); mixes in
    /// `tombstones[op]` (spec 4.2). A node reached again while visiting is named by Key::of(id)
    /// (own-table Values, C/streaming.rs:239-242). [~48]
    pub fn node(&mut self, id: &str) -> fg_core::Key;
    /// Input identity of a whole table (design §3.5): producer identities when computed in
    /// this job, recorded identity when unchanged, else "live"/"version" + version (+ limit). [~4]
    pub fn table(&mut self, table: &str) -> fg_core::Key;
    /// hash(own self keys of non-pass-through members, sorted; identities of inputs from
    /// outside the loop, sorted) (C/streaming.rs:275-315). [~40]
    pub fn loop_key(&mut self, members: &[String]) -> fg_core::Key;
    /// A node's own definition without what it reads (moved from C/streaming.rs:62
    /// `code_key`); recorded per written column for the stale check (4.7 "code behind"). [~6]
    pub fn code_key(&self, id: &str) -> fg_core::Key;
    // private
    fn self_key(&self, node: &NodeSpec) -> fg_core::Key;                         // "fg-self": limit, definition, ranks [~10]
    fn table_columns(&mut self, table: &str, columns: Option<&[String]>) -> fg_core::Key; // C/streaming.rs:147-229 [~80]
    fn writers_key(&mut self, table: &str) -> Option<fg_core::Key>;              // C/streaming.rs:128-141 [~16]
    fn loop_of(&mut self, id: &str) -> Option<fg_core::Key>;                     // index.loops() once, then loop_key [~12]
}
/// Hash of a node's definition: Call key_base (+ ranks, + op key for an actor); View
/// normalized SQL and params (`index.view(id)`); Of type and fields; Graph key
/// (C/streaming.rs:70-106). An unpinned external read in a stored view is refused
/// (`ExternalUnversioned`, 6.38), so no fresh id is drawn. [~36]
fn definition(h: &mut fg_core::Hasher, index: &GraphIndex, node: &NodeSpec, ranks: Option<u32>);
/// Group size of a streaming op without by= or an actor (design §1 rule 5). moved from C/streaming.rs:46 [~14]
pub fn ranks(index: &GraphIndex, id: &str) -> u32;
fn worker_count(index: &GraphIndex, op: &str) -> u32;                            // private [~9]
/// Key of partition `part` of `parts` of a call site; `key` when parts ≤ 1 (E/stages/stream.rs:166). [~10]
pub fn derive(key: &fg_core::Key, part: u32, parts: u32) -> fg_core::Key;
/// The op key fg.ops shows for DDP groups; `op_key` when ranks ≤ 1 (moved from P/graph.rs:625). [~8]
pub fn group_op_key(op_key: &fg_core::Key, ranks: u32) -> fg_core::Key;
/// The call key of a source call's `.result` record: "fg-call"(key_base) (E/stages/source.rs:38). [~3]
pub fn result_call_key(key_base: &fg_core::Key) -> fg_core::Key;
```

Sum ≈ 332 (with imports and docs) against 310 (+7%).

### 3.5 `checks.rs` (from parts of `C/coordinator.rs`, `C/streaming.rs:341-620`; spec §4, 4.1, 4.6)

```rust
/// System tables a `follow=True` job reads live (spec 3.38, 4.8); exported. [~3]
pub const APPENDED_TABLES: [&str; 3] = ["fg.calls", "fg.errors", "fg.logs"];
/// Every refusal at planning; each text names what to change (spec 4.1). The 26 variants of
/// spec §4; texts spec 4.6, 4.8, 4.10-4.12. Clone, Debug, PartialEq, Eq. [~51]
pub enum PlanError {
    DuplicateOp { name: String },                        // two ops with one name (UA033)
    FollowNeedsComplete { node: String, table: String, reason: String }, // waits for complete input downstream of a followed node (UA078, US053; spec 4.8)
    LoopWaits { node: String, reason: String },          // inside a feedback loop and waits (C/streaming.rs:540-560; spec 4.12)
    LoopOwnStream { node: String, table: String, param: String }, // reads its own table live as a stream inside a loop (C/streaming.rs:528-538; spec 4.12)
    EditableUnread { table: String, readers: Vec<String> }, // a listed editable table nobody of this run reads; readers: its readers (UA077; spec 4.12)
    ReadTwice { node: String, table: String, through: String }, // reads a table directly and through the unlisted step `through` (UA079; spec 4.12)
    Stale { steps: Vec<StaleStep>, run: String }, // a listed node reads columns computed by other code; `run`: what to run first; row bounds per step (spec 4.11)
    PolicyRejects { node: String, host: String, reason: String },  // host policy (UC060); pushed by the coordinator
    RefreshNotRun { op: String },                        // refresh= of an op this job does not run (UA068)
    KeepAndRefresh { op: String }, KeepNotRun { op: String }, KeepNotPerRow { op: String },
    KeepNoOtherCode { op: String }, KeepGroup { op: String },     // keep= refusals (UA071, US027); raised by the coordinator's `kept_keys` (spec 4.10)
    CostColumn { op: String, table: String, column: String, reason: String }, // fg.Batch cost column missing or not numeric (UA019)
    ViewColumn { view: String, column: String },        // a view names a column no input has (UA058)
    ViewSql { view: String, reason: String },           // spec 4.1
    WriterTypes { table: String, column: String, writers: Vec<String> }, // writers disagree on a column type (UA047, UD017)
    StoreUnseen { uri: String, store_id: String, nodes: Vec<(String, String)> }, // (node, reason) (UA048, UD063; 4.6); pushed by the coordinator
    UnknownOp { worker: String, op: String },           // 4.6 (today C/coordinator.rs:574)
    Diamond { node: String, through: String },          // 4.6
    ValueOfOwnTable { node: String, what: String, value: String, table: String }, // a Value (step `value`) computed from the same table in the same job (C/streaming.rs:412-447; spec 4.12)
    WorkerTooBig { worker: String, need: String },      // larger than the largest node (UC060, 6.39)
    PackageNotLocked { op: String, package: String },   // reached package not in uv.lock (UA090); pushed by the coordinator
    EndlessWriterFirst { reader: String, endless: String, finite: String }, // US074
    ExternalUnversioned { table: String, snapshot: String }, // stored view reads an external table without FOR VERSION AS OF (6.38)
}
// ExternalDeletes is deleted (spec §4, 7.19): the stage fails at metadata resolve.
impl std::fmt::Display for PlanError;        // one text per variant; spec 4.6 texts; kept texts where today has one (C/streaming.rs:540-610) [~110]
impl std::error::Error for PlanError {}      // [~1]
impl From<PlanError> for fg_core::Error;     // Error::Planning(text) [~5]
/// Clone, Debug, PartialEq, Eq. what: spec 4.6 texts. [~3]
pub struct StaleStep { pub step: String, pub what: String, pub job: Option<String>,
    pub rows: Option<u64> }   // None from fg-graph; the coordinator fills it (spec 4.11)
/// Spec §4: "per (table, column): code key of the job that computed it, limited jobs,
/// incomplete jobs", plus what keep=/refresh= and US074 need. The coordinator fills it from
/// the catalog. Default. [~12]
pub struct Recorded {
    pub columns: BTreeMap<(String, String), RecordedColumn>,  // (table, column or "" rows) → who computed it
    pub ops_run: BTreeMap<String, BTreeSet<fg_core::Key>>,    // op → op keys with committed cells (keep=, refresh=)
    pub endless: BTreeSet<String>,                            // writer node ids with no end (follow sources)
}
/// Clone, Debug. [~5]
pub struct RecordedColumn { pub code_key: fg_core::Key, pub job: String, pub limited: bool, pub complete: bool }
/// Every refusal of a plan that needs only the graph and these facts, in this order:
/// definition (duplicates, unknown ops), listing, loops, follow, keep/refresh, stale, views,
/// writers, costs, workers. Empty = plannable. View facts come from `index.view(id)`. The
/// three refusals whose facts only the coordinator has (`PolicyRejects`, `StoreUnseen`,
/// `PackageNotLocked`) are pushed by the coordinator onto the same list (dedup D22); it fails
/// `submit` with all texts joined by newlines. Signature of spec §4. [~40]
pub fn check(index: &GraphIndex, plan: &JobPlan, recorded: &Recorded,
             heads: &BTreeMap<String, arrow_schema::SchemaRef>, limits: &fg_protocol::Resources) -> Vec<PlanError>;
// private, one per refusal family
fn waits(index: &GraphIndex, recorded: &Recorded, id: &str, live: &dyn Fn(&str) -> bool) -> Option<String>; // C/streaming.rs:341 [~65]
fn own_table_values(index: &GraphIndex, listed: &BTreeSet<String>, id: &str) -> Option<PlanError>;          // :412 [~30]
fn reads_live(index: &GraphIndex, plan: &JobPlan, id: &str) -> Vec<String>;                                  // :449 [~22]
fn not_followed(index: &GraphIndex, plan: &JobPlan, id: &str) -> Option<String>;                             // :475 [~30]
fn duplicates(spec: &GraphSpec, out: &mut Vec<PlanError>);               // DuplicateOp, UnknownOp [~18]
fn loop_and_follow(index: &GraphIndex, plan: &JobPlan, recorded: &Recorded, out: &mut Vec<PlanError>);  // LoopWaits, FollowNeedsComplete [~35]
fn listing(index: &GraphIndex, plan: &JobPlan, out: &mut Vec<PlanError>);        // EditableUnread, ReadTwice, Diamond [~42]
fn keep_refresh(index: &GraphIndex, plan: &JobPlan, recorded: &Recorded, out: &mut Vec<PlanError>); // RefreshNotRun only; Keep* are raised by the coordinator's `kept_keys` (spec 4.10) [~20]
fn stale(index: &GraphIndex, plan: &JobPlan, recorded: &Recorded, out: &mut Vec<PlanError>);   // Stale (code keys vs RecordedColumn); `StaleStep.rows` None, the coordinator fills it (spec 4.11) [~45]
fn views(index: &GraphIndex, heads: &BTreeMap<String, SchemaRef>, out: &mut Vec<PlanError>); // ViewColumn, ViewSql, ExternalUnversioned [~30]
fn writers(index: &GraphIndex, recorded: &Recorded, heads: &BTreeMap<String, SchemaRef>, out: &mut Vec<PlanError>); // WriterTypes, EndlessWriterFirst [~40]
fn costs(index: &GraphIndex, heads: &BTreeMap<String, SchemaRef>, out: &mut Vec<PlanError>);   // CostColumn [~25]
fn workers(index: &GraphIndex, limits: &Resources, out: &mut Vec<PlanError>);   // WorkerTooBig [~15]
```

Sum ≈ 51 + 124 + 6 + 3 + 12 + 5 + 40 + 417 (private) + `APPENDED_TABLES` 3 + imports 10 = 671
against 520 (+29%): 26 refusals with their texts (spec 4.8, 4.11-4.12 added `reason`, `readers`,
`through`, `value` and `LoopOwnStream`, +12; `keep_refresh` −20, the Keep* checks are the
coordinator's, spec 4.10); today's `waits`/`own_table_values`/`not_followed` alone are 165
lines and the texts are 116.

### 3.6 `streaming.rs` (module file; from `G/streaming.rs`, 11)

```rust
mod cursor; mod live; mod resume;                                                       // [~3]
pub use cursor::{CallCursor, PassRead, Position, ReadOrder, StreamRead, YieldRead, resume_point};
pub use live::{Changed, LiveLog};
pub use resume::{PrevCall, Resume, RewindPoint, resume_rule};                           // [~5]
```

Sum ≈ 12 (with the doc); spec §4 gives it no budget line.

### 3.7 `streaming/cursor.rs` (reused, `G/streaming/cursor.rs:1-166`, one rename)

```rust
/// Clone, Debug, PartialEq, Eq, Serialize, Deserialize. [~7]
pub struct Position { pub param: String, pub pass: u64, pub offset: u64 }
pub struct PassRead { pub version: u64, pub rows: u64, pub complete: bool, pub order: ReadOrder } // same derives [~10]
/// Copy, Default (Table), lowercase serde (spec 4.4: kept, Arrival = UNION ALL of live inputs). [~11]
pub enum ReadOrder { Table, Arrival }
impl ReadOrder { fn is_table(&self) -> bool; }                         // private [~5]
pub struct StreamRead { pub param: String, pub table: String, pub passes: Vec<PassRead> } // [~6]
/// Default. [~6]
pub struct CallCursor { pub streams: Vec<StreamRead>, pub skipped: Vec<String> }
#[derive(Serialize, Deserialize)] struct Entry { param: String, table: String, version: u64, pass: u64,
    offset: u64, complete: bool, order: ReadOrder, skipped: Vec<String> }  // private JSON row [~12]
impl CallCursor {
    pub fn to_json(&self) -> String;                    // `_cursor` / fg.calls.cursor JSON [~22]
    pub fn from_json(s: &str) -> Option<CallCursor>;    // None on bad JSON [~27]
    pub fn read_each_stream_once(&self) -> bool;        // [~7]
}
/// Renamed from `YieldPoint` (G/streaming/cursor.rs:141), because fg-graph re-exports
/// `fg_protocol::YieldPoint` (spec §4 lib.rs) for `Resume`: a yield of an earlier call, its
/// index in the output table and where the call stood. Node callers (`E/stages/stream.rs`)
/// take the new name. Clone, Debug. [~6]
pub struct YieldRead { pub index: u64, pub is_resume_type: bool, pub positions: Vec<Position> }
/// The last resume-type yield whose positions are all before `limits` (param → first offset
/// to re-read); None = start over. kept (:149), type renamed. [~18]
pub fn resume_point<'a>(yields: &'a [YieldRead], limits: &[(String, u64)]) -> Option<&'a YieldRead>;
```

Sum ≈ 167 against 222 (budget includes 55 test lines).

### 3.8 `streaming/live.rs` (from `G/streaming/live.rs`, 676; spec §4 "API kept, G/streaming/live.rs:70-426", 4.4)

```rust
enum Place { Memory(Vec<RecordBatch>), Disk { offset: u64, len: u64 }, Committed }  // private; + Committed (evicted) [~5]
struct Segment { start: u64, rows: u64, bytes: usize, place: Place, first_pos: (u64, u64) } // private; + first `_pos` element range [~7]
struct State { segments: Vec<Segment>, rows: u64, in_memory: usize, mem_rows: usize, mem_bytes: usize,
    file: Option<std::fs::File>, file_len: u64, closed: bool, deleted: HashSet<String>, edits: Vec<Edit>,
    order: ReadOrder, last_pos: Vec<i64>, committed: Vec<ProducerRange>, evicted: Option<(u64, u64)> } // private [~18]
struct Edit { epoch: u64, first: u64, rows: RecordBatch }                       // kept private [~5]
/// kept (:65-68). Clone, Debug, Default (no rows = nothing changed). [~4]
pub struct Changed { pub first: u64, pub rows: Vec<RecordBatch> }
/// The in-job log a pass reads; spills past STORED_WINDOW; evicts committed segments. [~6]
pub struct LiveLog { table: String, holder: fg_core::Holder, state: Mutex<State>, grew: Notify, epoch: watch::Sender<u64> }
impl LiveLog {
    pub fn new(table: &str, budget: &fg_core::Budget) -> Self;          // [~22]
    /// Appends a Fresh/Replayed batch, or applies a Deleted batch (by `_id`); every other kind
    /// (Settled, ParentEnded; Cells/FragmentEnd/Blobs never reach a log) leaves it unchanged
    /// (spec 4.4). Out-of-order rows are inserted at their
    /// `_pos` (kept `insert_at_positions`). E: Storage on a spill write: a spill can fail
    /// (`G/streaming/live.rs:301-461`), so the kept API keeps its Result. [~30]
    pub fn push(&self, msg: &fg_protocol::Msg) -> Result<()>;
    /// Removes rows by `_id`; readers see an edit epoch. E: Storage on a spill rewrite. [~50]
    pub fn delete(&self, ids: &arrow_array::StringArray) -> Result<()>;
    pub fn close(&self);                                                  // no more rows [~6]
    /// Up to max_rows rows from offset `from`; None when none yet. E: Storage on a spill read;
    /// Error::VersionGone("evicted: read version <v>") when `from` is below the evicted prefix
    /// (spec 4.4: those rows are read from the committed fragments). [~20]
    pub fn read(&self, from: u64, max_rows: usize) -> Result<Option<RecordBatch>>;
    /// Waits until rows beyond `pos` exist (true) or the log closed without them (false). [~14]
    pub async fn wait_beyond(&self, pos: u64) -> bool;
    /// Rows edited since `epoch` (empty Changed when none). [~10]
    pub fn changed_since(&self, epoch: u64) -> Changed;
    pub fn order(&self) -> ReadOrder;                                    // [~3]
    /// Evicts the leading segments (a prefix only, spec 4.4) whose rows' first `_pos` elements
    /// all lie in one range of this table committed so far;
    /// later reads of them come from `version`'s fragments (spec 4.4). [~35]
    pub fn committed(&self, ranges: &[fg_protocol::ProducerRange], version: u64);
    /// (rows evicted from the start, version to read them at) (spec 4.4). [~4]
    pub fn evicted(&self) -> Option<(u64, u64)>;
    // kept public methods node stages call (E/stages, one call each)
    pub fn epochs(&self) -> watch::Receiver<u64>;                         // [~3]
    pub fn pos_at(&self, offset: u64) -> Result<Option<Vec<u64>>>;        // [~10]
    pub fn rows_through(&self, pos: &[u64]) -> Result<u64>;               // [~15]
    pub fn rows(&self) -> u64;  pub fn is_closed(&self) -> bool;          // [~8]
    // private, kept
    fn insert_at_positions(&self, st: &mut State, batch: RecordBatch) -> Result<()>;   // [~37]
    fn rebuild(&self, st: &mut State, f: impl FnMut(RecordBatch, u64) -> Result<Vec<RecordBatch>>) -> Result<()>; // kept form, G/streaming/live.rs:215 [~38]
    fn edited(&self, st: &mut State, first: u64, rows: RecordBatch);                  // [~7]
    fn append(&self, st: &mut State, batch: RecordBatch) -> Result<()>;               // [~48]
    fn forget(&self, st: &State);                                                     // [~9]
}
fn positions(b: &RecordBatch) -> Vec<Vec<u64>>;                     // kept private [~15]
fn spill_oldest(st: &mut State) -> Result<usize>;                   // kept private [~35]
fn read_at(st: &mut State, offset: u64) -> Result<RecordBatch>;    // kept private [~22]
```

Sum ≈ 540 against 520 (+4%).

### 3.9 `streaming/resume.rs` (from `C/streaming.rs` `check` parts and `E/stages/stream.rs:966-1055`; spec §4, 4.5)

```rust
/// The resume rule's verdict (spec §4); RewindStart deleted (spec 4.5). Clone, Debug. [~6]
pub enum Resume { Hit, Continue { from: fg_protocol::YieldPoint }, Rewind { to: fg_protocol::YieldPoint }, New }
/// The call a node may resume: spec §4's four fields + `yields`, the committed yields with
/// their read positions in yield order (the last one is CallPlan.resume's point), which
/// `Continue`/`Rewind` need and no other argument gives. Clone, Debug. [~8]
pub struct PrevCall { pub call_key: fg_core::Key, pub status: fg_protocol::CallStatus,
    pub cursor: Option<crate::streaming::CallCursor>, pub resume: bool, pub yields: Vec<RewindPoint> }
/// A committed yield as both the wire point and its cursor positions. Clone, Debug. [~3]
pub struct RewindPoint { pub point: fg_protocol::YieldPoint, pub read: crate::streaming::YieldRead }
/// None → New. Same key: Succeeded and !inputs_grew → Hit; resume and a last yield →
/// Continue{from: last}; else New. Other key: resume and a non-empty `changed_before` →
/// Rewind{to} at resume_point(yields, changed_before) when one exists (a rewind to the start
/// is Rewind{first yield}, spec 4.5); else New. `changed_before`: per stream parameter the
/// first offset whose rows changed (empty = nothing changed), exactly the limits today's
/// `E/stages/stream.rs:976-1043` builds and `resume_point` takes. [~40]
pub fn resume_rule(prev: Option<&PrevCall>, now_key: &fg_core::Key, inputs_grew: bool,
                   changed_before: &[(String, u64)]) -> Resume;
fn last_point(prev: &PrevCall) -> Option<fg_protocol::YieldPoint>;                              // private [~6]
fn rewind_point(prev: &PrevCall, changed_before: &[(String, u64)]) -> Option<fg_protocol::YieldPoint>; // private [~20]
```

Sum ≈ 110 (with imports and docs) against 190 (−42%): the rule is pure; the input comparison
of `E/stages/stream.rs:966-1055` (`continuation`, `prefix`, `same_bucket_rows`) reads tables
and stays in fg-node `execution/resume.rs`, which computes `inputs_grew` and `changed_before`.

### 3.10 `diagram.rs` (from `G/diagram.rs`, 1,263; spec §4, 4.7)

Public API kept as today (`G/diagram.rs:15-101`, `:745-916`), with the two closures replaced by
the view facts (dedup D22):

```rust
/// Clone, Debug, Default, PartialEq, Eq. [~5]
pub struct Diagram { pub boxes: Vec<NodeBox>, pub edges: Vec<Edge> }
/// status: step status of an op box (spec 4.7); `describe` leaves None, the coordinator
/// fills it from coverage and `PlanError::Stale` (0 store requests). Same derives. [~13]
pub struct NodeBox { pub key: String, pub kind: BoxKind, pub title: String, pub notes: Vec<String>,
    pub columns: Vec<String>, pub rows: Vec<Vec<String>>, pub status: Option<StepStatus> }
/// Shown as "current" | "data behind" | "code behind" (spec 4.7). Clone, Copy, Debug, PartialEq, Eq. [~8]
pub enum StepStatus { Current, DataBehind, CodeBehind }
impl StepStatus { pub fn as_str(self) -> &'static str; }
pub enum BoxKind { Table, Op }                                                            // + Copy, Default (Table) [~6]
pub struct Edge { pub from: String, pub to: String, pub label: Vec<String> }             // Clone, Debug, PartialEq, Eq [~6]
/// What the caller fills into a box from storage. Clone, Debug, PartialEq, Eq. [~20]
pub enum Sample { Rows { table: String, yields: bool, computed: Vec<String> },
    Column { table: String, column: String }, Columns { table: String }, None }
/// Clone, Debug, Default. [~10]
pub struct Described { pub diagram: Diagram, pub samples: BTreeMap<String, Sample>, pub flows: Vec<Flow>,
    pub counters: BTreeMap<String, String>, pub groups: Vec<GraphGroup> }
pub struct GraphGroup { pub id: String, pub name: String, pub parent: Option<String>, pub members: Vec<String> } // Clone, Debug [~8]
pub struct Flow { pub upstream: Option<String>, pub downstream: String, pub op: Option<String>, pub label: Vec<String> } // [~9]
/// One job's definitions as boxes and edges; views: set-based and read identifiers per view
/// node (`ViewFacts.set_based`, `.reads`; spec §4 lists its arguments as "set_based,
/// view_reads", both of which are these facts); `current` keeps only named columns whose
/// recipes are current. CTE names and subquery aliases are not drawn as tables (4.7).
/// E: Definition from GraphIndex::new. [~60]
pub fn describe(spec: &GraphSpec, views: &BTreeMap<String, ViewFacts>,
                current: Option<&BTreeSet<String>>) -> Result<Described>;
/// Several jobs in submit order: a later box replaces an earlier one with its in-edges. [~30]
pub fn merge(jobs: Vec<Described>) -> Described;
```

Private, rewritten from today's `Builder` (`G/diagram.rs:135-737`):

```rust
struct Builder<'a> { ix: GraphIndex<'a>, spec: &'a GraphSpec, current: Option<&'a BTreeSet<String>>,
    result_read: BTreeSet<String>,
    markers: BTreeMap<String, Vec<String>>, graphs: BTreeMap<String, Vec<(usize, String)>>,
    boxes: Vec<NodeBox>, by_key: BTreeMap<String, usize>, edges: Vec<Edge>, flows: Vec<Flow>,
    samples: BTreeMap<String, Sample>, table_box: BTreeMap<String, String>,
    value_box: BTreeMap<String, String>, op_box: BTreeMap<String, String>,
    seen: BTreeMap<String, usize>, counters: BTreeMap<String, String> }                 // [~20]
struct Output { written: String, key: String, sample: Sample, yields: Option<String> }  // [~6]
impl<'a> Builder<'a> {
    fn add(&mut self, key: String, kind: BoxKind, title: String, sample: Sample) -> String; // [~14]
    fn note(&mut self, key: &str, note: String); fn mark(&mut self, key: &str, marker: String);
    fn mark_op(&mut self, key: &str, op: &str);                                           // [~24]
    fn flow(&mut self, from: Option<&str>, to: &str, op: Option<&str>, label: Vec<String>);
    fn link(&mut self, from: &str, to: &str, label: Vec<String>);                         // [~24]
    fn op_name(&self, node: &str) -> &'a str; fn column(&self, column: &str) -> String;
    fn table_name(&self, t: &str) -> String; fn value_name(&self, node: &str) -> String;
    fn arg(&self, a: &ArgSpec) -> String; fn placement(&self, op: &str) -> String;       // [~60]
    fn tables(&mut self);           // table boxes, writers, sources [~60]
    fn input_box(&mut self, table: &str) -> String;                                      // [~10]
    fn output(&self, n: &NodeSpec, shape: Shape) -> Option<Output>;                      // [~30]
    fn op_boxes(&mut self);         // [~20]
    fn call(&mut self, n: &NodeSpec);  fn view(&mut self, n: &NodeSpec);  // view: input boxes from `View.inputs`, which hold no CTE names (spec 4.7)
    fn of(&mut self, n: &NodeSpec);    fn graph(&mut self, n: &NodeSpec);                // [~130]
}
fn shape_label(shape: Shape, result_read: bool) -> String;   // [~15]
fn external_title(table: &str) -> String;  fn short_type(t: &str) -> &str;  fn name_in(key: &str) -> &str; // [~16]
```

Sum ≈ 85 (types) + 90 (describe, merge) + 449 (private) + imports and docs 25 = 649 against
350 (+85%): the same boxes, notes, markers, samples and graph groups as today (918 lines of
code); `fg graph` output is a feature (`docs/features/*.md`), so it is kept whole.

### 3.11 fg-graph totals

| File | Estimate | Budget (spec §4) | Off |
|---|---|---|---|
| lib.rs | 17 | 15 | +13% |
| index.rs | 553 | 300 | +84% (kept lookups and reference checks; `stage_sets` 30, moved from the coordinator) |
| loops.rs | 253 | 300 | −16% (budget includes tests) |
| keys.rs | 332 | 310 | +7% |
| checks.rs | 671 | 520 | +29% (26 refusals with their texts) |
| streaming.rs | 12 | – | module file, no spec line |
| streaming/cursor.rs | 167 | 222 | −25% (budget includes tests) |
| streaming/live.rs | 540 | 520 | +4% |
| streaming/resume.rs | 110 | 190 | −42% (input comparison stays in fg-node) |
| diagram.rs | 649 | 350 | +85% (same diagram as today, + step status) |
| **Total** | **3,304** | **2,727** | **+21%** |

---

## Part 4. Coverage check

Every `pub struct`, `pub enum`, `pub type` and `pub trait` name in the code blocks of spec 2,
3.23, 3.31, 3.32, 3.37 and §4, and every message of the spec 3.34 table, is present above
(names checked by grep against every `pub struct|enum|type|trait` in spec.md, 2026-11-25; the
ones not found all belong to fg-store, fg-coordinator or fg-node). Fields were compared by
hand with the spec 3.31 code block (`Publish` to `Params`), the 3.32 trait and the 3.34 table.
`has_blobs` (spec 3.33) is a `Request` method served by fg-node, not a type here. Where this file differs from spec's text it
says so at the item: `Error::{Transient, TypeConflict.detail}` (1.2), `seal.rs` lines (1.10),
`Params` payload and `WireDataFile` conversions (2.3), `SqlRows.seq` (2.2), `JobPlan` without
`graph` and with `recipe` (2.4), `Covered.spec` as a JSON value (2.3), `Inputs` (3.4),
`PrevCall.yields` (3.9), `describe`'s arguments (3.10). Link impls named in spec 3's links
table that belong to other crates (`StoreRead`, `StorePut`, `BlobFetch`, `EdgePush`,
`WorkerBatch`, `PublishLink`, `Control`, `NodeControl`, `ActorCall`, `SqlStream`) are in
`plan/signatures-store.md` and `plan/signatures-runtime.md`; `Upload` is here (2.11).

## Part 5. Budget summary

| Crate | Estimate | Budget (spec §2–§4, §13) | Off | Reason in one line |
|---|---|---|---|---|
| fg-core | 1,065 | 1,161 (spec §2 table, §13) | −8% | reused-file budgets count their tests; `seal.rs` is 84 lines, not 45; `lance_settings`/`link_speed`/`save_store_rtt` (spec 3.16) add 52 |
| fg-protocol | 4,773 | 3,648 | +31% | the rewritten transport files keep every function today's features call (+667, of which 106 are `client_hello`, `DataConn`, `fetch_chunks`, `fetch_to` for other crates, dedup D7/D8); control.rs gains the lease types and the wire-error conversion |
| fg-graph | 3,304 | 2,727 | +21% | `index.rs` and `diagram.rs` keep today's lookups and the whole `fg graph` diagram (+552, `stage_sets` moved in from the coordinator); reused budgets count tests |
| **All three** | **9,142** | **7,536** | **+21%** | (2026-11-25: core −3, protocol −11 + 52 (sessions, link names, start values of spec 3.1, 3.9), graph −8 (refusal fields +12, keep= checks to the coordinator −20)) |

Simplifications already taken (dedup D22, C21, C2, H3, C22): `DiskCached`, the free `loops`
wrapper, `listed_tables`, `SharedBytes`, `take_edge`/`release_edge`, `Key::stored`, the
`SetBased`/`ViewReads` closures, `Recorded.{views, policy, unseen, unlocked}`,
`Error::{ids, from_wire}`, `schema_hex`, `inflight_batches`, `JobPlan::is_listed`.
