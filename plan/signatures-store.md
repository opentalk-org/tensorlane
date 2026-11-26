# Signatures of `fg-store` (`next/crates/store`), 2026-11-25

Every struct, enum, trait, function and method of the rewrite's `fg-store`, per file, in the
order of `plan/interfaces.md` §1.2. A coder writes the bodies from this file and invents no
interface. Nothing was run to write it.

Sources, in this order: README owner decisions > `plan/spec.md` (rules cited "spec 5.33") >
this file and `plan/signatures-base.md` > `plan/interfaces.md`, `plan/open-fixes.md`,
`plan/dedup.md` (sources only) > today's code under `crates/store/src/` (`S/`) for reused
files. Types of fg-core, fg-protocol and fg-graph are named by full path; they are listed in
`plan/signatures-base.md` (see "Check against signatures-base.md" at the end).

## Conventions

- `Result<T>` is `fg_core::Result<T>` = `std::result::Result<T, fg_core::Error>`. Error
  variants used here (spec.md §2 rule 2.1, today `K/error.rs`): `Storage(String)`,
  `Catalog(String)`, `Sql(String)`, `NotFound(String)`, `Definition(String)`,
  `VersionGone(String)`, `RecipeConflict(String)`, `PermissionDenied(String)`, `Io`, and the
  new `Fenced`, `DuplicateId { table, ids }`, `TypeConflict { table, column, detail }`,
  `BlobGone { ids }`, `Transient { status: Option<u16>, message }` (spec 2.1-2.2;
  signatures-base `fg_core::Error`). Every store request (`Store::put`, `get_range`, `list`, `delete`, `Cached`, `StoreRead`,
  `StorePut`) maps HTTP 429/503 and connection errors from object_store to
  `Transient{status, message}` (so `is_transient` and the `STORE` retry see them); other
  failures stay `Storage(String)`. One retry layer (spec 3.7, 3.8): reads go through
  `Pipe<StoreRead>`, writes through `Pipe<StorePut>`, LIST, DELETE, multipart
  create/complete/abort (spec 3.8a), a commit's manifest (spec 6.13a) and Lance's own writers
  (spec 3.7) through `fg_protocol::Retry::run(Retry::STORE, f)`; object_store clients have
  `max_retries: 0`.
- A bare "§n.m" is a section of `plan/interfaces.md`; "spec n.m" is a rule of `plan/spec.md`;
  "dedup Xn" is an item of `plan/dedup.md` applied here.
- "Marked **new:**" = not in interfaces.md §2.3; defined here. Unmarked signatures are copied
  from §2.3 as written (or from today's code for reused files, cited `S/<file>:<line>`).
- Requests: CS = coordinator↔store, NS = node↔store. "1 CS" = one request with reply on that
  link. A step is a set of requests in parallel. "0" = memory or local disk only.
- Lines: estimated code lines without tests. Each file ends with its sum against its §1.2
  budget; a file more than 20% off is flagged with the reason.
- External types: `arrow_array::{RecordBatch, ArrayRef, StringArray, FixedSizeBinaryArray,
  UInt32Array}`, `arrow_schema::{Schema, SchemaRef, Field, DataType}`, `bytes::Bytes`,
  `object_store::{ObjectStore, path::Path, PutMode, ObjectMeta}`, `lance::dataset::Dataset`,
  `lance_table::format::{Fragment, DataFile}`, `datafusion::prelude::SessionContext`,
  `datafusion::execution::SendableRecordBatchStream`, `datafusion::datasource::MemTable`,
  `futures::future::BoxFuture`, `tokio::task::JoinHandle`.

---

## 1. `lib.rs` (budget 25)

```rust
pub mod layout; pub mod session; pub mod credentials; pub mod refs; pub mod commit; pub mod coverage;
pub mod blobs; pub mod disk; pub mod system; pub mod gc;
pub mod auth   { pub mod policy; pub mod registry; pub mod sts; }
pub mod tables;                       // tables/mod.rs declares its own submodules
pub mod cache  { pub mod keys; pub mod keyset; pub mod probe; pub mod store; }
pub mod catalog { pub mod schema; pub mod db; pub mod records; }
pub mod sql    { pub mod engine; pub mod provider; pub mod refs; pub mod classify;
                 pub mod rewrite; pub mod functions; pub mod current; pub mod writers;
                 pub mod external; pub mod json;
                 pub use engine::{parse, catalog_only}; }   // `fg_store::sql::parse`, `fg_store::sql::catalog_only`

pub use layout::Store;
pub use session::{LanceSession, HeadsHandler};
pub use credentials::Credentials;
pub use tables::{Tables, Head, TableKind, VersionInfo};
pub use commit::{Committer, CommitBatch, Maintenance, RewriteGroup, Records};
pub use coverage::Coverage;
pub use blobs::{Blobs, PackFile};
pub use disk::{BlockCache, IdPages, Pin};
pub use catalog::db::{Catalog, CatalogTx, VersionRow, VersionFiles, VersionKind};
pub use sql::engine::{SqlEngine, CatalogView, parse, table_data};  // also `fg_store::parse`
pub use gc::Collected;
pub use fg_protocol::{VersionRef, Params};   // interfaces §2.3 (sql/*)
/// `pb::ManifestDelta`, `pb::Manifest`, `pb::DataFragment` as §2.2 names them.
pub mod pb { pub use crate::tables::open::ManifestDelta; pub use lance_table::format::pb::{DataFragment, Manifest}; }
```

| Item | What | Rule | Lines |
|---|---|---|---|
| module tree | inline `mod {}` blocks for `auth`, `cache`, `catalog`, `sql` (no `auth.rs`, `cache.rs`, `catalog.rs`, `sql.rs` files: §1.2 has no rows for them, so they live here; today `S/auth.rs`, `S/cache.rs` etc. are 13-25 lines of the same) | §1.2 | 12 |
| re-exports | the names other crates use | §1.2 "re-exports" | 12 |

Sum 27 / 25 (+8%; the `pb` module, 2 lines; the `sql` re-exports, 1).

---

## 2. `layout.rs` (budget 240)

```rust
pub const CONTRACT_VERSION: u32 = 4;                 // S/layout.rs:13, contract 4 kept (FRI 5)
pub const LANCE_FORMAT: &str = "2.2";                // S/layout.rs:15
const CONTRACT_FILE: &str = "_fieldgraph.json";      // S/layout.rs:18
const COMMITTER_FILE: &str = "_coordinator.json";    // S/layout.rs:22
/// new: object_store and Lance clients keep idle connections this long (interfaces §2.1, line 489).
pub const POOL_IDLE: Duration = Duration::from_secs(24 * 3600);

/// spec §5 lists `root`, `object_store`, `cache`; the two fields below hold what spec §5
/// "Files" (`session.rs`) and 5.59 (`put_file` on a local store) need.
pub struct Store {
    pub root: String,
    pub object_store: Arc<dyn ObjectStore>,      // max_retries 0 (spec 3.7)
    pub cache: Arc<BlockCache>,
    /// new: the shared Lance session, object-store registry and `HeadsHandler` (§2a).
    pub lance: crate::session::LanceSession,
    /// new: the store's directory when it is a local path (test mode); packs are renamed or
    /// hard-linked into it (§4.4 `put_file`).
    pub local: Option<PathBuf>,
    /// new (spec 3.8a): the same client as `object_store` seen as `MultipartStore`, kept by
    /// `open` for S3 and GCS (built as `AmazonS3`/`GoogleCloudStorage`, S/layout.rs:730-760);
    /// None for a local store and for schemes `object_store::parse_url` builds (one `Whole` PUT
    /// per object there).
    pub multipart: Option<Arc<dyn object_store::multipart::MultipartStore>>,
    /// new (dedup H11): the process's store pipes; every GET and PUT of this file goes
    /// through them, so the `STORE` retry covers tag, sidecar and contract writes too.
    pub reads: Pipe<StoreRead>,
    pub puts: Pipe<StorePut>,
}
impl Store {
    pub async fn open(uri: &str, creds: Option<&Credentials>, cache: Arc<BlockCache>) -> Result<Store>;
    pub fn table_uri(&self, table: &str) -> String;        // <root>/tables/<t>.lance  (S/layout.rs:784)
    pub fn cache_uri(&self, op: &str) -> String;           // <root>/cache/<op>.lance  (:789)
    pub fn system_uri(&self, name: &str) -> String;        // <root>/system/<name>.lance (:454)
    pub fn blobs_uri(&self) -> String;                     // <root>/blobs.lance (:198)
    pub fn pack_path(&self, name: &str) -> Path;           // <root>/blobs/<first hex digit of name>/<name>.pack (§4.4)
    /// new: `<table uri>/_indices/<segment>/page_lookup.lance`, the path a reader opens and
    /// the node's `on_index_pages` fills with `put_range` (spec 5.30). [~2]
    pub fn page_lookup_path(&self, table: &str, segment: &str) -> Path;
    pub async fn write_contract(&self) -> Result<()>;     // _fieldgraph.json, contract 4 as today (FRI 5); no refusal of old stores
    /// new (kept `S/layout.rs:648`): the root's `store_id` from `_fieldgraph.json` (1 GET).
    pub async fn store_id(&self) -> Result<String>;
    pub async fn claim_commits(&self, owner: &str) -> Result<()>;   // _coordinator.json (:616)
    pub async fn check_not_claimed(&self) -> Result<()>;  // (:626)
    /// new: the object path of a URI under the root (`tables/t.lance/...`).
    pub fn path(&self, rel: &str) -> Path;
    /// new: Lance's open/write parameters: `BlockCache::wrap`, `client_max_retries = 0`,
    /// `lance_aimd_max_retries = 0`, `pool_idle_timeout = "24h"`, the commit handler.
    pub async fn object_params(&self) -> Result<lance::io::ObjectStoreParams>;
    /// new: one `PutReq::Whole{path, bytes, mode}` through `puts` (spec 3.8a): true when
    /// written; false when `PutMode::Create` found the object present (`PutDone::Whole{created:
    /// false}`). Larger objects go through `disk::put_object`.
    pub async fn put(&self, path: &Path, bytes: Bytes, mode: PutMode) -> Result<bool>;
    /// new: one ranged read = `BlockCache::fill(self, path, range)` (dedup H11).
    pub async fn get_range(&self, path: &Path, range: Range<u64>) -> Result<Bytes>;
    /// new: LIST of one prefix (all pages), under `Retry::run(Retry::STORE, ..)` (spec 3.8).
    pub async fn list(&self, prefix: &Path) -> Result<Vec<ObjectMeta>>;
    /// new: deletes, batched by object_store's `delete_stream`, under `Retry::run(Retry::STORE, ..)`.
    pub async fn delete(&self, paths: Vec<Path>) -> Result<()>;
    /// new: deletes every object under `prefix` (`list` + `delete`); `gc::remove_project`.
    pub async fn delete_tree(&self, prefix: &str) -> Result<()>;
    /// new (spec 3.16): where the store's measured rtt leaves the process: the smoothed rtt
    /// of `reads` (`Pipe::rtt`, needs a getter in signatures-base) written with
    /// `fg_core::config::save_store_rtt(state_dir, rtt)`; does nothing before the first GET
    /// completed. Callers: `fg node` and `fg server` on their 60 s disk tick and at exit, so
    /// the next start's `lance_settings` reads it.
    pub fn save_rtt(&self, state_dir: &std::path::Path) -> Result<()>;
}
/// new (kept `S/tables/handle/stores.rs:28-75`): reads catalog `stores` and `locations` of
/// `project`; opens each other root once with `Store::open(uri, None, cache.clone())` and
/// checks `store_id()` against the catalog's; a root that fails maps its names to
/// `Placed::Lost{uri, why}` ("store <uri> is not in the catalog", the open error, or
/// "different store_id (<id>)"), so each later use of those tables fails with the reason.
pub async fn open_placed(catalog: &Catalog, project: &str, cache: &Arc<BlockCache>) -> Result<HashMap<String, crate::tables::Placed>>;

// private
fn options(uri: &str, creds: Option<&StoreOptions>) -> Result<(Arc<dyn ObjectStore>, Option<PathBuf>)>;
async fn read_contract(&self) -> Result<Option<serde_json::Value>>;
```

| Item | What (in → out) | Errors | Rule | Requests | Lines |
|---|---|---|---|---|---|
| consts | contract, format, file names, `POOL_IDLE` | – | §4.1 | – | 6 |
| `Store` | root, client, block cache, Lance session, local dir, multipart client, the two store pipes | – | §2.3, spec 3.7, 3.8a | – | 11 |
| `Store::open` | URI, credentials, cache → the raw client (`object_store`) with `ClientOptions::with_pool_idle_timeout(24 h)` and `RetryConfig{max_retries: 0}`; Lance gets it wrapped by `BlockWrap` (`object_params`); the two pipes over the raw client; S3/GCS/Azure/local by scheme; `multipart` for S3 and GCS (spec 3.8a) | `Storage` for an unknown scheme or bad options | §2.1 (24 h idle), spec 3.7 (no client retries) | 0 | 47 |
| `table_uri`, `cache_uri`, `system_uri`, `blobs_uri` | name → URI | – | §4.1 | 0 | 12 |
| `pack_path` | pack UUID → `blobs/<x>/<uuid>.pack` | – | §4.4 | 0 | 4 |
| `write_contract` | writes `{contract: 4, format}` if absent | `Storage` | §4.1, K-OLD (no refusal) | 1 GET + ≤ 1 PUT (create), once per open | 25 |
| `claim_commits` | owner → `_coordinator.json` | `Storage` | §5.6 "Owner record" | 1 PUT | 12 |
| `check_not_claimed` | refuses a direct writer while claimed | `PermissionDenied` naming the owner | §5.6 "Owner record" | 1 GET | 12 |
| `path` | URI → object path | – | – | 0 | 6 |
| `object_params` | Lance params as above | `Storage` | §2.1, spec 3.7, risks-lance R3 | 0 | 22 |
| `put` | path, bytes, mode → written? through `puts` | `Storage` | spec 3.8, 3.8a | 1 | 6 |
| `get_range` | path, range → bytes (`BlockCache::fill(.., false)`: a point read, exact range kept) | `Storage` | spec 3.8 | 0 if cached, else 1 | 3 |
| `list` | prefix → metas | `Storage` after the `STORE` deadline | gc, restart, spec 3.8 | ⌈n / 1000⌉ LIST | 8 |
| `delete` | paths → () | `Storage` after the `STORE` deadline | gc, spec 3.8 | ⌈n / 1000⌉ | 8 |
| `store_id`, `delete_tree` | read the contract's id; delete a prefix | `Storage` | kept | 1 GET; LIST + DELETEs | 10 |
| `save_rtt` | measured store rtt → state dir | `Io` | spec 3.16 | 0 | 5 |
| `open_placed` | the placement map for `Tables::load_placement` | `Catalog` (only; root failures become `Lost`) | spec 5.66 | 2 catalog queries + 1 GET per other root | 25 |
| `options`, `read_contract` (private) | build client options from URI and credentials; read the contract | `Storage` | – | 0 / 1 | 25 |

Sum 247 / 240 (+3%; with `store_id`, `delete_tree`, `open_placed`, `save_rtt`, `multipart`).

---

## 2a. `session.rs` (no §1.2 row; spec.md §5 "Files": "shared session, `HeadsHandler` copied from `S/session.rs:155-345`, not counted, + `arm`")

Today's `S/session.rs` (345 lines without tests) kept, with `arm` added and the size map
moved out (dedup H12). spec §5 "Files" names this file and counts it as not new.

```rust
const INDEX_CACHE: usize = 64 << 20;                                          // S/session.rs:27
const METADATA_CACHE: usize = 64 << 20;                                       // :31
/// Today's `LanceSession` (`:33-154`), kept but for the size map.
pub struct LanceSession {
    registry: Arc<lance::io::ObjectStoreRegistry>,
    held: Mutex<Option<Arc<lance::io::ObjectStore>>>,                          // the store kept open for the next opens (:35)
    session: Arc<lance::session::Session>,
    heads: OnceLock<Arc<HeadsHandler>>,
}
impl Default for LanceSession { fn default() -> Self; }                       // :42
impl LanceSession {
    pub fn session(&self) -> Arc<lance::session::Session>;                    // :56
    pub async fn hold(&self, ds: &Dataset);                                   // :61
    /// coordinator (:72). `cache` is the store's `BlockCache`, whose `know_size` map gives
    /// `ManifestLocation.size` (dedup H12).
    pub fn trust_heads(&self, cache: Arc<BlockCache>);
    pub fn name_versions(&self, cache: Arc<BlockCache>);                      // :80, node: installs the handler (R7-N1)
    pub fn commit_handler(&self) -> Option<Arc<dyn CommitHandler>>;           // :128
    pub fn forget_heads(&self, rel: &str);                                    // :135
    pub fn stores_built(&self) -> u64;                                        // :146 (its test counts stores)
    /// new: the handler, for `Committer` to `arm` (None before `trust_heads`).
    pub fn heads(&self) -> Option<&Arc<HeadsHandler>>;
    fn handler(&self, cache: Arc<BlockCache>) -> &Arc<HeadsHandler>;          // :84
}
/// Reused: `HeadsHandler` (`S/session.rs:155-345`), the listing handler that answers
/// latest-version and version-exists from memory (risks-lance R1); installed on nodes as
/// well as on the coordinator (R7-N1). New: `arm(table, writes)` stores the futures its
/// `commit` awaits before the manifest PUT. Today's `sizes` deque, `SIZES`, `know_size` and
/// `head_size` go (dedup H12): `named` reads `cache.size(<V2 manifest path>)`.
#[derive(Debug)]
pub struct HeadsHandler {
    inner: Arc<dyn CommitHandler>,
    trusted: AtomicBool,
    heads: Mutex<HashMap<String, ManifestLocation>>,
    cache: Arc<BlockCache>,
    /// new: per table base path, the writes `commit` awaits before the manifest PUT.
    armed: Mutex<HashMap<String, Vec<JoinHandle<Result<()>>>>>,
}
impl HeadsHandler {
    /// new: stores the futures its `commit` awaits before the manifest PUT (risks-lance R2).
    pub fn arm(&self, table: &str, writes: Vec<JoinHandle<Result<()>>>);
    fn head(&self, base: &Path) -> Option<ManifestLocation>;                  // :170
    /// changed (:178): V2 location of `version` when `cache` knows its manifest's size.
    fn named(&self, base: &Path, version: u64) -> Option<ManifestLocation>;
    fn saw(&self, base: &Path, loc: &ManifestLocation);                       // :200
    fn forget(&self, base: &Path);                                            // :211
}
// Parameter lists verbatim from lance-table-13.0.0 src/io/commit.rs:878-1053 (trait) and
// S/session.rs:217-345 (today's impl). `LanceResult` = `lance_core::Result`; `OSObjectStore`
// = `object_store::ObjectStore`; `ObjectStore` = `lance::io::ObjectStore`.
#[async_trait::async_trait]
impl CommitHandler for HeadsHandler {
    fn is_version_not_found_definitive(&self) -> bool;                        // delegates to inner
    fn propagate_commit_error_after_success(&self) -> bool;                   // delegates (R19)
    async fn resolve_latest_location(&self, base_path: &Path, object_store: &ObjectStore) -> LanceResult<ManifestLocation>;
    async fn resolve_version_location(&self, base_path: &Path, version: u64, object_store: &dyn OSObjectStore) -> LanceResult<ManifestLocation>;
    async fn version_exists(&self, base_path: &Path, version: u64, object_store: &dyn OSObjectStore,
                            naming_scheme: ManifestNamingScheme) -> LanceResult<bool>;
    fn list_detached_manifest_locations<'a>(&self, base_path: &Path, object_store: &'a ObjectStore) -> BoxStream<'a, LanceResult<ManifestLocation>>;
    fn list_manifest_locations<'a>(&self, base_path: &Path, object_store: &'a ObjectStore, sorted_descending: bool) -> BoxStream<'a, LanceResult<ManifestLocation>>;
    /// empty stream when `since_version` is the held head (spec 5.33: answered from memory)
    fn list_manifest_locations_since<'a>(&self, base_path: &Path, object_store: &'a ObjectStore, since_version: u64) -> BoxStream<'a, LanceResult<ManifestLocation>>;
    /// changed: awaits the armed writes of `base_path` first; a failed write fails the commit
    /// before the manifest PUT (spec 5.33).
    async fn commit(&self, manifest: &mut Manifest, indices: Option<Vec<IndexMetadata>>, base_path: &Path,
                    object_store: &ObjectStore, manifest_writer: ManifestWriter, naming_scheme: ManifestNamingScheme,
                    transaction: Option<Transaction>) -> std::result::Result<ManifestLocation, CommitError>;
    async fn delete(&self, base_path: &Path) -> LanceResult<()>;
    // Not overridden (trait defaults): supports_predecessor_condition (false, so Lance never
    // calls commit_after), resolve_latest_identity, resolve_identity, commit_after, forget_version.
}
```

| Item | What | Errors | Rule | Requests | Lines |
|---|---|---|---|---|---|
| `LanceSession` + 9 methods | kept (+ `heads`; − `know_size`, `head_size`) | – | risks-lance R1, R3, R7-N1, dedup H12 | 0 | 95 copied + 3 new |
| `HeadsHandler` + `CommitHandler` impl | kept; `named` reads the block cache's size map | as today | R1, R19 | 0 | 185 copied |
| `arm`, `armed`, the await in `commit` | new | the armed write's error | R2, R4-N13 | 0 | 15 new |

Sum: 280 copied lines (not counted, spec §5 "Files") + 18 new lines, counted in the total
below (spec §5 gives the file no budget).

---

## 3. `credentials.rs` (budget 100)

From `S/credentials.rs` (122), kept as is but for comments.

```rust
pub type StoreOptions = BTreeMap<String, String>;                       // S/credentials.rs:11
pub trait CredentialSource: Send + Sync + std::fmt::Debug {             // :15
    fn fetch(&self) -> BoxFuture<'_, Result<StoreOptions>>;
}
const REFRESH_MARGIN: Duration = Duration::from_secs(300);              // :20
#[derive(Debug)]
pub struct Credentials { source: Arc<dyn CredentialSource>, current: tokio::sync::Mutex<Option<StoreOptions>> }
impl Credentials {
    pub fn new(source: Arc<dyn CredentialSource>) -> Credentials;       // :43
    pub async fn options(&self) -> Result<StoreOptions>;               // :50, refetches within REFRESH_MARGIN of expiry
}
/// new: a fixed set of options (env credentials, `LeaseSpec.credentials`).
#[derive(Debug)]
pub struct Fixed(pub StoreOptions);
impl CredentialSource for Fixed { fn fetch(&self) -> BoxFuture<'_, Result<StoreOptions>>; }
#[derive(Debug)]
pub(crate) struct S3Credentials(pub Arc<Credentials>);                  // :63
#[async_trait::async_trait]
impl object_store::CredentialProvider for S3Credentials {
    type Credential = object_store::aws::AwsCredential;
    async fn get_credential(&self) -> object_store::Result<Arc<object_store::aws::AwsCredential>>;
}
fn now_millis() -> u64;                                                  // :29
fn fresh(o: &StoreOptions) -> bool;                                      // :36, `expires_at_millis` past now + margin
```

| Item | What | Errors | Rule | Requests | Lines |
|---|---|---|---|---|---|
| `StoreOptions`, `CredentialSource` | option map; a source that fetches it | – | kept | – | 5 |
| `Credentials`, `new`, `options` | caches the options, refetches near expiry | the source's error | kept (`fg token` stores, AssumedRole) | 0, or the source's (an STS call) | 30 |
| `Fixed` (new) | constant options | – | `LeaseSpec.credentials` (§2.2) | 0 | 8 |
| `S3Credentials` + impl | object_store provider over `Credentials` | `object_store::Error::Generic` | kept | 0 | 25 |
| `now_millis`, `fresh` | expiry check | – | kept | 0 | 12 |

Sum 80 / 100 (−20%: within the band).

---

## 4. `auth/policy.rs` (budget 97, reused: `S/auth/policy.rs` copied unchanged)

```rust
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {                                                      // :19
    pub ops: BTreeMap<String, BTreeSet<String>>,
    #[serde(default)] pub envs: BTreeSet<Option<String>>,
    #[serde(default)] pub variables: BTreeSet<String>,
}
impl Policy {
    pub fn load(path: &Path) -> Result<Policy>;                          // :28, `Definition` on a bad file
    pub fn rejects_op(&self, name: &str, op_key: &str) -> Option<String>;// :36
    pub fn rejects_env(&self, env: Option<&str>) -> Option<String>;      // :48
}
pub fn policy_rejects(policy: &Option<Policy>, spec: &fg_protocol::WorkerSpec,
                      plan: &fg_protocol::JobPlan) -> Option<String>;    // :55
```

| Item | What | Rule | Requests | Lines |
|---|---|---|---|---|
| all | host policy file and its checks, as today | §7.1 | 0 | 97 (today's count, to `:73`) |

Sum 97 / 97.

---

## 5. `auth/registry.rs` (budget 350, from `S/auth/registry.rs` 532)

Kept items and signatures (`S/auth/registry.rs`); the cut is in bodies (shared JSON update
helper, no legacy fields).

```rust
pub const LOCAL_ORG: &str = "local";                                     // :11
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Grant {                                                         // :17
    Org { org: String },               // #[serde(tag = "kind", rename_all = "snake_case")], :16
    Owner,
    Node { org: Option<String>, hosts: Vec<String>, policy: Option<crate::auth::policy::Policy> },
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Access { Local, Token { id: String, grant: Grant } }           // :65
impl Access {
    pub fn org(&self) -> Option<&str>;                                   // :77
    pub fn allows(&self, project: &str) -> bool;                         // :90
    pub fn check(&self, project: &str) -> Result<()>;                    // :97, `PermissionDenied`
    pub fn qualify(&self, name: &str) -> Result<String>;                 // :111, `<org>/<name>`
    pub fn check_role(&self, role: &str) -> Result<()>;                  // :130
    pub fn sees_cluster(&self) -> bool;                                  // :159
    pub fn token_id(&self) -> Option<&str>;                              // :170
}
pub fn org_of(project: &str) -> &str;                                    // :33
pub fn project_name(project: &str) -> &str;                              // :38
pub fn check_name(kind: &str, name: &str) -> Result<()>;                 // :48, reserved names fg, iceberg, delta, parquet, datafusion, public
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientStore { pub role: String, pub uri: Option<String> }    // :192
pub struct Registry { path: PathBuf }                                    // :206, `<state dir>/auth.json`
pub fn random_hex(bytes: usize) -> Result<String>;                       // :213
pub fn cert_fingerprint(der: &[u8]) -> String;                           // :224
impl Registry {
    pub fn at(state_dir: &Path) -> Registry;                             // :229
    pub fn create_token(&self, grant: Grant) -> Result<String>;          // :266, `fgt_<id>_<secret>`
    pub fn revoke_token(&self, id: &str) -> Result<()>;                  // :283
    pub fn is_open(&self) -> Result<bool>;                               // :302, no token yet
    pub fn verify(&self, token: &str) -> Result<Access>;                 // :307, `PermissionDenied`
    pub fn bind_cert(&self, der: &[u8], token_id: &str) -> Result<()>;   // :325
    pub fn grant(&self, token_id: &str) -> Result<Option<Grant>>;        // :334
    pub fn cert_token(&self, der: &[u8]) -> Result<Option<String>>;      // :339
    pub fn set_store_role(&self, org: &str, role: &str) -> Result<()>;   // :344
    pub fn unset_store(&self, org: &str, projects: &BTreeMap<String, String>) -> Result<()>; // :364
    pub fn client_store(&self, org: &str) -> Result<Option<ClientStore>>;// :391
    pub fn set_store_uri(&self, org: &str, uri: &str) -> Result<()>;     // :396
    fn read(&self) -> Result<State>;                                     // :235
    fn update<T>(&self, f: impl FnOnce(&mut State) -> Result<T>) -> Result<T>;   // :245, write temp + rename
}
#[derive(Default, Serialize, Deserialize)]
struct State { tokens: BTreeMap<String, TokenEntry>, certs: BTreeMap<String, String>, stores: BTreeMap<String, ClientStore> }
#[derive(Serialize, Deserialize)]
struct TokenEntry { hash: String, grant: Grant }                         // :198
const PREFIX: &str = "fgt_";                                             // :210
fn hash(secret: &str) -> String;                                         // :219, BLAKE3 hex
```

| Item | What | Errors | Rule | Lines |
|---|---|---|---|---|
| `Grant`, `Access` + 7 methods | who a token is and what it may reach | `PermissionDenied` | kept, UC058 (`Fleet` takes `Access`) | 110 |
| `org_of`, `project_name`, `check_name` | project naming | `Definition` for a reserved name | kept | 30 |
| `ClientStore`, `State`, `TokenEntry` | `auth.json` rows | – | kept | 25 |
| `Registry` + 12 pub methods and `update`, `random_hex`, `cert_fingerprint`, `hash` | tokens, certs, client-owned stores | `Io`, `PermissionDenied` | kept | 175 |

Requests: none (local file). Sum 340 / 350.

---

## 6. `auth/sts.rs` (budget 75, reused: `S/auth/sts.rs` copied unchanged)

```rust
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreCredentials { pub options: BTreeMap<String, String> }   // :13
fn location_options() -> BTreeMap<String, String>;                       // :19, endpoint and region from env
pub async fn assume_role(role: &str, session: &str, duration: Duration) -> Result<StoreCredentials>; // :41
```

| Item | What | Errors | Requests | Lines |
|---|---|---|---|---|
| all | AssumedRole credentials for client-owned stores, with `expires_at_millis` | `Storage("assuming role …")` | 1 STS call | 75 |

Sum 75 / 75.

---

## 7. `tables/mod.rs` (budget 80)

```rust
pub mod schema; pub mod columns; pub mod open; pub mod write; pub mod read;
pub mod compact; pub mod indexes; pub mod sizes; pub mod refs;

pub struct Tables {
    store: Arc<Store>,
    /// Coordinator only: the head it commits on (§5.1). Empty on nodes.
    heads: Mutex<HashMap<String, Head>>,
    /// new: table → kind, from the catalog `tables.kind` at open and `declare`.
    kinds: Mutex<HashMap<String, TableKind>>,
    /// kept (`S/tables/handle/stores.rs:28-60`): tables and `cache:<op>` placed in another
    /// store root (`store=`, catalog `locations`), or why that root is unreachable.
    placed: RwLock<HashMap<String, Placed>>,
}
pub(crate) enum Placed { In(Arc<Store>), Lost { uri: String, why: String } }
/// The head the coordinator commits on (spec §5 `Head`). `dataset` is reused for the next
/// commit, so Lance reads nothing back (risks-lance R3 (d)); its `Dataset::manifest()`
/// (lance-13.0.0 `src/dataset.rs:1221`) is the decoded manifest `input_head` and
/// `manifest_delta` read, so no code decodes `manifest` again (dedup H13); `rows` answers row
/// counts (UA074); `manifest` holds the manifest bytes for the pinned copy (spec 5.2) and
/// `manifest.len()` is the size rule 5.7 measures.
#[derive(Clone)]                                        // new: derive (head() returns it by value)
pub struct Head { pub version: u64, pub manifest: Bytes, pub schema: SchemaRef /* with Lance field ids */,
                  pub schema_version: u64, pub dataset: Dataset, pub rows: u64 }
/// Catalog `tables.kind` (spec §5 `TableKind`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]   // new: derives
pub enum TableKind { Editable, Output, View, Of, Actor, Cache, System, Blobs, External }
impl TableKind {
    /// The catalog text: "editable", "op_output", "view", "of", "actor", "cache", "system",
    /// "blobs", "external" (spec §5).
    pub fn as_str(self) -> &'static str;
    pub fn parse(s: &str) -> Option<TableKind>;
    /// new: true for kinds read in `_pos` order, whose compaction runs must be adjacent in
    /// `_pos` order (spec 5.23): Editable, Output, View, Of, Actor, System. Cache and Blobs
    /// are read by key (spec 5.23: "any closed small fragments"); External is never compacted.
    pub fn ordered(self) -> bool;
}
impl Tables {
    pub fn new(store: Arc<Store>) -> Self;
    pub async fn head(&self, table: &str) -> Result<Head>;                 // one read, then memory
    /// new: the head held in memory, no request (node `NodeCatalog::head`, spec §5 `CatalogView`). [~2]
    pub fn held(&self, table: &str) -> Option<Head>;
    pub async fn declare(&self, table: &str, schema: SchemaRef, kind: TableKind) -> Result<Head>;
    /// Job tags: one put-if-absent of `_refs/tags/<tag>.json`, Lance's own `TagContents`
    /// (`lance-13.0.0/src/dataset/refs.rs:758`) serialized by serde, beside the manifest,
    /// no HEAD (risks-lance R10).
    pub async fn tag_put(&self, table: &str, tag: &str, version: u64, manifest_size: u64) -> Result<()>;
    pub async fn tag_delete(&self, table: &str, tag: &str) -> Result<()>;  // failed manifest, drop job (UD042, UD044)
    pub async fn tag_move(&self, table: &str, tag: &str, version: u64) -> Result<()>;   // refs.rs:268, fgref.* and literal-* (sync_literal)
    /// `store=` move (UD062, UA048); run only by `Committer` for `Maintenance::Move` (spec 5.66).
    pub async fn copy_to(&self, table: &str, dest: &Store) -> Result<()>;
    /// new: the store these tables live in.
    pub fn store(&self) -> &Arc<Store>;
    /// kept (`S/tables/handle/stores.rs:28`, now with `project`): replaces the map with
    /// `layout::open_placed(catalog, project, &self.store.cache)`. Called at project open
    /// (`local_project`, `ProjectHost::open`) and after a `Maintenance::Move` commits.
    pub async fn load_placement(&self, catalog: &Catalog, project: &str) -> Result<()>;
    /// kept (`:79`): the root holding `name` when not the project's store (None); system
    /// tables are always in the project's store. Errors: `Storage(why)` for a lost root.
    pub fn store_of(&self, name: &str) -> Result<Option<Arc<Store>>>;
    /// new: the URI of a table name, under `store_of(name)` else the project's store:
    /// `blobs.lance` → `Store::blobs_uri`, `cache:<op>` → `cache_uri`,
    /// `fg.calls`/`fg.errors`/`fg.logs`/`calls_recent` → `system_uri`, else `table_uri`.
    pub fn uri(&self, table: &str) -> Result<String>;
    pub fn kind(&self, table: &str) -> Option<TableKind>;                  // new
    /// new: Committer only, after `Ok` of a commit: the head from the manifest Lance returned
    /// (§5.3 step 6, risks-lance R19).
    pub fn set_head(&self, table: &str, head: Head);
    /// new (spec 6.13a): Committer only, after a failed commit: drops the in-memory head, so
    /// the next `head` opens it through the default listing (1 LIST + 1 GET). [~3]
    pub fn forget_head(&self, table: &str);
    /// new: the version a tag names, or None: one GET of `_refs/tags/<tag>.json`
    /// (`fail_orphans` reads output tags, §5.5 step 7).
    pub async fn tag_version(&self, table: &str, tag: &str) -> Result<Option<u64>>;
}
```

| Item | What (in → out) | Errors | Rule | Requests | Lines |
|---|---|---|---|---|---|
| `Tables`, `Head`, `TableKind` + 3 fns | types above | – | spec §5, 5.23 | – | 25 |
| `new`, `store`, `uri`, `kind` | constructors and lookups | – | §4.1 paths | 0 | 12 |
| `head` | table → its `Head`: memory, else open latest through the default listing once (coordinator start, an outside writer, §5.3 step 5) | `NotFound` for an absent table, `Storage` | §5.1, R1 | 0 warm; cold: 1 LIST + 1 GET (manifest) | 10 |
| `declare` | creates the table (empty dataset with `schema`, `kind`) if absent, else returns its head | `Storage`; `TypeConflict` if the stored schema refuses `schema` | 4c.6 (typed columns go as `Maintenance::AddColumns`, coordinator) | create: 1 manifest PUT | 8 |
| `tag_put` | `Store::put(.., PutMode::Create)` of `TagContents{branch: None, version, manifest_size}`; `false` (present) is success (the tag holds this job's version, spec 5.44) | `Storage` | spec 3.8a, 5.44, R10 | 1 CS PUT (∥ the manifest) | 8 |
| `tag_delete` | deletes `_refs/tags/<tag>.json` | `Storage` (absent is Ok) | §4.5, UD042, UD044 | 1 CS DELETE | 4 |
| `tag_move` | overwrite of the tag file to `version` (size from memory or `table_versions`); also an output tag after a conflict moved its cycle's version (spec 5.44) | `Storage` | §4.5 "Other tags", C6, spec 5.44 | 1 PUT | 5 |
| `copy_to` | copies the table's prefix to `dest`, then opens it there | `Storage` | UD062, UA048, spec 5.66 | LIST + 1 copy per object | 6 |
| `set_head`, `forget_head`, `tag_version` | as documented | `Storage` | §5.3 step 6, spec 6.13a, 6.23 (`fail_orphans`) | 0 / 0 / 1 GET | 11 |
| `Placed`, `load_placement`, `store_of` | the placement map; the opening is `layout::open_placed` | `Storage` (lost root) | spec 5.66, `S/tables/handle/stores.rs:20-88` | as `open_placed` | 10 |

Sum 99 / 80 (+24%: placement of `store=`-moved tables, spec 5.66, kept from
`S/tables/handle/stores.rs`, which spec §13 gives no row, the opening itself counted in
`layout.rs`; `forget_head` 3, spec 6.13a).

---

## 8. `tables/schema.rs` (budget 310, from `S/tables/schema.rs` 391 and `S/tables/handle/retype.rs` 214)

```rust
pub const NO_VALUES: &str = "fg.none";                                       // S/tables/schema.rs:241
pub fn unify(a: &DataType, b: &DataType) -> Option<DataType>;                 // S/tables/schema.rs:15
pub fn adopt(a: &ArrayRef, to: &DataType) -> Option<ArrayRef>;               // :59, a cast that loses nothing
pub fn widened(stored: &DataType, new: &DataType) -> DataType;               // :102
/// changed (dedup D20; kept name and result, :134): the first column `unify_part(.., &[])`
/// refuses, as (column, a's type, b's type). Today's `unify_schemas` (:152) goes: no caller
/// in signatures-runtime.md or this file.
pub fn type_conflict(a: &Schema, b: &Schema) -> Option<(String, DataType, DataType)>;
pub fn cast_unified(col: &ArrayRef, to: &DataType) -> Result<ArrayRef>; // :181; refuses an int beyond 2^53 into Float64 and beyond Int64 (spec 5.12)
pub(crate) fn kind_of(f: &Field) -> String;                                  // :246, the `fg.*` value kind
/// :263-300: kind check by `check_kinds` (dedup D20), then `cast_unified` per column.
pub fn align_to_schema(batch: &RecordBatch, target: &SchemaRef) -> Result<RecordBatch>;
/// new: the `RecipeConflict` text for a column whose recipe output type does not unify
/// with the stored one ("column c stores T, the op returns U").
pub fn recipe_conflict(table: &str, column: &str, stored: &DataType, new: &DataType) -> fg_core::Error;
/// new: rule 6 of §4.2 "Types": for every column of `new` that holds values and is not
/// `fg.none`, `kind_of(new) == kind_of(stored)`; else `TypeConflict{table, column, detail}` whose
/// text names both kinds ("column c holds X values but the table stores Y values").
pub fn check_kinds(table: &str, stored: &Schema, new: &Schema) -> Result<()>;
/// new: spec 5.13-5.17 for one taken part: `head` (with the cycle's earlier parts) unified
/// with `part`, kinds by `check_kinds`. A part that is NULL in every row of a differing
/// column is no conflict (spec 5.17): the caller passes `null_columns`.
pub fn unify_part(table: &str, head: &Schema, part: &Schema, null_columns: &[String]) -> Result<Unified>;
/// new: what `unify_part` found.
pub struct Unified {
    pub schema: SchemaRef,          // head ∪ part, Arrow types, no field ids
    pub new_fields: Vec<Field>,     // new top-level columns and new struct children (new ids, Merge)
    pub widen: Vec<Field>,          // top-level columns whose type changes: one `Maintenance::Widen` each
}
/// Rewrites one data file with `columns` cast to `to` (GET the file's ranges, cast, PUT a
/// new file); returns its `FileRef` (§4.2 "Types").
pub async fn cast_file(store: &Store, file: &WireDataFile, to: &Schema) -> Result<WireDataFile>;
/// new: one all-null one-column file of `rows` rows for `Widen` on a fragment that lacks
/// the column, or for every fragment of an `fg.none` column (§4.2 "Types" rule 2).
pub async fn null_file(store: &Store, table: &str, field: &Field, rows: u64) -> Result<WireDataFile>;
// private
fn cast_struct(a: &StructArray, to: &Fields) -> Result<ArrayRef>;           // missing children as nulls
fn fits_f64(a: &dyn Array) -> bool;                                          // C8
```

`WireDataFile` is `fg_protocol::WireDataFile`.

| Item | What (in → out) | Errors | Rule | Requests | Lines |
|---|---|---|---|---|---|
| `unify`, `adopt`, `widened`, `type_conflict` | today's unification rules: ints widen to Int64, int ∪ float = Float64, struct fields union; `type_conflict` over `unify_part` | – | spec 5.12 | 0 | 100 |
| `cast_unified` | column → cast to the stored type | `TypeConflict` text for an int beyond 2^53 into Float64 or beyond Int64 | spec 5.12 | 0 | 45 |
| `kind_of`, `NO_VALUES`, `align_to_schema` | value kinds from `fg.*` metadata; batch aligned to a schema (kinds by `check_kinds`) | `TypeConflict` | spec 5.16 | 0 | 35 |
| `recipe_conflict` | builds the error | – | kept text | 0 | 6 |
| `check_kinds` | 5.16 over two schemas, the one kind check | `TypeConflict{table, column, detail}` | spec 5.16 | 0 | 15 |
| `unify_part`, `Unified` | 5.13-5.17 at take | `TypeConflict{table, column, detail}` naming both types | spec 5.13-5.17, R10-N3 | 0 | 35 |
| `cast_file` | GET the file's ranges, cast the columns of `to`, PUT a new file under `data/<uuid>.lance` | `Storage`, `TypeConflict` | §4.2 rule 2 and 3 | 1 GET (≤ 16 MiB, else 1 + ⌈S/16 MiB⌉) + 1 PUT (multipart above 16 MiB) | 30 |
| `null_file` | writes a null column of `rows` rows | `Storage` | §4.2 rule 2 | 1 PUT | 12 |
| private | struct casts, f64 fit | – | – | 0 | 15 |

Sum 293 / 310 (−5%; dedup D20 −25).

---

## 9. `tables/columns.rs` (budget 150, from 214)

```rust
pub const ID: &str = "_id"; pub const POS: &str = "_pos"; pub const JOB: &str = "_job";      // new: names
pub const PARENT: &str = "_parent"; pub const CALL: &str = "_call"; pub const CURSOR: &str = "_cursor";
pub const SOURCE: &str = "_source";
pub const KEY_COLUMN: &str = "__fg_key";                                      // S/tables/columns.rs:26
pub const ROWADDR_COLUMN: &str = "__fg_rowaddr";                              // :24
/// new: yields-table columns (`E/stages/yields.rs:14-16`, §4.2 "Yields tables").
pub const YIELD_ROW: &str = "__fg_row"; pub const YIELD_INDEX: &str = "__fg_index"; pub const YIELD_IDVAL: &str = "__fg_idval";
pub fn internal_key_column(column: &str) -> String;                           // :11, `__fg_key_<c>`
pub fn internal_recipe_column(column: &str) -> String;                        // :16, `__fg_recipe_<c>`
pub fn key_type() -> DataType;                                                // :30, FixedSizeBinary(16)
pub fn key_array<K: Into<StoredKey>, I: IntoIterator<Item = Option<K>>>(keys: I) -> ArrayRef; // :34
pub fn key_at(a: &dyn Array, i: usize) -> Option<StoredKey>;                  // :49
pub fn is_internal(name: &str) -> bool;                                       // :61, `__fg_*`
pub fn pos_type() -> DataType;                                                // :67, list<int64> (spec 3.35)
pub fn pos_values(cell: &dyn Array) -> Vec<i64>;                              // :72, changed: i64 (spec 3.35)
pub fn cursor_type() -> DataType;                                             // :81
pub fn declared_schema(op: &str, hex: &str) -> Result<Schema>;                // :97
pub fn of_schema(table: &str, hex: &str) -> Result<Schema>;                   // :105
/// The seven system columns with their types: today's six (`:129-138`) and `_source`
/// (Utf8, nullable; §4.2 "Columns").
pub fn system_fields() -> Vec<Field>;
pub fn pos_array<I: IntoIterator<Item = Vec<i64>>>(positions: I) -> ArrayRef;// :140, changed: i64
pub struct SystemColumns {                                                    // :156
    pub ids: Vec<String>, pub positions: Vec<Vec<i64>>, pub job: Option<String>,
    pub parents: Option<Vec<Option<String>>>, pub call: Option<String>,
    pub source: Option<String>,                                               // new: `_source` (UD041)
}
pub fn with_system_columns(sys: SystemColumns, user: &RecordBatch) -> Result<RecordBatch>; // :165
pub(crate) fn null_column(dt: &DataType, n: usize) -> ArrayRef;               // :196
/// new: the `_pos` range end P⁺ of a parent at P: P with its last element + 1 (R10-B2).
pub fn pos_after(p: &[i64]) -> Vec<i64>;
```

`StoredKey` is `fg_core::StoredKey`. Today's `HASH_COLUMN` (`__fg_hash`, `:21`) goes: its
only users are today's MergeInsert write paths (`S/tables/handle/cells.rs:290`,
`S/tables/handle/write.rs:643`), which spec 5.21 and 5.33 replace; spec 5.5 lists every
internal column and has no `__fg_hash`; `sync_literal` computes row hashes with
`read::row_hashes` (dedup D15).

| Item | What | Errors | Rule | Lines |
|---|---|---|---|---|
| names and consts | column names | – | §4.2 "Columns", §4.3 | 12 |
| key helpers (`internal_*`, `key_type`, `key_array`, `key_at`, `is_internal`) | `__fg_key_<c>`, `__fg_recipe_<c>`, `__fg_*` hidden from SQL | – | §4.2 | 35 |
| `pos_*`, `cursor_type`, `pos_after` | `_pos` as list<int64>, `_cursor` type | – | spec 3.35, R10-B2 | 30 |
| `declared_schema`, `of_schema` | schema of a declared op's table and a yields table | `Definition` for a bad hex | kept | 20 |
| `system_fields`, `SystemColumns`, `with_system_columns`, `null_column` | prefix system columns | `Storage` on a length mismatch | §4.2 | 45 |

Requests: none. Sum 142 / 150.

---

## 10. `tables/open.rs` (budget 200)

```rust
impl Tables {
    /// `BlockCache::know_size(manifest path, manifest_size)` first, `index_section` into the
    /// block cache, then `with_serialized_manifest`: no LIST, HEAD or GET (spec 3.36). Node
    /// and coordinator alike install `HeadsHandler` on their session. Test mode (host and
    /// runtime share one `Tables`, spec 3.36): `at.manifest` None means "use the shared head":
    /// the dataset is `self.heads[table].dataset` when its version is `at.version`.
    pub async fn open(&self, table: &str, at: &InputHead, body: &Body) -> Result<Dataset>;
    /// new (an `impl Tables` block in `tables/read.rs`, counted there): the rows of one committed fragment whose `_pos` is in `positions`, from its manifest
    /// entry row (`YieldPoint.fragment`, a serialized `DataFragment`): `to_data_file` per file,
    /// then the Lance file reader on those files with the table's schema, no manifest read
    /// (spec 7.17 committed yields). Errors: `NotFound` when the files are gone (`VersionGone`
    /// when the entry predates a compaction). Requests: 1-2 ranged GETs per file, 0 when
    /// block-cached. [~30]
    pub async fn read_fragment(&self, table: &str, entry: &[u8], positions: &[u64]) -> Result<RecordBatch>;
    pub async fn versions(&self, table: &str) -> Result<Vec<VersionInfo>>;
    /// new: restart (spec 6.33; dedup C17): the versions after `after` as catalog rows (seq
    /// 0: `CatalogTx::record_versions` assigns it), each with its records (`fg.calls`/
    /// `fg.covered`, or the `fg.records` sidecar) and all its transaction properties. One
    /// LIST of `_versions/` from `after`, then in one parallel step one ranged GET of each
    /// newer manifest's whole file (size from the LIST) and of the manifest at `after` (so
    /// `files.added`/`removed` of the first newer version is a diff too), then the sidecars.
    pub async fn versions_since(&self, table: &str, after: u64)
        -> Result<Vec<(VersionRow, Option<Records>, BTreeMap<String, String>)>>;
    /// new: a version of known manifest size (job refs, `head{at}` when the coordinator's
    /// pinned copy is missing, §3.3 `head`): `know_size`, then open; 1 ranged GET of the
    /// whole manifest, no HEAD (R7-B6). `VersionGone` only for a version absent from the
    /// table's version list; any other load error is `Error::Storage` with Lance's text
    /// (spec 5.65).
    pub async fn at(&self, table: &str, version: u64, manifest_size: u64) -> Result<Dataset>;
    /// new: coordinator: the `InputHead` of `head` for a lease or a `head` reply: the
    /// manifest filtered to `fragments` (None: all), built from `head.dataset.manifest()`
    /// with `pb::Manifest::from(&Manifest)` (lance-table `format/manifest.rs:1058`, no
    /// decode, dedup H13), zstd, as a body row; the index section bytes; inline `rows` when
    /// given (spec 3.31 `InputHead`, 6.35, 6.36). Test mode: `manifest` None (spec 3.36).
    pub fn input_head(&self, head: &Head, fragments: Option<&[u64]>, rows: Option<&RecordBatch>,
                      body: &mut BodyBuilder) -> Result<InputHead>;
    /// new: the `_fg/records/<version>.json` sidecar of a version (spec 5.49 `fg.records`).
    pub async fn read_records(&self, table: &str, path: &str) -> Result<Records>;
    /// new (spec 3.36, R7-N2, R9-N7): reader side; applies a delta by fragment id to
    /// `head.dataset.manifest()` (removed ids out, added or changed in, the index section
    /// replaced when present, `BlockCache::put_range` of it), encodes the result once and
    /// opens it with `with_serialized_manifest` (the one public way to hand Lance 13 a
    /// manifest without its `ObjectStore` and commit handler: `DatasetBuilder.manifest` is
    /// private, `lance-13.0.0/src/dataset/builder.rs:46`, `:295-296`). 0 requests. `Storage`
    /// when `delta.removed` names a fragment the head lacks or the head's version is not
    /// `version − 1` (the caller then asks `ControlPlane::head`). Not used in test mode,
    /// whose notices carry no delta (spec 3.36).
    pub async fn apply_delta(&self, head: &Head, version: u64, delta: &[u8]) -> Result<Head>;
    /// new (spec 5.62): in a process that got no `Committed` for `calls_recent` (test mode,
    /// not the job's owner): the pending records named by the head's `fg.pending_from`
    /// manifests (spec 5.50), as `calls_provider`'s `pending` rows; cached by `calls_recent`
    /// version. ≤ 32 GETs through `Pipe<StoreRead>` once per version, then 0.
    pub async fn pending_records(&self, calls_recent: &Head) -> Result<RecordBatch>;
}
/// new (spec 3.31: fg-store owns it; fg-protocol carries the bytes):
/// interfaces §2.2 `Committed.fragments`. A prost message wrapping Lance's protobufs.
#[derive(Clone, PartialEq, prost::Message)]
pub struct ManifestDelta {
    #[prost(uint64, repeated, tag = "1")] pub removed: Vec<u64>,
    #[prost(message, repeated, tag = "2")] pub fragments: Vec<lance_table::format::pb::DataFragment>,
    #[prost(uint64, tag = "3")] pub manifest_size: u64,
    #[prost(bytes = "vec", optional, tag = "4")] pub index_section: Option<Vec<u8>>,
}
/// new: coordinator side, after a commit: the zstd delta from `old` to `new`, both read from
/// `Head.dataset.manifest()` (no decode, dedup H13); None past 256 KiB (the node then asks
/// `head`, spec 3.31 `Committed`).
pub fn manifest_delta(old: &Head, new: &Head) -> Result<Option<Bytes>>;
/// new: one version as Lance lists it (gc, `fg.versions` fallback).
#[derive(Clone, Debug)]
pub struct VersionInfo { pub version: u64, pub manifest_size: u64 }
// private
fn filter_fragments(m: &lance_table::format::Manifest, keep: Option<&[u64]>) -> lance_table::format::pb::Manifest;
fn parse_records(props: &BTreeMap<String, String>) -> Result<Option<Records>>;
fn version_row(table: &str, prev: &Manifest, m: &Manifest, props: &BTreeMap<String, String>) -> Result<VersionRow>; // fg.kind, fg.jobs, files diff
```

`InputHead`, `Body`, `BodyBuilder` are `fg_protocol::{InputHead, Body, BodyBuilder}` (the
control body of spec 3.31; signatures-base §2.3 gives `BodyBuilder::push(impl Into<Bytes>) ->
BodyIdx` and `Body::get(BodyIdx) -> Result<&[u8]>`). `Records` is `crate::commit::Records`;
`VersionRow` is `crate::catalog::db::VersionRow`. Today's `VersionRead` goes (dedup C17).

| Item | What (in → out) | Errors | Rule | Requests | Lines |
|---|---|---|---|---|---|
| `open` | the lease's `InputHead` and body → `Dataset` at that version: `BlockCache::know_size`, `BlockCache::put_range(manifest path, manifest_size − len, index_section)`, `DatasetBuilder::with_serialized_manifest`; test mode: the shared head | `Storage`; `VersionGone` when the version's files are gone | spec 3.36, R7-N1, R7-N2 | 0 | 40 |
| `versions` | LIST of `_versions/` → (version, size), newest last | `Storage` | gc, `fg.versions` fallback | 1 LIST per 1,000 versions | 15 |
| `versions_since`, `version_row` | as documented | `Storage` | spec 6.33, risks-lance R11 | 1 LIST, then 1 GET per newer version + 1 for `after` (+1 GET per sidecar) in parallel through `Pipe<StoreRead>`: 2 CS steps | 50 |
| `at` | open of a known version | `VersionGone` only when the version is not in the version list, else `Storage` | spec 5.65, R7-B6 | 1 GET (0 when the manifest copy or block cache holds it) | 15 |
| `input_head` | as documented | `Storage` (encode) | spec 3.31, 3.36, 6.35 | 0 | 30 |
| `read_records` | GET + JSON parse | `Storage` | spec 5.49 | 1 GET | 10 |
| `VersionInfo` | type | – | – | – | 3 |
| `ManifestDelta`, `manifest_delta`, `apply_delta` | `Committed.fragments` both sides | `Storage` (decode; head not at `version − 1`) | spec 3.31, 3.36 | 0 | 40 |
| `pending_records` | `calls_recent` head → pending call rows | `Storage` | spec 5.50, 5.62 | ≤ 32 GETs once per version | 15 |
| private | filter, property parse | `Storage` | – | 0 | 15 |

Sum 233 / 200 (**+17%**: spec 3.31 `Committed.fragments` puts both sides of the
`ManifestDelta` here, 40 lines, and 5.62 `pending_records` 15; within the 20% band).

---

## 11. `tables/write.rs` (budget 460)

```rust
// tables/write.rs (node and coordinator). Files carry no Lance field ids (§4.2 "Field ids").
/// Columns in `out`'s stored order; each column cast to its stored type when the values
/// fit (`schema::cast_unified`); a column whose values need a wider type is written at
/// `unify(stored, batch)` and the part gets `Part.schema` (§4.2 "Types").
pub async fn write_fragment(store: &Store, table: &str, out: &Schema, rows: RecordBatch) -> Result<(FileRef, Option<SchemaRef>)>;
pub async fn write_cells(store: &Store, table: &str, out: &Schema, fragment: FragmentRef, op: &str,
                         cells: RecordBatch /* op columns + __fg_key_* + __fg_recipe_* */) -> Result<(FileRef, Option<SchemaRef>)>;
/// Coordinator only, at take (§5.3 step 2.3): the offsets of the rows `which` names in the
/// head plus the parts of lower seq taken earlier in the same cycle, never the deleting
/// part's own rows or later ones. For `Pos` it reads `_pos` and `_call` only of the head
/// fragments whose `_pos` bounds (§5.1) overlap [lo, hi) and of the earlier parts' files
/// (inline rows in memory; a node file by one ranged GET), block cache first. For `Ids`
/// (spec 5.20): `tail` holds the row addresses of committed id-tail rows (the caller's,
/// spec 6.7), every other id goes to `indexes::probe_ids(pages, head, ..)`; the addresses
/// give (fragment, offset) with no read. `pages` None (test mode): `probe_index` on the
/// head dataset.
pub async fn resolve_deletes(head: &Head, earlier: &[TakenPart], which: &DeleteRows,
                             pages: Option<&IdPages>, tail: &HashMap<String, u64>) -> Result<Vec<FragmentDeletes>>;
/// Rows to delete in one fragment, as offsets in the fragment's current post-image.
#[derive(Clone)]
pub struct FragmentDeletes { pub fragment: FragmentRef, pub offsets: Vec<u32> }
pub enum DeleteRows {
    Ids(StringArray),             // editable delete (coordinator)
    Pos(PosRange),                // a node's `PosRange` (§2.2): `drop_after` withdrawal or a 1→N parent's old children (R10-B2)
    Keys(FixedSizeBinaryArray),   // cache `__fg_key IN` (UD013, UD014)
    Source(String),               // a writer's rows by `_source` (UD041)
    Job(String),                  // a dropped job's rows (UD042, LJ036)
}
/// A part taken into the cycle being built, with its inline rows when it has them (spec §5).
pub struct TakenPart { pub part: Part, pub inline: Option<RecordBatch> }
/// The stored value of rows not yet done, read by `__fg_key_<c>` (spec 5.6 `merged_with_old`).
pub async fn merged_with_old(ds: &Dataset, fragment: u64, op_fields: &[String], cells: RecordBatch) -> Result<RecordBatch>;
/// Coordinator only (spec 5.21, 6.17). Checks every `_id` of an update or delete exists
/// through `__fg_id_idx` and names the missing ones (UD027, UD030, UA044); an append goes
/// through 5.18; reads unchanged columns for a partial update. Returns the edit's part and,
/// for an update or delete, the `DeleteRows::Ids` of the old rows: `Part.deletes` carries only
/// wire `PosRange`s, so the caller keeps it beside the part (signatures-runtime `EditWait`)
/// and passes it to `resolve_deletes` at take. The data file PUT runs before the cycle's
/// manifest PUT; no transaction file is written (spec 5.33).
pub async fn write_edit(head: &Head, store: &Store, edit: Edit, positions: Range<u64>) -> Result<(Part, Option<DeleteRows>)>;
pub enum Edit { Append(RecordBatch), Update(RecordBatch /* _id + columns */), Delete(Vec<String> /* _id */) }
/// `p.table(name, rows)` on a literal: the `_id` diff against the stored rows by
/// `read::row_hashes` (UD031, dedup D15); each part with its `DeleteRows::Ids` as
/// `write_edit`; None when equal. The caller moves `literal-<hash24>` to the new version and
/// deletes every other `literal-*` tag of the table after the commit (spec 5.44).
pub async fn sync_literal(head: &Head, rows: RecordBatch, hash: Key) -> Result<Option<Vec<(Part, Option<DeleteRows>)>>>;
/// new: `data/g<generation>-n<n>-<uuid>.lance` for `FragmentRef::Job`, `data/<uuid>.lance`
/// otherwise (§4.1); and its inverse for `Committer`'s job-ref map (§5.3 step 2.1).
pub fn data_file_name(fragment: &FragmentRef) -> String;
pub fn parse_job_file(path: &str) -> Option<(u64, u32)>;
/// new: coordinator, at build (spec 5.34): one deletion file for `fragment` holding the
/// union of its existing deletion vector (read with `Store::get_range` of its store path: a
/// `BlockCache` hit on the coordinator, spec 5.2) and `offsets`; PUT to `_deletions/`, and in
/// cluster mode kept with `BlockCache::keep(path, bytes)` (spec 5.2, dedup C19).
pub async fn write_deletions(store: &Store, table: &str, fragment: &lance_table::format::Fragment,
                             offsets: &[u32], keep: bool) -> Result<lance_table::format::DeletionFile>;
/// new (spec 3.31 "From both ways"; free functions, the orphan rule forbids `From` impls,
/// signatures-base `WireDataFile` doc): a Lance `DataFile` written by the lance-file writer →
/// the wire form, `fields` and `column_indices` left empty and the column names given
/// (spec 5.11: nodes send no field ids).
pub fn to_wire(d: &lance_table::format::DataFile, columns: Vec<String>) -> WireDataFile;
// The other direction is `commit.rs::to_data_file(f, schema)`: it needs the head schema to
// fill field ids by path (spec 5.11), so a `to_lance(w)` with no schema is not defined.
// private
fn file_columns(out: &Schema, batch: &Schema) -> Result<(Vec<String>, Option<SchemaRef>)>;  // stored order, widening
async fn write_file(store: &Store, path: &Path, batch: RecordBatch) -> Result<WireDataFile>;   // lance-file v2.2 writer
fn pos_bounds_of(batch: &RecordBatch) -> Option<(Vec<i64>, Vec<i64>)>;                       // `FileRef.pos`
async fn pos_and_call(store: &Store, file: &WireDataFile) -> Result<RecordBatch>;            // ranged GET of two columns
```

`Part`, `FileRef`, `FragmentRef`, `PosRange`, `WireDataFile` are `fg_protocol::*`; `Key` is
`fg_core::Key`; `IdPages` is `crate::disk::IdPages`.

| Item | What (in → out) | Errors | Rule | Requests | Lines |
|---|---|---|---|---|---|
| `write_fragment` | base rows (system + arrived columns) → one file named by `data_file_name`, its `FileRef{files, rows, fragment, pos}` and the `Part.schema` when a column widened or is new | `TypeConflict{table, column, detail}` from `check_kinds` against `out` before any write (rule 6); C8 refusals; `Storage` | §4.2 "Base files", "Field ids", "Types" rules 1, 6 | 1 PUT (multipart over 16 MiB through `Pipe<StorePut>`) | 45 |
| `write_cells` | one (fragment, op) file: op columns + key and recipe columns, sorted as the fragment | as above | §4.2 "Data files" 2, "When an op file is written", W | 1 PUT | 30 |
| `resolve_deletes` | as documented. `Ids`: the row address of each id from the id tail, else `indexes::probe_ids` (pinned id pages, spec 5.2), fragment = address >> 32, offset = address & 0xFFFF_FFFF; no take, no store read (spec 5.20); `Pos`: fragments whose bounds lie inside [lo, hi) with no `call` are deleted whole with no read, overlapping ones read `_pos` (+`_call`); `Keys`: `__fg_key_idx` probe (`OpCache::probe` code); `Source`/`Job`: `_source`/`_job` of every head fragment | `Storage`; `NotFound` naming missing `_id`s for `Ids` (UD027) | §5.3 step 2.3, R10-B1, R10-B2, FRI 14, FRI 33 | `Ids`: 0 (pinned pages; a page not on disk +1 CS, spec 5.2); `Pos`, `Keys`, `Source`, `Job`: 0 warm, else +1 CS step: 1 ranged GET per fragment not in the block cache, in parallel | 95 |
| `FragmentDeletes`, `DeleteRows`, `TakenPart` | types | – | spec §5 | – | 15 |
| `merged_with_old` | fragment id, op fields, new cells → cells with stored values for rows not done (by `__fg_key_<c>`) | `Storage` | s4 §5, §4.2 "When an op file is written" | 1 ranged GET of the old op file's columns (block cache first) | 30 |
| `write_edit` | head, edit, `_pos` range → the edit's part: Append (base file, `_pos` from `positions`); Update (new rows file with the stored `_id`/`_pos`, reading unchanged columns for a partial update) + `Some(Ids)`; Delete (no file, `Some(Ids)`) | `NotFound` naming missing `_id`s (UD027, UD030, UA044); `TypeConflict` (rule 6); `DuplicateId` is the coordinator's check (§5.2 step 3) | §4.2 "Editable tables", §9.2, K-UPDATE | append 1 PUT; update 1 PUT (+1 GET for a partial update); delete 0 (the deletion file is written at build) | 70 |
| `Edit` | type | – | §2.3 | – | 3 |
| `sync_literal` | literal rows → the parts of the `_id` diff (append/update/delete), None when equal; the caller moves `literal-<hash24>` and deletes the other `literal-*` tags after the commit | `Storage` | UD031, spec 5.44, dedup D15 | 1 scan of the stored rows (block cache first) | 35 |
| `data_file_name`, `parse_job_file` | naming | – | §4.1, §5.3 step 2.1 | 0 | 15 |
| `write_deletions` | as documented | `Storage` | §5.3 step 2.3, §4.1 "Coordinator disk" `deletions/` | 1 PUT (existing vector from disk: 0; off a cold disk +1 GET) | 30 |
| `to_wire` | Lance `DataFile` → `WireDataFile` | – | spec 3.31, 5.11 | 0 | 8 |
| private | `file_columns`, `write_file`, `pos_bounds_of`, `pos_and_call` | `Storage`, `TypeConflict` | – | `pos_and_call`: 1 ranged GET | 75 |

Sum 451 / 460.

---

## 12. `tables/read.rs` (budget 250, from `handle/read.rs`, `order.rs`, `diff.rs`, `changes.rs`)

```rust
pub fn scan(ds: &Dataset, columns: &[String], filter: Option<&str>, order: Order) -> Result<SendableRecordBatchStream>;
pub enum Order { Any, Pos }
/// `cache::store::probe_index(ds, ID_INDEX, "_id", ids, unindexed, None)` then a take of
/// `columns` at the hit addresses (dedup D18).
pub async fn by_ids(ds: &Dataset, ids: &StringArray, columns: &[String]) -> Result<RecordBatch>;
/// Committed rows with these `_id`s: (row address, `_pos`, `_job`, `_parent`): the same
/// `probe_index` then a take of those three columns (kept result,
/// `S/tables/handle/read.rs:332-358`; dedup D18). The id tail is the caller's (spec 6.7).
pub async fn existing_rows(ds: &Dataset, ids: &[&str]) -> Result<HashMap<String, (u64, Origin)>>;
pub async fn changed_ids(old: &Dataset, new: &Dataset) -> Result<Changes>; // lookup-join re-join (design §4 table)
/// new: what `existing_rows` returns per row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Origin { pub pos: Vec<i64>, pub job: Option<String>, pub parent: Option<String> }
/// new: `changed_ids`' result. `_pos` is part of the row hash, so a moved row is changed.
/// Reads only fragments whose manifest entry differs, ≤ `DIFF_ROWS` (`_id`, hash) pairs per
/// version at once, ≤ 4 passes; past that `TooMany`, and the caller recomputes the view or
/// re-reads the followed table (spec 5.64).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Changes { Rows { changed: Vec<String>, deleted: Vec<String> }, TooMany }
pub const DIFF_ROWS: usize = 1 << 18;                                        // S/tables/diff.rs:45
/// new: restart id tail (§5.6 step 4): `_id`, `_pos`, `_job`, `_parent` and the row address
/// of the given fragments (those no `__fg_id_idx` segment covers).
pub async fn id_rows(ds: &Dataset, fragments: &[u64]) -> Result<RecordBatch>;
/// new: first and last `_pos` of each fragment (§5.1 "Fragment `_pos` bounds" refill, after
/// a restart or for an outside writer's fragment).
pub async fn pos_bounds(ds: &Dataset, fragments: &[u64]) -> Result<Vec<(u64, Vec<i64>, Vec<i64>)>>;
pub fn sorted_by_pos(b: &RecordBatch) -> bool;                               // S/tables/order.rs:632
pub fn sort_by_pos(b: RecordBatch) -> Result<RecordBatch>;                   // :643
// private
fn pos_merge(streams: Vec<SendableRecordBatchStream>) -> SendableRecordBatchStream; // `Order::Pos` over fragment chains (order.rs `merge`)
/// `cache::keys::hash_row_values` over the user columns + `_pos` (dedup D15); also used by
/// `write::sync_literal`.
pub(crate) fn row_hashes(b: &RecordBatch) -> Vec<Key>;
```

| Item | What (in → out) | Errors | Rule | Requests (NS on a node, CS on the coordinator) | Lines |
|---|---|---|---|---|---|
| `scan`, `Order` | columns, SQL filter, order → stream; `Pos` merges fragment chains by `_pos` (fragments of a run are adjacent, §4.2 "Table order") | `Sql` for a bad filter, `Storage` | tables.md "Order", §4.2 | ranged GETs ≤ 16 MiB through `Pipe<StoreRead>`, block cache first | 55 |
| `by_ids` | `_id`s → their rows (`probe_index` + take) | `Storage` | kept, dedup D18 | index page (disk) + 1 GET per fragment with hits | 10 |
| `existing_rows`, `Origin` | as documented; `probe_index` keeps only hits whose fragment is in the head (spec 5.26) | `Storage` | spec 6.7, dedup D18 | 0 warm, else 1 ranged GET per fragment with hits, parallel | 25 |
| `changed_ids`, `Changes`, `DIFF_ROWS` | `_id` + row hash per version over the differing fragments, merged; `TooMany` past 262,144 pairs in 4 passes (memory ≤ 2 × 262,144 × 40 B ≈ 21 MB) | `Storage` | spec 5.64 | 1 GET per changed fragment of each version, per pass | 50 |
| `id_rows` | as documented | `Storage` | spec 6.33 (id tail) | 1 ranged GET per fragment, parallel | 15 |
| `pos_bounds` | as documented | `Storage` | spec 6.1 | 1 ranged GET per fragment (two `_pos` rows each), parallel | 20 |
| `sorted_by_pos`, `sort_by_pos` | kept | `Storage` | – | 0 | 20 |
| private | merge; `row_hashes` over `hash_row_values` | – | dedup D15 | 0 | 25 |

Sum 220 / 250 (−12%; dedup D15, D18).

---

## 13. `tables/compact.rs` (budget 245)

```rust
/// Compaction and op-file merge of §4.2 "Compaction": plans groups from the held head over
/// fragments no lease holds and every running writer has covered (`open`), reads them and
/// PUTs the new files outside the table's commit slot, and returns the groups. They are
/// queued as `Publisher::submit_rewrites` and ride the table's next `Update` cycle; a group
/// no cycle took within `commit_interval` of being ready starts a cycle of groups alone, a
/// `CommitBatch` with only `rewrites` and `kind: VersionKind::Compact` (spec 5.23, 6.10 (e)).
/// Coverage moves by `Coverage::carry` when that cycle commits (UD024).
pub async fn compact(tables: &Tables, table: &str, open: &BTreeSet<u64>) -> Result<Vec<RewriteGroup>>;
/// new: rule 1 (d) of spec 5.25: the same, also merging every small fragment into target-row
/// fragments plus one remainder, once the producers' leases of the table ended.
pub async fn compact_final(tables: &Tables, table: &str, open: &BTreeSet<u64>) -> Result<Vec<RewriteGroup>>;
/// new: rule 4 in a gc run: a group for every closed fragment with a deleted row (between
/// gc runs `compact` takes only fragments at least half deleted).
pub async fn compact_gc(tables: &Tables, table: &str, open: &BTreeSet<u64>) -> Result<Vec<RewriteGroup>>;
pub const FRAGMENT_ROWS: u64 = 1 << 21;   // default target; 1 << 22 past 200 KB of head manifest (§4.2)
pub const BLOCK_ROWS: u64 = 1 << 16;      // coverage-digest unit (§4.2)
/// new: the table's target: `FRAGMENT_ROWS`, doubled once the entries of fragments of at
/// least the target pass 200 KB of `Head.manifest` (measured; §4.2 "Manifest bound").
pub fn target_rows(head: &Head) -> u64;
/// new: class k ≥ 1 holds [target / 8^k, target / 8^(k−1)) rows; 0 for ≥ target.
pub fn size_class(rows: u64, target: u64) -> u32;
/// new: the clamp of §4.2 "Fragments": clamp(rows / (4 × nodes), 65,536, target); the
/// target when `rows` is unknown (sources, `follow=True`).
pub fn fragment_rows(planned_rows: Option<u64>, nodes: u32, target: u64) -> u64;
// private
enum Rules { Running, Final, Gc }
struct Planned { old: Vec<lance_table::format::Fragment>, out_rows: Vec<u64>, merge_op_files: bool }
fn plan(head: &Head, kind: TableKind, open: &BTreeSet<u64>, rules: Rules) -> Vec<Planned>; // runs adjacent in `_pos` order for ordered kinds
fn runs(head: &Head, open: &BTreeSet<u64>) -> Vec<Vec<lance_table::format::Fragment>>;   // tables.md "Compaction" cut rule
/// read live rows, write `_pos`-ordered files (`order::Permuted`); also `Maintenance::Restore`
/// (spec 6.41: a fragment of v with a deletion file is rewritten alone first).
pub(crate) async fn rewrite(store: &Store, table: &str, p: Planned) -> Result<RewriteGroup>;
```

`RewriteGroup`, `ReadFragment` are `crate::commit::*`.

| Item | What (in → out) | Errors | Rule | Requests | Lines |
|---|---|---|---|---|---|
| `compact` | rules 1 (a)(b), 2, 4 (≥ half deleted) over closed fragments → groups with their new files PUT and `ReadFragment`s recorded | `Storage` | §4.2 "Compaction" rules 1-2, 4; R8-B1, R10-B1, R10-N2, R10-N4 | per group: 1 ranged GET per old data file + 1 PUT per new file, off the commit slot | 30 |
| `compact_final` | adds rule 1 (d), the remainder merge into the smaller full neighbour | `Storage` | rule 1 (d) | as above | 10 |
| `compact_gc` | rule 4 for every fragment with a deleted row; a fully deleted fragment → a group with `new` empty | `Storage` | rule 4, cache.md "Per table" 3 | its GETs + 1 PUT per data file; 0 when fully deleted | 10 |
| consts, `target_rows`, `size_class`, `fragment_rows` | sizing | – | §4.2 "Fragments", "Manifest bound" | 0 | 25 |
| `plan`, `runs`, `Rules`, `Planned` | group planning: classes by 8, runs adjacent in `_pos` order (ordered kinds), any small fragments for caches and `blobs.lance`, op-file merge above 4 files | – | §4.2 rules 1-4, "Table order" | 0 | 105 |
| `rewrite` | reads the old fragments' live rows (deletion vectors applied) in `_pos` order and writes target-row files keeping base + op columns in one file per new fragment | `Storage` | rule 2, `order::Permuted` | as `compact` | 60 |

Sum 240 / 245.

---

## 14. `tables/indexes.rs` (budget 265, from 805)

```rust
pub const ID_INDEX: &str = "__fg_id_idx";                                    // S/tables/indexes.rs:26
pub const ID_INDEX_MIN_ROWS: u64 = 50_000;                                   // :28
pub const ZONE_ROWS: u64 = FRAGMENT_ROWS;                                    // :39
/// new: delta threshold (spec 5.28, 5.31). Not today's `UNINDEXED_ROWS`, which spec §5 deletes.
pub const DELTA_ROWS: u64 = 65_536;
pub const MAX_SEGMENTS: usize = 8;                                           // new: `merge(k)` tiers (risks-lance R14)
const BTREE_PREFIX: &str = "__fg_btree_";                                    // :35
const ZONE_PREFIX: &str = "__fg_zone_";                                      // :36
/// `__fg_id_idx`: created once a table has 50k rows; then a delta after every cycle that
/// added rows with ids by value or rewrote fragments of a table with ids by value, and for
/// other tables when ≥ 65,536 rows are unindexed (§4.2 "Indexes"). A delta reads the `_id`
/// column of the fragments it covers and also writes the segment's membership filter
/// (`IdFilter`, PUT to `_fg/idbloom/<segment uuid>.bin` beside the index files, R7-B5).
pub async fn index_ids(tables: &Tables, table: &str) -> Result<Option<CommitBatch>>;
/// A blocked Bloom filter over one `__fg_id_idx` segment's ids: 10 bits per id, 7 hashes
/// in one 512-bit block chosen by the id's xxh3 (false-positive rate ≈ 1%).
pub struct IdFilter { segment: String, blocks: Bytes }
impl IdFilter {
    pub fn build(segment: &str, ids: &StringArray) -> IdFilter;
    pub fn may_contain(&self, id: &str) -> bool;
    pub fn segment(&self) -> &str;                                           // new
    pub fn to_bytes(&self) -> Bytes;                                         // new: the `.bin` object
    pub fn from_bytes(segment: &str, bytes: Bytes) -> Result<IdFilter>;      // new
}
pub async fn index_column(tables: &Tables, table: &str, column: &str, kind: IndexKind) -> Result<CommitBatch>;
pub async fn drop_index(tables: &Tables, table: &str, column: &str) -> Result<CommitBatch>; // `index=` without the column (UA049)
/// Defined in fg-protocol (`RunRequest.index` needs them; signatures-base `IndexSpec` doc);
/// re-exported here where §2.3 lists them.
pub use fg_protocol::{IndexKind, IndexSpec};
pub fn is_scalar(field: &Field) -> bool;                                     // :43
pub fn check_index_columns(table: &str, schema: &Schema, columns: &[String]) -> Result<()>; // :117
pub(crate) fn ours(name: &str) -> bool;                                      // :101
/// new: zone-map upkeep (R8-N9): a `CreateIndex` delta per column whose unindexed rows
/// reached `ZONE_ROWS`, and a tier merge when a column's index has more than
/// `MAX_SEGMENTS` segments.
pub async fn upkeep(tables: &Tables, table: &str, specs: &[IndexSpec]) -> Result<Vec<CommitBatch>>;
/// new: spec 6.7: per id, the row address of its live hit (fragment in the head), or None.
/// The id tail is the caller's; this drops ids every segment's `IdFilter` refuses, then calls
/// `cache::store::probe_index(&head.dataset, ID_INDEX, "_id", rest, unindexed, Some(pages))`
/// (all ids in one probe, segments in parallel; dedup D18).
pub async fn probe_ids(pages: &IdPages, head: &Head, ids: &[&str]) -> Result<Vec<Option<u64>>>;
// private
async fn delta(ds: &Dataset, index: &str, column: &str) -> Result<IndexDelta>;   // `OptimizeOptions::append()`, Some(0)
async fn merge_tier(ds: &Dataset, index: &str) -> Result<Option<IndexDelta>>;
fn hashes(id: &str) -> (usize, [u16; 7]);                                    // xxh3 → block, bit positions
```

| Item | What (in → out) | Errors | Rule | Requests | Lines |
|---|---|---|---|---|---|
| consts | thresholds, names | – | §4.2 "Indexes", §4.3 | – | 10 |
| `index_ids` | the table → a `Maintenance::CreateIndex` batch for a new `__fg_id_idx` or a delta, None when nothing is due | `Storage` | §4.2 "Indexes", R7-B5 | `_id` reads: block cache, else 1 ranged GET per file; index files PUT + 1 PUT of the filter; then the commit (1 manifest) | 45 |
| `IdFilter` + 5 methods | as documented | `Storage` from `from_bytes` on a short object | R7-B5, R8-N10 | 0 | 45 |
| `index_column` | full `__fg_btree_<c>` or `__fg_zone_<c>` build | `Definition` for a non-scalar column | UA049, §4.2 rule 4 (rebuild after `Widen`) | 1 scan of the column + index PUTs | 25 |
| `drop_index` | a `Maintenance::DropIndex` batch | `NotFound` | UA049 | 0 (commit: 1 manifest) | 8 |
| `IndexKind`, `IndexSpec` | re-export from fg-protocol | – | spec §5 types, signatures-base `IndexSpec` | – | 3 |
| `is_scalar`, `check_index_columns`, `ours` | kept | `Definition` naming a bad `index=` column | kept | 0 | 30 |
| `upkeep` | zone deltas and tier merges | `Storage` | R8-N9, R14 | per delta: the column's unindexed fragments read + PUTs | 30 |
| `probe_ids` | as documented | `Storage` | spec 6.7, dedup D18 | 0 while pages are on disk; +1 CS per uncached page | 15 |
| private | `delta`, `merge_tier`, `hashes` | `Storage` | R14 | as callers | 30 |

`CommitBatch`, `IndexDelta` are `crate::commit::*`; `IdPages` is `crate::disk::IdPages`. Every
batch here is `CommitBatch::maintenance(table, Maintenance::CreateIndex | DropIndex)`, kind
`Index` (spec §5 `VersionKind`).
Sum 241 / 265 (−9%; dedup D18).

---

## 15. `tables/sizes.rs` (budget 250, from `S/tables/sizes.rs` 321)

The data node's `sizes`, `storage`, `sample` requests (§3.3 "Client → data node", kept) and
`fg ui`. Kept signatures on `Tables` (`S/tables/sizes.rs:43-244`); cached by version (memory
note `ui-scale`).

```rust
pub const BLOB_SAMPLE: usize = 256;                                           // :17
pub const ROW_SAMPLE: usize = 200;                                            // :20
#[derive(Clone, Debug, Serialize)]
pub struct DiskBytes { pub version: u64, pub rows: u64, pub bytes: u64, pub columns: Vec<(String, u64)> } // :24
#[derive(Clone, Debug, Serialize)]
pub struct BlobBytes { pub rows: u64, pub sampled: u64, pub columns: Vec<(String, u64)> }       // :33
impl Tables {
    pub async fn sizes(&self, names: &[String]) -> Result<serde_json::Value>;   // :43
    pub async fn storage(&self) -> Result<serde_json::Value>;                   // :80
    pub async fn datasets(&self) -> Result<Vec<String>>;                        // :119
    pub async fn bytes_of_all_versions(&self, name: &str) -> Result<u64>;       // :137
    pub async fn disk_bytes(&self, table: &str) -> Result<Option<DiskBytes>>;   // :149
    pub async fn blob_bytes(&self, table: &str) -> Result<Option<BlobBytes>>;   // :181, sizes from `blobs.lance` `len`, not packs
    pub async fn sample(&self, table: &str, columns: Option<Vec<String>>) -> Result<serde_json::Value>; // :244
}
// private
struct SizeCache { by_version: Mutex<HashMap<(String, u64), serde_json::Value>> }   // ui-scale: no O(rows) per refresh
```

| Item | What | Errors | Rule | Requests | Lines |
|---|---|---|---|---|---|
| consts, `DiskBytes`, `BlobBytes` | types | – | kept | – | 20 |
| `sizes`, `disk_bytes` | from manifest metadata (`file_size_bytes`, `physical_rows`), cached by version | `Storage` | ui-scale | 0 (the head manifest) | 60 |
| `storage`, `datasets`, `bytes_of_all_versions` | totals per dataset | `Storage` | kept | 1 LIST per dataset | 60 |
| `blob_bytes` | sampled blob sizes from `blobs.lance` rows | `Storage` | §4.4 rows | `locate` of ≤ 256 hashes | 40 |
| `sample` | ≤ 200 rows, internal columns hidden | `Storage` | kept | ranged GETs of one fragment | 40 |
| `SizeCache` | by-version cache | – | ui-scale | 0 | 15 |

Sum 235 / 250.

---

## 16. `tables/refs.rs` (budget 300, from `S/tables/refs.rs` 452)

Stored views as position references (design §8). Kept items (`S/tables/refs.rs:22-247`).

```rust
pub const REF_TABLE: &str = "fg.ref.table";                                   // :22
pub const REF_VERSION: &str = "fg.ref.version";                               // :23
pub const REF_COLUMNS: &str = "fg.ref.columns";                               // :25
pub const REF_JOB: &str = "fg.ref.job";                                       // :27
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefTarget { pub table: String, pub version: u64, pub columns: Vec<(String, String)>, pub job: String } // :36
impl RefTarget {
    pub fn of(ds: &Dataset) -> Option<RefTarget>;                             // :45, from schema metadata
    pub fn schema(&self, input: &Dataset) -> Result<SchemaRef>;               // :68
}
pub fn ref_tag(view: &str, view_version: u64) -> String;                      // :86, `fgref.<hex>.<ver>`
pub fn parse_ref_tag(tag: &str) -> Option<(String, u64)>;                     // :92
pub struct RunBuilder { input: Dataset, fragment: Option<(u64, Vec<u32>)>, runs: Vec<(u64, u64, u64)>, rows: u64 } // :103
impl RunBuilder {
    pub fn new(input: Dataset) -> RunBuilder;                                 // :112
    pub async fn push(&mut self, addr: u64) -> Result<()>;                    // :121, row address → runs
    pub fn rows(&self) -> u64;                                                // :144
    pub fn runs(&self) -> usize;                                              // :148
    pub fn finish(self) -> Result<RecordBatch>;                               // :153, the ref rows
}
/// changed: the view's reference rows as one base file (node) for the view's publish:
/// `write_fragment(store, view, &target.schema-with-ref-metadata, runs)` (dedup D16); today's
/// direct commit (`Tables::write_refs`, `:171`) goes (only the coordinator commits).
pub async fn write_refs(store: &Store, view: &str, runs: RecordBatch, target: &RefTarget) -> Result<(FileRef, Option<SchemaRef>)>;
/// changed: `CommitBatch::maintenance(view, Maintenance::Overwrite(schema))`, kind `Drop`
/// (today `Tables::overwrite` committed it, `:191`); the coordinator queues it.
pub fn overwrite(view: &str, schema: SchemaRef) -> CommitBatch;
pub fn read_refs(refs: Dataset, input: Dataset, target: RefTarget, columns: Option<Vec<String>>)
    -> Result<(SchemaRef, impl Stream<Item = Result<RecordBatch>> + Send + 'static)>;   // :247, kept
```

| Item | What | Errors | Rule | Requests | Lines |
|---|---|---|---|---|---|
| consts, `RefTarget` | ref metadata on the view's schema | `Storage` on bad metadata | design §8 | 0 | 50 |
| `ref_tag`, `parse_ref_tag` | `fgref.<hex>.<ver>` tags (moved by `Tables::tag_move`) | – | §4.5 "Other tags" | 0 | 15 |
| `RunBuilder` | row addresses → (start, len) runs | `Storage` | design §8 | 0 | 70 |
| `write_refs` | ref rows → one file + `FileRef` through `write_fragment` | `Storage` | publish instead of a commit, dedup D16 | 1 PUT | 5 |
| `overwrite` | the batch | – | UD040, spec 5.56 | 0 | 5 |
| `read_refs` | runs → the referenced rows, by `take` in runs | `VersionGone` when the input version is gone, `Storage` | design §8 | ranged GETs of the input's runs | 100 |

Sum 245 / 300 (−18%; dedup D16).

---

## 17. `refs.rs` (budget 53, reused: `S/refs.rs` copied unchanged)

```rust
pub fn is_blob(f: &Field) -> bool;                                            // :8, `fg.blob` = "1"
pub fn blob_hashes(a: &ArrayRef, f: &Field, out: &mut Vec<Key>);              // :13, at any depth
pub fn has_blob_fields(f: &Field) -> bool;                                    // :39
pub fn batch_blobs(b: &RecordBatch, out: &mut Vec<Key>);                      // :48
```

| Item | What | Rule | Requests | Lines |
|---|---|---|---|---|
| all four | blob hashes inside Arrow values | §7.1 | 0 | 53 |

Sum 53 / 53.

---

## 18. `commit.rs` (budget 430)

```rust
// commit.rs: Lance side of the group commit (coordinator only)
/// Everything one cycle commits to one table. It is always exactly one Lance transaction,
/// so one version (spec 5.33): `maintenance` set → that transaction alone; else `new_fields`
/// non-empty → one Lance `Merge` of the whole cycle (`preserves_nullability` = true); else
/// one Lance `Update` (a groups-only `Compact` cycle included, spec 5.23).
pub struct CommitBatch {
    pub table: String,
    pub kind: VersionKind,                      // `fg.kind` (spec 5.49), the `table_versions.kind`
    pub jobs: Vec<String>,                      // jobs whose parts the cycle took, in take order (`fg.jobs`; [] for other kinds)
    /// jobs whose output tag rides this manifest: this cycle is their last on the table
    /// (spec 5.44); `commit` PUTs `_refs/tags/<job>.json` for each, in parallel with the
    /// manifest, naming head + 1; after a conflict rebuild it overwrites them for the version
    /// that committed; on a failed cycle it deletes them, before returning (spec 5.44, 6.13a).
    pub tags: Vec<String>,
    pub appends: Vec<FileRef>,                  // new fragments, all their files
    pub op_files: Vec<FileRef>,                 // op files of fragments, resolved to Lance ids at build
    pub rewrites: Vec<RewriteGroup>,            // ride an `Update` only, never a `Merge`
    pub deletes: Vec<FragmentDeletes>,          // merged after the appends (a `drop_after` may name them)
    pub updates: Vec<UpdatePart>,               // editable updates, re-appends, upserts, 1→N refresh
    pub new_fields: Vec<Field>,                 // fields the head lacks (first cells of a new column, a struct's new child)
    pub maintenance: Option<Maintenance>,
    /// set by the caller: `fg.ranges`, `fg.codes`, `fg.pending_from` (spec 5.49). `Committer`
    /// adds `fg.kind`, `fg.jobs` and `fg.calls`/`fg.covered` or `fg.records` from `records`.
    pub properties: BTreeMap<String, String>,
    /// the one copy of this commit's call records and coverage rows (spec 5.50: the property,
    /// the catalog transaction and the pending records all come from it)
    pub records: Records,
}
impl CommitBatch {
    /// new: an empty batch of `table` with this kind and these jobs.
    pub fn new(table: &str, kind: VersionKind, jobs: Vec<String>) -> CommitBatch;
    /// new: a batch holding only `m`, `jobs` empty, its kind from `m` (spec §5 `VersionKind`):
    /// AddColumns → Declare, Widen → Widen, Records → Records, CreateIndex | DropIndex → Index,
    /// Overwrite → Drop, DropColumns → Gc, Restore → Restore, Move → Move.
    pub fn maintenance(table: &str, m: Maintenance) -> CommitBatch;
    /// new: true when the batch commits no data file (one step, one request, spec 5.33).
    pub fn has_data(&self) -> bool;
}
pub struct UpdatePart { pub deletes: Vec<FragmentDeletes>, pub appends: Vec<FileRef> }
#[derive(Clone, Default, Serialize, Deserialize)]                          // new: derives (sidecar JSON)
pub struct Records { pub calls: Vec<CallRecord>, pub covered: Vec<Covered> }
/// Coordinator-made commits (spec §5); all go through the same per-table queue.
pub enum Maintenance {
    AddColumns(Vec<Field>),                      // a `Merge` with no files: `declare` of typed columns
    Widen(Widen),                                // one column to a wider type (spec 5.14): one `Merge`
    /// `calls_recent`: an `Append` of no fragments; the records are `batch.records.calls`
    /// (in `fg.calls`), the only copy (spec 5.50).
    Records,
    CreateIndex(IndexDelta),                     // __fg_id_idx, hash_idx, btree, zone, cache deltas (spec 5.28, 5.31)
    DropIndex(String),                           // a column left out of `index=` (spec 5.28)
    DropColumns(Vec<String>),                    // `del t[col]` once unused (gc, UD049)
    Overwrite(SchemaRef),                        // `p.drop(table)`: empty latest version (spec 5.56)
    /// spec 6.41: one Lance `Overwrite` naming version v's existing data files (op files
    /// included, `_job` kept, no copy); fragment ids renumbered from `max_fragment_id` + 1
    /// (`lance-table-13.0.0 src/transaction/manifest_build.rs:691-698`). A v fragment with a
    /// deletion file (Overwrite refuses it, `validate.rs:101-114`) is first rewritten without
    /// its deleted rows by `compact::rewrite` and the new file goes in. Overwrite drops every
    /// index (`manifest_build.rs:1038`); the caller then queues the table's indexes (spec
    /// 5.28) as `CreateIndex`.
    /// v comes from the view's `Succeeded` call row, whose `cursor` is `{"version": v}`
    /// (spec 6.41; `Catalog::cursor_versions`).
    Restore(u64),
    /// spec 5.66: `store=` move as a queue item, so no commit of the table interleaves: the
    /// Committer runs `Tables::copy_to(table, dest)` and `Blobs::copy_into` in the table's
    /// queue; no Lance transaction is committed; the returned version is the copied head's at
    /// the new root, which the `move` row of `table_versions` and the `Committed` notice name.
    /// The refusal while a job writes the table ("table <t> is being written by job <j>;
    /// cancel it or wait") is the coordinator's check before queueing it.
    Move(Arc<Store>),
}
pub struct RewriteGroup { pub old: Vec<ReadFragment>, pub new: Vec<FileRef> }
#[derive(Clone, PartialEq, Eq)]                                             // new: derives (the take check compares)
pub struct ReadFragment { pub id: u64, pub deletion_file: Option<u64>, pub files: Vec<String> }
pub struct Widen { pub column: String, pub to: arrow_schema::Field, pub files: Vec<(u64 /* fragment */, WireDataFile)> }
pub struct IndexDelta { pub index: String, pub segment: String, pub files: Vec<String>, pub fragments: Vec<u64> }
pub struct Committer {
    tables: Arc<Tables>,
    /// new: cluster only: deletion files and job-ref manifest copies are kept with
    /// `BlockCache::keep` (spec 5.2, dedup C19); false in test mode, where none exist (R4-N14).
    keep: bool,
}
impl Committer {
    pub fn new(tables: Arc<Tables>) -> Self;
    /// new: cluster coordinator: sets `keep`.
    pub fn keeping(self) -> Self;
    /// Builds the one transaction of `batch` on the head and commits it (spec 5.11, 5.33:
    /// fields/column_indices filled by `data_file_columns`, new fragment ids from
    /// max(`max_fragment_id`) + 1, `Job{g, n}` refs from base-file names or this cycle's
    /// appends, `HeadsHandler` awaits `writes` before the manifest PUT, no transaction
    /// file). Called directly by the coordinator's `run_cycle`, one cycle per table in
    /// flight (spec 3 "Links": no commit pipe); its data-step GETs and PUTs go through the
    /// store pipes, the manifest PUT through Lance on the raw client. Errors are sorted by
    /// `fail_kind` (spec 6.13a): conflict → re-read the head once and build again; transient
    /// → `commit_once` again with the same `Transaction` under `Retry::run(Retry::STORE, ..)`;
    /// fatal or past the deadline → delete the batch's output tags, `Tables::forget_head`, and
    /// return the error. Returns the version.
    pub async fn commit(&self, batch: CommitBatch, writes: Vec<JoinHandle<Result<()>>>) -> Result<u64>;
    /// new: (generation, n) → Lance id from the head's base-file names (spec 6.8).
    pub fn job_refs(head: &Head) -> HashMap<(u64, u32), u64>;
    /// new: true when every old fragment of `g` is in `head` exactly as read (spec 5.24);
    /// the caller also drops groups a part of the cycle touches.
    pub fn group_still_valid(head: &Head, g: &RewriteGroup) -> bool;
}
// private
fn to_data_file(f: &WireDataFile, schema: &lance_core::datatypes::Schema) -> Result<lance_table::format::DataFile>; // `data_file_columns`, struct children by path (spec 5.11)
fn assign_ids(head: &Head, appends: &[FileRef]) -> Vec<lance_table::format::Fragment>;
fn post_images(head: &Head, batch: &CommitBatch, new: &[lance_table::format::Fragment]) -> Result<Vec<lance_table::format::Fragment>>; // one per touched fragment
fn transaction(head: &Head, batch: &CommitBatch, frags: Built) -> Result<lance::dataset::transaction::Transaction>;
/// async: `Restore` reads v's manifest (`table_versions.manifest_size`, `Tables::at`) and
/// rewrites v's fragments that have a deletion file (`compact::rewrite`) first.
async fn maintenance_txn(&self, head: &Head, m: &Maintenance) -> Result<lance::dataset::transaction::Transaction>;
async fn sidecar(store: &Store, table: &str, version: u64, r: &Records) -> Result<Option<String>>; // > 16 KB → `_fg/records/<v>.json`
/// `fg.kind` (`kind.as_str()`), `fg.jobs` (JSON array), `fg.calls`/`fg.covered` or `fg.records`
fn fg_properties(kind: VersionKind, jobs: &[String], r: &Records, sidecar: Option<&str>) -> Result<BTreeMap<String, String>>;
/// new (spec 5.59): at take, a `blobs.lance` cycle keeps the first row of each hash and drops
/// later rows repeating it (across the cycle's parts, by the `hash` column).
fn dedup_blob_rows(parts: &mut [TakenPart]) -> Result<()>;
async fn commit_once(&self, head: &Head, txn: Transaction) -> Result<Head>;  // `CommitBuilder` with skip_auto_cleanup, the head dataset
/// new (spec 6.13a): the kind of a `commit_once` error: `Conflict` (`CommitConflict`,
/// `RetryableCommitConflict`, `IncompatibleTransaction`, `TooMuchWriteContention`),
/// `Transient` (`IO`/`Wrapped` with a transient `object_store::Error` in its source chain,
/// `Timeout`, `CommitStatusUnknownError`), else `Fatal` (an armed-write error is fatal: its
/// pipe already retried it).
fn fail_kind(e: &lance::Error) -> FailKind;
enum FailKind { Conflict, Transient, Fatal }
struct Built { new: Vec<Fragment>, updated: Vec<Fragment>, removed: Vec<u64>, fields_modified: Vec<u32> }

pub use crate::session::HeadsHandler;                                         // §2.3; the type is in session.rs (§2a)
```

`FileRef`, `WireDataFile`, `CallRecord`, `Covered` are `fg_protocol::*`; `FragmentDeletes` is
`crate::tables::write::FragmentDeletes`; `IdPages` is `crate::disk::IdPages`. `commit`
arms the table's writes with `store.lance.heads().arm(table, writes)` before
`CommitBuilder::execute`.

| Item | What (in → out) | Errors | Rule | Requests (CS) | Lines |
|---|---|---|---|---|---|
| `CommitBatch` + 3 fns, `UpdatePart`, `Records` | types; the `Maintenance` → kind map | – | spec §5, 5.44, 5.49 | – | 45 |
| `Maintenance`, `RewriteGroup`, `ReadFragment`, `Widen`, `IndexDelta` | types | – | spec §5 | – | 25 |
| `dedup_blob_rows` + running `Move` | spec 5.59, 5.66 | `Storage` | spec 5.59, 5.66 | as `copy_to` for `Move`; 0 for dedup | 12 |
| `Committer`, `new`, `keeping` | – | – | spec 5.2 | – | 8 |
| `Committer::commit` | as documented; on a conflict re-reads the head once through the default listing and builds again on it; transient errors retried, fatal ones end the cycle (spec 6.13a) | `Storage` (a failed armed write, a fatal Lance or store error, a transient one past 600 s); a second conflict → `Storage("table <t> is written outside fieldgraph")`; `TypeConflict` never (decided at take) | spec 5.33, 5.35, 6.13, 6.13a, R2, R3, R7-N4, R19 | data step (armed writes, sidecar) then 1 manifest PUT: 2 steps with data, 1 without; conflict: +1 LIST +1 GET; per transient retry +1 manifest PUT; failure: 1 DELETE per tag | 100 |
| `fail_kind`, `FailKind` | Lance error → kind, walking `source()` to an `object_store::Error` | – | spec 6.13a | 0 | 18 |
| `job_refs` | parse `g<g>-n<n>-` names | – | spec 6.8 | 0 | 12 |
| `group_still_valid` | compares `ReadFragment` with the head entry | – | spec 5.24, R8-B1 | 0 | 12 |
| `to_data_file` | node file → Lance `DataFile` with ids by path, at every struct depth | `Storage` for a path the head and `new_fields` lack | spec 5.11, R8-N6 | 0 | 40 |
| `assign_ids` | max id + 1 onward, in append order | – | spec 5.33 | 0 | 15 |
| `post_images` | one entry per touched fragment: deletion file (`write_deletions`, union), op files added, replaced fields tombstoned (−2), rewrites as remove + new | `Storage` | spec 5.34, `lance-table-13.0.0 src/transaction/manifest_build.rs:814-818` | deletion-file PUTs (part of the data step) | 70 |
| `transaction`, `maintenance_txn`, `Built` | `Update{new_fragments, updated_fragments, removed_fragment_ids, fields_modified}`, `Merge{fragments, schema}`, `Append{}` for `Records`, `CreateIndex`, `Overwrite` (drop; `Restore` with v's files), `DropColumns` | `Storage`; `VersionGone` when v is gone (`Restore`) | spec 5.33, 6.41 | 0; `Restore`: +1 GET of v's manifest, + 1 GET and 1 PUT per fragment with deletions, in parallel | 85 |
| `sidecar`, `fg_properties` | spec 5.49 properties, 16 KB switch | `Storage` | spec 5.49 | ≤ 1 PUT (in the data step) | 25 |
| `commit_once` | `CommitBuilder::new(head.dataset).with_skip_auto_cleanup(true)…execute(txn)`, head from the returned manifest; when `keep` and the batch has `jobs`, `BlockCache::keep(<manifest store path>, buffer)` (the job-ref copy, 0 requests); each `batch.tags` tag PUT in parallel with the manifest (spec 5.44): `tag_put` on the first build, `tag_move` (overwrite) on a build after a conflict; a transient retry PUTs no tag again | `Storage` | spec 5.2, 5.35, 5.44, R3, R19 | the manifest PUT ∥ 1 tag PUT per tag | 27 |
| `pub use HeadsHandler` | – | – | spec §5 "Files" | – | 1 |

Sum 495 / 430 (+15%: `tags` (5.44), the `VersionKind` map and `Restore`'s rewrite of deleted-row
fragments, spec 6.41; the error rule of spec 6.13a, 28). `HeadsHandler` and its `arm` are in `session.rs` (§2a).

---

## 19. `cache/keys.rs` (budget 387, reused: `S/cache/keys.rs` copied unchanged)

```rust
pub fn cell_keys(key_base: &Key, args: &[ArrayRef], extra: &[Key], rows: usize) -> Vec<Key>; // :225; callers map `Key::stored` (dedup D17)
pub fn hash_row_values(columns: &[ArrayRef], rows: usize) -> Vec<Key>;      // :250
fn feed(h: &mut Vec<u8>, a: &dyn Array, i: usize);                           // :11
fn bytes(h: &mut Vec<u8>, tag: &[u8], b: &[u8]);                             // :79
fn list(h: &mut Vec<u8>, values: ArrayRef);                                  // :85
fn primitives(h: &mut Vec<u8>, a: &dyn Array) -> bool;                       // :101
enum Arg<'a> { /* :188 */ }
impl<'a> Arg<'a> { fn of(a: &'a dyn Array) -> Arg<'a>; fn put(&self, h: &mut Vec<u8>, i: usize); }
```

| Item | What | Rule | Requests | Lines |
|---|---|---|---|---|
| all | cell keys and canonical value encoding (design §7) | §7.1 | 0 | 387 (today's count incl. its tests module start at `:254`; the budget is the §1.2 figure) |

Sum 387 / 387.

---

## 20. `cache/keyset.rs` (budget 188, reused: `S/cache/keyset.rs` copied unchanged)

```rust
pub const KEYSET_CAP: usize = 2 << 20;                                       // :14
pub struct KeySet { buf: Vec<Key>, cap: usize, runs: Vec<File> }             // :16
impl KeySet {
    pub fn new(cap: usize) -> KeySet;                                        // :23
    pub fn push(&mut self, k: Key) -> Result<()>;                            // :31
    pub fn extend(&mut self, keys: impl IntoIterator<Item = Key>) -> Result<()>; // :39
    pub fn runs(&self) -> usize;                                             // :47
    fn spill(&mut self) -> Result<()>;                                       // :51
    pub fn into_sorted(self) -> Result<SortedKeys>;                          // :69
}
fn read_key(r: &mut BufReader<File>) -> Result<Option<Key>>;                 // :93
pub enum SortedKeys {                                                        // :102
    Memory(std::vec::IntoIter<Key>),
    Runs { readers: Vec<BufReader<File>>, heap: BinaryHeap<Reverse<(Key, usize)>>, last: Option<Key> },
}
impl SortedKeys { pub fn next_key(&mut self) -> Result<Option<Key>>; }      // :112
pub fn missing_from(candidates: KeySet, kept: KeySet) -> Result<Vec<Key>>;  // :136
```

| Item | What | Rule | Requests | Lines |
|---|---|---|---|---|
| all | bounded-memory key sets for gc (live blobs, live files) | §7.1, gc, `Publisher::live_files` | 0 (local spill) | 188 |

Sum 188 / 188.

---

## 21. `cache/probe.rs` (budget 32, reused: `S/cache/probe.rs` copied unchanged)

```rust
pub fn merge_probe(computed: &[Key], stored: &dyn Array) -> Vec<bool>;      // :8, row i hits when its stored key is computed[i].stored()
```

| Item | What | Rule | Requests | Lines |
|---|---|---|---|---|
| `merge_probe` | a table's own cells probed by merge (design §7) | §7.1 | 0 | 32 |

Sum 32 / 32. (§1.2 calls this file "probe result type"; the reused file holds `merge_probe`.
The probe result type `Probe` is in `cache/store.rs`, §2.3.)

---

## 22. `cache/store.rs` (budget 380, from 681)

```rust
pub const CACHE_KEY: &str = "__fg_key";                                      // S/cache/store.rs:20
pub const CACHE_INDEX: &str = "__fg_key_idx";                                // :22
pub(crate) const ENTRY_TABLE: &str = "__fg_table";                           // :24
pub(crate) const ENTRY_COLUMN: &str = "__fg_column";                         // :25
pub(crate) const ENTRY_ROW: &str = "_id";                                    // :26
pub(crate) const ENTRY_JOB: &str = "_job";                                   // :29
pub(crate) const ENTRY_INDEX: &str = "__fg_index";                           // new name const: 1→N children (§4.3)
pub const KEYS_PER_PAGE: u64 = 512;                                          // :423
// Today's `cell_keys` wrapper here goes: callers use `keys::cell_keys` and map `Key::stored`
// (dedup D17).
/// An indexed key table at one version: an op cache (`cache:<op>`, index `__fg_key_idx` on
/// `__fg_key`, values `value`, `__fg_index`) or `blobs.lance` (index `hash_idx` on `hash`,
/// values `pack`, `offset`, `len`; `Blobs` holds one, dedup D21).
pub struct OpCache {
    name: String,                                                             // `cache:<op>` or `blobs.lance`
    uri: String,
    index: &'static str, key_column: &'static str, values: &'static [&'static str],
    head: CacheHead,
    /// keys of the unindexed tail the lease sent (`CacheHead.tail`), decoded
    tail: HashSet<Vec<u8>>,
    store: Arc<Store>,
    ds: tokio::sync::OnceCell<Dataset>,                                       // opened on the first probe
}
pub struct Probe { pub hits: Vec<Option<u32>> /* row → index in values */, pub values: RecordBatch }
impl OpCache {
    /// `name` picks index, key column and value columns as above.
    pub fn open(store: &Arc<Store>, name: &str, head: &CacheHead, body: &Body) -> Result<Self>;
    /// Index page (disk cache) + unindexed tail. Segments are searched in parallel; deletion
    /// vectors are read only where a row was found; a small first batch; a whole segment is
    /// read when probes exceed its pages / 8 (spec 5.32). The first probe opens the version
    /// with `BlockCache::know_size(manifest, head.manifest_size)`: no GET (spec 3.31 `CacheHead`).
    pub async fn probe(&self, keys: &[StoredKey]) -> Result<Probe>;
    /// new: `probe` over raw keys (32 B blob hashes for `blobs.lance`).
    pub(crate) async fn probe_raw(&self, keys: &[&[u8]]) -> Result<Probe>;
    pub fn entries(op: &str, table: &str, column: &str, keys: &[StoredKey], ids: &StringArray,
                   job: &str, values: ArrayRef, index: Option<&UInt32Array>) -> Result<RecordBatch>;
    /// Coordinator: a delta segment with `OptimizeOptions::append()` when ≥ 65,536 entries
    /// are unindexed and no delta of this cache is in flight; `merge(k)` tiers keep ≤ 8 live
    /// segments (risks-lance R14). No membership filter.
    pub async fn index_delta(&self) -> Result<Option<(CommitBatch, IndexPages)>>;
    pub fn op_name(&self) -> &str;                                            // new (today :109)
}
/// new: the one index probe (`OpCache::probe_raw`, `read::by_ids`, `read::existing_rows`,
/// `indexes::probe_ids`; dedup D18): per key the row address of a live hit (fragment in the
/// dataset's manifest, spec 5.26), through the index pages (from `pages` when given, the
/// coordinator's pinned `__fg_id_idx` pages, spec 5.29; else block cache first) and the given
/// unindexed fragments.
pub(crate) async fn probe_index(ds: &Dataset, index: &str, column: &str, keys: &[&[u8]],
                                unindexed: &[u64], pages: Option<&IdPages>) -> Result<Vec<Option<u64>>>;
/// new: the `__fg_key` column of a cache batch (today `entry_keys`, :475).
pub fn entry_keys(batch: &RecordBatch) -> Vec<Option<StoredKey>>;
/// new: the cache's schema (§4.3 columns).
pub fn cache_schema(value: &Field) -> SchemaRef;
// private
async fn take_values(ds: &Dataset, rows: &[u64]) -> Result<RecordBatch>;    // values of the hit rows, deletion vectors only where hit
fn whole_segment(probes: usize, pages: usize) -> bool;                       // probes > pages / 8
```

`CacheHead`, `Body`, `IndexPages` are `fg_protocol::*`; `CommitBatch` is `crate::commit::CommitBatch`.

| Item | What (in → out) | Errors | Rule | Requests (NS on nodes) | Lines |
|---|---|---|---|---|---|
| consts | names, page size | – | spec 5.31 | – | 10 |
| `OpCache`, `Probe`, `open`, `op_name` | node-side handle at the lease's `CacheHead` for an op cache or `blobs.lance`; tail keys decoded from the body | `Storage` (bad body, unknown name) | spec 3.31 `CacheHead`, dedup D21 | 0 | 35 |
| `probe`, `probe_raw` | keys → hit rows and their value columns; tail keys answered from memory, a tail fragment read only on a tail hit | `Storage` | spec 5.32, 5.39 | first probe opens the version with no GET (`manifest_size` known); index pages pushed with the lease are in the block cache: 0; else 1 NS per uncached page; then 1 ranged GET per fragment with hits | 72 |
| `entries` | one Append part's rows (`__fg_key`, `__fg_table`, `__fg_column`, `_id`, `_job`, `value`, `__fg_index`) | `Storage` on length mismatch | §4.3 "Entries" | 0 | 35 |
| `index_delta` | coordinator: delta + its `IndexPages` (for the push at join and to leases), or None | `Storage` | §4.3 "Index", R3-N8, R14 | `_key` column reads of the unindexed fragments (block cache first) + index file PUTs; commit 1 manifest | 55 |
| `probe_index` | as documented: segment lookups in parallel, hits kept only for fragments in the head; page source `IdPages` or block cache | `Storage` | spec 5.26, 5.29, 5.39, 6.7 | 0 warm; 1 per uncached page | 95 |
| `entry_keys`, `cache_schema` | helpers | – | spec 5.31 | 0 | 20 |
| private | value take, whole-segment rule | `Storage` | spec 5.32 | 1 per fragment with hits | 45 |

Sum 367 / 380 (−3%; dedup D17 −5, D21 +7 for the `blobs.lance` form, D18 +5 for the page
source).

---

## 23. `coverage.rs` (budget 340, from `S/coverage.rs` 279)

`FragKey` is deleted and `uncovered` returns Lance fragment ids (spec §5 "Deleted", 5.36).

```rust
/// (coordinator memory, persisted in the catalog `coverage` table)
pub struct Coverage {
    /// (table, consumer) → fragment → its row
    rows: HashMap<(String, String), BTreeMap<u64, Covered>>,
    /// maintained at commit: (table, consumer) → fragments without a current row
    uncovered: HashMap<(String, String), BTreeSet<u64>>,
}
impl Coverage {
    pub fn load(rows: Vec<Covered>) -> Self;
    /// Read from the maintained uncovered set, updated at commit: O(uncovered), not
    /// O(fragments) (LJ007, US051, spec 5.36). Lance fragment ids only.
    pub fn uncovered(&self, table: &str, consumer: &str, base: &Key, version: u64) -> Vec<u64>;
    /// Fragments with failed rows get no row (UD021).
    pub fn record(&mut self, rows: &[Covered]);
    pub fn carry(&mut self, table: &str, rewrites: &[RewriteGroup]);           // compaction (UD024)
    pub fn remove(&mut self, table: &str, consumer: Option<&str>, column: Option<&str>); // drop (UD040, UD043, UD049)
    /// Per 65,536-row block: the block's deletion offsets and the fragment's per-field file
    /// paths, never rows (UD003, UD004, UD006, UD028).
    pub fn digest(fragment: &lance_table::format::Fragment, block: u32, columns: &[String]) -> Key;
    /// new (spec 5.63): folds the consumer op's `refresh:<op>` counter into a digest (not the
    /// cache key), so a `refresh={op: slice}` run makes every coverage row of the op stale
    /// once. `refresh` 0 returns `d` unchanged.
    pub fn refreshed(d: Key, refresh: u64) -> Key;
    /// new: after each commit of `table` (spec 6.14): re-digests the touched fragments for
    /// every consumer of the table and moves fragments into or out of the uncovered sets;
    /// new fragments enter every consumer's set.
    pub fn on_commit(&mut self, table: &str, head: &Head, touched: &[u64], consumers: &[Consumer]);
    /// new (dedup H23): the rows `record`, `carry` and `on_commit` changed for `touched`
    /// fragments of `table`, written with the commit's catalog transaction (spec 6.14):
    /// O(touched × consumers), never all rows of the table.
    pub fn rows_changed(&self, table: &str, touched: &[u64]) -> Vec<Covered>;
}
/// What one op reads of one table (kept, `S/coverage.rs:17-46`).
#[derive(Serialize, Deserialize)]
pub struct Consumer { pub name: String, #[serde(with = "key_hex")] pub base: Key,
                      pub reads: Vec<(String, Read)>, pub keeps_rows: bool }
#[derive(Serialize, Deserialize)]
pub enum Read { Path(Vec<String>), Rows { except: Vec<String> } }           // :32, kept
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Spec { pub reads: Vec<(String, Vec<i32>)>, pub keeps_rows: bool } // :42, field ids of the reads
impl Consumer { pub fn spec(&self, ds: &Dataset) -> Spec; }                  // :51
mod key_hex { pub fn serialize<S: Serializer>(k: &Key, s: S) -> Result<S::Ok, S::Error>;
              pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Key, D::Error>; } // :109-113
// private
fn block_digests(f: &Fragment, spec: &Spec) -> Vec<Key>;                     // one per BLOCK_ROWS block
fn subtree(field: &lance::datatypes::Field, ids: &mut Vec<i32>);             // :265
fn file_of(f: &Fragment, id: i32) -> Option<&str>;                           // :273
```

`Covered` is `fg_protocol::Covered` (with `table`, spec 3.31); its `spec` is
`serde_json::to_value(&Spec)` and is read back with `serde_json::from_value` (fg-protocol has
no fg-store types, signatures-base `Covered`); `RewriteGroup` is
`crate::commit::RewriteGroup`.

| Item | What (in → out) | Errors | Rule | Requests | Lines |
|---|---|---|---|---|---|
| `Coverage`, `load`, `rows_changed` | from and to catalog rows; only the touched fragments' rows go out | – | spec 5.51 `coverage`, 6.14, dedup H23 | 0 | 40 |
| `uncovered` | the set for (table, consumer) at `base`/`version`: a row whose `base` differs counts as uncovered | – | LJ007, US051, spec 5.36 | 0 | 20 |
| `record` | node-reported rows of committed parts | – | UD021 | 0 | 25 |
| `carry` | rows of old fragments → the new fragment ids, digests recomputed from `Spec` | – | UD024, FRI 2 | 0 | 40 |
| `remove` | drop rows of a table / consumer / column | – | UD040, UD043, UD049 | 0 | 20 |
| `digest`, `block_digests` | per block: deletion offsets of that block (the deletion files the coordinator wrote, `BlockCache::keep` entries read through `Cached`) + per-field file paths | – | spec 5.36, UD003-UD006, UD028 | 0 (disk) | 50 |
| `on_commit` | as documented | – | LJ007 | 0 | 45 |
| `Consumer`, `Read`, `Spec`, `spec`, `key_hex` | kept | – | s1 | 0 | 60 |
| `subtree`, `file_of` | kept | – | – | 0 | 20 |

Sum 325 / 340 (−4%; `refreshed` included).

---

## 24. `blobs.rs` (budget 370, from 1,519)

```rust
pub const SMALL_PACK: u64 = 32 << 20;                                        // §4.4, kept
pub const INLINE_BLOB: u64 = 256 << 10;                                      // new name: blobs ≤ this ride inline (§4.4)
const HASH: &str = "hash"; const PACK: &str = "pack"; const OFFSET: &str = "offset";
const LEN: &str = "len"; const WRITTEN: &str = "written"; const HASH_INDEX: &str = "hash_idx";
pub struct Blobs {
    store: Arc<Store>,                                                        // its `cache` is the node disk cache (dedup D21)
    /// hash → location, rows of packs this process wrote or read and `loc`s producers sent
    locations: Mutex<lru::LruCache<Key, BlobLoc>>,
    /// new (dedup D21): the `blobs.lance` version to probe, as the shared `OpCache` form
    /// (index `hash_idx`, values pack, offset, len).
    index: Mutex<Option<Arc<OpCache>>>,
    peer: Option<Arc<dyn BlobPeer>>,                                          // new: node-to-node fetch (fg-node implements it)
}
impl Blobs {
    /// new: constructor.
    pub fn new(store: Arc<Store>, peer: Option<Arc<dyn BlobPeer>>) -> Self;
    /// new: the `blobs.lance` version and unindexed fragments to probe (the lease's
    /// `caches["blobs.lance"]` or the coordinator's head): `OpCache::open(store, "blobs.lance", ..)`.
    pub fn set_head(&self, head: &CacheHead, body: &Body) -> Result<()>;
    /// One pack object (`disk::put_object`: one `Whole`, a `MultipartPut` over 16 MiB) whose bytes are
    /// `blobs`' values buffer as it is, and its `blobs.lance` rows (hash, pack, offset, len,
    /// written) built from the offsets (dedup H14). Callers: the coordinator's inline blobs
    /// (the `RowKind::Blobs` / inline part rows, spec 5.37), a node's worker blobs, and the
    /// data node's upload of files ≤ 256 KB (spec 5.59), which reads those files into one
    /// `LargeBinaryArray` with their client hashes.
    pub async fn put_pack(&self, hashes: &FixedSizeBinaryArray, blobs: &LargeBinaryArray) -> Result<(PackFile, RecordBatch)>;
    /// spec 5.59: streams a file to the store as one pack through `Store.puts`; a local store
    /// takes it by rename or hard link (US019, UD054, LJ021). One read both hashes and streams
    /// a `disk::MultipartPut` (16 MiB parts; a file ≤ 16 MiB or `Store.multipart` None: one
    /// `Whole` after the read, spec 3.8a). When the hash is `known` at the end:
    /// `MultipartPut::abort` (no `Whole` sent), and
    /// it returns the key with an empty `PackFile` (no hashes, 0 bytes) and a 0-row batch, so
    /// the caller adds no part. An upload's caller compares the key with the client's hash
    /// (fg-node, "file changed while it was sent").
    pub async fn put_file(&self, path: &Path) -> Result<(Key, PackFile, RecordBatch)>;
    /// Which hashes are already committed (UD052, UD056): `OpCache::probe_raw` on `hash_idx`.
    pub async fn known(&self, hashes: &[Key]) -> Result<Vec<bool>>;
    /// Where each blob is: the location cache, else `OpCache::probe_raw` and the row's
    /// (pack, offset, len); all hashes of a batch in one step (spec 5.39).
    pub async fn locate(&self, hashes: &[Key]) -> Result<Vec<Option<BlobLoc>>>;
    /// Adds rows to the location cache.
    pub fn learn(&self, rows: &RecordBatch);
    pub fn fetch(&self, peers: &[String]) -> Pipe<BlobFetch>;
    pub async fn path(&self, hash: &Key) -> Result<PathBuf>;                     // node disk cache path
    /// new: keeps blob bytes (`RowKind::Blobs`, `put_blob`, a `BlobFetch` span) in
    /// `blobs/<hash>` of the disk cache (spec 5.3), through `BlockCache::reserve`.
    pub async fn cache(&self, hash: &Key, bytes: &[u8]) -> Result<PathBuf>;
    /// new (spec 5.66; today `settle_into`, `S/tables/handle/stores.rs:166-215`): GETs each
    /// pack range of `hashes` and PUTs packs into `to`'s root, with their `blobs.lance` rows;
    /// run by `Committer` for `Maintenance::Move`, for the blob columns of the latest and
    /// tagged versions.
    pub async fn copy_into(&self, to: &Blobs, hashes: &[Key]) -> Result<()>;
    /// gc: rewrite pack objects whose live share fell under half (UD050) and a Delete part
    /// of the dead hashes.
    pub async fn prune(&self, live: &KeySet) -> Result<(Vec<RewriteGroup>, Option<Part>)>;
}
pub struct PackFile { pub name: String, pub path: String, pub hashes: Vec<Key>, pub bytes: u64 }
/// new: `blobs.lance` schema (§4.4 rows).
pub fn blobs_schema() -> SchemaRef;
/// new: a peer node that may hold a blob (implemented in fg-node over the bulk connections).
pub trait BlobPeer: Send + Sync {
    fn fetch<'a>(&'a self, peer: &'a str, range: &'a BlobRange) -> BoxFuture<'a, Result<Bytes>>;
}
/// new (spec §3 "Links"): node → peer node, then store.
#[derive(Clone, Debug)]
pub struct BlobRange { pub hash: Key, pub loc: Option<BlobLoc>, pub offset: u64, pub len: u64 }
pub struct BlobFetch { peers: Vec<String>, peer: Option<Arc<dyn BlobPeer>>, blobs: Arc<Blobs> }
impl PipeSend for BlobFetch {
    type Req = BlobRange;
    type Resp = Bytes;
    fn bytes(&self, req: &BlobRange) -> u64;                                   // req.len
    /// peers first; else `locate` and one GET of exactly the span on the raw client
    /// (`Store.object_store`, not `Cached`), kept only in `blobs/<hash>` by `Blobs::cache`,
    /// never in `blocks/` (dedup H22: a `Cached` read would GET whole 16 MiB blocks,
    /// `S/disk.rs:683-703`).
    fn send<'a>(&'a self, key: u64, req: &'a BlobRange) -> BoxFuture<'a, Result<Bytes>>;
}
// private
fn spans(blobs: Vec<(Path, Range<u64>, Key)>) -> Vec<Span>;                  // runs of one pack ≤ BLOB_CHUNK (S/blobs.rs:974)
struct Span { path: Path, range: Range<u64>, parts: Vec<(Key, Range<u64>)> }
fn rows(pack: &str, blobs: &[(Key, u64, u64)], written: i64) -> Result<RecordBatch>;
```

`Key` is `fg_core::Key`; `BlobLoc`, `CacheHead`, `Part`, `Pipe`, `PipeSend` are
`fg_protocol::*`; `KeySet` is `crate::cache::keyset::KeySet`; `BLOB_CHUNK` is
`fg_core::BLOB_CHUNK`.

| Item | What (in → out) | Errors | Rule | Requests | Lines |
|---|---|---|---|---|---|
| consts, `Blobs`, `new`, `set_head`, `blobs_schema` | – | – | spec 5.37, 5.38 | – | 30 |
| `put_pack` | hashes + values buffer → one pack object and its rows | `Storage` | spec 5.37, 5.59, dedup H14 | 1 PUT (multipart over 16 MiB: 1 + ⌈S/16 MiB⌉ + 1) | 25 |
| `put_file` | a file → its hash and pack (rename / hard link on a local store); one read hashes and streams; a known hash aborts the multipart | `Storage`, `Io` | spec 5.59, US019, UD054, LJ021 | ⌈S/16 MiB⌉ + 2 (multipart; abort: + 1), 0 on a local store | 35 |
| `known` | hashes → committed? (`probe_raw`) | `Storage` | spec 5.40, 5.41 | 0 warm, else 1 per uncached `hash_idx` page | 8 |
| `locate` | hashes → locations (cache; `probe_raw`; the first row of a hash, spec 5.59) | `Storage` | spec 5.39 | 0 cached; else ≤ 2 sequential reads per batch | 30 |
| `learn` | rows → location cache | – | spec 5.39 | 0 | 15 |
| `fetch`, `BlobFetch`, `BlobRange`, `BlobPeer` | the `Pipe<BlobFetch>` of spec 3 "Links": `Window::Bytes{0, MAX}`, retry `STORE`, a peer error falls back to the store, striped; exact-span GETs | `Storage` after the 600 s deadline | spec 3.8, 5.39, LJ025, dedup H22 | per span: 1 peer request or 1 ranged GET | 60 |
| `path`, `cache` | disk-cache path of a blob; store bytes there | `Io` (ENOSPC is the OS error's text, spec 5.3) | UC078 | 0 | 25 |
| `prune` | pack objects under half live → new packs + rewrite groups, dead hashes → a Delete part (`DeleteRows::Keys` over `hash`) | `Storage` | spec 5.42, UD050 | LIST `blobs/` (in `collect`), GET live ranges, PUT new packs | 60 |
| `copy_into` | blobs of a moved table → packs in the target root | `Storage`; `BlobGone` for a hash no location names | spec 5.66 | 1 ranged GET per pack range, 1 PUT per new pack | 20 |
| private | spans, row building | – | – | 0 | 40 |

Sum 348 / 370 (−6%; dedup D21 −20 (probe through `OpCache`), H14 −5).

---

## 25. `disk.rs` (budget 560, from 1,286)

```rust
pub const BLOCK: u64 = 16 << 20;                                             // changed from 4 MiB: 16 MiB blocks (K-BLOCK, §4.1)
pub const DEFAULT_LIMIT: u64 = 64 << 30;                                     // FG_DISK_CACHE default
const TAIL: u64 = 64 << 10;                                                  // data-file tail prefetch (§9.3 rule 3)
const INLINE_TRANSACTION_BYTES: usize = 20 * 1024 * 1024;                    // S/disk.rs:570
pub struct BlockCache {
    root: PathBuf,
    limit: u64,                                                              // FG_DISK_CACHE
    held: AtomicU64,
    pins: Mutex<HashMap<PathBuf, u32>>,
    priority: Mutex<HashSet<String>>,                                        // `disk_cache=True` tables' prefixes
    sizes: Mutex<HashMap<String, u64>>,                                      // object sizes told by manifests (no HEAD)
}
impl BlockCache {
    pub fn open(root: &Path, limit: u64) -> Result<Arc<Self>>;
    pub fn wrap(self: &Arc<Self>) -> Arc<dyn lance::io::WrappingObjectStore>; // BlockWrap, S/disk.rs:551
    pub fn read_ahead(self: &Arc<Self>, store: &Store) -> Pipe<StoreRead>;   // 16 MiB blocks
    pub fn pin(&self, path: &str) -> Pin;    // unpinned on drop; `disk_cache` tables get a priority class (UD059, UC066)
    /// new (spec 5.2, dedup C19): the coordinator's durable pin. `put_range(path, 0, bytes)`
    /// of the whole object under its store path, so every reader hits it through `Cached`,
    /// then a pin that survives restart: the kept paths are listed in `<root>/kept` (rewritten
    /// by temp + rename on each change, reloaded by `open`). Used for deletion files
    /// (`write_deletions`) and job-ref manifest copies (`Committer::commit_once`, from the PUT
    /// buffer). Counted in `used` (spec 5.57).
    pub fn keep(&self, path: &str, bytes: &[u8]) -> Result<()>;
    /// new: drops a `keep` pin; the file is then evicted as any other. `gc::collect` calls it
    /// for the manifest copy of a version it removes and the deletion files it deletes.
    pub fn release(&self, path: &str);
    /// spec 5.3: `evict(held − limit)`, the one eviction loop (dedup C20), run every 60 s by
    /// `fg node` (`sweep_disk_every`) over the files this cache owns: `blobs/`, `blocks/`,
    /// `graphs/` and the spill directories `dir` handed out; LRU by mtime, `disk_cache=True`
    /// tables last. Envs, images and bundles belong to the node's `budget.rs` (`free_up`),
    /// not here. Returns bytes freed.
    pub async fn sweep(&self) -> Result<u64>;
    /// new (spec 3.31 `InputHead`, 5.46): writes `bytes` as the range at `offset` of the
    /// object `path`, so a later read of that range is a hit (the manifest's index section,
    /// file tails, a `Cached` point read).
    pub fn put_range(&self, path: &str, offset: u64, bytes: &[u8]) -> Result<()>;
    /// new (spec 3.36): the size of an object, so a whole-object read makes no HEAD (manifests
    /// of a known size, data files with `file_size_bytes`). The one size map of the process:
    /// `HeadsHandler::named` reads it (dedup H12).
    pub fn know_size(&self, path: &str, size: u64);
    pub fn size(&self, path: &str) -> Option<u64>;                            // new
    /// new (spec 5.46): the last 64 KiB of each file, in the background, within the limit.
    pub fn prefetch_tails(self: &Arc<Self>, store: &Store, files: Vec<(String, u64)>) -> JoinHandle<()>;
    /// new: `disk_cache=True` tables (catalog `disk_cached`): their blocks are swept last.
    pub fn set_priority(&self, prefixes: BTreeSet<String>);
    /// new (spec 5.3): a directory this cache owns, created on first use: `kind` is
    /// `"graphs"` (`<root>/graphs`, files `graphs/<hash>`, spec 6.37) or `"spill"`
    /// (`<root>/spill`, the node's one spill directory: edges, publish spill, uploads, SQL
    /// spills; deleted at node start, spec 7.20). Any other `kind` panics (a coding error,
    /// both callers pass constants).
    pub fn dir(&self, kind: &str) -> PathBuf;
    /// new (spec 5.57): reserves `bytes` before every write: `evict`s unpinned files, least
    /// recently used first, until `used + bytes ≤ FG_DISK_CACHE` (pins count in `used`); when
    /// pins alone fill the budget it waits, with reason "disk cache full of pinned data".
    pub async fn reserve(self: &Arc<Self>, bytes: u64) -> Result<Reserved>;
    /// new (dedup H11): the one "block cache, else GET, keep" path. `StoreRead::send`,
    /// `Cached::get_opts` and `Store::get_range` call it. `whole_blocks` true (`StoreRead`
    /// read-ahead and scans, spec 5.45): GETs every 16 MiB block the range touches and keeps
    /// them in `blocks/`. False (a Lance point read through `Cached`): GETs exactly the
    /// missing range and keeps it with `put_range` (dedup H22: today every miss GETs whole
    /// blocks, `S/disk.rs:683-703`, which at 16 MiB would break 5.46's 2-round point lookup).
    pub(crate) async fn fill(&self, store: &Arc<dyn ObjectStore>, path: &Path, range: Range<u64>, whole_blocks: bool) -> Result<Bytes>;
    /// new: true while a `reserve` waits on pins (the reason above; `NodePublisher` pauses).
    pub fn full_of_pins(&self) -> bool;
}
/// new: reserved bytes; released on drop unless the write lands (`keep`).
pub struct Reserved { cache: Arc<BlockCache>, bytes: u64 }
impl Reserved { pub fn keep(self); }
impl Drop for Reserved { fn drop(&mut self); }
/// Unpins its path on drop.
pub struct Pin { cache: Arc<BlockCache>, path: PathBuf }                     // new: fields
impl Drop for Pin { fn drop(&mut self); }
/// `WrappingObjectStore` that routes Lance I/O through `Cached` (S/disk.rs:543).
pub(crate) struct BlockWrap(pub(crate) Arc<BlockCache>);
impl lance::io::WrappingObjectStore for BlockWrap {
    fn wrap(&self, prefix: &str, original: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore>;
}
/// `ObjectStore` over the block cache (S/disk.rs:582): reads through `BlockCache::fill(..,
/// false)`, an inline-sized `_transactions/*.txn` PUT or delete answered Ok without a request
/// (spec 5.33), whole-object manifest reads of a known size, written-once data files kept.
pub(crate) struct Cached { inner: Arc<dyn ObjectStore>, cache: Arc<BlockCache> }
#[async_trait]
impl ObjectStore for Cached {
    async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> object_store::Result<PutResult>;
    async fn put_multipart_opts(&self, location: &Path, opts: PutMultipartOptions) -> object_store::Result<Box<dyn MultipartUpload>>;
    async fn get_opts(&self, location: &Path, options: GetOptions) -> object_store::Result<GetResult>;
    fn delete_stream<'a>(&'a self, locations: BoxStream<'a, object_store::Result<Path>>) -> BoxStream<'a, object_store::Result<Path>>;
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>>;
    fn list_with_delimiter<'a>(&'a self, prefix: Option<&'a Path>) -> BoxFuture<'a, object_store::Result<ListResult>>;
    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()>;
    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()>;
}
fn is_inline_transaction(location: &Path, payload: &PutPayload) -> bool;     // S/disk.rs:573-578, kept

/// spec §3 "Links": node or coordinator → store, adjacent ranges of one object joined up
/// to 16 MiB; `Window::Bytes{0, MAX}`, retry `STORE`, striped.
#[derive(Clone, Debug)]
pub struct ReadRange { pub path: object_store::path::Path, pub range: Range<u64> }
pub struct StoreRead { store: Arc<dyn ObjectStore>, cache: Arc<BlockCache> }
impl PipeSend for StoreRead {
    type Req = ReadRange; type Resp = Bytes;
    fn bytes(&self, req: &ReadRange) -> u64;
    fn send<'a>(&'a self, key: u64, req: &'a ReadRange) -> BoxFuture<'a, Result<Bytes>>;   // `BlockCache::fill(.., true)`
}
/// spec §3 "Links", 3.8a: one PUT request of the store write path. `Whole`: every object
/// ≤ 16 MiB, every put-if-absent, every object when `Store.multipart` is None. `Part`: one
/// part of a `MultipartPut`; `idx` is 0-based (`MultipartStore::put_part`'s `part_idx`) and
/// travels in the request, so a resend writes the same part number.
#[derive(Clone, Debug)]
pub enum PutReq {
    Whole { path: object_store::path::Path, bytes: Bytes, mode: PutMode },
    Part { path: object_store::path::Path, upload: object_store::MultipartId, idx: u32, bytes: Bytes },
}
/// `created` false: a `Create` found the object present (`AlreadyExists`), spec 3.8a.
#[derive(Clone, Debug)]
pub enum PutDone { Whole { created: bool }, Part(object_store::multipart::PartId) }
pub struct StorePut { store: Arc<dyn ObjectStore>, multipart: Option<Arc<dyn object_store::multipart::MultipartStore>> }
impl PipeSend for StorePut {
    type Req = PutReq; type Resp = PutDone;
    fn bytes(&self, req: &PutReq) -> u64;                                    // the bytes' length
    /// `Whole` → `store.put_opts(path, bytes, mode)`; `Part` → `multipart.put_part(path,
    /// upload, idx, bytes)` (a `Part` with `multipart` None is `Error::Storage`, a bug).
    fn send<'a>(&'a self, key: u64, req: &'a PutReq) -> BoxFuture<'a, Result<PutDone>>;
}
/// new (spec 3.8a): one multipart upload through `pipe`. `start`: `create_multipart` under
/// `Retry::run(STORE)`. `part`: pushes `PutReq::Part{idx: next}` (0, 1, ... in call order;
/// each ≥ 5 MiB but the last, 16 MiB as cut by the callers) and returns at once; the window
/// paces. `finish`: awaits every part reply, then `complete_multipart(path, id, parts in idx
/// order)` under `Retry::run(STORE)`; a retried complete answered `NotFound` → one HEAD, done
/// when the object has `total` bytes. `abort`: `abort_multipart` once, errors logged. A part
/// failing past the deadline makes `finish` abort and return its error; drop without
/// `finish` aborts (spawned).
pub struct MultipartPut { store: Arc<Store> /* its `puts` and `multipart` */, path: Path,
    id: object_store::MultipartId, next: u32, total: u64,
    parts: Vec<BoxFuture<'static, Result<PutDone>>>, done: bool }
impl MultipartPut {
    /// Errors: `Storage` when `store.multipart` is None (callers check first).
    pub async fn start(store: &Arc<Store>, path: Path) -> Result<MultipartPut>;
    pub fn part(&mut self, bytes: Bytes);
    pub async fn finish(self) -> Result<u64>;                                // bytes written
    pub async fn abort(self);
}
impl Drop for MultipartPut { fn drop(&mut self); }
/// new: the two pipes of a store, built once by `Store::open` (`Store.reads`, `Store.puts`).
pub fn store_pipes(raw: Arc<dyn ObjectStore>, multipart: Option<Arc<dyn object_store::multipart::MultipartStore>>,
                   cache: Arc<BlockCache>) -> (Pipe<StoreRead>, Pipe<StorePut>);
/// new: writes one object with a unique name (spec 3.8a): ≤ 16 MiB or `store.multipart`
/// None → one `Whole{Overwrite}` (`Pipe::call`); else a `MultipartPut` of 16 MiB parts.
/// Returns bytes written.
pub async fn put_object(store: &Arc<Store>, path: Path, bytes: Bytes) -> Result<u64>;

/// Coordinator only, cluster only (spec 5.2, 5.29): `__fg_id_idx` pages of tables that take
/// edits or ids by value, outside the LRU, decoded `page_lookup`s, `page_data` metadata and
/// each segment's `IdFilter` in memory, under `index/<table>/<segment>/` (spec 5.2). Only
/// pages and filters: deletion files and manifest copies are `BlockCache::keep` entries
/// (spec 5.2, dedup C19).
pub struct IdPages {
    root: PathBuf,
    tables: RwLock<HashMap<String, TablePages>>,
}
impl IdPages {
    pub fn open(root: &Path) -> Result<Arc<Self>>;            // rebuilds lookups from local files, no store request
    pub fn refill(self: &Arc<Self>, tables: &Tables) -> JoinHandle<()>;
    /// new: segments of a table's `__fg_id_idx` with their filters (spec 6.7).
    pub fn segments(&self, table: &str) -> Vec<(String, Arc<IdFilter>)>;
    /// new: one page: local file, else one CS read through `Pipe<StoreRead>`, then kept.
    pub async fn page(&self, table: &str, segment: &str, id: &str) -> Result<Option<Bytes>>;
    /// new: a new segment (delta or merge) with its filter and pages, written from the
    /// buffers the coordinator PUT (0 requests).
    pub fn add_segment(&self, table: &str, segment: &str, filter: IdFilter, pages: Vec<(String, Bytes)>) -> Result<()>;
    pub fn drop_segment(&self, table: &str, segment: &str);                  // new
}
struct TablePages { segments: Vec<SegmentPages> }
struct SegmentPages { name: String, filter: Arc<IdFilter>, lookup: Vec<(String /* first id */, String /* page */)>, meta: HashMap<String, Bytes> }
// private (BlockCache)
fn block_path(&self, rel: &str, n: u64) -> PathBuf;                          // `blocks/<hash of path>.<n>`
fn write_block(&self, rel: &str, n: u64, bytes: &[u8]) -> Result<()>;        // temp + rename; ENOSPC → Error::Io
fn evict(&self, need: u64) -> Result<u64>;                                    // `reserve` and `sweep`; bytes freed
pub(crate) fn touch(p: &Path) -> bool;                                       // S/disk.rs:215
```

`IdFilter` is `crate::tables::indexes::IdFilter`; `Pipe`, `PipeSend` are
`fg_protocol::{Pipe, PipeSend}`.

| Item | What (in → out) | Errors | Rule | Requests | Lines |
|---|---|---|---|---|---|
| consts, `BlockCache`, `open`, `dir`, `set_priority` | – | `Io` | spec 5.3, UD059, UC066 | 0 | 40 |
| `wrap`, `BlockWrap` | – | – | K-BLOCK | 0 | 15 |
| `read_ahead` | `Pipe<StoreRead>` over the store | – | spec 5.45 | per block 1 GET | 10 |
| `pin`, `Pin` | – | – | UD059, spec 5.2 pins | 0 | 20 |
| `sweep` | `evict(held − limit)`; bytes freed | `Io` | spec 5.3, dedup C20 | 0 | 10 |
| `put_range`, `know_size`, `size` | – | `Io` | spec 3.36, 5.46, dedup H12 | 0 | 25 |
| `fill` | the one cached read | `Storage` | dedup H11, H22, spec 5.45, 5.46 | 0 on hits; else 1 GET (whole blocks only for `StoreRead`) | 35 |
| `prefetch_tails` | – | logged, not raised | spec 5.46 | 1 ranged GET (64 KiB) per file, background | 20 |
| `Cached` + `ObjectStore` impl, `is_inline_transaction` | as documented; reads by `fill` | object_store errors | spec 5.33, K-BLOCK | 0 on hits; 1 GET of the missing range; PUTs pass through (txn PUTs: 0) | 115 |
| `ReadRange`, `StoreRead` + impl | as documented | `Storage` with the link name after the deadline | spec 3.7, 3.8 | 1 GET per range | 20 |
| `PutReq`, `PutDone`, `StorePut` + impl, `MultipartPut` + 4 methods and `Drop`, `store_pipes`, `put_object` | as documented | `Storage` | spec 3 "Links", 3.8, 3.8a | 1 PUT ≤ 16 MiB, else ⌈S/16 MiB⌉ + 2 (create, parts, complete; + 1 HEAD only after a retried complete) | 75 |
| `IdPages` + 6 methods, `TablePages`, `SegmentPages` | as documented | `Io`, `Storage` | spec 5.2, 5.29, 6.32 step 5, R4-N6, R7-B5 | `open` 0; `refill` background: 1 GET per missing page and filter (`_fg/idbloom/`); `page` 0 or 1 | 100 |
| `keep`, `release` | durable pins of whole objects | `Io` | spec 5.2, 5.57, dedup C19, LJ057 | 0 | 20 |
| `reserve`, `Reserved`, `full_of_pins` | hard disk bound: evict before write, wait on pins | `Io` | spec 5.57 | 0 | 25 |
| private | block paths, writes (each through `reserve`), `evict` | `Io` | – | 0 | 30 |

Sum 560 / 560 (0%; dedup H11 −25 (one read path), C20 −35 (one eviction loop, no env/image
branch), C19 −10 (`IdPages` keeps only pages and filters, `keep`/`release` +20), H22 +0;
`PutReq`/`PutDone`/`MultipartPut` of spec 3.8a +20).

---

## 26. `catalog/schema.rs` (budget 30, from 35)

```rust
/// One `CREATE TABLE IF NOT EXISTS` (or `CREATE INDEX IF NOT EXISTS`) per entry, valid in
/// SQLite and Postgres, keyed by `project` first (spec 5.51); no migration steps (spec §1
/// conventions: old stores are never read).
pub(crate) const SCHEMA: &[&str] = &[ /* counters (project, name, value), projects,
    tables (project, name, kind, created; no next_pos),
    table_versions (project, tbl, seq, lance_version, jobs, rows, time, columns, files, kind,
      manifest_size; key (project, seq); no `key` column),
    recipes, ops, jobs (+ outputs; inputs as JSON values), calls (+ calls_by_key, calls_by_base),
    workers, secrets, shares, views, collected, limited, codes, identities, stores, locations,
    job_graphs, job_code, drops, disk_cached, kept, sources, coverage, declared,
    leases (project, job, generation, node, sets, status, started, finished; key (project, generation)) */ ];
```

| Item | What | Rule | Lines |
|---|---|---|---|
| `SCHEMA` (today `MIGRATIONS`, `S/catalog/schema.rs:2`) | spec 5.51 tables; `logs`, `kept_calls`, `current_cells` and `tables.next_pos` not created | spec 5.51 | 30 |

Sum 30 / 30.

---

## 27. `catalog/db.rs` (budget 640, from 2,019)

The rewrite's `Catalog` is one per server (or per test-mode project) and takes `project` in
every call (§2.3; today one `Catalog` per project, `S/catalog/db.rs:67`).

```rust
pub fn now_micros() -> i64;                                                   // S/catalog/db.rs:15
pub struct Catalog {
    url: String,
    pool: sqlx::AnyPool,
    backend: Backend,
    /// transactions begun and not committed; reads wait for those in flight at their start
    inflight: Arc<InFlight>,
}
enum Backend { Sqlite, Postgres }
struct InFlight { next: AtomicU64, open: Mutex<BTreeSet<u64>>, done: tokio::sync::Notify }
pub struct CatalogTx<'a> { tx: sqlx::Transaction<'a, sqlx::Any>, id: u64, inflight: Arc<InFlight> }
impl Catalog {
    pub async fn open(url: &str) -> Result<Catalog>;          // runs `SCHEMA`; SQLite WAL + synchronous=NORMAL
    /// new: the URL it was opened with (test mode derives `<catalog dir>/_running` from it,
    /// `C/host.rs:1155-1158`).
    pub fn url(&self) -> &str;
    /// A transaction that is not synced (spec 5.54). Reads issued while one is in flight
    /// wait for it, so a reader after a reply sees what the reply implied (spec 5.52).
    pub async fn begin(&self) -> Result<CatalogTx<'_>>;
    /// Reserves `[upto, upto + size)` of the counter `name` in a synced transaction
    /// (`synchronous=FULL` / `synchronous_commit = on`); the `pos`, `generation`,
    /// `tombstone:<op>` and `refresh:<op>` counters (spec 5.53).
    pub async fn reserve_block(&self, project: &str, name: &str, size: u64) -> Result<Range<u64>>;
    // reads (§2.3)
    pub async fn job(&self, project: &str, id: &str) -> Result<Option<JobRow>>;
    pub async fn jobs(&self, project: &str, limit: usize) -> Result<Vec<JobRow>>;
    pub async fn find_call(&self, project: &str, call_key: &Key) -> Result<Option<CallRow>>;
    pub async fn latest_call(&self, project: &str, base: &Key) -> Result<Option<CallRow>>;
    pub async fn recipes(&self, project: &str) -> Result<Vec<RecipeRow>>;
    pub async fn ops(&self, project: &str) -> Result<Vec<OpRow>>;
    pub async fn coverage(&self, project: &str) -> Result<Vec<Covered>>;
    pub async fn kept(&self, project: &str) -> Result<Vec<KeptRow>>;
    // new: one getter per remaining table of §4.7 (today's queries, project as first argument)
    pub async fn counter(&self, project: &str, name: &str) -> Result<Option<u64>>;           // tombstone:<op>
    pub async fn projects(&self) -> Result<Vec<(String, String, i64)>>;                     // name, store, created
    pub async fn tables(&self, project: &str) -> Result<Vec<TableRow>>;
    pub async fn table(&self, project: &str, name: &str) -> Result<Option<TableRow>>;
    pub async fn versions(&self, project: &str, table: Option<&str>) -> Result<Vec<VersionRow>>; // fg.versions, gc
    pub async fn last_versions(&self, project: &str) -> Result<BTreeMap<String, u64>>;     // restart `since` (§5.6 step 4)
    /// `jobs.outputs[table]` of the job (spec 5.51), then that `table_versions` row.
    pub async fn job_version(&self, project: &str, job: &str, table: &str) -> Result<Option<VersionRow>>;
    pub async fn job_tables(&self, project: &str, job: &str) -> Result<Vec<String>>;       // keys of `jobs.outputs` (drop, fail_orphans)
    pub async fn calls(&self, project: &str, job: &str) -> Result<Vec<CallRow>>;
    pub async fn call(&self, project: &str, id: &str) -> Result<Option<CallRow>>;
    pub async fn last_succeeded_call(&self, project: &str, op: &str) -> Result<Option<CallRow>>;
    pub async fn workers(&self, project: &str) -> Result<Vec<WorkerRow>>;
    pub async fn declared_code(&self, project: &str) -> Result<Vec<(String, String, String)>>; // worker, op, code
    pub async fn secret(&self, project: &str, name: &str) -> Result<Option<String>>;       // sealed value
    pub async fn shares(&self, project: &str) -> Result<BTreeMap<String, Vec<String>>>;
    pub async fn views(&self, project: &str) -> Result<Vec<ViewRow>>;
    pub async fn view(&self, project: &str, name: &str) -> Result<Option<ViewRow>>;
    pub async fn collected(&self, project: &str) -> Result<BTreeMap<String, i64>>;
    pub async fn limited(&self, project: &str) -> Result<BTreeSet<String>>;
    pub async fn codes(&self, project: &str, job: &str) -> Result<Vec<(String, String, String)>>; // tbl, col, code
    pub async fn latest_code(&self, project: &str, table: &str, column: &str) -> Result<Option<(String, String)>>; // job, code
    pub async fn identities(&self, project: &str, job: Option<&str>) -> Result<Vec<Identity>>;
    pub async fn stores(&self, project: &str) -> Result<Vec<(String, String)>>;            // uri, store_id
    pub async fn locations(&self, project: &str) -> Result<BTreeMap<String, String>>;
    pub async fn job_graph(&self, project: &str, job: &str) -> Result<Option<Arc<str>>>;
    pub async fn job_progress(&self, project: &str, job: &str) -> Result<Option<String>>;
    pub async fn job_code(&self, project: &str, job: &str) -> Result<Option<String>>;
    pub async fn drops(&self, project: &str) -> Result<BTreeMap<String, i64>>;
    pub async fn disk_cached(&self, project: &str) -> Result<BTreeSet<String>>;
    pub async fn sources(&self, project: &str, table: &str) -> Result<Vec<SourceRow>>;
    pub async fn writers(&self, project: &str, table: &str) -> Result<Vec<Writer>>;         // today :731
    pub async fn leases(&self, project: &str, job: &str) -> Result<Vec<LeaseRow>>;
    pub async fn base_first_used(&self, project: &str, base: &str) -> Result<Option<i64>>;  // today :1225
    pub async fn op_defined(&self, project: &str, name: &str, op_key: &str) -> Result<Option<i64>>; // today :1236
    /// new (spec 5.60): `jobs.inputs` (JSON values, spec 5.51) of each running job, for `collect`.
    pub async fn running_inputs(&self, project: &str) -> Result<Vec<String>>;
    /// new (spec 5.60): `calls.cursor` of calls whose status is `running` or whose job is
    /// running, for `collect`.
    pub async fn running_cursors(&self, project: &str) -> Result<Vec<String>>;
    /// new (spec 6.41): (table, v) of every `calls` row whose `cursor` is `{"version": v}` (a
    /// stored view's call record), for `collect` to spare and for the `Restore` hit check.
    pub async fn cursor_versions(&self, project: &str) -> Result<Vec<(String, u64)>>;
    /// new (spec 6.32 step 3): the jobs whose catalog status is `running`.
    pub async fn running_jobs(&self, project: &str) -> Result<Vec<JobRow>>;
    /// new (spec 6.30; kept `S/catalog/db.rs:470-505`): the project's partition count. `Some(p)`
    /// (`fg server` read `FG_PARTITIONS` at project creation): stores p when none is stored,
    /// refuses a different stored value with today's `Definition` text; `None` (test mode,
    /// later opens): the stored value, else 1024 stored. p must be a power of two ≤ 65,536.
    /// Stored as the `counters` row `partitions`, as today.
    pub async fn partitions(&self, project: &str, wanted: Option<u32>) -> Result<u32>;
    // private
    async fn wait_inflight(&self);                                            // before every read
    async fn synced<T>(&self, f: impl for<'t> FnOnce(&'t mut sqlx::Transaction<'_, sqlx::Any>) -> BoxFuture<'t, Result<T>>) -> Result<T>;
}
impl CatalogTx<'_> {
    pub async fn insert_job(&mut self, row: &JobRow) -> Result<()>;
    pub async fn set_job_status(&mut self, project: &str, job: &str, status: &str, error: Option<&str>) -> Result<()>;
    pub async fn record_calls(&mut self, project: &str, calls: &[CallRecord]) -> Result<()>;
    /// One row per coordinator commit of every kind (spec 5.51); `seq` is assigned here from
    /// the `commit` counter (today `S/catalog/db.rs:310`), the passed value is ignored.
    pub async fn record_versions(&mut self, project: &str, rows: &[VersionRow]) -> Result<()>;
    pub async fn record_coverage(&mut self, project: &str, rows: &[Covered]) -> Result<()>;
    pub async fn define_recipe(&mut self, row: &RecipeRow) -> Result<()>;
    pub async fn record_op(&mut self, row: &OpRow) -> Result<()>;
    pub async fn commit(self) -> Result<()>;
    // new: the other writes of today's `Catalog` (`S/catalog/db.rs`), project first
    pub async fn ensure_project(&mut self, name: &str, store: &str) -> Result<()>;
    pub async fn forget_project(&mut self, project: &str) -> Result<()>;
    pub async fn ensure_table(&mut self, project: &str, name: &str, kind: TableKind) -> Result<()>;
    pub async fn drop_table(&mut self, project: &str, name: &str) -> Result<()>;           // + `drops` row
    pub async fn remove_coverage(&mut self, project: &str, table: &str, consumers: Option<&[String]>) -> Result<()>;
    pub async fn set_job_inputs(&mut self, project: &str, job: &str, inputs: &str) -> Result<()>;
    /// new (spec 5.51): `jobs.outputs` JSON (table → the job's last version there), in the
    /// job's end transaction (spec 6.23) and by recovery (spec 6.33).
    pub async fn set_job_outputs(&mut self, project: &str, job: &str, outputs: &str) -> Result<()>;
    pub async fn set_job_graph(&mut self, project: &str, job: &str, graph: &str) -> Result<()>;
    pub async fn set_job_progress(&mut self, project: &str, job: &str, progress: &str) -> Result<()>;
    pub async fn set_job_code(&mut self, project: &str, job: &str, code: &str) -> Result<()>;
    pub async fn pin_job(&mut self, project: &str, job: &str) -> Result<()>;
    pub async fn mark_collected(&mut self, project: &str, job: &str) -> Result<()>;
    pub async fn mark_limited(&mut self, project: &str, job: &str) -> Result<()>;
    pub async fn forget_jobs(&mut self, project: &str, jobs: &[String]) -> Result<()>;
    pub async fn forget_ops(&mut self, project: &str, ops: &[(String, String)]) -> Result<()>;
    pub async fn forget_recipes(&mut self, project: &str, recipes: &[(String, String, String)]) -> Result<()>;
    pub async fn set_op_args(&mut self, project: &str, name: &str, op_key: &str, args: &str) -> Result<()>;
    pub async fn keep_cells(&mut self, project: &str, name: &str, op_key: &str, keeps: &str) -> Result<()>;
    pub async fn record_identities(&mut self, project: &str, job: &str, ids: &[Identity]) -> Result<()>;
    pub async fn record_codes(&mut self, project: &str, job: &str, codes: &[(String, String, String)]) -> Result<()>;
    pub async fn define_view(&mut self, project: &str, v: &ViewRow) -> Result<()>;
    pub async fn define_source(&mut self, project: &str, table: &str, row: &SourceRow) -> Result<()>;
    pub async fn delete_source(&mut self, project: &str, table: &str, name: &str) -> Result<bool>;
    pub async fn set_location(&mut self, project: &str, name: &str, uri: Option<&str>) -> Result<()>;
    pub async fn set_disk_cached(&mut self, project: &str, name: &str, kept: bool) -> Result<()>;
    pub async fn record_store(&mut self, project: &str, uri: &str, store_id: &str) -> Result<()>;
    pub async fn upsert_worker(&mut self, project: &str, w: &WorkerRow) -> Result<()>;
    pub async fn forget_workers(&mut self, project: &str, before: i64) -> Result<u64>;
    pub async fn declare_code(&mut self, project: &str, worker: &str, code: &BTreeMap<String, String>) -> Result<()>;
    pub async fn set_secret(&mut self, project: &str, name: &str, value: &str) -> Result<()>;
    pub async fn remove_secret(&mut self, project: &str, name: &str) -> Result<bool>;
    pub async fn share(&mut self, project: &str, table: &str, reader: &str) -> Result<()>;
    pub async fn unshare(&mut self, project: &str, table: &str, reader: &str) -> Result<()>;
    /// new (spec 5.51): upserts by (project, generation), off the path: a lease's row at
    /// `running`, then its status (`done`, `moved`, `cancelled`) and `finished`.
    pub async fn record_leases(&mut self, project: &str, rows: &[LeaseRow]) -> Result<()>;
}
impl Drop for CatalogTx<'_> { fn drop(&mut self); }                           // new: an uncommitted tx leaves `inflight` (rolled back)
/// One `table_versions` row, field for column (spec 5.51, §5 types).
#[derive(Clone, Debug, PartialEq)]
pub struct VersionRow { pub table: String, pub seq: u64, pub version: u64, pub jobs: Vec<String>, pub kind: VersionKind,
                        pub rows: u64, pub time: i64, pub columns: Vec<String>, pub files: VersionFiles, pub manifest_size: u64 }
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct VersionFiles { pub added: Vec<String>, pub removed: Vec<String> }   // JSON in the `files` column
/// spec §5 types, 5.33: Job = took a part (edits riding it included); Edit = edits only;
/// Declare = AddColumns; Widen; Records = calls_recent records or moves; Compact = rewrite
/// groups only (5.23); Index = CreateIndex / DropIndex; Drop = Overwrite or a drop's Delete;
/// Gc = gc's Deletes, DropColumns and prune; Restore; Move.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VersionKind { Job, Edit, Declare, Widen, Records, Compact, Index, Drop, Gc, Restore, Move }
/// `as_str`: the lower-case name (`job`, `edit`, `declare`, `widen`, `records`, `compact`,
/// `index`, `drop`, `gc`, `restore`, `move`), the `fg.kind` and `table_versions.kind` text
/// (spec 5.49); `parse` is its inverse.
impl VersionKind { pub fn as_str(self) -> &'static str; pub fn parse(s: &str) -> Option<VersionKind>; }
```

`Key` is `fg_core::Key`; `CallRecord`, `Covered` are `fg_protocol::*`; row types are
`crate::catalog::records::*`; `TableKind` is `crate::tables::TableKind`.

| Item | What (in → out) | Errors | Rule | Requests | Lines |
|---|---|---|---|---|---|
| `now_micros`, `Catalog`, `url`, `Backend`, `InFlight`, `CatalogTx`, `Drop` | pool and in-flight registry | – | spec 5.52 | – | 42 |
| `open` | URL → pool (`sqlite:` or `postgres:`), runs `SCHEMA` | `Catalog` | spec 5.51 | catalog only | 30 |
| `begin`, `commit`, `wait_inflight` | not-synced transactions (`SET LOCAL synchronous_commit = off` on Postgres); reads wait for those in flight at their start | `Catalog` | spec 5.52, 5.54 | – | 40 |
| `reserve_block`, `synced` | `UPDATE counters SET value = value + size … RETURNING value` (insert first time), synced | `Catalog` | spec 5.53 | – | 30 |
| 8 reads of spec §5 | rows by project | `Catalog` | spec 5.51 | – | 70 |
| 37 new reads | as listed, one query each (+ `running_inputs`, `running_cursors`, `cursor_versions`, `running_jobs`); `job_version`, `job_tables` read `jobs.outputs` | `Catalog` | spec 5.51, 5.60, 6.8, 6.32, 6.41 | – | 212 |
| `partitions` | read, store or refuse the partition count, synced | `Catalog`; `Definition` for a different value or a bad p | spec 6.30 | – | 20 |
| 7 writes of spec §5 | `record_calls` upserts by id; `record_versions` inserts `table_versions` (seq from the counter, `jobs`/`files` JSON, `kind` text) | `Catalog` | spec 5.51 | – | 60 |
| 33 new writes | today's statements, project first; + `set_job_outputs`; `record_leases` replaces today's two lease writes | `Catalog` | spec 5.51 | – | 165 |
| `VersionRow`, `VersionFiles`, `VersionKind` + 2 fns | types | – | spec §5 types, 5.49 | – | 28 |

Sum 697 / 640 (+9%: 11 kinds and `VersionFiles`, `partitions` (6.30), three reads for 6.32
and 6.41; `version_by_key` gone, spec 5.51).

---

## 28. `catalog/records.rs` (budget 120, from 187)

```rust
#[derive(Clone, Debug, Serialize, Deserialize)]
/// changed: `next_pos` goes (spec 5.51); `kind` is the typed `TableKind`, stored and
/// serialized as its `as_str` text (dedup D23), so no caller compares strings.
pub struct TableRow { pub name: String, pub kind: TableKind, pub created: i64 }
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RecipeRow { pub table_name: String, pub column: String, pub op_key: String,
                       pub version: String, pub job: Option<String>, pub defined: i64 }   // :11
pub const DELETED: &str = "deleted-";                                          // :21
impl RecipeRow { pub fn removed(&self) -> bool; }                              // :25
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceRow { pub name: String, pub rank: i64, pub input: String, pub job: Option<String> } // :33
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OpRow { pub name: String, pub op_key: String, pub code_hash: String, pub packages: String,
                   pub reaches: String, pub init: String, pub args: String, pub defined_in_job: Option<String>,
                   pub doc: Option<String>, pub keeps: Option<String> }        // :41
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JobRow { pub id: String, pub name: Option<String>, pub status: String, pub submitted: i64,
                    pub started: Option<i64>, pub finished: Option<i64>, pub git_commit: Option<String>,
                    pub git_dirty_hash: Option<String>, pub bundle: Option<String>, pub client_host: Option<String>,
                    pub targets: String, pub pinned: bool,
                    pub inputs: String,   // JSON: table → version, or {"value": <call>, "blob": <hash>} (spec 5.51, 6.43)
                    pub outputs: String,  // new, JSON: table → the job's last version there (spec 5.51)
                    pub error: Option<String> } // :56
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CallRow { pub id: String, pub job: String, pub op: String, pub call_key: String, pub table: Option<String>,
                     pub status: String, pub rows_out: i64, pub result_blob: Option<String>, pub cursor: Option<String>,
                     pub started: i64, pub finished: Option<i64>, pub base: Option<String> }  // :77
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkerRow { pub name: String, pub process: String, pub host: String, pub env: Option<String>, pub cpu: f64,
                       pub gpu: f64, pub memory: String, pub ops: String, pub transport: String, pub started: i64,
                       pub alive: bool, pub status: WorkerStatus, pub reason: Option<String> }  // :93
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkerStatus { Starting, Running, Waiting, Exited }
impl WorkerStatus { pub fn as_str(self) -> &'static str; pub fn parse(s: &str) -> Option<WorkerStatus>; }
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ViewRow { pub name: String, pub sql: String, pub params: String, pub stored: bool }
#[derive(Clone, Debug)]
pub struct Identity { pub table: String, pub part: String, pub key: String, pub code: String }
#[derive(Clone, Debug)]
pub struct Writer { pub job: String, pub complete: bool, pub code: WriterCode, pub limited: bool }
#[derive(Clone, Debug, PartialEq)]
pub enum WriterCode { Recorded(String), NotComputed, Unrecorded }
/// new: a `kept` row (`keep=`, memory note `keep-approved`).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct KeptRow { pub name: String, pub op_key: String, pub keeps: String }
/// new: a `leases` row (spec 5.51), one per lease. `sets`: the JSON of its
/// `fg_protocol::SetRange`s (`fg.nodes.leases`). `status`: `running` at lease, `done` at its
/// `lease_done`, `moved` when fenced by a re-lease or hand-off, `cancelled` when fenced in a
/// cancel.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LeaseRow { pub job: String, pub generation: u64, pub node: String, pub sets: String,
                      pub status: String, pub started: i64, pub finished: Option<i64> }
```

| Item | What | Rule | Lines |
|---|---|---|---|
| 13 row types and 2 enums | catalog rows | spec 5.51 | 115 |

Requests: none. Sum 115 / 120.

---

## 29. `sql/engine.rs` (budget 380, from 1,634)

```rust
/// What SQL needs from the catalog. The coordinator implements it on `Catalog`; a node
/// implements it with `ControlPlane::head`/`job_status` and the lease's recipes and view
/// definitions, so nodes hold no catalog and make no catalog query (spec 5.47).
pub trait CatalogView: Send + Sync {
    /// The head and its body (manifest bytes, tail rows; spec 3.31 `InputHead`).
    fn head(&self, table: &str, at: Option<&VersionRef>) -> BoxFuture<'_, Result<(InputHead, Body)>>;
    fn job_status(&self, job: &str) -> BoxFuture<'_, Result<Option<String>>>;
}
pub use fg_protocol::{VersionRef, Params};
pub const POS_CARRY: &str = "__fg_pos";                                       // S/sql/engine.rs:71, kept
pub struct SqlEngine {
    ctx: SessionContext,
    tables: Arc<Tables>,
    catalog: Arc<dyn CatalogView>,
    project: String,
    system: Option<(Arc<Catalog>, Arc<dyn Fleet>)>,                            // new: coordinator only
    projects: Option<Arc<dyn Projects>>,                                       // cross-project reads (kept, :86)
    opened: Mutex<HashMap<(String, u64), Dataset>>,                            // one dataset per (table, version)
    /// new (spec 5.61): queries run by this process (`_native.Runtime._sql_queries()`).
    queries: AtomicU64,
    /// new (spec 5.61, 5.57): the SQL `Budget` and spill directory
    /// (`BlockCache::dir("spill")`); None in test mode = DataFusion's defaults.
    memory: Option<(usize, PathBuf)>,
}
impl SqlEngine {
    pub fn new(tables: Arc<Tables>, catalog: Arc<dyn CatalogView>, project: &str) -> Self;
    /// new: every `SessionContext` gets a `FairSpillPool` of `bytes` and a `DiskManager` on
    /// `spill_dir`; a hash join past it fails with "query needs more than <budget> of memory
    /// for a join; FG_SQL_MEMORY raises it" (spec 5.61).
    pub fn with_memory(self, bytes: usize, spill_dir: PathBuf) -> Self;
    /// new: the `queries` count (spec 5.61).
    pub fn queries(&self) -> u64;
    /// The one parse (`parse`), the AST steps (`rewrite::bind_params`, version refs, views),
    /// then `SessionState::statement_to_plan` (spec 3.31, 5.47, dedup H15).
    pub async fn sql(&self, query: &str, params: &Params) -> Result<SendableRecordBatchStream>;
    /// A view's SQL over in-memory inputs (set-based views at their end, spec 6.25).
    pub async fn sql_over(&self, query: &str, inputs: BTreeMap<String, MemTable>) -> Result<SendableRecordBatchStream>;
    /// new: `sql` with the client's unplanned recipes for `fg.current`/`fg.recipes`
    /// (UA082, F5b.23).
    pub async fn sql_with(&self, query: &str, params: &Params, recipes: &[RecipeRow]) -> Result<SendableRecordBatchStream>;
    /// new: coordinator: registers the `fg.*` providers (system.rs) on this engine.
    pub fn with_system(self, catalog: Arc<Catalog>, fleet: Arc<dyn Fleet>) -> Self;
    pub fn serve_projects(&mut self, projects: Arc<dyn Projects>);           // :204, kept
    pub fn tables(&self) -> &Arc<Tables>;                                    // :208, kept
}
/// Cross-project table names (`org.project.table` reads with `share`, kept, :86).
pub trait Projects: Send + Sync {
    fn engine<'a>(&'a self, project: &'a str) -> BoxFuture<'a, Result<Arc<SqlEngine>>>;
}
pub fn project_table(name: &str) -> Option<(&str, &str)>;                    // :96
/// new (spec 5.47): the one parse of a query: `DFParser::parse_sql_with_dialect(sql,
/// &FgDialect)` (datafusion-sql 54.1.0 `src/parser.rs:468`); exactly one statement, else
/// `Sql("expected one SQL statement")`. `classify`, `ref_shape`, the table lists and every
/// rewrite take the returned AST.
/// Defined here (`sql/engine.rs`); reached as `fg_store::sql::parse` and `fg_store::parse`
/// (lib.rs re-exports), one function.
pub fn parse(sql: &str) -> Result<Statement>;
/// new (spec 8.2): true when every name in `rewrite::referenced_tables(stmt)` is one of
/// `system::CATALOG_TABLES` (the catalog- and memory-backed `fg.*` tables). `fg sql`, the
/// client, the ui and `ProjectHost::sql` route such a query to the coordinator, others to a
/// data node. A query naming no table is false.
pub fn catalog_only(stmt: &Statement) -> bool;
/// Table names a query reads (kept, `S/sql/engine.rs:1095`; callers `FG/lib.rs:347`,
/// `PY/client.rs:247`); now over the AST of `parse`.
pub fn table_data(sql: &str) -> Result<Vec<String>>;
// Today's `engine::bind(sql, params) -> String` goes (dedup D19). A caller that bound text
// (the view key, `C/coordinator.rs:798-807`) now does `parse`, `rewrite::bind_params(&mut
// stmt, params)`, `rewrite::normalized_sql(&stmt)`.
// private
async fn register_refs(&self, stmt: &mut Statement) -> Result<()>;           // `FOR VERSION AS OF` → versioned names on the AST, opened through `CatalogView::head` + `Tables::open`
async fn register_table(&self, name: &str, head: &InputHead, body: &Body) -> Result<()>;
async fn register_external(&self, stmt: &Statement) -> Result<()>;           // `external::register` per external name
/// config, `functions::register`, `current::udf`, `json::register`; `with_information_schema(true)`
/// with the project's tables under their names; the spill pool of `memory` (spec 5.61).
fn session(memory: Option<&(usize, PathBuf)>) -> SessionContext;
```

`Statement` is `datafusion::sql::parser::Statement`. Today's `Snapshot`, `client_snapshot`,
`dataframe`, `ordered`, `duplicate_id`, `addresses`, `system_since`, `ReadPosition`,
`cursor_position` (`S/sql/engine.rs:48-1095`) go: their callers are the committed-read paths
of `E/stages/view.rs` and `table.rs` that spec §5 "Deleted" removes. `table_data` stays
because the runtime still calls it (above).

| Item | What (in → out) | Errors | Rule | Requests | Lines |
|---|---|---|---|---|---|
| `CatalogView`, `Projects`, consts | traits | – | spec 5.47 | – | 15 |
| `SqlEngine`, `new`, `tables`, `serve_projects`, `with_system` | engine over one project | – | spec §5 | 0 | 40 |
| `with_memory`, `queries`, the `session` changes | spill pool, query count, information_schema, JSON functions | `Sql` "query needs more than <budget> of memory for a join; FG_SQL_MEMORY raises it" | spec 5.61 | 0 | 25 |
| `sql`, `sql_with` | query, params → stream; one parse, AST rewrites (bind, refs), `statement_to_plan`; job and call refs through `CatalogView::head` (`sql/refs.rs` errors) | `Sql`; `VersionGone{job}`, "job is running", "not a call" (UD036, UD047, US016) | spec 5.47, 6.8, LJ057 | head: 0 (notices, memory) or 1 coordinator request; data reads as `scan` | 90 |
| `sql_over` | in-memory inputs → stream | `Sql` | spec 6.25 | 0 | 20 |
| `project_table`, `parse`, `table_data`, `catalog_only` | helpers | `Sql` | spec 5.47, 8.2 | 0 | 35 |
| `register_refs`, `register_table`, `register_external`, `session` | opens each referenced version once per engine; AST in, no text | `Sql`, `Storage` | spec 3.31 `InputHead`, 5.47 | as `Tables::open` (0) | 140 |

Sum 365 / 380 (−4%; dedup H15 −10 (no re-parse), D19 −5, `parse` +5, `table_data` +5,
`catalog_only` +5).

---

## 30. `sql/provider.rs` (budget 160, from 292)

```rust
pub(crate) struct LanceProvider { dataset: Arc<Dataset>, schema: SchemaRef, extra: Option<Extra>,
                                  /// new: rows of `calls_recent` versions not yet in a fragment (§4.6)
                                  pending: Option<RecordBatch> }
#[derive(Debug, Clone, Copy)]
pub(crate) enum Extra { RowAddr, RowOffset }                                  // :27
impl Extra { pub(crate) fn name(self) -> &'static str; }                     // :35
pub(crate) fn lance_provider(ds: Dataset) -> Arc<LanceProvider>;             // :43
pub(crate) fn extra_provider(ds: Dataset, extra: Extra) -> Arc<LanceProvider>; // :53
/// new: `fg.calls` = the table ∪ `calls_recent` ∪ its pending records (`InputHead.rows`).
pub(crate) fn calls_provider(calls: Dataset, recent: Dataset, pending: Option<RecordBatch>) -> Arc<dyn TableProvider>;
#[async_trait]
impl TableProvider for LanceProvider {
    fn as_any(&self) -> &dyn Any;
    fn schema(&self) -> SchemaRef;
    fn table_type(&self) -> TableType;
    async fn scan(&self, state: &dyn Session, projection: Option<&Vec<usize>>, filters: &[Expr], limit: Option<usize>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>>;
    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> datafusion::error::Result<Vec<TableProviderFilterPushDown>>;
}
#[derive(Debug)]
pub(crate) struct RefProvider { refs: Dataset, input: Dataset, target: RefTarget, schema: SchemaRef } // :190
pub(crate) fn ref_provider(refs: Dataset, input: Dataset, target: RefTarget) -> Result<Arc<RefProvider>>; // :197
#[async_trait]
impl TableProvider for RefProvider { /* same five methods */ }
```

| Item | What | Errors | Rule | Requests | Lines |
|---|---|---|---|---|---|
| `LanceProvider`, `Extra`, 2 constructors, impl | Lance scan with filter pushdown, internal columns hidden | DataFusion errors | kept | as `scan` | 85 |
| `calls_provider` | union with pending rows | – | §4.6 "calls_recent", §6.4 | 0 extra | 25 |
| `RefProvider`, `ref_provider`, impl | stored views as references | `VersionGone` | design §8 | as `read_refs` | 45 |

Sum 155 / 160.

---

## 31. `sql/refs.rs` (budget 120, from 155)

```rust
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RefShape { pub table: String, pub columns: Option<Vec<(String, String)>>, pub filter: Option<String> } // :12
pub fn ref_shape(stmt: &Statement) -> Option<RefShape>;                       // :28; AST of `engine::parse` (spec 5.47)
/// new (spec 6.8): job refs on the coordinator: `jobs.outputs` (`Catalog::job_version`, or
/// the in-memory map `known`), else `jobs.inputs`, a running job → error.
pub async fn resolve_job_ref(catalog: &Catalog, project: &str, job: &str, table: &str,
                             known: Option<u64>) -> Result<(u64 /* version */, u64 /* manifest_size */)>;
/// new: a call ref (`FOR VERSION AS OF '<call id>'`, spec 6.8): the call's `calls` row; per input table the cursor's `{version, rows}` (the reader
/// reads the first `rows` rows in `Order::Pos`, all when None), for its output the version
/// holding its last committed rows. Returns (version, manifest_size, rows). Errors: "call
/// <id> is still running"; "call <id> did not read <table>"; `VersionGone` naming the job.
pub async fn resolve_call_ref(catalog: &Catalog, project: &str, call: &str, table: &str)
                              -> Result<(u64, u64, Option<u64>)>;
/// new: the texts (UD036, UD047, US016).
pub fn job_running(job: &str) -> fg_core::Error;                              // Sql("job <j> is running")
pub fn not_a_call(id: &str) -> fg_core::Error;                                // Sql("<id> is not a call")
pub fn version_gone(job: &str) -> fg_core::Error;                             // VersionGone(job)
fn name(i: &Ident) -> String;                                                 // :20
```

| Item | What | Errors | Rule | Requests | Lines |
|---|---|---|---|---|---|
| `RefShape`, `ref_shape`, `name` | kept, over the AST | – | spec 5.47 | 0 | 55 |
| `resolve_job_ref` | as documented | the three errors | spec 6.8, LJ057 | catalog only | 35 |
| `resolve_call_ref` | as documented | `not_a_call`; "still running"; "did not read"; `VersionGone` | spec 6.8, US016 | catalog only | 20 |
| error builders | – | – | UD036, UD047 | 0 | 10 |

Sum 120 / 120.

---

## 32. `sql/classify.rs` (budget 310, from 953)

```rust
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Arm {                                                              // S/sql/classify.rs:17, kept fields
    pub sql: String, pub stream: Option<String>, pub parents: Vec<String>, pub driving: Option<String>,
    pub lookups: Vec<String>, pub inputs: Vec<String>, pub keyed: Vec<String>, pub keeps_id: bool,
    /// new: a plain LEFT JOIN of children on `_parent` = `_id` (UA057); the planner keeps
    /// it row-local only when the children table is the output of a 1→N op of the parent
    /// table in the same job, else makes the view set-based (spec 5.47).
    pub parent_join: Option<ParentJoin>,
    /// new (spec 5.61): per relation in `keyed`, the driving table's key column,
    /// `"_id"` or `"_parent"` (`d._parent [NOT] IN (SELECT _id FROM r)` keys on `_parent`).
    pub key_columns: BTreeMap<String, String>,
}
/// new
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParentJoin { pub children: String, pub parent: String }
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ViewShape { RowLocal { arms: Vec<Arm>, union: bool, monotone: bool }, SetBased { reason: String } }
impl ViewShape { pub fn is_set_based(&self) -> bool; }                        // :56
/// `monotone` is false when a query reads one table twice or has an outer join (spec 5.47).
/// Every function here takes the AST of `engine::parse`; a caller holding text (the planner,
/// the `_native` functions) parses once and passes the statement (spec 5.47, dedup H15).
/// SQL only: every referenced table counts as live, no `upstream`, lookups allowed.
pub fn classify(stmt: &Statement) -> Result<ViewShape>;                       // S/sql/classify.rs:42
/// new: today's full form (`:584`), which the planner calls with the graph's live inputs
/// (spec §5 names `classify`; the planner needs `live`, so both stay; one walk).
pub fn classify_with(stmt: &Statement, live: &BTreeSet<String>, upstream: &dyn Fn(&str, &str) -> bool,
                     lookup_ok: &dyn Fn(&str) -> bool) -> Result<ViewShape>;
pub fn reads_unversioned(stmt: &Statement) -> bool;                           // :653
pub fn selects_id(stmt: &Statement) -> Option<bool>;                          // :693
// private: the sqlparser walk (arms of a UNION ALL chain, joins on `_id`/`_parent`, set-based reasons)
fn arms(q: &Query) -> Result<Vec<Select>>;
fn arm(s: &Select, live: &BTreeSet<String>, upstream: &dyn Fn(&str, &str) -> bool, lookup_ok: &dyn Fn(&str) -> bool) -> Result<Result<Arm, String>>;
fn joins(s: &Select) -> Vec<JoinInfo>;
struct JoinInfo { left: String, right: String, kind: JoinKind, on: OnShape }
fn reads_twice(q: &Query) -> bool;                                            // monotone false
```

| Item | What | Errors | Rule | Requests | Lines |
|---|---|---|---|---|---|
| `Arm`, `ParentJoin`, `ViewShape` | types | – | spec §5 | – | 30 |
| `classify`, `classify_with` | AST → shape | `Sql` for a statement that is not a query | spec 5.47, UA057, US070 | 0 | 35 |
| `reads_unversioned`, `selects_id` | kept, over the AST | – | spec 5.47 | 0 | 30 |
| private walk | arms, joins, reasons; `keyed_relations` also keys on `d._parent [NOT] IN (SELECT _id FROM r)` | `Sql` | spec 5.61 | 0 | 208 |

Sum 303 / 310 (−2%; dedup H15 −10: no parse here).

---

## 33. `sql/rewrite.rs` (budget 150, from 537)

```rust
/// spec 3.31 `Params` (JSON values; "fg-store binds them to ScalarValue"): on the parsed
/// statement, replaces each placeholder (sqlparser 0.62 gives `?`, `$n` and `:name` as
/// `Value::Placeholder`, `src/parser/mod.rs:12052-12067`; `?` counts up from 1) by the AST
/// literal of today's `literal` (`S/sql/rewrite.rs:40-51`): null → `NULL`, bool, number,
/// string → quoted string, array → `make_array(..)` of its elements, object → quoted JSON
/// text. DataFusion plans those literals to `ScalarValue`s. Literals, not
/// `with_param_values`, because a view's key is `normalized_sql` of the bound statement
/// (today `C/coordinator.rs:798-807`), so two views that differ only in params keep two keys.
/// No text is spliced and nothing is re-parsed (dedup H15). Errors: today's
/// "missing parameter <n>" / ":<name>".
pub fn bind_params(stmt: &mut Statement, params: &Params) -> Result<()>;      // today `:54` (text form)
pub fn versioned_name(table: &str, version: &VersionRef) -> String;           // :121
pub fn split_versioned(name: &str) -> Option<(String, VersionRef)>;           // :129
/// `FOR VERSION AS OF` on the AST (spec 5.47): `'job-…'` → `Job`, `'call-…'` → `Call`, a
/// number → `Version(n)` (an external table's snapshot); each reference is renamed in place
/// to its `versioned_name`. Other strings, and a number on a fieldgraph table, fail with
/// today's texts when the engine resolves them (`S/sql/engine.rs:821-826`).
pub fn rewrite_versions(stmt: &mut Statement) -> Result<Vec<(String, VersionRef)>>; // :140
/// key of a view: the statement, after `bind_params`, printed with unquoted identifiers
/// folded to lower case (so params are part of the key, as today)
pub fn normalized_sql(stmt: &Statement) -> String;
/// The tables the statement reads (FROM/JOIN relations over the AST), without the names its
/// own `WITH` clauses define and without derived-table aliases, so `View.inputs`, which the
/// client fills from it, never names a CTE (spec 4.7: the diagram draws `View.inputs`). [+3]
pub fn referenced_tables(stmt: &Statement) -> Vec<String>;
pub fn identifiers(stmt: &Statement) -> BTreeSet<String>;                     // :368
pub fn sources_sql<'a>(arms: impl IntoIterator<Item = (&'a str, &'a str, Option<&'a str>, u64)>) -> String; // :264, (name, table, column, rank) → `_source` arms UNION ALL
```

`VersionRef` is `fg_protocol::VersionRef`; today's own `VersionRef{Id(String),
Snapshot(u64)}` at `:14` goes (one type, spec 3.31).

| Item | What | Errors | Rule | Lines |
|---|---|---|---|---|
| `bind_params` | placeholders → AST literals | `Sql` for a missing parameter | spec 3.31 `Params` | 35 |
| `versioned_name`, `split_versioned`, `rewrite_versions` | version refs, renamed on the AST | `Sql` | spec 5.47, 6.8 | 40 |
| `normalized_sql`, `referenced_tables`, `identifiers` | view key, inputs, over the AST | – | spec 5.47 | 40 |
| `sources_sql` | writer arms | – | UD041 | 15 |

Requests: none. Sum 130 / 150 (−13%; dedup H15: no re-parse or text splice).

---

## 34. `sql/functions.rs` (budget 177, reused: `S/sql/functions.rs` copied unchanged)

```rust
pub(crate) fn register(ctx: &SessionContext);                                 // :20, UDFs and the analyzer rule
#[derive(Debug, PartialEq, Eq, Hash)]
struct MapConcat { signature: Signature }                                     // :32
impl ScalarUDFImpl for MapConcat {                                            // :36
    fn as_any(&self) -> &dyn Any; fn name(&self) -> &str; fn signature(&self) -> &Signature;
    fn return_type(&self, args: &[DataType]) -> datafusion::error::Result<DataType>;
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> datafusion::error::Result<ColumnarValue>;
}
#[derive(Debug)]
struct InSubqueryInSelect;                                                    // :114
impl AnalyzerRule for InSubqueryInSelect {
    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> datafusion::error::Result<LogicalPlan>;
    fn name(&self) -> &str;
}
fn has_in_subquery(e: &Expr) -> bool;                                         // :174
```

| Item | What | Rule | Requests | Lines |
|---|---|---|---|---|
| all | UDFs | §7.1 | 0 | 177 |

Sum 177 / 177.

---

## 35. `sql/current.rs` (budget 50, from 156)

```rust
pub(crate) fn udf() -> ScalarUDF;                                             // :58, `fg.current(...)` marker
pub(crate) fn unwrap_current(filter: Expr) -> Expr;                           // :68
/// new: the current-definition rows from the catalog recipes plus the client's unplanned
/// ones (§2.5 `ProjectHost::sql` `recipes`), the later definition winning.
pub(crate) fn current(recipes: &[RecipeRow], unplanned: &[RecipeRow]) -> Vec<RecipeRow>;
```

| Item | What | Rule | Requests | Lines |
|---|---|---|---|---|
| all three | current definitions (`fg.ops WHERE current`) | kept, UA082 | 0 | 50 |

Sum 50 / 50.

---

## 36. `sql/writers.rs` (budget 50, from 79)

```rust
/// `_source` writer arms of `TableSource::Writers` tables (kept, `S/sql/writers.rs:14`).
pub async fn resolve_writers(catalog: &Catalog, project: &str, graph: &mut GraphSpec) -> Result<()>;
/// Records the job's writers (kept, `:67`), in the job's catalog transaction.
pub async fn record_writers(tx: &mut CatalogTx<'_>, project: &str, graph: &GraphSpec, job: &str) -> Result<()>;
```

`GraphSpec` is `fg_protocol::GraphSpec`.

| Item | What | Errors | Rule | Lines |
|---|---|---|---|---|
| both | writer arms from `sources` rows | `Catalog`, `Definition` for an unknown writer | UD041, §6 "several writers per table" | 45 |

Sum 45 / 50.

---

## 37. `sql/external.rs` (budget 400, from `sql/external/*` 1,019)

open-fixes §2: nodes read external tables themselves; the coordinator reads external
metadata only to name the current snapshot in an `ExternalUnversioned` refusal.

```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExternalKind { Iceberg, Delta, Parquet }                             // :36
impl ExternalKind { pub fn prefix(self) -> &'static str; }                    // :43
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExternalTable { pub kind: ExternalKind, pub name: String }         // :54
pub fn parse_external(name: &str) -> Option<ExternalTable>;                   // :60
pub struct Resolved { pub snapshot: u64, pub files: Vec<Url> }                // :75
pub async fn resolve(t: &ExternalTable, snapshot: Option<u64>) -> Result<Resolved>;  // :134
pub async fn current_snapshot(name: &str) -> Result<u64>;                     // :143
/// Registers the table under `name` at `snapshot` (else the current one); returns the
/// snapshot read (open-fixes §2, `S/sql/external/mod.rs:149-160`).
pub async fn register(ctx: &SessionContext, name: &str, t: &ExternalTable, snapshot: Option<u64>) -> Result<u64>;
pub(crate) fn ext_err(msg: impl std::fmt::Display) -> fg_core::Error;         // :80
pub(crate) fn location_url(loc: &str) -> Result<Url>;                         // :85
pub(crate) fn store_for(url: &Url) -> Result<(Arc<dyn ObjectStore>, ObjectPath)>; // :95, `AWS_*`/`GOOGLE_*` credentials
pub(crate) async fn read_bytes(url: &Url) -> Result<Vec<u8>>;                 // :124
async fn provider(ctx: &SessionContext, files: &[Url]) -> Result<Arc<dyn TableProvider>>;
mod iceberg { pub(super) async fn resolve(name: &str, snapshot: Option<u64>) -> Result<Resolved>; }   // + avro manifest reader
mod avro    { pub(super) fn manifest_entries(bytes: &[u8]) -> Result<Vec<(String, i32 /* status */, i32 /* content */)>>; }
mod delta   { pub(super) async fn resolve(url: &Url, snapshot: Option<u64>) -> Result<Resolved>; }
mod parquet { pub(super) async fn resolve(url: &Url, snapshot: Option<u64>) -> Result<Resolved>; }
```

| Item | What | Errors (today's texts) | Rule | Requests (NS, from the node) | Lines |
|---|---|---|---|---|---|
| kinds, names, `parse_external`, `Resolved` | – | – | sql.md "External tables" | – | 40 |
| `resolve`, `current_snapshot`, `register`, `provider` | snapshot → file list → a Parquet provider | "iceberg.<name>: tables with delete files are not supported", "delta: deletion vectors are not supported", "delta: partitioned tables are not supported", a Parquet id that no longer matches names the current id | open-fixes §2 | Iceberg 3 steps, Delta 2, Parquet 1, then data GETs | 60 |
| helpers | URLs, stores, reads | `Storage` | – | 1 per read | 40 |
| `iceberg` + `avro` | metadata JSON, manifest list, manifests | as above | – | 3 | 140 |
| `delta` | `_delta_log` LIST + JSON | as above | – | 2 | 80 |
| `parquet` | LIST of the directory; snapshot = hash of the listing | as above | – | 1 (+1 per 1,000 files) | 35 |

Sum 395 / 400.

---

## 38. `system.rs` (budget 350, from `system/*` 1,592)

```rust
pub fn register_system(ctx: &SessionContext, catalog: &Catalog, tables: &Tables, fleet: Arc<dyn Fleet>);
/// Each method takes the caller's `Access` (UC058). A job being cancelled shows as
/// `running` in `fg.jobs`; there is no `cancelling` status (UC073, risks-fieldgraph K6).
pub trait Fleet: Send + Sync {
    fn edges(&self, who: &Access) -> RecordBatch;
    fn projects(&self, who: &Access) -> RecordBatch;
    fn nodes(&self, who: &Access) -> RecordBatch;
    /// new (spec 5.62): the coordinator's in-memory definitions of `project`
    /// (recipes, views, every writer with its rank), updated by its own writes; `fg.tables`
    /// and `fg.ops WHERE current` are built from them with no catalog query per table.
    fn definitions(&self, who: &Access, project: &str) -> Arc<Definitions>;
}
/// new (spec 5.62): what `Fleet::definitions` returns. Coordinator only: nodes' `CatalogView`
/// carries no definitions (spec 5.47), so `fg.*` providers exist only under `with_system`.
#[derive(Clone, Debug, Default)]
pub struct Definitions {
    pub recipes: Vec<RecipeRow>,
    pub views: Vec<ViewRow>,
    /// table → every writer (op and table writers) with its rank.
    pub writers: BTreeMap<String, Vec<(fg_protocol::Writer, u64)>>,
}
/// new (spec 8.2): the `fg.*` tables served from the catalog or coordinator memory:
/// "fg.jobs", "fg.ops", "fg.recipes", "fg.workers", "fg.versions", "fg.tables", "fg.edges",
/// "fg.projects", "fg.nodes" (not `fg.calls`/`fg.errors`/`fg.logs`, which are Lance tables).
pub const CATALOG_TABLES: [&str; 9];
/// Whose rows `fg.projects` and `fg.nodes` show: one organization's or every organization's
/// (kept, `S/system/fleet.rs:21-29`). The coordinator derives it from the caller's `Access`
/// and carries it in data-node tickets.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Scope { #[default] Org, Cluster }
/// One `fg.projects` row (kept, `S/system/fleet.rs:31-40`).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProjectRow { pub org: String, pub name: String, pub store: String, pub created: i64, pub opened: Option<i64> }
/// One `fg.nodes` row (kept, `S/system/fleet.rs:53-69`); the coordinator builds it from its
/// node entries and leases.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeRow { pub id: String, pub host: String, pub labels: Vec<String>, pub cpu: f64, pub gpu: f64,
                     pub memory: u64, pub budget: u64, pub started: i64, pub alive: bool,
                     pub leases: Vec<NodeLease>, #[serde(default)] pub version: Option<String> }
/// A lease a node holds (today's `system::LeaseRow`, renamed: the catalog's `LeaseRow` is
/// the `leases` table row). `sets`: the lease's `SetRange`s (spec 5.51 `fg.nodes.leases`).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeLease { pub org: String, pub project: String, pub job: String, pub generation: u64,
                       pub sets: Vec<fg_protocol::SetRange> }
/// new: the Arrow rows `Fleet::projects` / `Fleet::nodes` return, from the coordinator's
/// typed rows (today's builders, `S/system/fleet.rs:90-200`).
pub fn projects_batch(rows: &[ProjectRow]) -> RecordBatch;
pub fn nodes_batch(rows: &[NodeRow]) -> RecordBatch;
/// new: schemas of the Lance system tables nodes append to (§6.4; today
/// `S/system/writer.rs:252`, `:364`, `:395`).
pub fn calls_schema() -> SchemaRef;
/// kept (`S/system/writer.rs:52-66`; review-15 B3): where the time of one per-row batch went,
/// in seconds, and the Arrow bytes it moved: `fg.calls` `wait_s`, `blob_s`, `worker_s`,
/// `transfer_s`, `bytes_in`, `bytes_out` (`__init__.pyi:375-377`). `wait`: waiting for a free
/// worker process or the op's `batch=` queue; `blob`: fetching its input blobs; `worker`: in
/// the worker (None, and so `transfer`, when the worker does not report it); `transfer`:
/// sending the batch and its reply. Measured by fg-node `RowOp::run`.
#[derive(Clone, Copy, Debug, Default)]
pub struct CallTimes { pub wait: f64, pub blob: f64, pub worker: Option<f64>, pub transfer: Option<f64>,
                       pub bytes_in: u64, pub bytes_out: u64 }
/// kept (`S/system/writer.rs:25-47`; review-15 B3): one `fg.calls` row as a node builds it,
/// one field per column of `calls_schema()`: id, job, op, op_key, call_key, partition, worker,
/// attempt, started, finished, status, rows_in, rows_out, rows_cached, cursor, gpu_seconds,
/// the time split (`times`; None → the six columns NULL, "NULL for other calls"), args.
#[derive(Clone, Debug)]
pub struct CallEvent { pub id: String, pub job: String, pub op: String, pub op_key: String,
                       pub call_key: Option<String>, pub partition: u32, pub worker: String, pub attempt: u32,
                       pub started: i64, pub finished: Option<i64>, pub status: String,
                       pub rows_in: u64, pub rows_out: u64, pub rows_cached: u64, pub cursor: Option<String>,
                       pub gpu_seconds: f64, pub times: Option<CallTimes>,
                       pub args: Option<Arc<Vec<(String, String)>>> }
/// kept (`S/system/writer.rs:252-300` `calls_batch`; review-15 B3): the rows of `events` in
/// `calls_schema()`; the one builder of node-written `fg.calls` rows (fg-node `report_call`).
pub fn calls_rows(events: &[CallEvent]) -> Result<RecordBatch>;
pub fn errors_schema() -> SchemaRef;
pub fn logs_schema() -> SchemaRef;
/// new: `system/<name>.lance` names: `fg.calls` → "calls", `calls_recent`, "errors", "logs".
pub fn system_table(name: &str) -> Option<&'static str>;
// private: one provider per catalog-backed table (lazy: the query runs at scan)
struct CatalogTable { name: &'static str, schema: SchemaRef, project: String, catalog: Catalog, rows: fn(&Catalog, &str) -> BoxFuture<'_, Result<RecordBatch>> }
#[async_trait] impl TableProvider for CatalogTable { /* as_any, schema, table_type, scan */ }
struct FleetTable { name: &'static str, schema: SchemaRef, fleet: Arc<dyn Fleet>, who: Access }
#[async_trait] impl TableProvider for FleetTable { /* same */ }
fn jobs_rows(c: &Catalog, p: &str) -> BoxFuture<'_, Result<RecordBatch>>;      // fg.jobs
fn ops_rows(c: &Catalog, p: &str) -> BoxFuture<'_, Result<RecordBatch>>;       // fg.ops (with `current`, `keeps`)
fn recipes_rows(c: &Catalog, p: &str) -> BoxFuture<'_, Result<RecordBatch>>;   // fg.recipes
fn workers_rows(c: &Catalog, p: &str) -> BoxFuture<'_, Result<RecordBatch>>;   // fg.workers
fn versions_rows(c: &Catalog, p: &str) -> BoxFuture<'_, Result<RecordBatch>>;  // fg.versions: `table_versions` rows of kinds job and edit only (spec 5.49), `jobs` as a list column
/// fg.tables from `Fleet::definitions` (4i.11). `doc`: the last non-None `TableSpec.doc`
/// among the stored job graphs that defined the table, else its op's doc
/// (`S/system/definitions.rs:260-263`, `:498`; open-fixes UA050).
fn tables_rows(d: &Definitions, c: &Catalog, p: &str) -> BoxFuture<'_, Result<RecordBatch>>;
```

`fg.calls` in a process that got no `Committed` for `calls_recent` (test mode, another
process): `calls_provider`'s `pending` comes from the head's `fg.pending_from` manifests
(≤ 32 GETs, cached by version; open-fixes UC002). `Job.progress()` there reads
`Catalog::job_progress` (1 catalog query).

`Access` is `crate::auth::registry::Access`.

| Item | What | Errors | Rule | Requests | Lines |
|---|---|---|---|---|---|
| `register_system` | registers `fg.jobs`, `fg.ops`, `fg.recipes`, `fg.workers`, `fg.versions`, `fg.tables`, `fg.edges`, `fg.projects`, `fg.nodes`, and `fg.calls`/`fg.errors`/`fg.logs` as Lance providers (`fg.calls` through `provider::calls_provider`) | – | §6.4 | 0 at register | 30 |
| `Fleet`, `Definitions` | trait; in-memory definitions | – | UC058, spec 5.62 | – | 14 |
| `CATALOG_TABLES`, `Scope`, `ProjectRow`, `NodeRow`, `NodeLease`, 2 batch builders | kept rows and their Arrow form (today's `fleet.rs`) | – | spec 5.51, 8.2 | – | 50 |
| schemas, `system_table` | the three Lance system tables' columns (with the `fg.calls` time split, `args`, `partition`) | – | §6.4 | – | 70 |
| `CallTimes`, `CallEvent`, `calls_rows` | kept from `S/system/writer.rs:25-66`, `:252-300` (review-15 B3): one node-written `fg.calls` row → Arrow in `calls_schema()` | `Storage` (Arrow) | `__init__.pyi:373-378` | – | 45 |
| `CatalogTable`, `FleetTable` + impls | providers | DataFusion errors | – | catalog only | 70 |
| 6 row builders | catalog rows → Arrow | `Catalog` | §6.4, `__init__.pyi:391-393` | catalog only | 170 |

Sum 449 / 350 (+28%: the fleet row types and builders the coordinator needs, kept from
`S/system/fleet.rs`, were not in the budget; review-15 B3: the `fg.calls` row builder kept from
`S/system/writer.rs`, +45, which the deleted `SystemWriter` carried).

---

## 39. `gc.rs` (budget 430, from `cache/gc.rs` 818 + `cache/history.rs` 269)

```rust
// gc.rs: plans only; every commit goes through the per-table queue
pub const GC_INTERVAL: Duration = Duration::from_secs(3600);   // the hourly timer (UD042-UD044)
/// Retention pass (`fg gc [target]`, hourly): deletes collected jobs' tags first (risks-lance
/// R18), then returns the commits to queue. Spares files named by queued or in-flight parts
/// and by uncommitted node PUTs (`Publisher::live_files`, UD048, LJ061), and every file the
/// current head manifest names (`Head.manifest`, in memory: 0 requests); uses the per-version
/// file list in `table_versions.files` (LJ060). Lists each table's `data/` prefix and
/// `blobs/` once per run and deletes files older than `keep` that no version, no
/// head and no live part names. `keep` is the retention window (spec 5.55), parsed by the
/// caller with `retention` below (None → 7 days): the `gc` request's `retention` (the
/// client's `FG_RETENTION`), local `fg gc`'s and test mode's own `FG_RETENTION`, or the
/// coordinator's for the hourly run; the datasets `target` names get window 0, as today
/// (`S/cache/gc.rs:226-234`). The one `keep` goes to `collected_jobs`,
/// `removable_versions`, `cache_entries` and `sweep_prefix` (`older_than = now − keep`). Besides tagged and pinned versions it spares every version
/// named by `jobs.inputs` of a running job, by the cursor of a call whose record is `running`
/// or whose job is running, by any call row's `{"version": v}` cursor
/// (`Catalog::cursor_versions`, spec 6.41) (catalog reads), and by `live.live_versions`
/// (spec 5.60). It `BlockCache::release`s the manifest copy of each version it removes and
/// the deletion files it deletes (spec 5.2). One
/// function (spec 5.60 `collect(.., live_versions)`): test mode and `fg gc` without
/// `FG_CLUSTER` pass `&Collect::default()`. Batches are kind `Gc` (spec 5.49).
pub async fn collect(tables: &Tables, catalog: &Catalog, project: &str, target: Option<&str>,
                     keep: Duration, now: SystemTime, live: &Collect) -> Result<(Vec<CommitBatch>, Collected)>;
/// new (spec 5.60): the coordinator's in-memory live set.
#[derive(Clone, Debug, Default)]
pub struct Collect {
    /// files named by queued or in-flight parts and uncommitted node PUTs (`Publisher::live_files`).
    pub live_files: KeySet,
    /// (table URI, version) of the `InputHead.version` of every live lease.
    pub live_versions: Vec<(String, u64)>,
}
/// The `p.gc()` report, returned as that dict (`__init__.pyi:236-238`).
#[derive(Clone, Debug, Default, Serialize)]                                   // new: derives
pub struct Collected { pub jobs_collected: u64, pub jobs_forgotten: u64, pub versions_removed: u64, pub bytes_removed: u64,
                       pub cache_entries_removed: u64, pub blobs_removed: u64, pub copies_removed: u64,
                       pub workers_removed: u64, pub columns_dropped: u64 }
impl Collected { pub fn to_json(&self) -> serde_json::Value; }               // new (today `GcReport::to_json`, :66)
/// `p.drop(name)`: a table or view (an `Overwrite` with an empty version), `cache:<op>`
/// (a durable tombstone increment, then a `Delete` of every fragment), or a job id (its tags
/// and history, and its `fg.calls`/`fg.errors`/`fg.logs` rows by `DeleteRows::Job` in one
/// cycle of each; user tables get no commit). Refusals (`__init__.pyi:216-227`).
pub async fn drop_plan(tables: &Tables, catalog: &Catalog, project: &str, name: &str) -> Result<Vec<CommitBatch>>;
/// `fg project rm` without a cluster (kept `S/cache/history.rs:226-269`; the coordinator's
/// `Server::remove_project` runs the same after its own checks): refuses with today's texts
/// when another project of `Catalog::projects()` has the same store
/// ("fg project rm <p>: the store <uri> is the store of <others>, not of <p>", forgetting
/// <p>'s catalog rows first when it has no tables and no jobs) or a job is queued or running
/// ("fg project rm <p>: <jobs> is/are queued or running; cancel first"); else
/// `delete_tree` of each table and `cache:<op>` placed in another root (`Tables::store_of`),
/// `CatalogTx::forget_project`, then `delete_tree("")` of the project's store.
pub async fn remove_project(tables: &Tables, catalog: &Catalog, project: &str) -> Result<()>;
/// `FG_RETENTION` parsed, default 7 days (kept, `S/cache/gc.rs:104-113`).
pub fn retention(value: Option<&str>) -> Result<Duration>;
/// new: the datasets a `fg gc <target>` names (today `targets`, :211).
pub async fn targets(tables: &Tables, catalog: &Catalog, project: &str, target: &str) -> Result<BTreeSet<String>>;
// private
async fn collected_jobs(catalog: &Catalog, project: &str, now: SystemTime, keep: Duration) -> Result<Vec<String>>; // unpinned, past retention, no current definition from them
async fn removable_versions(catalog: &Catalog, project: &str, table: &str, tagged: &BTreeSet<u64>, keep: Duration) -> Result<Vec<VersionRow>>;
fn named_files(head: &Head, versions: &[VersionRow]) -> KeySet;               // head files + kept versions' files
async fn sweep_prefix(store: &Store, prefix: &Path, named: &KeySet, live: &KeySet, older_than: SystemTime) -> Result<(u64, u64)>; // files, bytes
fn file_key(path: &str) -> Key;                                               // Key::of(path) for KeySet membership
async fn cache_entries(tables: &Tables, op: &str, live_keys: &KeySet, older_than: SystemTime) -> Result<Option<CommitBatch>>; // dead entries older than the window (kept, `S/cache/gc.rs:498`) → Delete by `__fg_key`
```

`CommitBatch` is `crate::commit::CommitBatch`; `KeySet` is `crate::cache::keyset::KeySet`;
`VersionRow` is `crate::catalog::db::VersionRow`.

| Item | What (in → out) | Errors | Rule | Requests (CS) | Lines |
|---|---|---|---|---|---|
| `GC_INTERVAL`, `Collected`, `to_json` | – | – | spec 5.55, `__init__.pyi:236-238` | – | 20 |
| `collect` | retention pass: tags of collected jobs deleted first, then the batches (cache entry deletes, mostly-deleted rewrites via `compact_gc`, `blobs.lance` prune, `DropColumns`), then deletes of unnamed files older than `keep` (the window the caller parsed with `retention`, spec 5.55); `Collected` counts | `Storage`, `Catalog`; `PermissionDenied` when claimed and not the coordinator (`check_not_claimed`) | spec 5.55, 5.60, UD042-UD050, LJ060, LJ061, R8-B2, R18 | 1 DELETE per tag; 1 LIST per `data/` prefix and `blobs/` (`Retry::run(Retry::STORE)`, spec 3.8); batched DELETEs; the commits go through the queue | 115 |
| `Collect` + the spared versions (running jobs' inputs, running calls' cursors, live leases) | – | `Catalog` | spec 5.60 | 2 catalog queries | 15 |
| `drop_plan` | as documented; refusals: a table or view while a current table or view reads it (other than as a writer) or a running job reads or writes it; a job id while queued or running or while a current definition or a latest version comes from it | `Definition` with today's refusal texts | UD040-UD045, F5b.21 | tag DELETEs for a job id; else 0 (the batches) | 70 |
| `retention`, `targets` | kept | `Definition` for a bad value or target | kept | 0 | 30 |
| `remove_project` | as documented | `NotFound`, `Definition` (today's texts), `Storage`, `Catalog` | kept (`fg project rm`) | LIST + DELETEs per prefix | 35 |
| private | as listed | `Storage`, `Catalog` | spec 5.55 | as `collect` | 180 |

Sum 465 / 430 (+8%: one `collect`, spec 5.60; + `remove_project`, kept from
`S/cache/history.rs`, which had no row).

---

## 40. `sql/json.rs` (spec 5.61: new, 190 lines; no row in spec §13)

JSON functions without `datafusion-functions-json` (spec 5.61). Values are Utf8 JSON text,
parsed with `serde_json` per row.

```rust
/// Registers the nine UDFs and `JsonPlanner` on the state `engine::session` builds
/// (`SessionState::register_udf`, `register_expr_planner`).
pub(crate) fn register(state: &mut SessionState) -> datafusion::error::Result<()>;
/// One implementation, nine names. Arguments: the JSON text, then zero or more path keys,
/// each a Utf8 key or an Int64 array index (`Signature::variadic_any(Volatility::Immutable)`).
/// A missing path, a key into a non-object, an index into a non-array, bad JSON or a NULL
/// input gives NULL; a value of the wrong type for a typed getter gives NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct JsonGet { name: &'static str, out: JsonOut, signature: Signature }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum JsonOut {
    Json,      // json_get, json_get_json → Utf8: the value's JSON text
    Text,      // json_as_text → Utf8: a string unquoted, others as JSON text ('{"a":1}'->>'a' = '1')
    Str,       // json_get_str → Utf8: strings only
    Int,       // json_get_int → Int64
    Float,     // json_get_float → Float64 (integers widen)
    Bool,      // json_get_bool → Boolean
    Contains,  // json_contains → Boolean: the path exists (never NULL for valid JSON)
    Length,    // json_length → UInt64: elements of an array or keys of an object, else NULL
}
impl ScalarUDFImpl for JsonGet {
    fn as_any(&self) -> &dyn Any; fn name(&self) -> &str; fn signature(&self) -> &Signature;
    fn return_type(&self, args: &[DataType]) -> datafusion::error::Result<DataType>; // from `out`
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> datafusion::error::Result<ColumnarValue>;
}
/// `->` → `json_get_json(left, right)`, `->>` → `json_as_text(left, right)`; any other
/// operator → `PlannerResult::Original` (datafusion-expr 54.1.0 `src/planner.rs:156-165`;
/// `RawBinaryExpr.op` is sqlparser's `BinaryOperator::Arrow` / `LongArrow`).
#[derive(Debug)]
pub(crate) struct JsonPlanner;
impl ExprPlanner for JsonPlanner {
    fn plan_binary_op(&self, expr: RawBinaryExpr, schema: &DFSchema) -> datafusion::error::Result<PlannerResult<RawBinaryExpr>>;
}
/// The dialect of `engine::parse`. Forwards every `Dialect` method `GenericDialect`
/// overrides (sqlparser 0.62 `src/dialect/generic.rs`, the wrapper pattern of
/// `src/dialect/mod.rs:1966-1976`), returns `TypeId::of::<GenericDialect>()` from `dialect()`
/// so the parser's `dialect_of!(.. GenericDialect)` checks still hold, and changes one thing
/// (spec 5.61): `get_next_precedence(parser)` (`src/dialect/mod.rs:781`) returns `Some(Ok(25))`
/// when `parser.peek_token_ref()` is `Token::Arrow` or `Token::LongArrow`, else `None`, so
/// every other token keeps Generic's precedence (`get_next_precedence_default`, `:795`;
/// `PgOther` stays 16, `:960-980`). 25 sits above comparisons (`Eq` 20), `LIKE`, `IS` and `|`
/// (21) and below `+`/`-` (30), so `a->>'k' = 'v'` parses as `(a->>'k') = 'v'`.
#[derive(Debug, Default)]
pub struct FgDialect(GenericDialect);
impl Dialect for FgDialect { /* the forwards above, plus dialect() and get_next_precedence() */ }
// private
fn walk<'a>(v: &'a serde_json::Value, path: &[PathKey]) -> Option<&'a serde_json::Value>;
enum PathKey { Key(String), Index(i64) }                                       // negative index counts from the end
fn keys_of(args: &[ColumnarValue], row: usize) -> Option<Vec<PathKey>>;      // scalar or array keys
```

| Item | What | Errors | Rule | Lines |
|---|---|---|---|---|
| `register` | 9 UDFs + planner | – | spec 5.61 | 10 |
| `JsonGet`, `JsonOut`, impl, `walk`, `PathKey`, `keys_of` | per row: parse, walk, convert to the output type | DataFusion `Execution` for a key that is not Utf8 or Int64 | spec 5.61 | 90 |
| `JsonPlanner` | `->`, `->>` | – | spec 5.61 | 15 |
| `FgDialect` | ~70 one-line forwards, `dialect`, `get_next_precedence` | – | spec 5.61 | 75 |

Requests: none. Sum 190 / 190 (spec 5.61).

---

## Per-file counts

Estimates are the sums above; budgets are the spec §13 store rows (total 9,504 for the 39
files). "Flag" = more than 20% off.

| § | File | Estimate | Budget | Off | Flag |
|---|---|---|---|---|---|
| 1 | lib.rs | 27 | 25 | +8% | |
| 2 | layout.rs | 247 | 240 | +3% | |
| 2a | session.rs | 18 new (+280 copied) | not counted (spec §5 "Files") | – | |
| 3 | credentials.rs | 80 | 100 | −20% | at the edge, not past it |
| 4 | auth/policy.rs | 97 | 97 | 0 | |
| 5 | auth/registry.rs | 340 | 350 | −3% | |
| 6 | auth/sts.rs | 75 | 75 | 0 | |
| 7 | tables/mod.rs | 99 | 80 | +24% | placement of moved tables (5.66), `held` for the node's catalog view, `forget_head` (6.13a); accepted, 19 lines |
| 8 | tables/schema.rs | 293 | 310 | −5% | |
| 9 | tables/columns.rs | 142 | 150 | −5% | |
| 10 | tables/open.rs | 233 | 200 | +17% | under the line: `ManifestDelta` both sides (spec 3.31) |
| 11 | tables/write.rs | 451 | 460 | −2% | |
| 12 | tables/read.rs | 250 | 250 | 0 | + `Tables::read_fragment` (30, spec 7.17) |
| 13 | tables/compact.rs | 240 | 245 | −2% | |
| 14 | tables/indexes.rs | 241 | 265 | −9% | |
| 15 | tables/sizes.rs | 235 | 250 | −6% | |
| 16 | tables/refs.rs | 245 | 300 | −18% | |
| 17 | refs.rs | 53 | 53 | 0 | |
| 18 | commit.rs | 495 | 430 | +15% | |
| 19 | cache/keys.rs | 387 | 387 | 0 | |
| 20 | cache/keyset.rs | 188 | 188 | 0 | |
| 21 | cache/probe.rs | 32 | 32 | 0 | |
| 22 | cache/store.rs | 367 | 380 | −3% | |
| 23 | coverage.rs | 325 | 340 | −4% | |
| 24 | blobs.rs | 348 | 370 | −6% | |
| 25 | disk.rs | 560 | 560 | 0 | |
| 26 | catalog/schema.rs | 30 | 30 | 0 | |
| 27 | catalog/db.rs | 697 | 640 | +9% | |
| 28 | catalog/records.rs | 115 | 120 | −4% | |
| 29 | sql/engine.rs | 365 | 380 | −4% | |
| 30 | sql/provider.rs | 155 | 160 | −3% | |
| 31 | sql/refs.rs | 120 | 120 | 0 | |
| 32 | sql/classify.rs | 303 | 310 | −2% | |
| 33 | sql/rewrite.rs | 133 | 150 | −11% | `referenced_tables` skips `WITH` names (+3, spec 4.7) |
| 34 | sql/functions.rs | 177 | 177 | 0 | |
| 35 | sql/current.rs | 50 | 50 | 0 | |
| 36 | sql/writers.rs | 45 | 50 | −10% | |
| 37 | sql/external.rs | 395 | 400 | −1% | |
| 38 | system.rs | 449 | 350 | +28% | fleet row types kept from `S/system/fleet.rs`; `fg.calls` row builder kept from `S/system/writer.rs` (+45, review-15 B3) |
| 39 | gc.rs | 465 | 430 | +8% | |
| | **total (39 rows)** | **9,504** | **9,504** | 0% | |
| 40 | sql/json.rs | 190 | spec 5.61 (no §13 row) | 0 | |
| | **total with json.rs** | **9,694** | **9,694** | 0% | |
| | + session.rs new lines | 9,712 | | | |
| | + `CallTimes`/`CallEvent`/`calls_rows` (review-15 B3) | 9,757 | | | |

The new total stays: it is within 1% of spec §13. The dedup items (one read path, one
eviction loop, one index probe, one parse) save about what the kept items §13 had no row
for add back (placement of moved tables, `remove_project`, the fleet rows, `partitions`).
Copied, not counted: `session.rs` 280 lines (`S/session.rs:155-345` plus its imports and
`LanceSession`); the reused files (policy, sts, refs, keys, keyset, probe, functions) are
counted at their budgets, which equal their current sizes.

## Check: every name of interfaces.md §2.3

Extracted with `grep -oE '(struct|enum|trait|fn|const|type) <name>'` over interfaces.md
lines 956-1405: 132 names. A stricter search (a `fn`/`struct`/`enum`/`trait`/`const`/`type`
definition or a `pub use` of the name in this file) finds each one defined, except `FragKey`
(deleted, spec §5 "Deleted") and the `cell_keys` wrapper of `cache/store.rs` (deleted, dedup
D17; `cache::keys::cell_keys` stays). Three extracted words are not items: `is`, `when` and
`here` come from §2.3 prose ("type when…", "type here…"). Later spec names checked the
same way: `VersionFiles`, `record_leases`, `Catalog::url`, `set_job_outputs`, `rows_changed`,
`fill`, `size`, `parse`, `JsonGet`, `JsonPlanner`, `FgDialect`.

BLOCK_ROWS, Blobs, BlockCache, Catalog, CatalogView, Collected, CommitBatch, Committer,
Coverage, DeleteRows, Edit, FRAGMENT_ROWS, Fleet, FragKey (deleted), FragmentDeletes,
GC_INTERVAL, Head, IdFilter, IdPages, IndexDelta, IndexKind, IndexSpec (re-exported from
fg-protocol), Maintenance, OpCache, Order, PackFile, Probe, ReadFragment, Records,
RewriteGroup, SqlEngine, Store, TableKind, Tables, TakenPart, UpdatePart, VersionKind,
VersionRow, ViewShape, Widen; begin, blobs_uri, build, by_ids, cache_uri, carry, cast_file,
cast_unified, cell_keys (in `cache/keys.rs`), changed_ids, check_not_claimed, claim_commits,
classify (+ `classify_with`), collect, commit, compact, copy_to,
coverage, declare, define_recipe, digest, drop_index, drop_plan, edges, entries,
existing_rows, fetch, find_call, head, here, index_column, index_delta, index_ids,
insert_job, is, job, job_status, jobs, kept, known, latest_call, learn, load, locate,
may_contain, merged_with_old, new, nodes, normalized_sql, open, ops, pack_path, path, pin,
probe, projects, prune, put_file, put_pack, read_ahead, recipes, record, record_calls,
record_coverage, record_op, record_versions, referenced_tables, refill, register_system,
remove, reserve_block, resolve_deletes, scan, set_job_status, sql, sql_over, sweep,
sync_literal, system_uri, table_uri, tag_delete, tag_move, tag_put, uncovered (returns
`Vec<u64>`, spec 5.36), unify, versions, when, wrap, write_cells, write_contract,
write_edit, write_fragment.

`HeadsHandler` (§2.3 names it as `crate::session::HeadsHandler` in prose) is in §2a.
`job_status` and `head` are `CatalogView` methods (sql/engine.rs), backed on nodes by
`ControlPlane` (spec 5.47).

## Check against signatures-base.md

Names used here and their source in signatures-base.md (read 2026-11-25):
`fg_protocol::{Body, BodyBuilder, BodyIdx, CacheHead, CallRecord, Covered, FileRef,
FragmentRef, IndexKind, IndexSpec, IndexPages, InputHead, Params, Part, PosRange,
ProducerRange, TailKeys, VersionRef, WireDataFile, Writer, Pipe, PipeSend, Window, Retry}`,
`fg_core::{Error, Result, Key, StoredKey, Hasher}`. Matches: `TypeConflict{table, column,
detail}`; `PosRange{lo: Vec<i64>, hi: Vec<i64>, call}` for `DeleteRows::Pos` (the store uses
no `ProducerRange`); `WireDataFile` conversions as free functions, `tables/write.rs::to_wire`
and `commit.rs::to_data_file(f, schema)` (spec 3.31 "From both ways"; the Lance direction
needs the head schema for field ids, spec 5.11); `pb::ManifestDelta` in `tables/open.rs`;
`IndexSpec`, `IndexKind` re-exported from fg-protocol; one `VersionRef`, fg-protocol's;
`Params` of `serde_json::Value`, bound to `ScalarValue` by `rewrite::bind_params` (spec
3.31); `Covered.table`, and `Covered.spec` = `serde_json::to_value(&coverage::Spec)`;
`Error::Transient{status, message}` built by every store request for 429/503/connection
errors (Conventions; spec 2.1-2.2); `Retry::run` with `Retry::STORE` for LIST and DELETE
(spec 3.8).

## Dedup items applied here

H11 (`BlockCache::fill`, one cached read), H12 (one size map in `BlockCache`), H13
(`dataset.manifest()`, no decode), H14 (`put_pack` over Arrow arrays), H15 (one parse,
`statement_to_plan`), H22 (exact-span GETs for blobs and `Cached` misses), H23
(`Coverage::rows_changed`), C17 (`versions_since` returns the base manifest), C18
(`Maintenance::Records` unit), C20 (`sweep` = `evict`), D15, D16, D17, D18, D19, D20, D21,
D23, and C19 (deletion files and manifest copies are `BlockCache::keep` entries under their
store paths, read through `Cached`; `IdPages` keeps only pages and filters, spec 5.2). Each
is cited where applied.

