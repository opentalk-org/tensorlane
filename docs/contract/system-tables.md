# System tables

Schemas describe current registered tables. Required diagnostic metrics are specified in [execution](execution.md) and [CLI](cli.md#required-control-surface); they do not add system columns until implemented.

Types use Arrow notation. `timestamp[us, UTC]` stores microseconds in UTC. List elements are nullable. A nullable schema field may still be populated on every row.

Nested records:

- `Input`: `{node: string?, table: string?, version: uint64?, value: string?}`.
- `Column`: `{name: string, type: string?, op: string?, doc: string?}`.
- `Lease`: `{org: string, project: string, job: string, generation: uint64?, sets: list<Set>?}`.
- `Set`: `{set: string, lo: uint32, hi: uint32}`.

Question marks indicate nullable fields. Calls include `_id` and `_pos`. Errors/logs expose nullable identity/position fields when no stored values are available; error records can use the failed row's `_id`. Persisted datasets can expose additional non-internal fields. Catalog-backed tables do not uniformly expose `_job`.

System-table queries can collect metadata before applying an outer filter or limit. For query behavior see [sql.md](sql.md).

## fg.jobs

Submitted jobs and retained run metadata. Input records distinguish tables/versions from value references; terminal state and pinning come from the catalog.

| Column | Type | Nullable | Meaning |
| --- | --- | --- | --- |
| `id` | `string` | no | Job identifier. |
| `name` | `string` | yes | Name of the run target. |
| `description` | `string` | yes | Self-contained, context-free description of what the run does. |
| `status` | `string` | no | Recorded lifecycle state. |
| `submitted` | `timestamp[us, UTC]` | yes | Submission timestamp. |
| `started` | `timestamp[us, UTC]` | yes | Start timestamp. |
| `finished` | `timestamp[us, UTC]` | yes | Finish timestamp, absent while unfinished. |
| `git_commit` | `string` | yes | Recorded source Git commit. |
| `git_dirty_hash` | `string` | yes | Hash identifying uncommitted source changes. |
| `bundle` | `string` | yes | Blob hash of the packed project source. |
| `client_host` | `string` | yes | Submitting client host. |
| `targets` | `list<string>` | yes | Submitted target names. |
| `pinned` | `bool` | no | Retention pin flag (toggleable via `Pin`/`Unpin`; tagged jobs in `tags` are also protected from GC). |
| `inputs` | `list<Input>` | yes | Selected fixed inputs as list of input structs. |
| `tlane` | `string` | yes | Pruned `.tlane` topology snapshot of what actually executed in this job. |
| `trun` | `string` | yes | Pruned `.trun` execution/deploy snapshot of what actually executed in this job. |
| `tvar` | `string` | yes | Pruned `.tvar` seed/variable bindings used by this job, when non-empty. |
| `_id` | `string` | yes | Provider row identity. |
| `_pos` | `list<int64>` | yes | Provider row position as a list of int64. |

## fg.ops

Recorded op versions. `current` is the latest version by name whose key remains in a current recipe, or a version with no recipe ownership (such as a yielding op). Filter explicitly when requesting current definitions.

| Column | Type | Nullable | Meaning |
| --- | --- | --- | --- |
| `name` | `string` | no | Name of the object. |
| `op_key` | `string` | no | Code/configuration key for the op version. |
| `code_hash` | `string` | no | Hash of reached code. |
| `packages` | `string` | yes | Serialized package-version metadata as text. |
| `reaches` | `list<string>` | yes | Reached qualified names and their hashes. |
| `init` | `string` | yes | Serialized initialization metadata as text. |
| `args` | `string` | yes | Serialized op argument metadata as text. |
| `defined_in_job` | `string` | yes | Job supplying the recorded definition, when available. |
| `doc` | `string` | yes | Recorded documentation text. |
| `current` | `bool` | no | Whether this is the current definition, using the rule above. |
| `keeps` | `string` | yes | Earlier op key whose cells this version keeps. |
| `_id` | `string` | yes | Provider row identity. |
| `_pos` | `list<int64>` | yes | Provider row position as a list of int64. |

## fg.recipes

Recorded computed-column definitions. `current` means the latest definition for that table/column, not removed and not superseded by a table drop.

| Column | Type | Nullable | Meaning |
| --- | --- | --- | --- |
| `table_name` | `string` | no | Table name within this project. |
| `column` | `string` | no | Computed column name. |
| `op_key` | `string` | yes | Code/configuration key for the op version. |
| `job` | `string` | yes | Associated job identifier. |
| `defined` | `timestamp[us, UTC]` | yes | Definition timestamp. |
| `current` | `bool` | no | Whether this is the current definition, using the rule above. |
| `_id` | `string` | yes | Provider row identity. |
| `_pos` | `list<int64>` | yes | Provider row position as a list of int64. |

## fg.workers

Recorded worker processes and their liveness/placement status. This is process information, not one row per pending item.

| Column | Type | Nullable | Meaning |
| --- | --- | --- | --- |
| `name` | `string` | no | Name of the object. |
| `process` | `string` | no | Process identifier as text. |
| `host` | `string` | yes | Host identifier. |
| `env` | `string` | yes | Worker environment descriptor. |
| `cpu` | `float64` | yes | CPU resource quantity. |
| `gpu` | `float64` | yes | GPU resource quantity. |
| `memory` | `string` | yes | Memory resource string. |
| `ops` | `list<string>` | yes | Names of assigned ops. |
| `transport` | `string` | yes | Recorded transport name. |
| `started` | `timestamp[us, UTC]` | yes | Start timestamp. |
| `alive` | `bool` | no | Recorded liveness flag. |
| `status` | `string` | no | Recorded lifecycle state. |
| `reason` | `string` | yes | Explanation for a worker waiting or another reported state. |
| `_id` | `string` | yes | Provider row identity. |
| `_pos` | `list<int64>` | yes | Provider row position as a list of int64. |

## fg.versions

User-table version records of Job, Edit, or Restore kind. Internal cache/system versions are filtered out. `job` is the first job id on the record, not a list.

| Column | Type | Nullable | Meaning |
| --- | --- | --- | --- |
| `table_name` | `string` | no | Table name within this project. |
| `version` | `int64` | no | Signed 64-bit storage version number. |
| `job` | `string` | yes | Associated job identifier. |
| `committed` | `timestamp[us, UTC]` | yes | Version commit timestamp. |
| `rows` | `int64` | no | Rows attributed to the version record, not a promise of current table cardinality. |
| `_id` | `string` | yes | Provider row identity. |
| `_pos` | `list<int64>` | yes | Provider row position as a list of int64. |

## fg.tables

Named table/view definitions. Actor and typed-yield outputs are exposed as kind `op`. User-column descriptions come from held schemas and current recipes; unavailable sizes/types can be null.

| Column | Type | Nullable | Meaning |
| --- | --- | --- | --- |
| `name` | `string` | no | Name of the object. |
| `kind` | `string` | no | editable, op, or view. |
| `doc` | `string` | yes | Recorded documentation text. |
| `op` | `string` | yes | First recorded writer name when available; not necessarily the full list of writers. |
| `columns` | `list<Column>` | yes | User column descriptions: name, type text, producing op, and doc. |
| `rows` | `uint64` | yes | Held latest-head row count, null without a held head. |
| `bytes` | `uint64` | yes | Storage size in bytes when known. |
| `defined_in_job` | `string` | yes | Job of the latest current recipe when available; may be null for row-producing tables without a recipe. |
| `defined` | `timestamp[us, UTC]` | yes | Definition timestamp. |
| `project` | `string` | no | Project name. |
| `org` | `string` | no | Organization name. |
| `shared` | `list<string>` | no | Organizations granted access; public denotes public sharing. |
| `_id` | `string` | yes | Provider row identity. |
| `_pos` | `list<int64>` | yes | Provider row position as a list of int64. |

## fg.edges

Graph edges with execution counters. The provider returns live fleet edges when available, otherwise stored graph-derived edges. Multiple edges can describe one op; do not blindly sum repeated op totals.

| Column | Type | Nullable | Meaning |
| --- | --- | --- | --- |
| `job` | `string` | no | Associated job identifier. |
| `upstream` | `string` | yes | Input box/table/value, null for a source. |
| `downstream` | `string` | no | Output graph box name. |
| `op` | `string` | yes | Op name, nullable where no Python op owns the record. |
| `label` | `list<string>` | yes | Graph display labels describing shape/call/worker or SQL. |
| `rows_in` | `uint64` | yes | Rows read by the call/op. |
| `queued` | `uint64` | yes | Read rows not yet completed. |
| `read` | `uint64` | yes | Rows read from storage for this op. |
| `starved_s` | `float64` | yes | Seconds waiting for input. |
| `saturated_s` | `float64` | yes | Seconds waiting for an execution lane. |
| `blocked_s` | `float64` | yes | Seconds blocked by downstream readers. |
| `_id` | `string` | yes | Provider row identity. |
| `_pos` | `list<int64>` | yes | Provider row position as a list of int64. |

## fg.projects

Projects visible through the access-filtered fleet provider. The row id is org.name.

| Column | Type | Nullable | Meaning |
| --- | --- | --- | --- |
| `name` | `string` | no | Name of the object. |
| `org` | `string` | no | Organization name. |
| `store` | `string` | no | Store URI. |
| `created` | `timestamp[us, UTC]` | yes | Creation timestamp. |
| `opened` | `timestamp[us, UTC]` | yes | Last recorded client-open timestamp. |
| `_id` | `string` | yes | Provider row identity. |
| `_pos` | `list<int64>` | yes | Provider row position as a list of int64. |

## fg.nodes

Nodes visible through the access-filtered fleet provider, including lease sets. Memory and budget are formatted strings, not raw byte integers.

| Column | Type | Nullable | Meaning |
| --- | --- | --- | --- |
| `id` | `string` | no | Node identifier. |
| `host` | `string` | no | Host identifier. |
| `labels` | `list<string>` | yes | Node placement labels. |
| `cpu` | `float64` | yes | CPU resource quantity. |
| `gpu` | `float64` | yes | GPU resource quantity. |
| `memory` | `string` | yes | Memory resource string. |
| `budget` | `string` | yes | Node memory budget formatted as a string. |
| `started` | `timestamp[us, UTC]` | yes | Start timestamp. |
| `alive` | `bool` | no | Recorded liveness flag. |
| `leases` | `list<Lease>` | yes | Lease records with org, project, job, generation, and sets. |
| `version` | `string` | yes | Reported Fieldgraph runtime version string. |
| `_id` | `string` | yes | Provider row identity. |
| `_pos` | `list<int64>` | yes | Provider row position as a list of int64. |

## fg.calls

Call/attempt records, including per-row batch timing where available. Recent records and historical calls are combined by the engine; calls_recent is internal storage.

| Column | Type | Nullable | Meaning |
| --- | --- | --- | --- |
| `id` | `string` | yes | Call record identifier, `call-<job number>-<call key>-<started>-<attempt>`; equals `_id`. |
| `job` | `string` | yes | Associated job identifier. |
| `op` | `string` | yes | Op name, nullable where no Python op owns the record. |
| `op_key` | `string` | yes | Code/configuration key for the op version. |
| `call_key` | `string` | yes | Data-dependent call identity. |
| `partition` | `uint32` | yes | Execution partition number. |
| `worker` | `string` | yes | Worker identifier. |
| `attempt` | `uint32` | yes | Attempt number. |
| `started` | `timestamp[us, UTC]` | yes | Start timestamp. |
| `finished` | `timestamp[us, UTC]` | yes | Finish timestamp, absent while unfinished. |
| `status` | `string` | yes | Call status text, distinct from the job status surface: `succeeded`, `failed`, or `cached` for one record of a batch's cache hits (no worker call). |
| `rows_in` | `uint64` | yes | Rows read by the call/op. |
| `rows_out` | `uint64` | yes | Rows emitted by the call. |
| `rows_cached` | `uint64` | yes | Rows satisfied by cache. |
| `cursor` | `string` | yes | Serialized call cursor text; not the typed data-table _cursor struct. |
| `gpu_seconds` | `float64` | yes | Recorded GPU time in seconds. |
| `wait_s` | `float64` | yes | Seconds waiting for worker/batch capacity. |
| `blob_s` | `float64` | yes | Seconds fetching input blobs. |
| `worker_s` | `float64` | yes | Seconds reported inside the worker, null when unavailable. |
| `transfer_s` | `float64` | yes | Seconds attributed to transfer, null when unavailable. |
| `bytes_in` | `uint64` | yes | Input Arrow bytes. |
| `bytes_out` | `uint64` | yes | Output Arrow bytes. |
| `peak_ram_bytes` | `uint64` | yes | Worker process peak resident memory in bytes, null when unavailable. |
| `peak_vram_bytes` | `uint64` | yes | Worker process peak CUDA memory allocated in bytes, null when unavailable. |
| `args` | `map<string, string>` | yes | Map from argument name to textual value; null for records without a call site. |
| `_id` | `string` | yes | Provider row identity. |
| `_pos` | `list<int64>` | yes | Provider row position as a list of int64. |

## fg.errors

Failure records after attempts are exhausted. Missing identity/position values are nullable.

| Column | Type | Nullable | Meaning |
| --- | --- | --- | --- |
| `job` | `string` | yes | Associated job identifier. |
| `op` | `string` | yes | Op name, nullable where no Python op owns the record. |
| `call` | `string` | yes | Producing or failed call identifier. |
| `attempts` | `uint32` | yes | Number of attempts before final error. |
| `error_type` | `string` | yes | Recorded exception/error type name. |
| `message` | `string` | yes | Recorded error message. |
| `traceback` | `string` | yes | Inline recorded traceback. |
| `time` | `timestamp[us, UTC]` | yes | Event timestamp. |
| `_id` | `string` | yes | Failed row identity when supplied; nullable provider fallback otherwise. |
| `_pos` | `list<int64>` | yes | Provider position field; nullable fallback when absent from storage. |

## fg.logs

Captured worker log records. Missing identity/position values are nullable.

| Column | Type | Nullable | Meaning |
| --- | --- | --- | --- |
| `job` | `string` | yes | Associated job identifier. |
| `op` | `string` | yes | Op name, nullable where no Python op owns the record. |
| `worker` | `string` | yes | Worker identifier. |
| `process` | `string` | yes | Process identifier as text. |
| `time` | `timestamp[us, UTC]` | yes | Event timestamp. |
| `stream` | `string` | yes | stdout or stderr. |
| `line` | `string` | yes | Log line text. |
| `_id` | `string` | yes | Provider identity field; nullable fallback when absent from storage. |
| `_pos` | `list<int64>` | yes | Provider position field; nullable fallback when absent from storage. |

## Store Catalog Retention Tables (`cache_pins`, `edge_hits`)

Stored in the Value-Edge catalog (`crates/fg-store/src/schema.sql`) and preserved across snapshots:

- `cache_pins (pin_key TEXT PRIMARY KEY, kind TEXT NOT NULL, label TEXT, created_ms INTEGER NOT NULL)` — name-independent retention pins (`edge:<hex>`, `group:<hex>`, `job:<id>`) managed via `PinEdge` / `UnpinEdge`.
- `edge_hits (edge_hash TEXT PRIMARY KEY, last_hit_ms INTEGER NOT NULL, hit_count INTEGER NOT NULL DEFAULT 1)` — per-edge last-hit timestamp and reuse counter used by dollar-priced break-even GC (`CachePricing`). GC reclaims heavy `edges/` and unreferenced `blobs/` while preserving `fg.jobs.{tlane, trun, tvar}`, `fg.ops`, `fg.calls`, and `tags` indefinitely.
