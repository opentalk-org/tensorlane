# Storage and data flow

The [local host](cli.md#local-host) opens a real SQLite catalog and local immutable objects. Git supplies source revisions. The [assigned writer](../crates/tl-store/src/data/assignment.rs) binds every port of an assignment to the same [durable generation](../crates/tl-store/src/data/writer.rs) as a dense writer. Publication checks the outstanding count. A process-local revocation flag fences previously opened readers when another assignment replaces a writer. The [local implementation](#local-implementation) supports planning, protected reads, SDK edits and local run publication. [Run probes](verification.md#local-run-probes) describe the remaining write and coverage checks. The remaining sections define the target system, including worker delivery, distributed durability and recovery. The [verification checklist](requirements.md#storage-and-reclamation) tracks the gaps.

[Local implementation](#local-implementation) · [Constraints](#design-constraints) · [Data flow](#one-audio-pipeline) · [Streaming](#live-data-flow) · [Layout](#layout) · [50B rows](#bounded-metadata) · [Value edges](#values-and-functions) · [Reuse](#cache-checks) · [Scopes](#invocation-scopes) · [Outputs](#output-completion) · [Publication](#publication) · [Recovery](#recovery-and-migration)

## Local implementation

The host keeps `catalog/catalog.sqlite`, its WAL and `objects/` under the selected store. Git stays in the checkout. The [filesystem provider](../crates/tl-storage/src/local/mod.rs) exposes generation-checked ranges, conditional writes, multipart uploads and separate delete authority. [Host startup](../crates/tl-server/src/local.rs) sets four concurrent operations and a 64 MiB transfer budget. `Store::traffic` measures object requests and bytes. `Store::stats` measures catalog transactions, statements, encoded bytes and metadata pages.

### Catalog adapter

[`Database::transaction`](../crates/tl-store/src/db/mod.rs) passes a scoped `Transaction` to a synchronous closure. The adapter exposes lookup, batched location reads and inserts, save, ordered prefix pages, removal and reverse-link attachment against a closed set of relations. Shared store code owns record encoding, the conflict checks, recovery and publication rules. A failed closure rolls back. Register an upload, release the transaction, write the object, then verify and attach the location in another transaction.

[SQLite schema version 1](../crates/tl-store/src/db/sqlite.rs) uses one database per store and one locked connection. The [detached host](../crates/tl-server/src/local.rs) releases its socket lock after cleaning up its own socket. The catalog owner explicitly releases the directory lock after closing the connection, even if a concurrent process launch still holds a copy of the file descriptor. Reads use deferred transactions. Writes use `BEGIN IMMEDIATE`. WAL runs with `synchronous=FULL`. Each relation uses `(id TEXT PRIMARY KEY, body BLOB NOT NULL) WITHOUT ROWID`. Prefix scans return up to 128 keys. The following relations hold catalog records.

| Relations | Contents |
| --- | --- |
| `authority`, `branches`, `commits`, `revisions`, `pins` | Store UUID, owner term, authorization and eviction generations, active run index, mutable heads, immutable headers, revision ownership and pins |
| `pages`, `tables`, `completions`, `groupings` | Shared metadata, table roots, completion certificates and demanded group key columns |
| `locations`, `packs`, `links` | Verified object ranges, pack membership and reverse references |
| `runs`, `leases`, `uploads` | Run state, recovery progress, writer generations, port receipts and pending uploads |
| `unavailable`, `evicted`, `retired` | Missing dependencies, invalidated ports and generations awaiting cleanup |

A future PostgreSQL adapter must preserve consistent snapshots, serialization of conflicting writers, immutable inserts, ordered paging and rollback. Reuse the [adapter conformance tests](../crates/tl-store/src/db/mod.rs) and add replicated fencing and failover tests. [Hosted migration](#recovery-and-migration) remains a deployment requirement.

### Local writes and reads

1. **Write columns.** [Ingest](../crates/tl-store/src/data/packs.rs) divides a batch into logical blocks of up to 2,048 rows. It groups up to 64 blocks or 64 MiB of estimated input, arranging columns together for projected reads. [Self-described Lance encodings](../crates/tl-store/src/data/codec.rs) occupy independent ranges in immutable `tables` objects. [Blobs](../crates/tl-store/src/blobs.rs) use inline bytes, `blobs/packs` or `blobs/standalone`. The object keys are private to the provider. A [location checksum](../crates/tl-store/src/payload.rs) binds each blob extent to the store, artifact, object key, ETag, offset, length, payload checksum and generation. The descriptor hint remains replaceable. A projected scan resolves current hints for visible descriptors in one read transaction per block, in batches of up to 4,096 occurrences across fields. It replaces only buffers containing stale hints. An inline-only block or one without visible references needs no transaction for hints. [Moved generations](../crates/tl-store/src/tests/descriptor_hints.rs) exercise this behavior after restart. At the [Arrow input boundary](../crates/tl-store/src/data/codec.rs), an inline blob uses Binary with at most 65,536 visible bytes per value. Larger blobs go through `Store::blobs` first and their column uses FixedSizeBinary(52). Each block uses one representation per column. Separate appends can choose different representations. An ordinary `bytes` field has no such per-value restriction. A [list of blob descriptors](../crates/tl-store/src/data/descriptors.rs) preserves order, list boundaries and nulls. Physical hints and children outside a visible list contribute neither to the logical identity nor to the set of linked artifacts. The store groups up to 4,096 requested descriptors by content hash, rejects conflicting lengths and resolves distinct locations in one batched lookup. For a new multi-artifact upload the store checks prior locations and unavailability together. Each insert contains at most 128 new locations and 64 KiB of record bodies, except for a single larger record within the catalog limit. An insert conflict aborts the attachment transaction. Attaching a column checks its locations and records its distinct reverse links in one transaction. Reading a blob location from an older catalog without the binding returns `VersionGone` and requires verified restoration. Full reads, including a range covering the whole blob, verify the payload checksum. Shorter reads check the extent and object generation. They cannot verify the entire payload.
2. **Update metadata.** [Content-addressed radix pages](../crates/tl-store/src/pages.rs) have a 64 KiB encoded limit and checksum verification. An individual [manifest entry](../crates/tl-store/src/history/entry.rs) or [block record](../crates/tl-store/src/data/mod.rs) can span up to sixteen such pages. An insert at an existing address checks the stored bytes before reusing the page. A different value aborts the transaction. Edits copy affected paths. Appends start new blocks even after a short tail. [Replacement](../crates/tl-store/src/data/edits.rs) reads the changed block's requested column and any demanded grouping columns. An upsert reads the requested columns together and compares each selected value to its previous value. The block mask includes a position if any of its replaced values changed. Group masks use the union of original and final keys at those positions. Two reductions with the same keys can have different affected groups. The [group index](../crates/tl-store/src/history/groups.rs) records narrower masks for the fields each one reads. When a changed column has a narrower mask, the store also indexes those positions. For a multi-column row map or aligned SQL projection, sealing a result records the set of fields it reads. [Computed replacements](../crates/tl-store/src/data/patch.rs) can produce narrower masks just like source edits. Per-field positions are optional and limited to 1 MiB per changed block. If a detailed mask cannot be built, the aggregate mask still covers every change. An edit can index the union for those fields without considering all possible combinations. Publishing a cached sibling preserves the source mask. A no-op edit contributes no new positions. A source-only probe then reports no change. A probe that also selects an observed consumer can still use the earlier mask. The [pending edits](../crates/tl-store/src/history/pending.rs) of a direct row consumer can span several source edits. For distinct masks the local implementation combines up to 4,096 input positions in one merge. The planner verifies the prior projected dependencies before using any combined mask. For a grouped consumer, the store can remember the first and last key and the original values’ digests for a changed row. Moving a row twice then invalidates the endpoints. Restoring a field removes its contribution. The store captures up to 256 changed field values and key snapshots in total per edit. It allows up to 64 KiB of encoded row detail across the observers of one source. These records are optional. Larger unions, an index exceeding the record budget, or a mismatch can require broader work. These are limits of the current acceleration indexes. A direct row map can combine replacements and appends. Its pending index includes the entire new tail and just the relevant fields of older rows when their projected masks are available. Key deletion rewrites the affected blocks and preserves surviving row IDs. After deletion a contiguous range of live IDs uses the same representation as a newly ingested range. An empty block forgets its previous first ID. The table identity includes the next unallocated row ID when it differs from the live row count. The membership and column projections remain independent of this counter. Appending beyond the available ID space fails before writing objects. A separate checksum binds the [table record](../crates/tl-store/src/data/mod.rs) to its index roots, schema, namespace, allocation counter and inline blob layout. Loading or reusing a record with an absent or mismatched checksum fails with `PlanStale`. Older table records need verified restoration. Repacking swaps physical locations while retaining logical versions.
3. **Prove completion.** [`Store::seal`](../crates/tl-store/src/history/seal.rs) checks dense output roots and registers eligible single-domain grouping projections. For an assigned result, `Store::seal_job` matches the entire returned port map, scope coverage, order and issuing grant while the live owner epoch is protected. The grant binds the node and operation hash. An assigned result remains outstanding after the worker finishes writing. Only the last accepted unit releases this publication barrier. The [aligned writer](../crates/tl-store/src/data/packs.rs) matches worker output to the parent block lengths, including empty blocks left by deletion. It preserves the allocation namespace and next ID. Worker frame boundaries do not determine logical block sizes. A [selected map](runtime.md#workers-and-delivery) uses the column replacement or append machinery of the edit path. A [filtered input](../crates/tl-store/src/data/gather.rs) gathers ancestor values by permanent ID, preserving duplicates and holes. A [probe](../crates/tl-store/src/history/probe.rs) reads selected proofs, source roots and change indexes without writing index demand. Missing exact comparisons force conservative planning. Independent recovery of partial ports and resumable prefixes still need the [full completion protocol](#output-completion).
4. **Publish.** [Admission](../crates/tl-store/src/history/retry.rs) and [`checkpoint` and `publish`](../crates/tl-store/src/history/publication.rs) are library operations. Publication checks provenance, fences, progress and proofs. For dense outputs the [completion certificate](../crates/tl-store/src/history/proofs.rs) includes the scope count and ordered port roots. The store recomputes their digest and the order digest before admitting a read, a planning observation or a publication. This avoids a redundant copy of the complete dense summary on disk. For computed entries the [parent coverage rule](../crates/tl-catalog/src/coverage.rs) travels with the recorded input slots. The planner and publisher check row scopes, aligned domains for single-output maps, counts of unkeyed windows and repeated spread writers against the bound parents. A computed certificate from an earlier build without this rule fails closed with `PlanStale`. Superseding an earlier checkpoint requires a complete computed certificate with the same actual executable, lineage, dependencies and execution. An editable source or historical projection cannot substitute for that certificate. A successful publication makes that progress ineligible for retry. The catalog also rejects a retry while the current owner is still running the job. A prior owner’s interrupted checkpoint remains recoverable. The identity of a new computed seal includes the actual executable even when KEEP preserves the original lineage. A successful transaction records the commit, advances the expected destination and records the outcome. A conflicting head can produce a failed ref. Replay of the same publication returns its recorded outcome. [Tests](../crates/tl-store/tests/publication.rs) exercise stale writers, interrupted uploads and restart. The [local driver](../crates/tl-coord/src/project/run.rs) publishes dense results and [complete Python bundles](#output-completion) within the local execution limits. Admission records the latest run ID on its branch. The local execution path saves the selection separately and indexes each accepted stage by lineage in the same transaction as durable progress. A linked retry reopens the exact failed ref. Its reuse index excludes unfinished outputs. For full hits, `publish_cached` combines registration and publication under the same fence. [Recovery](../crates/tl-store/src/history/recovery.rs) retains the admitted plan and acknowledged progress in the interrupted commit. [Observation](../crates/tl-store/src/history/observation.rs) reopens a terminal result by ID. History pages follow parent links in groups of at most 16 and omit payloads.
5. **Read.** [`ReadSnapshot`](../crates/tl-store/src/history/reads.rs) protects a fixed head while Git and schema binding run. The guard stays with the query result through delivery. The [table index](../crates/tl-store/src/data/layout.rs) counts rows in inline blocks by blob column, including nulls. A read of a selected nonempty blob table checks this layout within the protected metadata transaction. [SQL binding](runtime.md#sql-execution) uses these counts before any object requests. An edit can leave a computed entry in the index whose inputs have changed. SQL and historical selection verify the selected proof and each ancestor against the immutable commit. A dependency mismatch raises `PlanStale`. The planner can still compare with the earlier proof when preparing a recomputation. [Projected scans](../crates/tl-store/src/data/reader.rs) fetch requested ranges lazily. The SQLite owner holds an exclusive directory lock. Its clones share a grant counter so they can reject delivery of prefetched rows and count-only batches after revocation without a database read per batch. Physical cleanup requires exclusive access. An owner restart advances the term and reconciles interrupted runs, uploads and deferred deletes before the host accepts sessions.

For a [historical result](../crates/tl-coord/tests/catalog/archive.rs), the planner supplies the original port and pinned commit. [Publication](../crates/tl-store/src/history/proofs.rs) rechecks the producer's proof, authority, available port, compatible schema and root. The stored projection has its own metadata certificate referencing the original execution. It reuses the same immutable payload. The commit records which historical occurrences in its Git source used which producer and revision. When an archived view exposes a subset of its producer, the commit and retry selection also record the visible physical column ordinals for that occurrence. The owner applies these limits before merging aliases. The occurrence numbers are local to the captured compilation and do not enter lineage. An edit carries these bindings forward. Reopening the archive uses them before applying its KEEP map.

The [planning measurements](requirements.md#verification) distinguish synthetic row counts from persisted fixtures. Explicit full snapshots and ref listings can still materialize entire results. The SQL owner compiles the archived source for table queries. It reads proofs for the requested stored names and their dependencies. Complete GC, remote stores, large spills and [50B-row end-to-end capacity](requirements.md#scale-verification) remain unverified.

## Design constraints

| Area | Required behavior |
| --- | --- |
| [Scale](requirements.md#scale-verification) | 50B rows per table. Plan, schedule, publish and reclaim within fixed memory budgets even when metadata exceeds RAM. |
| [Identity](#values-and-functions) | Track executable code, ordered projected inputs, output values and provenance separately. Preserve row and emission identity across batching, retries and repacking. |
| [Language](language.md#pick-the-scope) | The pipeline selects invocation scope. Python or Rust types specify delivery and output shapes. SQL selects and relates rows. Preserve every independent domain, empty side and output port. |
| [Incremental work](runtime.md#cache-programs) | Validate only dependencies relevant to the request. Honor KEEP, explicit refresh and rollback. Use conservative recomputation whenever a narrower dependency cannot be proven. |
| [Delivery](runtime.md#live-streams) | Finite snapshots, bounded direct streams and independent pull cursors. First-item progress must survive slow I/O. Lists and irreversible effects retain their barriers. |
| [Cost and control](runtime.md#cache-and-cost) | Decide persistence, optional index lookup and fill, local residency and delivery independently. Required outputs, safety and explicit settings constrain automatic choices. |
| [Recovery](runtime.md#checkpoints-and-replay) | Preserve verified prefixes, consumed cursors, routing, state transitions and loop boundaries. Only complete invocations qualify for full reuse. |
| [Versions and access](cli.md#history-and-transfers) | Authorize and protect exact versions and origins. Keep unique run revisions, conditional atomic publication, isolated failures and historical reads. |
| [Deployment](#layout) | One owner per store. Same operations locally and remotely. Separate the catalog, Git and immutable payloads. Hosted SQLite testing must migrate to PostgreSQL without rewriting R2 objects. |
| [Performance](requirements.md#python-parity) | Aim to match an efficient Python script including R2 reads, writes and durable completion. Measure cold execution, full hits, sparse changes and time to first consumption separately. Preserve the original speed limits. |

The [full checklist](requirements.md) includes source containment, CLI, SDK, SQL, security, Workbench, crate boundaries and release tests. The blob encoding and inline and pack limits are format constraints. Bulk file targets, multipart sizing, transport thresholds and cost estimates are initial tuning choices. Performance and capacity still need end-to-end evidence.

## One audio pipeline

```tlane
from "audio.py" import decode, transcribe, normalize
external clips: { key id: str, audio: blob, label: str }
temp let pcm = decode(clips.audio)
let transcripts = transcribe(pcm, @batch<=32)
let clean = normalize(transcripts.text)
```

Assume pure operations, a scalar decoder and a vectorized transcriber taking a list of decoded values and returning one transcript record per clip. Decoding is cheap and PCM is large. Transcription is expensive. The final output is small. This example explicitly stores transcripts and clean results. The PCM exists only while needed.

```text
client ── submit once ──► project owner ── transaction ──► durable metadata
                            │      ▲
      grants, input ranges  │      │ receipts, progress, completion
                            ▼      │
R2 / peer / NVMe ──► decode ──► transcribe ─────────► normalize
                     bounded      │  live Arrow           │
                     buffers      ▼                       ▼
                             output writer           output writer
                                  └── direct durable uploads ──► R2
```

The horizontal arrows carry batches or handles. Operations can share a process, run in different local processes or run on separate hosts. Workers transfer payloads directly. The owner tracks grants and receipts.

| Run | Work |
| --- | --- |
| First execution | Read projected input once. Decode near the model, fill batches, stream text to normalization and upload required outputs concurrently. Coalesce compatible small writes. |
| Same snapshot | Resolve the target from its completion record. No compute leases, model boot, PCM regeneration, object listing or per-row lookup. Publish a new commit referencing the existing result. |
| Edit only `label` | Update that column. The audio projection and row membership stay unchanged. Reuse all computations. |
| Replace one audio blob | Mark its row dirty. Decode and transcribe just that input. If a pure consumer has a valid hit on identical text and context, rebind provenance and reuse normalization. |
| Duplicate audio under a new ID | On a confirmed value hit with compatible dependencies, bind a pure result to the new parent. Otherwise execute the new row. The original and duplicate retain distinct identities. |
| Change normalization code | Read stored text directly. Leave the decoder and transcription model idle. |
| Intermediate evicted | A retained, valid final result can still satisfy a final-only request. Rebuild text if requested, required by policy or needed by a changed consumer. |

Propagate dependency fingerprints forward. Walk backward from requested and required outputs, stopping at proven hits. **A retained descendant can remain valid after intermediate eviction.** A forced refresh, required materialization or observable effect is work in its own right.

Keep four units independent. **One invocation** defines what Python or Rust observes. **A frame** transfers a bounded set of values. **An extent** locates bytes in a file. **A transaction** makes progress durable or publishes a branch. A single invocation may span many frames and extents. A single receipt may cover many invocations. See [live delivery](runtime.md#live-streams) for when a consumer may start.

## Live data flow

**Local scope.** The [embedded path](runtime.md#live-streams) can pass provisional Arrow pages through a bounded queue. A [shared reader](../crates/tl-store/src/data/assignment/peer/fanout.rs) can spill unread projections for sibling arguments or consumers to temporary files. With a deferred subscriber the same queues receive every producer page until the subscriber runs. The [temporary writer](../crates/tl-store/src/data/packs.rs) computes logical column hashes and retains membership metadata without installing a payload pack. An aligned live map inherits its closed parent’s domain, including a literal domain. A [live filter](../crates/tl-store/src/data/filter.rs) keeps provisional ordinals and binds them to permanent positions from the finished parent. [Loop checkpoints](../crates/tl-store/src/data/writer/iteration.rs) reuse ordinary immutable tables. A loop aligns captured projections using the same [permanent ID merge](../crates/tl-store/src/data/gather.rs) as a closed map. [Retry history](../crates/tl-store/src/history/retry.rs) distinguishes the fingerprints of temporary parents from reusable outputs. The run selection records [automatic retention decisions](runtime.md#cache-and-cost) for replay. For [selected SQL filters](runtime.md#sql-execution), the store reuses block membership and rebuilds shifted output positions through the ordinary writer. [Table actor journals](../crates/tl-store/src/actor.rs) bind one transition payload per assignment to coverage and verify the link to the previous state. If reading a missing or damaged payload advances the eviction epoch, the [owner](../crates/tl-store/src/history/recovery.rs) can still close the active run under a failed ref. It inherits the prior committed graph and discards proposed updates. A full hit, revoked authorization or stale owner term cannot use this path. The following trace and transport matrix describe the full target.

For a function returning an iterator and another taking an iterator, keep one producer and one consumer open for the logical scope. The consumer can pull a value as soon as the producer yields it. A stored output adds an independent writer with its own credits. The following trace assumes a pure consumer admitted for speculative execution.

```text
producer                  consumer                 writer / owner
capture yield 11  ─────►  consume 11               buffer 11
  wait for feedback  ◄──  yield 22                 upload can still be pending
capture yield 12  ─────►  consume 12               buffer 12
EOF + counts              yield 24, then EOF       verify extents and all ports
                                                    publish one branch update
```

An acknowledgement can release a buffer. Only verified progress can advance a checkpoint. Only publication changes what a branch reader sees. If the producer fails after 11, the dependent result stays provisional. Recover the verified prefix or replay. A `temp` producer omits its durable writer and needs a safe replay source. See the [complete protocol](runtime.md#live-streams).

| Boundary | First choice | Fallback |
| --- | --- | --- |
| Compatible calls in one process | Transfer ownership or borrow immutable native or Arrow buffers | Freeze mutable objects before the next yield |
| Different processes on one host | Read-only shared memory with descriptor passing | Framed Unix socket |
| Compatible GPUs on one host | CUDA IPC with an event and release acknowledgement | Pinned host staging |
| Across hosts | Direct authenticated peer stream with bounded credits | Authorized relay, retained extent or replay |
| Stored or reused result | Fastest authorized resident, NVMe, peer or object range | Another verified location for that generation |

Split row ranges, independent keys, sealed windows and ranks across workers. An opaque global reduction stays one call. Parallelize its upstream producers and prefetch its inputs. Keep fast and slow branches on independent credits, subject to the shared budget. Co-locate compatible cheap stages when moving the output would cost more than computing it.

Pre-authorize a compatible chain and return aggregated receipts. Share one transferable buffer per host for fan-out. A slow writer or subscriber eventually applies backpressure within its budget. Reserve separate control traffic and capacity for producers that unblock other work. Keep irreversible effects, `latest` and materialized SQL behind their required barriers.

### When to cache

1. Check valid completion summaries first. Skip work even if a temporary ancestor is gone. Resolve unknown observations before accepting a dependent hit.
2. On misses, compute cheap transforms directly. For expensive pure calls, compare the cost of a batched value probe plus restoration and miss execution against direct execution. An unhidden 150 ms probe loses to 16 ms of recomputation even with perfect hits.
3. Independently decide whether an eligible `store = "auto"` result should persist. Estimate savings across future reuse and recovery, including storage, read, write and maintenance costs. Honor `temp`, required storage and `disk_cache`. [Policy overrides](runtime.md#cache-and-cost) never waive access or completion checks.
4. Send results directly even when persisting. Under the [one-object fixture](requirements.md#python-parity), a cold run with one temporary intermediate targets one GET and one PUT. Storing both outputs separately adds a PUT. A verified hit targets zero R2 requests and still commits. Count extra RTTs, copies and synchronization in elapsed time. Matching requests alone cannot guarantee speed. A tiny cold call still pays for source validation and publication. Overlap those costs where possible and measure any residual gap against both bare Python and an equivalent durable run.

### Local actor log

The [SDK service journal](../crates/tl-store/src/actor/service.rs) indexes immutable batches by sequence. Each batch starts with the previous state and contains requests, replies or exceptions and resulting states. A batch that fits a 64 KiB metadata page uses that page. Larger batches use the shared payload store. Upload finishes before the transaction advances the index and tip. Publication checks the original branch generation and owner fence. A replacement owner can grant access again only to the same logical scope. During recovery the reader holds at most one verified segment for adjacent lookups and releases it before new work. See [SDK actors](runtime.md#actors-and-loops) for limits. Collection and backup of service lifetimes still need verification.

## Layout

This table and the layout below specify the deployment contract. See [local writes and reads](#local-writes-and-reads) for the concrete object layout currently in use.

| Deployment | Authoritative catalog | Source and payloads | Acknowledged durability |
| --- | --- | --- | --- |
| Local | SQLite WAL with `synchronous=FULL` on durable disk | Retained Git revisions and local immutable files | Restart on the same durable disk |
| Hosted testing | SQLite WAL with `synchronous=FULL` on a persistent volume | Retained Git on the volume, immutable payloads in R2 | Restart or replace the owner with the volume intact |
| Hosted durable | Synchronously replicated PostgreSQL near the owner, with fenced failover | Replicated Git and immutable objects in R2 or the configured provider | Survive loss of one owner or database node |

For [hosted testing](cli.md#private-development-server), choose `durability = "local"` explicitly with an R2 payload store. Only one owner opens the SQLite database. Keep the database, WAL and retained Git on persistent storage outside the coordinator's temporary filesystem. Workers use scoped R2 grants and peer streams. They never open SQLite.

Scope every record and lookup by store UUID. A single owner holds a monotonically increasing term. Check the term and grant generation on every mutation. Clients and workers get scoped capabilities. Only the owner may publish or reclaim. Keep ACLs, wrapped secrets and registry credentials in protected server state. Durable hosting must replicate this state and preserve access to recovery keys through owner loss.

```text
Transactional metadata, scoped by store UUID
  settings               format, durability, policy, prices
  refs                   branch, tag, remote, failed run, pin, revision counter
  commits                immutable commit headers and root IDs
  pages                  shared graph, column, order, coverage and result pages
  artifacts              artifact ID → physical extents, generation, integrity
  runs                   admission, revision, accepted progress, checkpoints
  protection             active readers, leases, pending uploads, skipped units
  reclamation            eviction epoch, tombstones, pending deletions

Immutable payloads and auxiliary files, scoped by store UUID
  data/chunks/<id>.lance       source rows, expansions, materialized SQL
  data/edges/<id>.lance        computed values, aligned columns, sparse deltas
  data/maps/<id>.arrow         large masks, offsets, row selections, traces
  data/state/<id>              reducer, actor and loop state
  data/runs/<run>/<id>.parquet calls, errors, logs and large metrics
  blobs/packs/<id>             immutable packs of medium payloads
  blobs/objects/<id>           standalone payloads and large checkpoints
  cache/index/<op>/<id>        optional sorted value-index segments
  cache/builds/<abi>/<id>      rebuildable worker binaries
  backups/<generation>/        verified export and recovery inventory

Disposable node state
  memory/                     Arrow buffers, model sessions, hot index pages
  nvme/                       immutable object ranges, peer spools, compiled code
  indexes/                    derived lookup tables, Bloom filters, footer cache
```

The catalog contains small, immutable, shared pages and transaction records. It retains counts, coverage summaries and transitive references even when vectors spill into payload files. Git run refs protect source independently. Logical names such as `refs/heads/main` refer to catalog records. Opening a store means connecting to its owner. **A bare payload bucket cannot recover the current head.** Losing a local index only costs work.

### Bounded metadata

**Each table must support 50 billion rows.** At fixed graph, concurrency and memory budgets, the owner must operate with a catalog larger than RAM. The [scale checks](requirements.md#scale-verification) apply to SQLite and PostgreSQL. Synthetic metadata tests cover these logical counts. Full persisted capacity remains unverified.

| Quantity | Example at 50B rows | Where it belongs |
| --- | ---: | --- |
| Logical blocks of 100,000 rows | 500,000 | Shared ordered pages, addressed by root |
| 20 columns with one 32-byte digest per block | 320 MB | Catalog pages, read by projection and changed path |
| One completion bit per block per edge | 62,500 bytes | Paged bitmaps with aggregate counts |
| Distinct 1 MiB clips in full 32 MiB packs | 1,562,500,000 objects | Partitioned inventory of physical generations |

These are separate sizing examples before overhead. The 100,000-row block holds descriptors when media is external to the block. The number of payload objects can vary independently of the block count. At a hypothetical 192 bytes per object, this last example would need 300 GB of inventory on disk before other metadata, indexes and replication. Measure actual encoded sizes. A catalog entry for each pack must never imply an in-memory object for each pack.

- **Open and plan.** Load the commit header and selected graph roots. Keep counts, order, column digests, availability and coverage summaries in the transactional catalog. A hit checks these summaries under a read fence. A sparse change descends only the affected paths when exact dependencies are known.
- **Read and schedule.** Page the manifest, exception sets, chunk locations, child offsets and blob references lazily. Use byte limits on decoded pages, cursors and in-flight work. The scheduler issues ranges as capacity becomes available. Workers fetch the details for assigned ranges. Batch lookups and avoid a coordinator round trip per row or object.
- **Publish and transfer.** Stage changed paths and receipt pages incrementally. Transactions and transfer requests carry immutable roots and bounded summaries. Store shared subtrees once. Stream pins, diffs, missing sets, inventory and verification records in bounded pages. Bind continuations to the authorized snapshot, scope, generation and last key. Reject stale or mixed pages.
- **Reclaim.** Partition inventory by stable artifact identity and generation. Maintain complete, immutable reference summaries including cross-partition edges. Use [bounded traversal and deletion](runtime.md#reclamation). Durable inventory can grow with the number of objects. A disposable index must never be the sole source of reachability.

Use checked 64-bit counts, logical positions, offsets, prefix sums and byte totals across storage, execution, APIs and transport. Keep batch-local indices within their representation limits and split before narrowing. Bound local caches and release old read snapshots between pages while retaining logical protection for the pinned roots.

**Pack inventory.** Allocate a range of pack IDs to each writer. Unused IDs stay absent. Derive immutable object keys from store, writer range, pack ID and generation. Seal dense ranges into columnar catalog pages with a header, lengths, integrity digests, generation exceptions and a presence bitmap. Retain the verified per-value descriptors beside their payload columns. Store reference runs and exceptions by block so GC can mark shared packs without reading the descriptors. Keep sparse writes and tombstones in a bounded delta until compaction. A compacted page swaps under the same fence as other locations.

For example, 4,096 pack IDs per page give 381,470 inventory pages in the full-pack example. A 32-byte digest for every pack alone would take 50 GB on disk. A verified warm hit reads the selected root summaries and skips the individual pack digests and page headers. Sequential scans prefetch the next range directory and sparse reads resolve only the relevant pages. Measure both catalog bytes and read amplification. Standalone objects, partial packs, versions and additional indexes have different costs.

### Files and reads

- Use standalone Lance files for managed table values, sparse takes and computed columns. Tensorlane owns table versions. Use Arrow in memory and Arrow IPC for large maps. Keep Parquet for external scans, imported history, interchange and bulk telemetry. Compare Lance against indexed Parquet on identical workloads.
- Start at 64–128 MiB uncompressed per bulk file. Size logical edit blocks, leases, checkpoints and frames independently. Flush short tails promptly. Co-pack columns only across compatible order, grants and retention. Keep hot columns separable from large cold values. Combine sparse updates with a range per edge. Avoid a file per key, call or emission.
- Resolve `ArtifactId` to verified immutable ranges and a physical generation. Repacking swaps locations atomically while protecting old readers. Send lengths, footer locations, visible masks, pack directories and scoped grants with work. Coalesce only authorized ranges, select a whole-file read when cheaper and permitted, and scatter deduplicated takes back into request order.
- Inline byte values through 64 KiB, pack through 4 MiB into objects up to 32 MiB and store larger values standalone. A descriptor can cross workers without fetching the payload. See [blob addressing and external version checks](runtime.md#blobs-and-external-data) and [direct uploads](runtime.md#uploads).

## Values and functions

A table is an ordered view of a row domain and projected values. A function application is a directed edge from named input slots to one or more output ports. Both values and functions have stable identities. A commit chooses which edges and versions are visible.

| Record | Identity and contents |
| --- | --- |
| Value | Typed immutable content. A blob uses its content digest. An ordered collection uses a sequence root. Equal values may belong to unrelated rows. |
| Function | Hash of normalized reachable code, relevant locks, constructor, constants, call shape, argument binding, semantic delivery, emitted keys, ordering, output contract and a semantics version. Include model weights and other mutable resources as versioned inputs. |
| Lineage | Canonical function plus slot-tagged upstream lineages, input ports and column ordinals. Keep positional and named arguments distinct. Preserve repeated inputs and ordered spread writers. |
| Invocation | Lineage, logical scope ID, ordered versions of consumed projections, side versions, state before the call and observed order when required. Include explicit empty domains. |
| Result | Port schema, row identities, order, visible column content roots, parent mappings, completion and dependency references. All ports share one execution record. |
| Artifact | Logical immutable data or metadata ID. A separate record maps it to file, byte ranges, pack, generation and checksum. Repacking changes placement only. |
| Commit | Parent, operation kind and ID, source and locks, selected targets, graph root, resolved outputs, actual and canonical operations, KEEP map, refresh overlays, origins, checkpoints, telemetry and outcome. Runs add a unique run and Git revision. Edits and sliced pulls identify their edit or origin and retain the applicable source snapshot. |

```text
lineage      = H(canonical_op, [(slot, upstream_lineage, port, ordinal)])
input_root   = H([(slot, projected_values, membership, observable_order)])
call_key     = H(lineage, scope_id, input_root, side_versions, state_in, trace)
reuse_key    = H(executable_op, [(slot, typed_argument_value)], visible_context)
output_id    = (port_namespace, scope_id [, emission_key_or_ordinal])
```

The scope ID is a singleton, an input row ID, a typed key tuple, a window identity or a rank. A scalar row map preserves its input ID across aligned outputs. For keyed output, prepend each group key using the first column name in the corresponding equality chain. The grouping columns only reach Python when explicitly passed.

Keep stable occurrence identity separate from the base position `_pos` and the current live ordinal. Derive a spread occurrence from its writer slot and upstream occurrence, even for `[...a, ...a]`. A join occurrence binds both input occurrences, with a distinguished absent side for an unmatched row. Keep multiplicity through duplicates. Bind visible `_source` and `_job` projections to the versions they render. A rename can change a projected label while the underlying values remain identical.

Use versioned, domain-separated, length-framed BLAKE3 encodings. Specify type widths, null tags, timestamp units, tensor dtype and dimensions, record order and floating-point representations. The target key codec rejects non-finite floating group and emission keys and treats signed zeros as equal. Preserve the original bits in observable values. Routing, grouping, worker validation and storage must agree. Keep SQL comparison semantics in DataFusion.

A call key validates one logical application. An optional reuse key can find equal arguments elsewhere. Omit a parent ID only when pure code cannot observe it. Include the actual executable in the reuse key even under KEEP. Isolate reuse by store and authorization scope. See [executable identity](runtime.md#identity) and [cache programs](runtime.md#cache-programs).

### Tracking a change

- Give each editable root a repository-relative identity and each row a stable ID. A primary-key index maps keys to logical locations. Maintain immutable logical blocks with per-column digests, membership and order. The row-domain slot contributes membership and order, never every unrelated payload column.
- Under a table root keep persistent ordered trees of logical blocks. Point edits copy the changed paths. Preserve old subtrees across branches. Appends replace only the tail and affected ancestors. A compactor can move data without changing logical roots.
- Record sparse edit positions and changed columns at write time. If a column digest changes and there is no trustworthy edit mask, compare the affected block or invalidate it conservatively.
- Separate a producer’s input fingerprint from its output content root. A code change invalidates that producer. Equal output lets a pure downstream edge reuse work after rebinding provenance. Consumers of `_job`, `_source`, order or identity must include those projected versions too.
- Define block contents canonically from values in logical order, independently of Arrow padding, compression or storage paths. A sparse change mask can update the next edge immediately. Where exact root comparison would require rereading untouched values, store per-subblock digests for hot columns or derive a conservative new version token from the base and delta. Distinct tokens can cause extra work, never false hits. Compaction preserves published tokens.
- Freeze editable inputs, remote commits and external versions before use. Enforce version predicates on reads. A mutable URL, local timestamp or secret name alone cannot prove stable content. Use a trustworthy provider version, explicit nonsecret revision or immutable ingest. Disable unsafe reuse if a secret, random seed, clock or external state can change the answer. Never hash secret material into shared metadata.

Use matching ordinals for dense aligned edges and compact vectors for exceptions, changed positions and offsets. Keep the ordinal even when `@key` replaces it in a row ID. Allocate no catalog row per cell or invocation. Eager 32-byte hashes for 100 million rows and 20 columns alone would occupy 64 GB.

## Cache checks

| Check in order | Who does it | Work skipped |
| --- | --- | --- |
| Valid target certificate | Owner with a consistent metadata snapshot | Entire upstream graph for that demand |
| Equal projected subtree roots | Planner with supplied summaries | All covered logical blocks |
| Complete units and masks | Planner for block summaries, workers for row masks | Covered chunks, rows, parents or buckets |
| Valid state prefix | Execution driver | Replay up to a restorable checkpoint |
| Equal typed arguments | Worker, optional batched value index | Repeated computation across input identities |
| Missing work | Worker | Execute only remaining inputs |

A certificate is a compact completion record keyed by target, semantic graph and exact projected dependencies. It identifies output roots, required ports, complete coverage, retention generation and unresolved dynamic facts. It is valid only after checking scope, current source versions, refresh rules, required availability and authorization. A total of zero rows can be a complete result.

Keep a compact manifest of the source projections and code versions necessary to validate each selected result. Reuse shared dependency pages to avoid duplicating a transitive closure per node. A cached target can skip its upstream work once these bindings have been verified. A changed parent lineage with identical values can still hit a pure reuse key. Write a new edge linking those values to the current lineage.

Group 256 logical blocks under a 32-byte completion bitmap. A set bit certifies every required port, including zero-length outputs. A partial block references masks and open or failed parents. Aggregate counts and completion up the tree. For 50 million rows in 500 blocks, two bitmaps take 64 bytes and 500 digests take 16,000 bytes per column before tree overhead. A complete hit reads the root summary.

Use one batched probe per planning snapshot, including on partial hits. Send root IDs, bounded summaries and references to large exception sets. Resolve detailed work in pages during execution. Count physical page reads separately from the one logical probe. Validate projected roots, coverage, availability generations, retention, rights and any origin grants under one read fence. Protect the selected generations before use. Prevent out-of-band writes to managed objects. Share availability subtrees and keep reverse references by generation. Stage high-fan-out invalidations in bounded pages against a fixed snapshot. Recheck changes under the reclamation fence and switch the availability root atomically with tombstones. Never rewrite historical commits. A new epoch requires a fresh fence check. Unaffected roots retain their proofs without an inventory walk. Unknown facts cannot certify a hit.

Planning issues no internal object GET, HEAD or LIST requests, even after index loss. Keep critical facts in the catalog. Resolve mutable external versions separately. Workers read large maps, traces and masks only as needed. Batch subsequent probes for newly resolved dependencies. The constant-work target applies per bound, unchanged root with valid grants. Count source binding, external checks, changed subtrees and actual result downloads separately.

### Optional value reuse

**Local scope.** An exclusive owner can [authorize](runtime.md#cache-and-cost) a pure ordered row map over integers, booleans, floats or timestamps, including nullable columns. A forced probe compares all projected argument bits and validity within a page. A forced fill retains one page for the next probe. Each page has at most 2,048 rows and 1 MiB of key bytes. The [driver](../crates/tl-exec/src/values.rs) invokes misses and restores the original order and multiplicity before writing. There is no shared or persistent index. This also applies to sparse page selections. Explicit cache programs and retries bypass it. Without a trusted compute estimate, automatic mode skips the optional work.

For expensive pure operations, hash arguments in vectors, deduplicate within a batch and probe locally before batching by shard. Keep sparse page boundaries and Bloom filters hot. Confirm positives exactly. A hit must contain a complete typed result or point to a complete protected slice. Recheck access and generation. Treat stale entries as misses. Promote inline hits to durable storage before committing them. Never put temporary payloads into a durable index.

Reuse only the returned values and routing. Rebuild identities, group columns, ordinals and provenance for each destination. If two groups both compute `sum([7])`, attach the result to each group's own key. Include any visible group fields in the digest. Include the scope whenever separation is unsafe.

For a pure row-preserving chain, a combined key over source values, ordered executable versions, side inputs and observable context can skip a temporary decoder. A digest of decoded values alone still requires decoding. Route duplicates together or share in-flight work only when the expected saving covers the shuffle. Keep independent subscriber and cancellation state. See [cost policy](runtime.md#cache-and-cost).

## Invocation scopes

Bind the partition rule, domains, projections, slots, side versions, expected ports and permitted producers before dispatch. A scope may open with unknown length. Track the contiguous source prefix established by each producer per domain. As prefixes advance, apply selections, assign membership and logical positions, then permit ready-order delivery. Encode ranges and strides with sparse exceptions. Each lease covers a validated subset. One owner seals counts and empty legs only after all contributing producers close or prove their remaining ranges cannot contribute.

| Input | Unit of reuse and effect of changes |
| --- | --- |
| Editable, inline or file input | Bind edit versions, typed contents or an immutable external version. Equal independent declarations keep separate domains. |
| Row, column or `extend` | Reuse the parent ID, inherited values and aligned membership. Invalidate changed projected positions. Gather ancestor columns at the same filtered positions. |
| No driver or shared scalar | Invoke once without drivers. Constants and statically guaranteed singletons affect every consumer. Observing one row at runtime conveys no guarantee. |
| `group all` or `cogroup all` | Invoke once, including empty inputs. Bind an independent ordered root per domain and cursor per slot. A relevant edit generally invalidates an opaque global call. |
| `group by` | Use one ordered member sequence per typed key. A move affects the old and new key. Drop a vanished key. |
| `cogroup by` | Use the union of keys. Preserve independent sequences and explicit empty inputs. Drop a key only after its last member disappears from every domain. |
| `@batch=N` | Use disjoint windows per domain or key. Include size and index. Appending reopens a short tail. A position shift can invalidate subsequent windows. |
| `@batch<=N` | Remove hits, vectorize independent misses, then scatter results to original parents. Physical width, leases and replicas leave identity unchanged. |
| `@ranks=N` | Assign live position `i` to `i % N`, including empty ranks. Include count and assignment version. A position shift can affect many ranks. |
| `broadcast` or `latest` | Pin a finite broadcast per run or iteration. An empty broadcast gives `[]`. Sample `latest` at logical call start from a committed input. Wait on open empty input and fail on closed empty input. Pin samples across retries and split vectors when samples differ. |
| `list` or `Iterator` | Hash ordered members independently of page boundaries. Lists require closure. Iterators can pull while open. A list field stays one cell. |
| Spread | Preserve ordered writer roots, selections and duplicate occurrences. Widen at read time. Derive `_source` from the historical binding. |
| Macro, configured op, actor or loop | Expand macros, bind constructor and call values and effective semantics. Include observed state and [replay dependencies](runtime.md#checkpoints-and-replay). |

Assign live positions after selections, masks and spreads. Use partition counts and prefix sums across chunks. Wait for preceding parent counts when order matters. Order keys by first appearance, scanning domains in argument order and rows in source order. Within each key preserve window and emission position. Empty inputs create zero row, keyed or window calls. Keep the order index separate from payload identity.

Apply `@order="ready"` inside assigned scopes. Record actual permutations, observable interleavings and sampled versions. An unknown order or sample prevents an early dependent hit. Replay an existing trace exactly. A different frame size or a faster producer cannot change window or rank membership.

### Group indexes

Index only demanded key sets. Map each typed composite key to ordered ranges per domain, separately from projected values. Keep reverse row-to-key and position mappings. Without an index, inspect both old and new eligible inputs. Repartition once over peer streams using the same routing across domains. Split physical buckets for throughput while keeping each opaque group a single invocation. Seal a key only after all potential producers have closed it or its partition.

In [reconciliation](language.md#invocations), changing a payment amount affects one user. Moving a payment from A to B affects both users. A survives with an empty payments collection if orders remain. Changing only the function leaves the membership index usable. SQL uses [separate relational invalidation rules](runtime.md#sql-execution).

## Output completion

**Local implementation.** The [bundle writer](../crates/tl-store/src/data/writer/bundle.rs) accepts one ordered stream per assignment. A zero-row frame acknowledges an empty leg. All required legs, an explicit terminal and clean EOF must precede the final receipt. Aligned legs share offsets. Independent legs have their own counts. [Cumulative offsets and route tags](../crates/tl-store/src/data/writer/offsets.rs) use bounded pages. [Child identities](../crates/tl-store/src/data/identity.rs) bind parent, key or logical ordinal. Aligned results and filters retain the identity index. The [publication tests](../crates/tl-store/tests/publication/outputs.rs) cover reordered tags, frame splits, missing legs and late duplicates. Closed bundles can be reused. Interleaved open parents, prefix continuation and partial replacements remain targets.

```text
branch → commit → graph page → edge
                               ├─ function, slot bindings and scope versions
                               ├─ coverage, provenance and checkpoints
                               └─ port roots → logical blocks → column extents
                                              ├─ base, selection and delta
                                              ├─ aligned positions or child offsets
                                              └─ transitive blob references
```

For a split operation on three parents with final child counts 2, 0 and 3, store offsets `[0,2,2,5]` per port plus parent completion bits. Children of the last parent occupy positions `[2,5)`. If that producer crashes after emitting two children, the current tail ends at 4, its bit stays clear and the first two parents remain valid. Continuing expands the tail or redirects it to a new extent. A finished empty parent has equal offsets and a set bit.

Workers encode **completion** as range proofs and paged exceptions. Record scope and attempt, expected port schema, final counts including zeros, order and routing digests, output extents and completion status. Send only bounded receipts with roots and aggregates to the owner. Never send one owner event per row. Validate against the declared shape. Do this after output exhaustion, final validation and any required durable writes. A successful empty scope and an interrupted scope with no data must have different records.

| Python output | Contract enforced when completing a scope |
| --- | --- |
| `T`, including an opaque reduction | Exactly one value on the selected single port, even for an empty global input. |
| `list[T]` or `Iterator[T]` | Zero to many, with a contiguous logical ordinal sequence. An interrupted prefix can be a recovery point only. |
| `tuple[A, B]` | One row on each port. Validate them as one bundle. |
| Sequence of tuples | Equal counts and an ordinal linking the two children even when their emitted key values differ. |
| Tuple of lists | Independent counts and offsets per port. Explicitly record an empty leg. |
| Scalar union | One selected variant in total. Record the others with zero count. A variant change replaces the entire previous route. |
| Sequence of unions | Assign a cross-port ordinal and tag at capture, before per-port buffering. Distinguish `A,B,A` from `A,A,B`. Keep a compact tag vector with prefix counts to reconstruct the routing. |

For a million binary alternatives the routing bits alone take 125,000 bytes. Store them alongside vectors of parent indices. Avoid one Arrow frame per row. Preserve logical ordinals when separate parents interleave, e.g. `P0, P1, P0`. Dense offsets index a logical sequence. Map positions to physical runs or gather indices so a late P0 emission never requires moving P1. Use a parent mask to hide all those runs at once.

Enforce exact key uniqueness across the whole scope and port, including earlier frames and accepted attempts. Spill sorted runs or rebuild the set from retained prefix keys for large expansions. Verify a retry at logical boundaries, independently of changed frame sizes. An incomplete pair or missing port cannot satisfy any whole-invocation cache probe.

For vectorized expansion, resolve batch-local parent indices or child lists before assigning identities. Validate the attempt, progress sequence, verified prefix and routing at logical positions. Only exhaustion, final validation and required persistence seal the bundle. Retain the completion proof for sibling ports even when a historical read requests just one port. Check availability for the requested projection.

### Incremental execution

| Change | Action |
| --- | --- |
| SQL predicate, join or aggregate | Track predicate and value projections separately. Maintain both matching and previously unmatched keys. Invalidate affected groups or recompute the full eligible input when proof is incomplete. See [SQL](runtime.md#sql-execution). |
| KEEP or REFRESH | KEEP permits compatible lineage reuse. Bind the executable, site and port before alias resolution. REFRESH forces each selected invocation once, including all sibling outputs. |
| Resize, variant switch or rollback | Retain original and replacement ranges by parent. Replace routing, order and provenance together. Undo through a visible replacement or an unfiltered parent selection. See [overlays](runtime.md#cache-programs). |
| Reduction or generator restart | Check consumed positions, state and every output prefix together. Replay an opaque call without valid state. Extend completed reductions only with a proven append-safe transition. |
| Actor or loop change | Replay affected transitions in order. Validate state, feedback, stop condition and exports together. Discard invalid suffixes even across graph branches. See [actors and loops](runtime.md#actors-and-loops). |

## Publication

1. Register the operation ID and capture the unique Git revision for a run. Edits and imports bind their own provenance. Pin the [resolved seed](cli.md#planning-and-runs), origin commits and selected roots. Capture the destination's expected commit or absence, its ref generation and the eviction epoch. Keep these separate from a failed snapshot or `--from` seed.
2. Reserve immutable upload IDs and protection in batches. Workers upload directly with renewable grants. Verify integrity, dependencies, attempt and output coverage. Persist accepted progress before durable acknowledgement. Group writes by bytes or time and flush immediately at EOF.
3. Build immutable pages by copying changed paths. Preserve active siblings, retire deleted graphs and stage pages under run protection. A full hit reuses existing roots with a fresh run header and provenance. Ensure Git and required payloads satisfy the selected durability policy.
4. In one catalog transaction check owner term, lease and grant generations, destination, policy, availability and reclamation fence. Insert the immutable commit, update the ref, record the terminal outcome and transfer protections together. Acknowledge only after durable commit. Serialize conflicting publications on that destination. Other work can proceed.

Use the expected destination head as the data parent when present. For a new branch, use its pinned seed when available. Record seed, retry source and foreign origins separately. Merge compatible unaffected destination roots. Mark affected unselected results stale. Reject incompatible divergence instead of overwriting intervening edits or dropping siblings based on an older retry tree.

The [local catalog](../crates/tl-store/src/history/refs.rs) pages through at most 128 names at a time. An owner-local version detects a branch mutation between pages. It never replaces the durable head generation. The owner resolves a reset destination and checks strict ancestry and availability inside the write transaction. [Reverse links](../crates/tl-store/src/availability.rs) from stored roots and withdrawn ports through immutable entry and manifest pages make missing data visible at the commit's root. Long parent chains and migration from earlier unindexed catalogs need further testing.

Increment the ref generation on every move, even deletion. Keep a generation for an absent ref. Bind it into the plan hash and check it on creation, reset, edit, push and run. Both A→B→A and delete/recreate invalidate an older writer.

| Outcome | Durable result |
| --- | --- |
| Success | Verify every required port and zero unresolved failures. Atomically advance the destination once with the complete selection, including a verified empty result. |
| Failure or partial completion | Preserve verified progress and errors under a failed ref. Leave the successful head unchanged. |
| Stale destination | Preserve useful work under a failed ref and record `failed` with a conflict reason. Leave the head unchanged. Replaying the same request returns that conflict. Replan before another publication attempt. |
| Cancellation | Record cancellation separately, retain valid progress and let still-subscribed work continue. |
| Lost acknowledgement | Resolve the original operation ID and Git revision. Return the recorded outcome idempotently. |

A user [retry](cli.md#planning-and-runs) creates a linked run using the archived tree, locks, original seed, pinned input versions, order and samples. Intersect retry filters, validate progress against these pins and preserve compatible intervening siblings. Reject conflicting edits. A missing required pin yields `VersionGone`. An omitted unresolved failure prevents promotion. A partial prefix can never establish historical success.

## Recovery and migration

**Hosted SQLite restart.** Fence the previous owner before attaching the existing volume to a replacement. Reopen SQLite with its WAL, check Git and reconcile outstanding work. If the volume is lost, restore from a verified backup. The R2 payloads alone cannot identify branch heads. Never initialize an empty catalog over an existing store.

**Switching to PostgreSQL.** Pause writes and GC, drain active work and fence the SQLite owner. Import and verify the same store UUID, catalog records, protections and R2 object generations in PostgreSQL. Preserve the existing R2 objects in place. Verify replicated Git, origin retention and catalog durability before changing the store to `durable` and admitting a single new owner. Once PostgreSQL accepts a write, switching back requires a fenced reverse migration.

**Backup.** Capture a consistent catalog snapshot and register protection for the corresponding Git revisions and object generations before copying. Export metadata, Git, ACLs, encrypted control state and the inventory under one watermark. Verify every required generation before advertising the export. Protect it through expiry. For independent disaster recovery, copy all required payloads into a separate failure domain and arrange access to recovery keys.

**Restore.** Fence the old owner before taking over. On restore or migration issue a fresh authority identity that cannot repeat a restored counter. Reject old grants and leases. Reconcile pending deletions against protected roots and current generations before resuming them. Validate catalog roots, payload inventory, Git and permissions. Restore the accepted journal, pending and skipped transfers, deletion state and eviction epoch. Use archived leases and grants only to reconcile surviving workers. Reissue authorized work under the new authority before admission or GC. Reject stale generations. Report the last verified export plus the continuous, independently protected catalog log, Git and payload tail that can actually be recovered. An export alone guarantees only its own watermark.

**Legacy import.** Quiesce legacy writers and GC at a known set of heads. Import and verify refs, history, graph roots, immutable locations, Git and policy. Reference valid existing Parquet files in place. Switch the store format and authority once under a fence, prevent legacy writers and verify reads from a clean host. Before the first new write, rollback may restore the old authority. Later rollback requires migrating every newer commit and protection back.

See [history and transfers](cli.md#history-and-transfers), [reclamation](runtime.md#reclamation) and [release evidence](requirements.md#storage-and-reclamation).
