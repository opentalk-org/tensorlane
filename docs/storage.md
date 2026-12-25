# Storage and data flow

Keep logical identity independent of physical layout. A change to one projected value should invalidate only the work that observed it. Moving a block between packs should invalidate nothing.

## One audio pipeline

```tlane
from "audio.py" import decode, transcribe, normalize
external clips: { key id: str, audio: blob, label: str }
temp let pcm = decode(clips.audio)
let transcripts = transcribe(pcm, @batch<=32)
let clean = normalize(transcripts.text)
```

PCM is large and cheap to reconstruct. Transcription is expensive. Stream the decoded audio (`temp`), retain transcripts for reuse (`auto` by default, or `store`/`disk` to force durable storage or pin in worker local disk cache) and let normalization start before the transcript upload finishes.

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

| Run | Work |
| --- | --- |
| First execution | Read projected input once. Decode near the model, fill batches, stream text to normalization and upload required outputs concurrently. Coalesce compatible small writes. |
| Same snapshot | Resolve the target from its completion record. No compute leases, model boot, PCM regeneration, object listing or per-row lookup. Publish a new commit referencing the existing result. |
| Edit only `label` | Update that column. The audio projection and row membership stay unchanged. Reuse all computations. |
| Replace one audio blob | Mark its row dirty. Decode and transcribe just that input. If a pure consumer has a valid hit on identical text and context, rebind provenance and reuse normalization. |
| Duplicate audio under a new ID | On a confirmed value hit with compatible dependencies, bind a pure result to the new parent. Otherwise execute the new row. The original and duplicate retain distinct identities. |
| Change normalization code | Read stored text directly. Leave the decoder and transcription model idle. |
| Intermediate evicted | A retained, valid final result can still satisfy a final-only request. Rebuild text if requested, required by policy or needed by a changed consumer. |

## Live data flow

Keep four units distinct. An invocation defines meaning, a vector batch amortizes overhead, a logical block bounds invalidation, and a physical pack amortizes storage requests. They need different sizes.

```text
producer                  consumer                 writer / owner
capture yield 11  ─────►  consume 11               buffer 11
  wait for feedback  ◄──  yield 22                 upload can still be pending
capture yield 12  ─────►  consume 12               buffer 12
EOF + counts              yield 24, then EOF       verify extents and all ports
                                                    publish one branch update
```

Returning a buffer releases credit. Successful delivery alone proves neither durable storage nor complete coverage. For cold-start `auto` stages with a live-attached consumer and valid `gc_pricing`, pilot sampling runs after live delivery and before Block 0 so cheap huge intermediates drop without writing to object storage (and hosted ephemeral blocks pipeline without per-block grant round trips), while small or expensive stages commit all blocks durably from Block 0. See [live streams](runtime.md#live-streams) and [cache and cost](runtime.md#cache-and-cost).

## Layout

| Deployment | Authoritative catalog | Source and payloads | Acknowledged durability |
| --- | --- | --- | --- |
| Local | SQLite WAL with `synchronous=FULL` on durable disk | Retained Git revisions and local immutable files | Restart on the same durable disk |
| Hosted testing | SQLite WAL with `synchronous=FULL` on a persistent volume | Retained Git on the volume, immutable payloads in R2 | Restart or replace the owner with the volume intact |
| Hosted durable | Synchronously replicated PostgreSQL near the owner, with fenced failover | Replicated Git and immutable objects in R2 or the configured provider | Survive loss of one owner or database node |

Scope all records by store UUID. A single fenced owner serializes publication and reclamation. Keep the metadata transaction short. Reserve the destination, release the transaction, transfer bytes, then verify and attach the immutable location in a new transaction.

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
  cache/index/<op>/<id>        disposable hash-range value-index shards
  cache/builds/<abi>/<id>      rebuildable worker binaries
  backups/<generation>/        verified export and recovery inventory

Disposable node state
  memory/                     Arrow buffers, model sessions, hot index pages
  nvme/                       immutable object ranges, peer spools, compiled code
  indexes/                    derived lookup tables, Bloom filters, footer cache
```

### Bounded metadata

At [50 billion rows](requirements.md#scale-verification), even an index can exceed RAM. These independent examples illustrate why scans, updates and inventory must be paged.

| Quantity | Example at 50B rows | Where it belongs |
| --- | ---: | --- |
| Logical blocks of 100,000 rows | 500,000 | Shared ordered pages, addressed by root |
| 20 columns with one 32-byte digest per block | 320 MB | Catalog pages, read by projection and changed path |
| One completion bit per block per edge | 62,500 bytes | Paged bitmaps with aggregate counts |
| Distinct 1 MiB clips in full 32 MiB packs | 1,562,500,000 objects | Partitioned inventory of physical generations |

- Open a commit through its header and selected roots. Descend only changed paths when the proofs permit it.
- Budget decoded bytes for cursors, queues, pages and receipts. Check 64-bit counts, positions, offsets and sums for overflow.
- Stage immutable pages incrementally. The publication transaction references roots and summaries, independent of the number of rows.
- Partition inventory by stable identity and generation. Trace shared references across partitions with a disk-backed queue and visited set. Incomplete traversal must block deletion.

### Files and reads

- Use standalone Lance files for managed table values, sparse takes and computed columns. Tensorlane owns table versions. Use Arrow in memory and Arrow IPC for large maps. Keep Parquet for external scans, imported history, interchange and bulk telemetry. Compare Lance against indexed Parquet on identical workloads.
- Start at 64–128 MiB uncompressed per bulk file. Size logical edit blocks, leases, checkpoints and frames independently. Flush short tails promptly. Co-pack columns only across compatible order, grants and retention. Keep hot columns separable from large cold values. Combine sparse updates with a range per edge. Avoid a file per key, call or emission.
- Resolve `ArtifactId` to verified immutable ranges and a physical generation. Repacking swaps locations atomically while protecting old readers. Send lengths, footer locations, visible masks, pack directories and scoped grants with work. Coalesce only authorized ranges, select a whole-file read when cheaper and permitted, and scatter deduplicated takes back into request order.
- Inline byte values through 64 KiB, pack through 4 MiB into objects up to 32 MiB and store larger values standalone. A descriptor can cross workers without fetching the payload. See [blob addressing and external version checks](runtime.md#blobs-and-external-data) and [direct uploads](runtime.md#uploads).

## Values and functions

A table is an ordered domain with independently versioned columns. A consumer depends on its selected fields, membership, side inputs and observable order. Physical location is separate from all of these.

```text
lineage      = H(canonical_op, [(slot, upstream_lineage, port, ordinal)])
input_root   = H([(slot, projected_values, membership, observable_order)])
call_key     = H(lineage, scope_id, input_root, side_versions, state_in, trace)
reuse_key    = H(executable_op, [(slot, typed_argument_value)], visible_context)
scope_value_key = H(executable_op, scope, value_input_root, side_values, state_in)
output_id    = (port_namespace, scope_id [, emission_key_or_ordinal])
```

`scope_value_key` omits upstream lineage. When a consumer's lineage changes but the values it consumes do not, it finds the earlier result and stops invalidation there. A scope identifies a singleton, parent row, typed key, window or rank. Distinguish a permanent row ID from position, physical offset and emission order. Duplicate values can share computation while keeping independent parents and provenance.

Use versioned, domain-separated, length-framed BLAKE3 encodings. Specify type widths, null tags, timestamp units, tensor dtype and dimensions, record order and floating-point representations. The target key codec rejects non-finite floating group and emission keys and treats signed zeros as equal. Preserve the original bits in observable values. Routing, grouping, worker validation and storage must agree. Keep SQL comparison semantics in DataFusion.

### Tracking a change

Maintain persistent ordered trees for membership and individual columns. An edit copies changed paths. Record affected positions and keys while the old and new values are available. A no-op introduces no new work. Deleting a row preserves every surviving ID and the allocation high-water mark. An editable root's row ID is a keyed permutation of its allocation position, so a lookup decodes the position instead of searching. IDs reveal allocation order. Allocate positions from one counter per root across branches.

A producer can rerun and return the same value. Compare effective output roots before invalidating consumers. Include order and multiplicity whenever observable. Rebuild conservative coverage if detailed masks are unavailable.

## Cache checks

| Check in order | Who does it | Work skipped |
| --- | --- | --- |
| Valid target certificate | Owner with a consistent metadata snapshot | Entire upstream graph for that demand |
| Equal projected subtree roots | Planner with supplied summaries | All covered logical blocks |
| Complete units and masks | Planner for block summaries, workers for row masks | Covered chunks, rows, parents or buckets |
| Equal consumed values | Planner, catalog only | Scopes whose upstream identity changed but whose inputs did not |
| Valid state prefix | Execution driver | Replay up to a restorable checkpoint |
| Equal typed arguments | Worker, batched value index | Repeated computation across input identities |
| Missing work | Worker | Execute only remaining inputs |

A completion certificate binds the actual execution, projected inputs, logical scope, output roots and coverage. Keep the required proofs in the catalog so even a cold owner can establish a hit without consulting internal object storage. Validate current permissions and availability on every hit.

For partial coverage, summarize complete ranges and page the exceptions. A bitmap with one bit per logical block costs 32 bytes per 256 blocks. Keep child offsets, routes and row masks out of the coordinator’s hot path.

### Value reuse

For eligible operations, the trusted writer hashes typed arguments in vectors. Probe in batches and verify candidate equality. Decide probe and fill separately by [cost](runtime.md#cache-and-cost). Write the first index level inside result objects and compact it into hash-range shards only while probes pay off. Check per-shard filters first, so absent keys cost no request. Include executable version and observable context. Rebuild IDs, key columns and provenance per destination. Recheck reused artifacts at the publication fence. A missing index costs time only. See [cost model](runtime.md#cache-and-cost).

## Invocation scopes

| Scope | What an edit can invalidate |
| --- | --- |
| Row or computed field | Changed projected positions. Gather ancestor values by permanent ID, preserving holes and duplicates. |
| Global collection | The entire call, unless a verified transition can extend the previous state. |
| Group or cogroup | Old and new keys. Drop a key only after its last member disappears from every domain. |
| Logical window | The changed window, a short tail on append and later windows after position shifts. |
| Rank | Every rank whose ordered membership changes. Include the assignment version. |
| Shared value | All calls observing that version. Preserve each sampled occurrence on retry. |
| Spread | Affected occurrences in writer order, including repeated sources. |
| Stateful call | Transitions after the earliest affected state. Verify [replay](runtime.md#checkpoints-and-replay). |

Assign positions after filters, masks and spreads. Apply ready order inside each scope. Preserve actual permutations, sampled side versions and interleaving when replay depends on them.

### Group indexes

Index only demanded key sets. Map each typed key to ordered ranges per domain. In a reconciliation, editing a payment amount affects one user. Moving a payment between users affects both. When a group disappears, remove its old results. Rebuild the whole reduction if membership or order cannot be proven.

## Output completion

```text
branch → commit → graph page → edge
                               ├─ function, slot bindings and scope versions
                               ├─ coverage, provenance and checkpoints
                               └─ port roots → logical blocks → column extents
                                              ├─ base, selection and delta
                                              ├─ aligned positions or child offsets
                                              └─ transitive blob references
```

For three parents emitting 2, 0 and 3 children, the offsets are `[0,2,2,5]`. The middle parent needs an explicit completion bit. Otherwise an interrupted invocation could look identical to a successful empty result.

Apply the [return shape](language.md#choose-the-output) to every port as one bundle. Tuple sequences require shared ordinals even when emitted keys differ. Independent lists need separate counts. A scalar union selects exactly one variant. For a sequence of unions, record the cross-port ordinal and tag before buffering to distinguish `A,B,A` from `A,A,B`.

Enforce key uniqueness across every frame and accepted attempt in the scope. Spill the set if necessary. Resolve batch-local parent indices before assigning identities. A worker’s final counts must agree with the verified receipts on every required port.

## Publication

1. Pin the source revision, seed, selected inputs and origin commits. Record the expected destination head and generation, including for an absent ref.
2. Protect pending writes and verify grants, integrity, coverage and dependencies. Persist accepted progress before durable acknowledgement.
3. Build immutable pages by copying changed paths. Keep active siblings, overlays, historical origins and transitive blob references. A full hit can share all result roots.
4. Under one fence, recheck ownership, lease, policy, availability, generation and reclamation state. Commit the new roots, protections, ref update and terminal outcome atomically.

Advance the generation on every branch move or deletion. Moving a branch away and back to the same commit must still invalidate a stale writer. A fast-forward moves a branch to a complete, available descendant of its expected head under the same fence and destination policy. It never copies payloads.

Advance the branch only on complete success. Failure, partial completion or conflict preserves verified progress under a failed ref. Cancellation releases only the departing subscriber. If an acknowledgement is lost, resolve the original operation ID and revision to return the recorded outcome.

## Recovery and migration

**Owner loss.** Fence the former writer before attaching its volume or promoting a synchronous standby. Reopen SQLite with its WAL, check Git and reconcile pending uploads and deletions. If the catalog is lost, restore a verified backup. Never initialize an empty catalog over an existing store.

**Backup.** Protect Git revisions and payload generations under the same watermark as refs, permissions, encrypted control state and the recovery journal. Verify all generations before advertising the export. For independent recovery, copy the payloads to a separate failure domain and preserve access to the keys. See [backup commands](cli.md#backup-and-restore).

**Restore.** Issue a fresh authority identity, reject archived credentials and leases, and verify roots, permissions, Git and payload inventory. Reconcile interrupted deletions against live protections before resuming them. Report the verified recovery point.

**Retirement.** Removing a project's data retires its store. Record the retirement and advance the owner fence in one transaction, so no owner term, lease or upload grant is issued for its UUID again, and abort pending multipart uploads. List and delete the store-UUID prefix in pages under a durable cursor. Once every grant signed before retirement has expired, list the whole prefix once more. Delete catalog rows last. Refuse while a backup export relies on the payloads, unless forced. Never touch other stores or exported backups outside the prefix. A local removal writes a durable `retired` marker first, and the next owner finishes an interrupted removal before opening the store.

### Moving to PostgreSQL

Drain work, pause writes and GC, and fence SQLite. Provision a private UTF-8 database with fsync, a trusted Unix socket and synchronous replication. Keep the same bucket and immutable payloads. Add this section to the server configuration.

```toml
[postgres]
socket = "/run/postgresql"
port = 5432
database = "audio"
user = "tensorlane"
migrate = true
```

On interruption, retry against the same database with the same cutover identity. Keep SQLite fenced. Verify store UUID, catalog, protections, Git, wrapped keys and payload generations before admitting a new owner. Remove `migrate` after cutover and reissue roles. Reverting after a write requires reverse migration.

Before enabling `durability = "durable"`, set `store` in `[postgres]` to the verified UUID. Keep `token_file`, `tls_cert`, `tls_key`, `recovery_archive` and the wrapping key outside the host volume. Refresh the archive reference after each verified export.

On primary loss, fence the former primary and restore synchronous replication before restarting the owner. An advisory lock on the new primary cannot fence a disconnected old primary.
