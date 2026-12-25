# Runtime contracts

## Preparation

A preview answers what a run would need under one authorized snapshot. It must create no run revision, lease or payload. The same preparation governs local and hosted admission.

1. Authorize the project and resolve the source tree, dependency locks and selected targets. Keep the seed separate from the destination head and its generation.
2. Bind cache rules to occurrences before merging equivalent calls. Resolve each historical name in its original revision. Freeze editable roots, upstream commits and external versions.
3. Derive keys and request the selected metadata in one logical batch. Walk backward from each target. Stop at a valid completion proof even if an intermediate has since been evicted.
4. Describe exact work with a chunk count and row bound. For dynamic stages, name the unresolved inputs. Unknown volume cannot be priced as zero.
5. Bind the selection, versions, cache rules, destination and policy to the plan hash. Reject a mismatched expected hash before dispatch. Recheck the destination at [publication](storage.md#publication).

## Identity

- Hash normalized reachable code, constants, constructor arguments, input and output delivery, grouping, order, emitted key ordinals, effective logical windows, rank count and assignment policy, and loop bounds. Include reached Python ASTs, worker locks and PEP 723 headers or the Rust crate tree, features, build script, path dependencies and locks. Reuse [parsed syntax](../crates/tl-lang/src/leaf/sources.rs) only at the same path with identical bytes. Recheck transitive imports and locks every time.
- Tag arguments by position or name (`slot_key`) and SQL inputs by normalized ordinal. Preserve writer order in spreads. Sorting bare hashes would collide `sub(a,b)` with `sub(b,a)`. Sort map keys deterministically with `BTreeMap` before hashing. See [operation slots](architecture.md#operation-calls).
- Exclude display names, comments, formatting, equivalent file moves, Git history, host paths, unreachable code and packages, secret values, physical hints and run options. Preserve `NodeId` and files across derived table and column renames. Project stored SQL, inline and destructured `PortId` names into current Arrow schemas at read time. Render virtual `_source` from `ChunkAlias` writer lineage as `file.tlane:var` or hex, without embedding display names in managed files.

See [value and function keys](storage.md#values-and-functions) for the distinction between an execution, a reusable result and a row occurrence.

## Cache programs

Apply branch-scoped rules in statement order within the selected graph. Resolve names, globs and call sites before canonicalization. Keep the actual executable available for refreshed rows.

| Rule | Effect |
| --- | --- |
| `KEEP` | Map compatible new code to the base lineage before deriving downstream keys. Persist the mapping with the commit. |
| `UNKEEP` | Remove the selected aliases against the base mapping. |
| `REFRESH target [WHERE …]` | Force matching parent invocations, including all sibling ports. |
| `UNREFRESH target [WHERE …]` | Restore the original results for selected parents without executing them. |

Require compatible shape, exact or widened schema, scope, delivery, order and emitted keys for KEEP. Reject explicit incompatible selections, reductions, SQL and loop nodes. Report skipped wildcard matches. Reject refresh of read-only inputs.

Evaluate predicates against pinned columns and subqueries with SQL null semantics. A matching child selects its whole parent. A reduction selects the whole group. Reach empty outputs through an unfiltered rule, sibling or error. Execute each selected scope once.

Pin the original while overrides exist. Coalesce changes into one delta per base block. Stable positions use a mask. Changing counts or variants requires an entire parent bundle with offsets, keys, routing and provenance. Remove empty overlays. Compare effective output values and order before propagating invalidation.

## Cache and cost

Durability, reuse, residency and delivery are independent. Obey access, safety and explicit settings first. A [stored intermediate](execution.md#which-outputs-survive-a-run) can still stream directly. A cache miss can compute without filling an index.

Store-level `gc_pricing` (configured via `tl gc --config set`) drives both write-time `auto` persistence decisions and GC break-even eviction through one shared cost model. Required positive rates are `storage_usd_per_gb_day` and `worker_usd_per_s`; optional parameters are `upload_usd_per_gb`, `egress_usd_per_gb`, `upload_mb_per_s`, `expected_reuses` (default `1`), `retention_days` (default `1`), `min_break_even` (default `1` day), `input_usd`, `restore_usd`, `write_usd`, `recovery_savings_usd`, `maintenance_usd` and an optional `workers` map (`{ "<worker-or-profile>": { "worker_usd_per_s": ..., "upload_mb_per_s": ..., "upload_usd_per_gb": ..., "egress_usd_per_gb": ... } }`) that overrides global defaults per worker ID (from `placements`) or `tune { profile = ... }`.

For hit probability `p`, compare time per scheduling unit and total cost over the expected reuse horizon.

```text
direct_ms           = compute_ms + direct_fill_ms
indexed_ms          = probe_ms + p × restore_ms + (1 − p) × (compute_ms + miss_fill_ms)
enable_probe        = indexed_ms < direct_ms   with margin for estimation error
fill_gain_usd       = expected_future_savings − index_write − storage − maintenance

compute_usd         = (measured_usd or worker_usd_per_s × worker_s) + input_usd × rows
storage_usd_per_day = output_gb × storage_usd_per_gb_day
upload_cost_usd     = write_usd × rows + transfer_gb × upload_usd_per_gb
                      + upload_s × worker_usd_per_s
restore_cost_usd    = restore_usd × rows + output_gb × egress_usd_per_gb

// Write-time auto persistence: counts upload time/bandwidth + transfer + ongoing storage
retention_gain      = expected_reuses × (compute_usd − restore_cost_usd)
                      + recovery_savings_usd × rows
                      − upload_cost_usd − storage_usd_per_day × retention_days
                      − maintenance_usd × rows

// GC-time break-even: upload is sunk; compares ongoing storage against recompute + transfer
break_even_days     = (compute_usd + output_gb × egress_usd_per_gb) / storage_usd_per_day
```

Measure the actual miss batch, transfer latency, GPU occupancy and avoided reads. A 150 ms serial probe cannot save a 16 ms call. Consider probes above 50 µs per row locally or 500 µs remotely. Measure at least 64 computed rows when available and require two consecutive samples before changing policy.

Ordinary bindings default to `auto` (`temp < auto < store < disk`). Promote `auto` to `store` whenever a hard constraint requires durability: an explicit run target, SQL, `latest`, a `loop` capture, fan-out to 2+ selected consumers, a non-deterministic actor or a non-droppable compute shape. Only drop an eligible replayable single-consumer 1→1 `auto` intermediate larger than 1 MiB per row at batch size one when `retention_gain < 0` and `break_even_days < min_break_even` (deriving `upload_s` from measured upload time or `transfer_bytes / upload_mb_per_s`). On warm starts with prior telemetry, freeze `auto_drops` at planning time. On cold start (no prior telemetry, valid `gc_pricing` with positive storage rate, and a live-attached consumer), the owner authorizes deferred-commit pilot sampling: batches forward immediately to the live consumer while the writer samples two non-overlapping windows (capped at 32 rows, 16 MiB inline, or 64 MiB newly created blobs each, subtracting upstream wait time). If Window 1 says store, or EOF arrives before two windows complete, lock to `store`, promote pilot blobs, and flush cleanly from Block 0; if both windows justify dropping, switch to transient before Block 0 with zero object-storage uploads and zero extra round trips (hosted workers pipeline ephemeral blocks without per-block grant RTTs), validate the two pilot samples on the owner, and record the drop atomically into `RunSelection::auto_drops` so retries stay deterministic. Conservatively retain when `gc_pricing` is missing, no live consumer attaches, estimates are invalid/zero, or uncertainty remains, and skip probes. Querying an auto-dropped intermediate via SQL reports an error suggesting adding `store` or running it directly.

## Admission and completion

Keep scheduling decisions pure. Reserve a lease against the current owner epoch, run, worker, revision and admitted resources. Filter by permissions, region, ABI and explicit pool constraints. Rank eligible nodes by data locality, warm workers and headroom, then estimated finish time and stable ID.

Accept sequenced events once. Validate receipts against granted units and persist accepted progress before durable acknowledgement. A failed journal write retries the same batch. Release ready children as soon as their prerequisites are valid. Keep status and cancellation responsive during uploads.

Detach only the departing subscriber. Revoke a lease before replacement, reject late events and preserve other subscribers. A complete run requires verified coverage on every selected port, no unresolved failures and durable publication. See [terminal outcomes](storage.md#publication).

## Workers and delivery

Build once per matching source, locks, toolchain and ABI on a capable node. Separate build authority from execution grants. Workers read only assigned inputs. Keep physical batches independent of [logical scope](storage.md#invocation-scopes). Verify terminal status even after valid output frames.

### Live streams

If a source yields 11 and 12, an iterator summing doubled values can consume 22 before the producer computes 12. It returns 46 after EOF. A list argument waits for closure. See [live data flow](storage.md#live-data-flow).

Freeze mutable yields before advancing. Preserve independent cursors and one order per domain. A consumer must be able to drain B while A is full. Spill lagging projections or admit a smaller chain. A released buffer returns credit. Only an explicit end with final counts and a digest proves closure.

Assign windows and ranks before applying ready order. If rows finish in order 4, 2, 1, 3, the first two-row window receives 2 then 1. The second receives 4 then 3. Preserve the observed permutations for replay.

### Native Python worker

Run user code in an isolated [worker environment](requirements.md#python-worker). Resolve packages against the declaring repository. Exchange typed Arrow data and explicit scope lengths. Padding never becomes a member. Validate parent indices, keys, routes and every output count before accepting completion.

### Memory and throughput

Apply the tightest ancestor CPU, memory and disk limits across the entire process tree. Budget queues, grants, pending receipts, retries, model state and spill jointly. Bound frames in bytes and count. Split oversized values on safe boundaries or use verified ranges. Fail before materializing an input that cannot fit. On OOM, preserve successful siblings and split only independent work.

## Checkpoints and replay

Advance these facts atomically. A matching state hash locates a candidate. Verify the actual executable even under KEEP.

```text
invocation scope, lease generation and increasing checkpoint sequence
actual executable, canonical operation, codec, refresh selection and iteration
each domain’s stable order and trace prefix, sampled side versions
each iterator slot’s consumed position, observed EOF and input prefix digest
user state, RNG and actor log position
each output port’s verified prefix, key-set reference and routing digest
```

If two aligned iterators consumed nine and one rows respectively, checkpoint `(9,1)` even if each prefetched 1,024. On retry verify every accepted prefix and suppress matching emissions across frame boundaries. Stop on divergence or unrepeatable effects.

A linked retry uses the archived source, locks, seed, order, side samples and verified progress. Missing required versions give `VersionGone`. Reject conflicting destination edits. Extending an already completed input additionally requires proof of an unchanged prefix and an append-safe transition.

## Actors and loops

Bind an actor to its declaration and lifetime. Serialize transitions and journal each request, state, reply or exception as one ordered step. Keep actors alive across iterations. Bypass reuse unless deterministic. Bound unanswered calls to 64 and retained arguments to 64 MiB. A timeout ends the wait only.

Reissue a sealed reply only under matching caller, authority, declaration, revision and request. Never assume an external effect can be repeated after interruption. Restore pre-call state before replay.

Use the seed on the first iteration, then the previous sealed snapshot. Check the entire stop stream even at the iteration limit. Seal roots, feedback, stop inputs and actor positions together. On edits, recompute the affected suffix and hide iterations beyond the new stopping point.

## Transport

| Boundary | Data path |
| --- | --- |
| Same process | Borrow values or pass Arrow batches directly with no codec. |
| Same machine | Read-only mmap of sealed `memfd` frames passed over Unix sockets (`SCM_RIGHTS`) with plain Unix fallback for small frames and non-Linux hosts, covering both node↔worker Arrow IPC and the local client↔host `host.sock` link (SQL/Inspect Arrow batches, large plans and `edit` uploads). Python/Rust workers use Arrow C Stream. For compatible GPU tensors use `uint64` CUDA IPC references in Arrow field metadata. |
| Across hosts | Parallel TCP+TLS, bounded queues and credit. Direct node links with a producer-initiated outbound TLS relay via the server behind NAT or firewalls. |
| Durable storage | Direct scoped GETs, PUTs and renewable multipart grants. |

### Connection reuse and parallelism

Reuse an authenticated connection only within its permitted security scope. Bind the ticket to both peers, grants, stream layout and expiry. Reject duplicate claims. Serve unrelated streams independently. Fence failed channels before reconnecting. Relays forward ciphertext.

### Credit and window sizing

Each direction needs both frame and byte credits. A 1,024-frame limit with 64 KiB frames caps outstanding payload at 64 MiB. Aggregate credit must fit the receiver’s budget across all sockets. To sustain a rate, budget at least the target bytes per second times the credit return delay. At 10 Gb/s and 200 ms that is 250 MB before processing delays.

## Historical reads

Authorize each origin before opening source. Freeze distinct references once. Resolve archived names, KEEP maps and selected ports at their own revisions. Hold access and reclamation protection through stream completion, error or cancellation. A page token must bind the same reader, selection and version. Recheck permissions on continuation.

## SQL execution

Bind normalized expressions, literals, side tables, system columns, engine settings, ordering and volatility. Supply read-only grants for the exact projections. Run relational work on nodes. Serve authorized metadata from a consistent snapshot. Never let diagnostics confer payload access.

| Operation | Representation and invalidation |
| --- | --- |
| Projection or rename | Rebind selected column roots without copying payload. Computed expressions are edges over referenced fields. |
| Filter | Reusable selection bitmap. Start with the documented 5% selectivity threshold for dense rewrites. Track predicate columns separately from projected columns. |
| Inner and left joins | For supported equijoins, broadcast only when the right side is at most 16 chunks and its in-memory footprint fits the byte budget. Partition both sides by key if either bound fails or size is unknown. Use bounded full-snapshot evaluation for unsupported predicates. Index matching and previously unmatched keys so right inserts and deletes update left outcomes. Include duplicate occurrences. A left-deep chain of inner and left equijoins in which each join equates its key with an earlier input's key, and a join grouped by the first input's key with or without HAVING, replay by key partition. Grouping by a left-joined key falls back. |
| Right and full joins | Partition both sides by the equality key when the leading order is the right key or `COALESCE` of both keys. A null key never matches, so each null-key row is emitted once, unmatched. Other orders fall back. |
| Semi and anti joins | One top-level `[NOT] EXISTS` or `[NOT] IN (SELECT …)` conjunct correlated only by equality on the leading order key replays per key partition. `NOT IN` partitions only non-nullable keys. |
| Cross joins | A right side that arrives as one page of at most 4,096 rows and 256 KiB, with a row-local projection and predicate and no order, limit, grouping or window, is a broadcast. Recompute only content-defined left ranges whose bytes changed. Any change to the broadcast side recomputes every range. Output order is left order × broadcast order. |
| Aggregates and distinct | Store mergeable partials or exact counts where supported. Recompute affected groups for non-invertible changes, extrema loss, floating drift or unsupported state. |
| Partitioned windows | Invalidate affected partitions or proven frames. Preserve ordering, ties and required context. |
| Global sort, limit, other joins, complex queries | Use a full projected snapshot as the correctness fallback. Materialize order when observable. A compact result does not imply a small dependency. |

For a left join, the first qualifying match replaces the unmatched row and the last deletion restores it. Apply residual predicates before counting. Preserve multiplicity, deterministic observable order and empty schemas. Fail on missing shuffle partitions. Spill within the assignment budget.

Key partitions split the sorted distinct leading keys at up to 63 boundaries chosen by smallest stable content hash, giving at most 64 ordered ranges. A partition's reuse key binds its exact rows, never its range bounds. Pure immutable scalar functions and non-key float, list and record columns stay eligible; any other function disables partition reuse. The in-process partition index evicts least recently used entries within its byte and entry bounds.

A `WHERE` conjunct of `column op literal` on an integer or timestamp column, or on `_pos`, bounds the scan when the statement reads its single input once. Extended tables skip the same block indices in every source. Stored scans also receive pushed-down integer range filters as inexact block-pruning evidence. A block is skipped only when trusted per-column extrema prove that no row qualifies; overlaid or edited columns and absent statistics never prune, and the full predicate always runs. A pipeline input read by several scans buffers only the union of their projected columns.

Widen stored blob columns only where layouts or values meet: in one expression, union position, join or comparison, as a function or operator argument, or against non-blob binary data. A widened use that cannot plan fails rather than reading descriptor bytes as content.

A stored SQL view split across workers uses contiguous row ranges or ranges of its ordered key, so its output order equals one worker's. Interactive queries may additionally use a hash shuffle or a broadcast split; without `ORDER BY` their row order is undefined. A shuffled bucket crosses as Arrow IPC of the scanned pages. Variable-width columns are never broadcast. If a decoded bucket exceeds the exchange budget, cancel both workers and evaluate the statement on one node.

## Chunks and edits

Edit only current external roots under Edit authority. Match by permanent ID or primary key. Append new blocks. For replacements, compare affected columns and record sparse positions. Index deletions by block and sequence. Preserve IDs and high-water marks across compaction. Propagate masks through [affected scopes](storage.md#invocation-scopes).

## Blobs and external data

A 52-byte blob descriptor holds a 32-byte content hash, 8-byte pack hint, 4-byte offset and 8-byte length. Verify its generation against the authorized location map. Forward a durable descriptor without downloading the bytes. Preserve transitive references through masks, aliases and shared packs.

Keep temporary extents pinned until release or safe replay. Promote once before sealing a durable descendant. For [external input](execution.md#read-an-external-url), verify the same immutable version on every read.

## Uploads

Reserve a unique final key and persist renewable pending protection before sending bytes. Scope worker grants to the lease. A push additionally binds principal, store, head generation, eviction epoch, manifest and receiver-computed missing set. Keep credentials and session URLs out of receipts.

Use conditional writes and hash while streaming. Start with one PUT through 32 MiB and concurrent 16 MiB parts above it. For resumable uploads verify the acknowledged prefix before advancing. Renew grants before expiry. Register skipped units under the live eviction epoch before releasing buffers.

On cancellation confirm multipart abort within two seconds. Fence overdue transfers, retain their cleanup records and report failure. Only exclusive maintenance has delete authority.

## Reclamation

Start with `tl gc --dry-run`. To protect `main` and set a seven-day TTL, use `tl gc --config set '{"mode":"ttl","ttl":604800,"protect_branches":["main"]}'`. This replaces the policy.

Durations are seconds except `min_break_even`, which is in days. `ttl` measures age since the last observed commit. `break_even` selects rebuilds below `min_break_even`. `budget` also selects the lowest break-even candidates until storage reaches `max_storage` bytes or the eligible inventory runs out. Store-level `gc_pricing` (with positive `worker_usd_per_s` and `storage_usd_per_gb_day`, plus optional `upload_usd_per_gb`, `egress_usd_per_gb`, `upload_mb_per_s`, `expected_reuses`, `retention_days`, `min_break_even`, `input_usd`, `restore_usd`, `write_usd`, `recovery_savings_usd`, `maintenance_usd`, and a per-worker or per-profile `workers` override map) is shared by both GC eviction and write-time `auto` persistence. GC-time `break_even_days` treats upload as sunk and compares ongoing daily storage against future recompute plus egress transfer. Both price modes require `gc_pricing`; missing cost evidence excludes a candidate from these modes.

Use exact names in `protect_branches` and `protect_tags`. Tags and explicit pins protect retained versions. Automatic selection keeps live tips unless `keep_branch_tips` sets an age limit. It always keeps branches starting with `v` and what the current code of `main` uses. Results that `main` holds only from earlier code age from when that code was last current. Name `main` in `protect_branches` to keep them too. `keep_history` protects recent commits. Failure expiry is disabled unless `keep_failed` is set. `orphan_grace_s` sets a floor of at least one hour for interrupted uploads, automatic eviction and failure expiry. Expiry removes retry refs and queues eligible Git run refs for release under the owner fence. Successful history and archived Git chains remain.

With `"auto":true` the owner applies the policy once a day while it runs, first 24 hours after the policy is saved. It makes way for active runs and retries after a failure. Stores without physical deletion refuse it.

1. Capture the owner term, eviction epoch and protected roots, including readers, leases, backups, retries, pending uploads and skipped units.
2. Trace transitive references across partitions. A dry run uses disposable scratch and makes no durable changes.
3. Select eligible generations once, respecting at least one hour of orphan grace. Repack live ranges and verify new locations before retiring shared packs.
4. Under the publication fence, recheck authority, protections, generation and epoch for each batch. Commit a tombstone before deletion.
5. Resume the durable queue only after revalidation. Require an immutable provider version for remote deletion. An ETag alone cannot distinguish a re-upload. On providers without a safe selector, including R2, restrict physical drops to preview. The exception is a [retired store](storage.md#recovery-and-migration): after its retirement is durable and every grant to it is revoked or expired, delete every object under its store-UUID prefix, including on R2.
