# Prior art: how other systems cache, checkpoint, rewind and maintain views (2026-11-30)

This note is read-only research. It asks what fieldgraph can copy to replace its stack of a cell cache, checkpoint/rewind/continue rules, cursors and view maintenance with fewer, simpler rules. Quotes come from the linked pages. "(unverified)" marks claims that come from memory or secondary sources and that I could not confirm on a primary page during this session.

## 1. Summary table

| Problem | Best-known mechanism | Systems | Fit for fieldgraph |
|---|---|---|---|
| What to recompute after a code change | Key = hash(code, input versions). Recompute a step only if its key changed | Bazel action cache, Dagster `code_version`, Hamilton, HF datasets | Already the op-key rule. Keep it |
| Stop a change from cascading | Early cutoff: compare the new *value* with the old one, and keep old dependents if it is equal | Salsa backdating, Dagster custom `DataVersion`, Bazel CAS | Missing inside a stateful chain. Comes free once state is stored content-addressed |
| Step state over time | Snapshot of (state, input positions) at an epoch barrier | Flink, RisingWave, Arroyo, Spark, Kafka Streams | Same as one "link". Copy the barrier cut |
| Deterministic replay | Write the planned input range *before* processing it (offset log) | Spark Structured Streaming | Fixes nondeterministic link boundaries |
| Edits and deletes under live SQL | Z-set or retraction deltas. Linear ops are their own delta. Joins and aggregates keep integrated state | DBSP/Feldera, Differential Dataflow/Materialize, Flink retract streams | Simpler than per-group chains for set views |
| SQL code change on a running view | Rebuild only the modified views and their dependents from stored state | Feldera bootstrapping | Fits directly. Inputs are already stored |
| Cheap state snapshots | Incremental checkpoints share unchanged files. Compacted changelog | Flink RocksDB, Kafka Streams, Spark RocksDB changelog | Share state chunks across links |
| Order with several producers | Watermark or frontier = min over inputs. Positions per partition | Flink, Timely/Naiad, Kafka | Already the watermark rule. Keep it |
| Actor restart | Rerun the constructor and load the last explicitly written state. Calls in flight are at-most-once and surface an error | Ray actors, Orleans grains | Matches the planned "resume only, no replay" |
| Group (DDP) failure | Restart the whole group from the latest checkpoint | torchrun, Ray Train, Horovod Elastic | One link chain per group |
| RL loop failure | Restart failed samplers and resync the latest weights. No replay | RLlib | The loop is one unit and only resumes |
| Per-row resume in batch ML | Skip source keys already recorded in a checkpoint store | Ray Data, Daft | Weaker than the cell cache (not keyed by code) |

## 2. Findings per question

### Q1. Incremental and cached recomputation
- **DBSP / Feldera.** A query's incremental form is `Q^Δ = D ∘ Q ∘ I`. Linear operators satisfy "`Q = Q^Δ`". The chain rule `(S1 ∘ S2)^Δ = S1^Δ ∘ S2^Δ` composes incremental steps. Joins are bilinear, `Δ(a×b) = Δa×Δb + a×Δb + Δa×b`, so they keep the integrated state of both inputs. `distinct` keeps its integrated input (Thm 3.3, 3.4, Prop 4.7 in https://arxiv.org/abs/2203.16684). For code changes, Feldera diffs the checkpointed query plan against the new one and recomputes "only the modified view and any views derived from it" (https://docs.feldera.com/pipelines/modifying/).
- **Differential Dataflow / Materialize.** State is a multiversioned, indexed "trace" (an arrangement) shared by many operators. Once every reader's frontier has passed a time, "historical times become indistinguishable and updates … can be coalesced" (logical compaction) (https://www.vldb.org/pvldb/vol13/p1793-mcsherry.pdf). Nothing is cached across restarts or code changes. A new dataflow rehydrates from durable inputs (Materialize persist; unverified detail).
- **Salsa / Bazel / Nix.** Salsa records the revision in which each dependency changed. If a re-executed query returns an equal value, Salsa "backdates" it so dependents are not rerun. Durability levels let it skip checks on stable inputs (https://salsa-rs.github.io/salsa/reference/algorithm.html). Bazel splits "a map of action hashes to action result metadata" (the action cache) from a CAS of outputs. Content-addressed outputs give early cutoff (https://bazel.build/remote/caching). Adapton (demand-driven change propagation) is similar to Salsa (unverified).
- **Dagster / dbt.** Dagster "auto-generates data versions by hashing the code version together with input data versions". A user-returned `DataVersion` keeps downstream assets synced after a cosmetic change, which is early cutoff (https://dagster.io/docs/guides/build/assets/asset-versioning-and-caching). dbt incremental models select new rows with `is_incremental()` and `{{ this }}`, and upsert by `unique_key`. When the logic changes, the user must run `--full-refresh` by hand (https://docs.getdbt.com/docs/build/incremental-models).
- **Pathway, Bytewax, Arroyo, RisingWave.** None of them caches results by code version. They restart from operator snapshots plus source offsets. Pathway stores "current positions in the data sources" plus snapshots and guarantees "at-least-once" (https://pathway.com/developers/user-guide/deployment/persistence). Bytewax is now "community-maintained", and I could not fetch its docs (snapshot-per-epoch recovery is unverified).

### Q2. Streaming state, checkpoints, recovery, retractions
- **Chandy-Lamport barriers (Flink, RisingWave, Arroyo).** Barriers split the stream. A checkpoint is the state of every operator plus "the corresponding stream positions". On failure, the job restores the last checkpoint and rewinds the sources (https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/state/checkpoints/). Arroyo uploads asynchronously and incrementally every ~10 s (https://www.arroyo.dev/blog/stateful-stream-processing). RisingWave defaults are `barrier_interval_ms=1000` and `checkpoint_frequency=1` (from search results; older docs say 10, so unverified).
- **Changelog (Kafka Streams).** Every state store writes a "replicated changelog Kafka topic" with log compaction. Restore replays it. Under EOS, a store that does not match its changelog is discarded and rebuilt (https://docs.confluent.io/platform/current/streams/architecture.html). Spark records "range of offsets processed in each trigger" and the running aggregates in its checkpoint location. Changing a stateful operator between restarts is "not allowed" (https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html).
- **Retractions.** Flink encodes an UPDATE as retract(old) + add(new), or as an upsert by unique key. Queries that revise results "need to maintain all emitted rows" (https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/concepts/sql-table-concepts/dynamic_tables/). In DBSP, a Z-set gives every row an integer weight: deletes are negative, and an update is a delete plus an insert (https://www.feldera.com/blog/z-sets-representing-database-changes).

### Q3. Live incremental SQL and chained views
- **Materialize.** Reads use logical timestamps. Under the default strict serializable mode, a read may wait for upstream changes to reach views. In Bounded Staleness mode, Materialize picks "the freshest timestamp at which every queried collection has data" (https://materialize.com/docs/get-started/isolation-level/). I did not verify that every read of chained views is served at one timestamp in every mode, though it is widely described that way. Freshness is "typically within milliseconds to a few seconds" (https://materialize.com/docs/concepts/reaction-time/).
- **Feldera / RisingWave.** Feldera runs the whole view DAG as one DBSP circuit per step, so chained views update in the same step (unverified, from memory). RisingWave makes all MVs consistent at barrier boundaries, ~1 s by default (see above).
- **Noria / ksqlDB.** Noria is "partially-stateful": state is evicted and rebuilt on demand (upqueries), it adapts the dataflow to query changes "while on-line", and it shares state across queries (https://www.usenix.org/conference/osdi18/presentation/gjengset). ksqlDB compiles to Kafka Streams and inherits changelog recovery (unverified).
- **Latency.** Materialize is the only system with a published figure: milliseconds to a few seconds. I found no primary latency figures for Noria, ksqlDB or Feldera. RisingWave's freshness is bounded by its barrier interval.

### Q4. Actors and stateful services
- **Ray.** `max_restarts` reruns the constructor. State is *not* restored automatically. By default, calls are at-most-once and raise `RayActorError` "even though the task did indeed execute successfully". `max_task_retries` turns this into at-least-once. In the recommended self-checkpoint pattern, the constructor loads saved state from shared storage (https://docs.ray.io/en/latest/ray-core/fault_tolerance/actors.html).
- **Orleans.** State loads on activation. Writes are explicit (`WriteStateAsync`). An ETag mismatch raises `InconsistentStateException`, which is optimistic concurrency that fences stale activations (https://learn.microsoft.com/en-us/dotnet/orleans/grains/grain-persistence/).

### Q5. Distributed training groups
- **torchrun.** "if k<=n workers fail all workers are stopped and restarted up to max_restarts". The script must load its checkpoint at start, and RANK is not stable across restarts (https://docs.pytorch.org/docs/2.5/elastic/run.html). Ray Train does the same: it shuts down every worker, starts a new group, and calls `get_checkpoint()` (https://docs.ray.io/en/latest/train/user-guides/fault-tolerance.html).
- **Horovod Elastic.** `state.commit()` keeps an in-memory copy. After a failure, all ranks restore the last commit, rendezvous again, and broadcast from worker 0. For data, it recommends keeping the partition count fixed at `max_size` and redistributing partitions, "skipping already processed data" (https://horovod.readthedocs.io/en/stable/elastic_include.html). Sharding state is user code in all three systems.

### Q6. RL feedback loops
- **RLlib.** Failed EnvRunners are restarted, and RLlib "syncs the latest state to the restored EnvRunner before sampling new episodes". The episodes that were in flight are not replayed. Whole-run recovery is a Tune restart from the latest checkpoint (https://docs.ray.io/en/latest/rllib/rllib-fault-tolerance.html).
- **Timely iterate.** Inside a loop, timestamps become `Product<outer, iteration>`. The counter starts at 0 on `enter` and is dropped on `leave` (https://timelydataflow.github.io/timely-dataflow/chapter_4/chapter_4_1.html). This gives deterministic iteration order for data-parallel fixed points, but no caching of loop state.

### Q7. Ordering and restart positions
- **Timely/Naiad.** A pointstamp is (time, location). The frontier is the set of active pointstamps that no other active pointstamp could-result-in, and a notification for t fires once nothing earlier can arrive (Naiad, SOSP 2013: https://www.cs.princeton.edu/courses/archive/fall22/cos418/papers/naiad.pdf; summarized from lecture notes, unverified against the paper text).
- **Flink watermarks.** An operator with several inputs takes "the minimum of its input streams' event times" (https://nightlies.apache.org/flink/flink-docs-stable/docs/concepts/time/). Watermarks bound lateness. They do not produce a total order.
- **Kafka offsets.** Order exists only per partition. A restart point is a vector of offsets per partition, committed in the same transaction as the outputs under EOS (unverified here; see KIP-98). Spark saves "the range of offsets processed in each trigger" using "checkpointing and write-ahead logs", so a replayed batch reads the same input. That the range is written before the batch runs is my reading of the write-ahead-log wording.
- **Fit.** Fieldgraph's watermark (the minimum over open position blocks) already matches Flink and Timely. Keep it, and do not add Kafka-style per-partition cursors.

### Q8. ML data and cache systems
- **HF datasets.** "Subsequent fingerprints are computed by combining the fingerprint of the previous state, and a hash of the latest transform". The function is hashed with dill. If hashing fails, a random fingerprint is used and everything downstream recomputes (https://huggingface.co/docs/datasets/about_cache). This is a chain of cached links, one link per transform over a whole dataset.
- **Hamilton / Metaflow / Kedro.** Hamilton keys a node by its name, its `code_version` (a source hash; "will not version nested function calls") and the dependencies' data versions (https://hamilton.dagworks.io/en/latest/concepts/caching/). Metaflow `resume` reuses steps by flow and step *name*, not by code (https://docs.metaflow.org/metaflow/debugging). Kedro has no built-in content cache (unverified).
- **Ray Data / Daft / Lance.** Ray Data and Daft checkpoints record processed source keys (`id_column`, `on=`) and skip them on rerun. The key does not include code, so a changed UDF does not recompute (https://docs.ray.io/en/latest/data/api/doc/ray.data.checkpoint.interfaces.CheckpointConfig.html, https://docs.daft.ai/en/stable/use-case/checkpointing/). Lance stable row ids, together with `_row_created_at_version` and `_row_last_updated_at_version`, answer "what changed since version v" without rehashing (spec page on a personal mirror, https://jackye1995.github.io/lance/format/table/row_id_lineage/; the column names are confirmed in the `lance-core` source on docs.rs). Whether deletes appear in that diff, or only in deletion files, is unverified.

## 3. Evaluating "a stateful computation is a chain of cached links"

```
link k key = hash(op, link k-1 key, inputs read since link k-1)
value      = state + output
```

**Closest systems.**

| System | What is the same | What differs |
|---|---|---|
| HF datasets fingerprints | `fp_k = hash(fp_{k-1}, transform)`: the same recurrence | One link per transform over a whole dataset, not per input range in time |
| Spark Structured Streaming | Batch k = (offset range k, state version k), with state version k derived from version k-1 | Keyed by batch id, not by content. A code change in a stateful operator is forbidden, not re-keyed |
| Flink / Kafka Streams | A checkpoint is (state, positions), restored by rewinding sources | No content key. A changed job discards or migrates state |
| DBSP | `state_k = state_{k-1} + Δ_k` (the integrator `I`). The output is a delta | State is algebraic (invertible). An edit is a negative delta, not a rewind |
| Salsa | Revisions and memoized steps | Adds early cutoff by comparing values |

The proposal is Spark's batch log with HF's content keys. I found no surveyed system that does both. The systems split two jobs differently:
- **Recovery and resume use one mechanism everywhere:** a (state, input positions) snapshot. Flink, RisingWave, Arroyo, Spark, Kafka Streams, Feldera and torchrun all do this, for user operators and SQL operators alike. A link chain can be fieldgraph's single cache, recovery and resume rule.
- **Propagating edits to rows already processed is where systems split.** Opaque state is rewound and replayed: Flink restarts from a savepoint, Spark forbids the change, and dbt does a full refresh. Relational state takes ±1 deltas (DBSP, DD, Flink retract streams). DBSP's integrator *is* a link chain whose state has an inverse. That inverse turns "rewind and replay" into "apply −1". Opaque Python state has no inverse, so Python chains must rewind.

**Known pitfalls.**
1. **Link boundaries must be deterministic.** "Inputs read since link k-1" depends on arrival timing with live tails or two stream parameters. A rerun would then cut links differently and never hit the cache. Spark fixes this by writing the offset range before processing. Flink, RisingWave and Timely cut at barriers and frontiers. Links should end at planned `_pos` boundaries below the watermark, and the order of interleaved reads across inputs must be part of the key or be fixed (for example, merge by position).
2. **Without early cutoff, every change cascades.** Hashing the previous *key* means any upstream edit invalidates all later links, even when the state comes out identical. Salsa, Bazel and Dagster cut off on value equality. Hashing GB-scale trainer state separately per link is expensive. It is free only if state is already stored content-addressed (pitfall 3). Across ops, cutoff already happens, because downstream keys hash the rows they read.
3. **Storing state in every link is Flink's full-checkpoint problem.** The precedents are incremental checkpoints ("only record the changes compared to the previous completed checkpoint", https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/state/large_state_tuning/) and compacted changelogs. Store state as content-addressed chunks shared across links, keep only every m-th link's state, and replay from the nearest stored state.
4. **A code change invalidates the chain from link 0.** That is correct, and it matches dbt's `--full-refresh` and Spark's "not allowed". The real cost is a full recompute for long-lived trainers. Feldera limits it to modified views. Fieldgraph's op keys already limit it to changed ops.
5. **Checking a link key requires the hash of the inputs it read.** Without a stored digest per planned range, every rerun rereads the data just to confirm a hit. Copy Bazel and store each range's input digest in the link. Alternatively, use Lance `_row_last_updated_at_version` to ask "did anything in [a,b) change after version v?".
6. **Nondeterministic ops** (GPU, sampling) give different values for the same key. Keying by key (not value) stays correct. Value-based cutoff then simply misses.
7. **An edit early in a long chain replays every later link.** That is acceptable for ordered training and unacceptable for a GROUP BY over a table that is edited all the time.
8. **GC.** Links unreachable from retained heads must be collectable without loading every key, which is the DD "logical compaction" idea. The reduction inventory notes that current GC holds every live cell key in memory.

**Z-sets vs per-group link chains for set views.** Z-sets are simpler for set views:
- A set view has no meaningful order. A per-group chain imposes one and then pays for it, because deleting an early row rewinds and replays the group.
- With Z-sets, the same delete is a −1 weight with O(change) work.
- Linear operators (filter, project, UNION ALL, and the map part of id/parent joins) need no state at all (Thm 3.3).
- COUNT/SUM/AVG keep one running value per group, while MIN/MAX/DISTINCT keep the group's multiset.
- Joins keep both integrated sides, which costs memory or disk in proportion to the relations (the paper says so explicitly).

DataFusion has no IVM. The options are to embed the `dbsp` crate (MIT, published on crates.io; I have not assessed API fit) or to hand-write the narrow operator set above over Arrow batches. The input deltas would come from Lance version diffs, subject to the unverified question of how deletes appear in them.

## 4. Recommendations (copy these)


1. **Plan link ranges before running them (Spark offset log).** Before computing a link, record its input `_pos` range per stream, ending below the watermark, plus a digest of that range's input (as Bazel stores input digests). The link key hashes the planned ranges. *Replaces* cursors observed after the fact (`_cursor` on every yielded row) and the "single complete pass" continuation conditions. Replays are deterministic, and checking a hit needs no reread.
2. **One recompute rule for every Python op: reuse the longest prefix of matching links.** Recompute starts at the first link whose key differs: link 0 after a code change, link j after an edit inside it, the first new link after growth. A 1→1 cell is a chain of length 1 (Bazel's action cache). *Replaces* the rewind/continue/new-call decision table in `contract/streaming.md` and the separate cell-cache lookup path. One comparison loop and one store replace five cases.
3. **Early cutoff by value (Salsa backdating, Dagster `DataVersion`, Bazel CAS).** Across ops, cutoff already comes free, because downstream keys hash the rows they read. Inside a chain, key link k+1 by the *content digest of link k's stored state* instead of link k's key. Recommendation 6 stores that state content-addressed, so the digest costs nothing extra. After an edit, replay then stops at the first recomputed link whose state digest equals the old one. *Replaces* the unconditional replay of every later link (today, withdrawing all yields after the checkpoint) when an edit did not change the state.
4. **Z-set deltas for set-based SQL views under `follow`.** Feed Lance version diffs as ±1-weighted batches into linear operators plus per-group aggregate state, via the `dbsp` crate or a small hand-written subset. *Replaces* the "no set-based views over live inputs" restriction, the row-local vs set-based classification rules in `contract/streaming.md`, and any per-group chain or rewind for views. Edits cost O(change).
5. **Feldera-style bootstrapping for view code changes.** Diff the view DAG, rebuild only changed views and their dependents from stored inputs, and keep the rest. *Replaces* continue/rewind rules for SQL. A view is either unchanged or rebuilt.
6. **Content-addressed state chunks with sparse retention (Flink incremental checkpoints, Kafka compaction).** Store `resume=` state as chunks shared across links, keep state only on checkpoint links, and replay the gaps. GC follows reachability from retained heads and streams instead of holding keys in memory. *Replaces* a separate checkpoint store and the in-memory live-key GC (`store/src/gc.rs`).
7. **A group is one chain (torchrun, Ray Train).** Rank count is part of the key, and each link stores every rank's input range. Any rank death restarts the group from the last group link. *Replaces* per-rank resume and cursor rules. This matches the clean-slate plan.
8. **Loops and actors resume only (RLlib, Ray, Orleans).** A loop SCC is one chain whose links are the trainer's checkpoints, and samplers restart with the latest weights. An actor's constructor gets the last explicitly written state. In-flight calls are at-most-once and fail visibly (Ray's `ActorUnavailableError`), and stale instances are fenced by a generation number, like an ETag. *Replaces* actor replay, history matching and rewind, which the owner has already accepted.

**Net effect.** A link chain can be the single rule for caching, recovery and resume. Every surveyed system already uses (state, positions) snapshots for those jobs. Propagating edits into already-processed rows needs a second mechanism for SQL only: Z-set deltas, because only relational state can be inverted. Every mature system surveyed keeps that split. Both mechanisms share the op key and the store.
