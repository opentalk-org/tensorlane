VERDICT: REJECT

# Review 1 of the rewrite plan (2026-11-25)

Scope: plan/README.md, interfaces.md, coverage.md, usecases-*.md, latency-*.md, risks-*.md,
notes-digest.md, redesign-requests.md ("req"), redesign-step4.md ("s4"), redesign.md. Nothing
was run. Every number below was recomputed by hand. Every claim about code or libraries was
checked in the cited source.

## Blocking issues

### B1. The 0.2 ms and 20 ms gates are not shown to pass (criterion 3)

- **What is wrong.** The owner's criterion names 0.2, 20 and 150 ms and the 150/170/20 topology.
  The plan evaluates only 150 ms (C) and 150/170/20 (D). It states that it does not meet the
  0.2 ms gates.
- **Evidence.**
  - req §6g preamble: "At A every network path below fits; every case there is decided by
    framework CPU ... so A and B are left out of the table."
  - req §6g, last rows: "Framework CPU on the path at 0.2 ms ... open: no number before step 8.7".
    interfaces.md §9.4 has the same row ("open").
  - s4 §7 "CPU": "This step does not meet the 0.2 ms gates, and 20 ms boot passes only if CPU
    on the path is ≤ 25 ms".
  - latency-jobs.md §0.3: "Each case states its A margin as the CPU budget; none is claimed met."
- **What the budget is.** At A, boot first-row is allowed 0.8 ms (0.6 ms × 1.2 = 0.72, rounded
  up to 0.8). The network path is 2 RTT, 0.4 ms. That leaves about 0.4 ms for all of these:
  - submit decode;
  - planning;
  - a catalog transaction;
  - lease encode and decode;
  - a Lance fragment read and decode;
  - the shm hand-off to a warm worker.

  Boot-done at A is allowed 1.7 → 1.8 ms, and its path holds a Postgres or SQLite commit.
- **The catalog commit is not on any budget.**
  - The plan says the catalog commit "is not a network step" and is "not counted" (interfaces.md
    :1780; req §6c).
  - latency-jobs.md §0.3 says that with Postgres and an fsync it "is likely milliseconds
    (unverified)".
  - A local fsync on an ordinary SSD is roughly 0.1–2 ms. By itself that can use the whole A
    budget of a done path.
- **What would fix it.**
  - Write a CPU and local-I/O budget per path step for A and B: µs per step, with the design
    choice that makes each one fit.
  - Take the catalog transaction off the reply path, or state its sync mode. Lance is the
    source of truth (interfaces §5.6), so a crash recovers from Lance.
  - State which A and B gates the design meets by construction and which it does not.
  - A plan that cannot claim A or B cannot meet criterion 3.

### B2. Recorded misses and conditional passes at 150 ms and at 150/170/20 (criterion 3)

The plan's own final tables keep these cases over their allowed time, or passing only under an
unverified condition (interfaces.md §9.4 and §8 Q14–Q18; req §6g):

| Case | Plan's number | Allowed | Status in plan |
|---|---|---|---|
| LJ040 cancel on 100 nodes after idle | 1,200 ms | 1,050 | "open: miss by 150 ms" |
| LJ015 cells > 256 KB after idle, D | 1,530 ms | 1,240 | "recorded limit, 290 ms over" |
| LJ052 delete on a 1B-row table after idle, C | 1,200 ms | 1,200 | passes exactly at the limit, and only if the manifest stays ≤ 219 KB; else 1,350 (§9.3 rule 2, "step 8.7 must confirm it") |
| Wide tables (16 files per fragment), LJ052 C after idle | 1,500 ms | 1,200 | Q14: "(c) accept as a recorded limit" |
| Speech job S1 | U + 600 | U + 1,200 | req §6g: "O1 must be designed out, else U + 1,740 misses". O1 is still unsettled (risks-fieldgraph §10, row 1: "one speech run ... settles") |
| TTS S4 | 2.2 s + load + G | < 10 min | "pass if G + load ≤ 597 s (unverified)" |

Recounting from the plan's own step lists finds further misses that no plan file states:

- **LJ052, measured against the plan's own edit gate.**
  - latency-jobs.md §0.2 sets the edit gate (append, update, delete) at C 600 / D 253, allowed
    750 / 320.
  - LJ052 and req §6g use 1,000 / 307 instead.
  - Against 750, the delete after idle misses at C: 1,200 by the §9.4 route, or 900 by the
    §9.2 route.
  - The two routes also disagree: §9.2 counts 3 round trips, about 450 warm; §9.4 counts 5,
    750 warm.
- **LJ040 at D is never evaluated.** Warm it is 340, so the allowed time is 340 / 0.75 × 1.2
  → 560. After idle, the 256 KB final publish adds 4 × 150 = 600, giving 940: a miss by 380.
- **LJ044, the follow notice.**
  - req §6d P inlines up to 256 KB of rows in the notice; interfaces caps `Committed.rows` at
    14 KB.
  - With 256 KB after idle: C 825 + 600 = 1,425 against 1,350, and D 905 against 500. Both
    miss.
  - Fix: one cap of 14 KB, then a GET.
- **LJ022 and LJ058, striped transfers after idle.**
  - k = 45 idle connections start at 45 × 14.6 KB ≈ 657 KB per round trip. They need about
    9 round trips to reach the bandwidth-delay product.
  - LJ022, a 2 GB peer read: about 2.9 s against an allowed 2.7 s.
  - LJ058, a 100 MB result: about 1.35 s against 750 ms.
  - req §6g's verdict for LJ058 is "pass if warm"; the case after idle is not counted.
- **Case H, three 2 GB outputs.**
  - latency-throughput F10 sets `LANCE_UPLOAD_CONCURRENCY` = ⌈2 × BW × L / 16 MiB⌉ = 23 at C.
  - At about 28 MB/s per connection (4 MiB / 150 ms), 23 connections carry about 640 MB/s:
    1.2 + 9.3 ≈ 10.5 s against an allowed 9.75 s.
  - req §6f's k-in-flight rule (45–51) would pass. The plan must say which rule applies.

The criterion allows no recorded limits. Two of the misses can be fixed within the plan's own
rules.

- **LJ040.** The 256 KB final publish runs node → coordinator, and both ends are Fieldgraph
  code. The plan's claim that "striping cannot split one message" (interfaces.md §9.3) holds
  only for single store objects; it does not hold for Fieldgraph's own messages.
  - Fix: the `Pipe` splits any message over the restart window across the already-open striped
    connections. 256 KB / 14.6 KB = 18 connections each send their first flight in one RTT, so
    the message pays no extra round trip.
  - That gives LJ040 600 ms with no extra publishes. The Q18 (b) trade-off disappears.
- **LJ015 D.**
  - The cell file can go to the coordinator as a striped message: no extra NC round trip.
  - The coordinator then PUTs it on its 20 ms link: +4 × 20 = 80 ms after idle.
  - That gives about 850 + 80 = 930 ms against 1,240.
  - interfaces.md §8 Q15 rejects the coordinator route only because it assumes one unstriped
    NC connection ("the 300 KB message pays the same 4 extra round trips on the idle NC link").
- **Store GETs** larger than the window (manifest, bundle) can likewise be ranged GETs in
  parallel, since the size is known (`InputHead.manifest_size`).
- **LJ052, Q14 and the 219 KB headroom.** Settle these by giving the manifest a byte budget that
  the fragment-size rule enforces. Today the rule is a row count that is checked later.
- **O1 and S4.** Settle these by design: name what the 1.1 s is and remove it from the path. Do
  not make the verdict conditional on a later run.

### B3. Decisions left open for the owner or for a later run (criterion 1)

The code cannot be written in one pass while these remain undecided (interfaces.md §8):

- **Q16, a hit-only job's `fg.calls` rows.** This decides what `p.sql("... fg.calls")` returns
  after a hit-only run.
  - Option (c) breaks UA002. Option (a) exceeds req §6c. Option (b) changes how `fg.calls` is
    read.
  - The plan "keeps req §6d A until the owner picks", and that is option (c): UA002, US004 and
    UD001 fail.
  - Option (c) also breaks invariant 39 (notes-digest.md:159: "Records are in Lance before the
    job reports its end"), so this is a correctness defect as well (criterion 6).
- **Q17, edit request counts.** An update needs 4 store requests against the cap of 3. The cold
  `__fg_id_idx` page adds one more. The choice between "raise the cap" and "size the cache" is
  left to the owner.
- **Q14, Q15, Q18.** Each says "the owner may pick" (see B2).
- **R8, whether one `Update` can carry op files.** It is deferred to "step 8.1"
  (risks-lance "Still unsettled").
- **Q13, the 1,024-row push batch.** "settled by the §6f use case" (a run).

The owner's memory note `owner-wants-features-not-internals` says: decide, do not ask. Each of
these needs a final choice, written into the interfaces.

### B4. Risks that a source read would settle are left unsettled (criterion 5)

These are marked unverified or "to settle", yet each can be settled by reading a file:

- latency-throughput.md §6, items 5, 6 and 9:
  - bloom filter search: `lance-index-13.0.0/src/scalar/bloomfilter.rs`;
  - adjacent-column read merging: `lance-io-13.0.0/src/scheduler.rs`;
  - the object_store pool default.

  The file itself calls them "read-only to settle".
- risks-lance.md "Still unsettled":
  - R12 throttle (`throttle.rs:60–90`, "helper agent only");
  - R14 the lance-file v2 open path;
  - R17 the `commit_compaction` remap path;
  - R8 `check_update_txn`.
- latency-jobs.md §0.4:
  - L8: which loop `SargableQuery::IsIn` takes (btree.rs:2509);
  - L11: Append validation for fragments with several files. L11 decides X2, the extra `Merge`
    wave. interfaces.md drops `Merge` (§10 changelog: "PartKind = Append, DataReplacement,
    Delete, Update (no Merge)"), so this read must be cited where the decision is made.
- risks-fieldgraph.md §10 lists current-code items "settled by a run": O1, O2, O4, O6, K16 and
  others.
  - O6 is a byte split of the lease. It can be computed from the serde types and the speech
    graph.
  - O1 is on the gate path (see B2).

### B5. Contradictions between plan files (criterion 1)

An implementer gets different designs depending on which file they read.

- **Kernel settings.**
  - Invariant 45 (notes-digest.md:165) says "no kernel settings needed". interfaces.md §9.3 and
    risks-network.md rely on it.
  - latency-throughput.md §5 says otherwise:
    - F3: "`tcp_slow_start_after_idle=0`; `fg node --check` reports it";
    - F4: "socket buffers ≥ 2 × BW × L (sysctl, checked by `fg node --check`)".
  - interfaces.md §8 Q15 (b) offers the same sysctl.
  - F4 also says "6 MiB socket buffer", but risks-network.md measured 4 MiB.
- **Commit steps.**
  - latency-jobs.md §0.4 L3: "a commit costs one sequential PUT (the manifest) after its data
    file".
  - interfaces.md §9.2 and req §3b: data ∥ txn, then manifest.
  - latency-jobs.md L4/X1: tags need their own wave after the manifest (Lance HEADs the
    manifest first).
  - req P4 and interfaces §9.3: tags go in the manifest wave as a direct PUT of the tag JSON.
  - The tag JSON format then becomes a contract with Lance. latency-jobs X1 calls it
    "unverified across Lance versions", and no file settles it.
- **Verdict tables.**
  - latency-jobs.md §16 and §17 are the pre-fix numbers and still contain `Merge` and
    separate-tag waves.
  - They disagree with req §6g and interfaces §9.4:

    | Case | latency-jobs §16 | req §6g / interfaces §9.4 |
    |---|---|---|
    | LJ016 done, C | 1,050 | 1,500 |
    | LJ040 | 1,350 | 1,200 |
    | LJ051–052 | 750 / 230 | 450–600 / 190–210 |

  - Fix: one authoritative table per case, with the old tables marked superseded or removed.
- **Fragment size.**
  - interfaces.md:1553 makes fragments up to 2^21 rows with no byte cap. With 30 KB rows that
    is about 63 GB per fragment.
  - latency-throughput §2, LT001, LT002 and the F1 read-ahead formula (÷ 65,536) still assume
    fragments of 65,536 rows or 64 MiB.
  - P18 and LJ056 still count about 30,500 GETs from 15,259 fragments. With ≤ 541 fragments it
    is about 16.5k.
- **Index page size.** latency-jobs L8 uses 4,096 entries (≈ 96 KB); latency-throughput §2 uses
  512 keys (≈ 10 KB). The probe window bytes of LJ014 and LT006 depend on which one holds.
- **Slow-start arithmetic.**
  - latency-throughput.md:958 gives the 382 KB lease 5 RTT, 0.75 s. By X6 it is 0.075 + 4 × 0.15
    = 0.675 s.
  - latency-throughput.md:960 gives the 96 KB lease 0.45 s. By X6 it is 0.375 s.

### B6. The lease size rule (≤ 14 KB) is not supported by the `LeaseSpec` type

- **What the plan claims.** Every after-idle boot verdict assumes the lease fits one restart
  window of 10 segments, 14.6 KB (interfaces.md:624–626, :1430, §9.3 rule 1).
- **Why the type does not fit.**
  - 40 manifest entries × 330 B = 13,200 B, which leaves about 1.4 KB for everything else.
  - "Everything else" is not bounded:
    - `plan: Box<JobPlan>` keeps `listed`, `fixed`, `recipes` and `slices`. `slices` is op →
      the `_id`s to refresh (crates/protocol/src/graph.rs:475–478), so `refresh=` over 1,000
      rows is about 33 KB alone.
    - `positions`, `peers`, `placement`, `credentials`, `secrets` and `values` grow with the
      job.
    - `caches: CacheHead { pages: Vec<IndexPages> }` carries raw zstd `page_lookup.lance`
      bytes. A 1B-entry cache has about 244k pages, so its lookup is megabytes.
  - `LeaseMore` carries only `inputs`.
- **What would fix it.**
  - Give each field a byte budget, and say where each one overflows: index page lookups pushed
    beside the lease (§8 Q10 already pushes `IndexPages`); slices by reference; secrets by hash.
  - Or stripe the lease as in B2.

### B7. After-idle store requests also pay a new TCP and TLS connection, which no case counts

- **What is wrong.** Every after-idle number counts only the TCP slow-start restart
  (latency-jobs X6, interfaces §9.3, risks-network.md). None counts the store client dropping
  its pooled connections.
- **Evidence.**
  - Lance and Fieldgraph's store reach the store through object_store 0.14.2, which leaves
    `pool_idle_timeout: None` (`object_store-0.14.2/src/client/mod.rs:397`). reqwest's default
    therefore applies: `pool_idle_timeout: Some(Duration::from_secs(90))`
    (`reqwest-0.13.5/src/async_impl/client.rs:302`).
  - After more than 90 s idle, the first store request opens a new TCP connection and a TLS 1.3
    handshake: +2 RTT on the store link, before slow start. That is +340 ms on node↔store and
    +40 ms on coordinator↔store at D, and +300 ms at C.
  - No case in latency-jobs.md, interfaces.md §9.3/§9.4 or req §6g counts this. A grep for
    `pool_idle` or for a TLS reconnect on store links finds nothing.
- **Effect.**
  - LJ052 C, which passes exactly at 1,200 ms, misses.
  - LJ005 after idle moves to about 1,650 against 1,650 at C.
  - LJ015, LJ040 and every boot after idle grow by the same amount.
- **What would fix it.**
  - Set `ClientOptions::with_pool_idle_timeout` (object_store `client/mod.rs:273`) to cover the
    lease or project idle time, or longer.
  - State the reconnect cost in X6, and recount every after-idle case.

### B8. Public features are dropped or changed (criterion 2)

The plan says the API is fixed. These items break that.

- **Small tables are no longer split across nodes.**
  - `docs/features/partitions.md:16-20`: "With fewer fragments (small tables) it divides them by
    row: a row belongs to partition `hash(root _id) mod P` ... `fg.calls.partition` is always
    the row's root `_id` partition".
  - interfaces.md:680 deletes `split_rows`, `partition`, `partitions` and `SplitPlan`.
  - Leases are now fragment sets, and a fragment is never below 65,536 rows (interfaces.md
    §9.3 rule 2).
  - No plan file names a replacement. A grep for `split_rows`, "by row" and `hash(root` in
    interfaces.md finds only the deletion.
  - So a 10k-row table with a GPU op runs on one node. `fg.calls.partition` and `FG_PARTITIONS`
    are still listed "as today" (interfaces.md :1923, :1959), but they lose their meaning.
  - Fix: keep a row-split mode for tables with fewer fragments than nodes. Deal rows by root-id
    hash over edges, or split one fragment's `_pos` range between leases. Define
    `fg.calls.partition` for both modes.
- **`fg.nodes.leases` changes meaning.**
  - `__init__.pyi:413-414` defines `{org, project, job, generation, lo, hi}`: either a home
    lease (lo/hi NULL) or partitions lo..hi.
  - interfaces.md §8 Q4 makes them half-open ranges of `fragment_class`, and the home node is
    replaced (:1961).
  - The unit, the bounds and the NULL rows all change. `__init__.pyi:19` says names and
    meanings "never change".
- **`del t[col]`: the plan contradicts itself and changes the behaviour.**
  - interfaces.md:1893 maps `Table.__delitem__` to `delete_recipe`.
  - interfaces.md:2221 says it "sends nothing: the next run records the removed recipe", and
    that `delete_recipe` "stays only for `fg` CLI use". No `fg` command removes a recipe
    (`apps/fg/src/lib.rs` subcommands).
  - Today the removal is immediate (`python/fieldgraph/graph/refs.py:273-279`). With the plan,
    `fg.recipes`, `fg graph` and `p.gc()` show a stale recipe until the next run.
- **`fg secret rm` no longer reaches running jobs.**
  - `apps/fg/src/lib.rs:197-198`: calls that name a removed secret "fail from then on".
  - In the plan, secrets ride the lease sealed and are cached (interfaces.md :618, K-R7).
    `remove_secret` (:1100) notifies no node.
  - So a long or `follow=True` job keeps using a removed secret. Fix: a revocation push, or
    `Cancel`-style invalidation per secret.
- **Followed set-based views lose their downstream deletes.**
  - `docs/features/sql.md:89-98`: followed set-based views send downstream deletes through
    `emit_changes`.
  - The plan deletes `emit_changes`, `follow_system` and `run_followed` (interfaces.md
    :2068-2069) and names no mechanism for the deletes.
- **Batching doubles the in-flight limit.**
  - `docs/features/batching.md:16-17, :26-27`: at most `count × concurrency` batches in flight.
  - interfaces.md:2013 sets it to `2 × count × concurrency`. That is a documented behaviour.
    Change the doc with an owner-visible reason, or keep the limit.
- **`fg.versions` meaning.** interfaces.md:1626 writes a `table_versions` row per compaction,
  index build and drop. The stub defines `job` NULL as "an edit outside a job"
  (`__init__.pyi:391-393`). Maintenance rows need a filter, or a documented value.
- **Not specified: needed to write the code in one pass.**
  - The `p.gc()` report keys (`__init__.pyi:236-238`): `Collected` is used but has no fields
    (interfaces.md :944, :1085).
  - The `fg wait` exit codes 0/1/2/3 (`lib.rs:89-92`).
  - `p.sql` with a positional `params` list (`__init__.pyi:240`): the plan takes only a map
    (:1086, :1316).
  - The `p.drop` refusal rules (`__init__.pyi:221-227`).
- **Wrong CLI spec in interfaces §6.5, which §7.2 makes the spec for `lib.rs`.**
  - `fg graph --job` (:1942): JOB is positional (`lib.rs:96`).
  - `fg store set --org` (:1946): ORG is positional (`lib.rs:236`).
  - `fg update [version]` (:1948): VERSION is required (`lib.rs:165`).
  - The `--store`, `--cluster` and `--project` flags on `graph`, `wait` and `ui` are missing.

### B9. Two commit-path rules lose data (criterion 6)

- **Cells from two writers.**
  - interfaces.md:1560: "Each node writes its own cells ... A cell file of another node's
    fragment is a `DataReplacement` with its own field set, so no push to the owner is needed."
  - s4 §5 (redesign-step4.md:232-234): "Its holder writes every cell of its fragments ... cells
    computed elsewhere are pushed to it. Rows of one fragment are still spread over nodes."
  - Under interfaces' rule, two nodes that computed different rows of one fragment for one op
    both write a file for the same (fragment, field set).
  - interfaces.md:1716 resolves that by "keep the one from the higher publish seq". But `seq` is
    numbered per (job, generation, node) (interfaces.md:446-448), so seqs of different nodes
    cannot be compared.
  - `DataReplacement` replaces the whole field file of the fragment, so the other node's cells
    are lost. They are recomputed on the next run at best, and they are missing from this job's
    output.
  - `CellWriters::due` waits for "fragment complete" (interfaces :1242), which a node holding
    only some of a fragment's rows cannot know.
  - Fix: adopt s4's single writer per (fragment, op) and push cells to it, or merge files per
    field set on the coordinator. Then recount LJ016.
- **Duplicate-publish check versus waiting parts.**
  - 5.2 step 2 (interfaces.md:1687) drops a part whose `seq` is at most the last committed seq
    on its table for (job, generation, node).
  - Dependent parts wait for later waves (§5.4), so seq 6 can commit before a waiting seq 5 on
    the same table.
  - After a reconnect, the resent seq 5 is then dropped as "already in Lance" though it never
    committed: silent loss.
  - Fix: keep a set of committed seqs per table, or the contiguous committed prefix plus the
    exceptions above it.

### B10. The interfaces do not compile as written (criterion 1)

- **Dependency order.** interfaces.md:63 fixes it as store → graph → protocol → core. Against
  that order:
  - `ControlPlane::head` in fg-protocol (:665) takes `VersionRef`, defined in fg-store (:914).
  - `Push` and `Progress.edges_down` (:1443, :1445) carry `EdgeId`, `Kind` and `Msg`, defined in
    fg-node `execution/edge.rs` (:1182-1192).
  - `RowKind`, named as the protocol home of `Kind` (:1181), is never defined.
  - `CallPlan.resume` needs `YieldPoint`, which lives in fg-graph today
    (`crates/graph/src/streaming/cursor.rs:141`).
- **New types used but not defined:** `IndexSpec`, `RewriteGroup`, `IndexDelta`, `Collected`,
  `Recovered`, `StoredRecipe`, `Produced`, `Waits`.
  - `VersionRow` with its new `files` column is also undefined.
  - `Work` means two things: `{fragments, stages}` at :1109, and a per-row unit at :1228.
- **New error kinds without a home.** fg-core is "reused unchanged" (:73), but the plan needs:
  - `Fenced`;
  - `DuplicateId` with an `ids` payload;
  - "publish buffer full";
  - `is_transient()`.

  None exists in `crates/core/src/error.rs`. The `Error` message has only `seq, kind, message`
  (:1440).
- **Once-per-op `add_columns` `Merge`.** §5.3 step 0 (:1710) needs it, but neither
  `CommitBatch` nor `Maintenance` (:782-789) has a variant for it. The tag version is computed
  as head + `transactions(batch)` (:1770), which leaves this Merge out.
- **Fields described but missing from the struct.** `LeaseSpec` gains `files`, `blobs` and
  `coverage` in the prose (:679), but the struct (:589-622) lacks them. So how a node learns
  its uncovered fragments is unspecified.

### B11. Restart recovery and fencing are unsound (criteria 1 and 6)

- **A coordinator restart loses call records and coverage.**
  - §5.3 step 6 writes a `table_versions` row on every commit.
  - The `calls` and `covered` rows of those commits are only queued for the job-end catalog
    transaction (interfaces.md:1737). A never-ending job writes them every 60 s (:1615).
  - On restart, §5.6 step 3 (interfaces.md:1815) replays only "the versions after the catalog's
    last `table_versions` row", which it says is "usually 0-1 versions".
  - So the queued records of every earlier commit of a running job are never rebuilt. Resume
    points (`calls`), coverage, and the `partial` status are lost. That is the class of the
    v0.4.0 bugs in the correctness backlog.
  - Fix: write `calls` and `covered` with the `table_versions` row of the same commit, or replay
    from the job's first version.
- **A publish from a job the coordinator no longer knows is accepted.**
  - The plan reuses `check_generation` unchanged (interfaces.md:1137, :1683).
  - Today's function ends with `_ => Ok(())` (`crates/coordinator/src/server/leases.rs:790-809`),
    so a job with no entry passes.
  - The seq state exists only for running jobs (`fg.publishes`, :1606). A late resend from a
    zombie node after job end therefore commits. Invariant FRI 34 requires unknown leases to be
    refused.
  - Fix: refuse unknown jobs, and keep the fence for ended jobs until every lease is gone.
- **Generations after a restart.**
  - FRI 34: generations are never reissued after a restart.
  - Today `jobs.json` is saved after each `fetch_add` (leases.rs :233, :333, :439, :618). The
    plan's append-only `JobEntry` log (interfaces.md:1534) does not say that the generation is
    logged before the `Lease` is sent.
  - The plan says fragment leases are not persisted. Its rejoin adoption ("if its (job,
    generation) is current", §5.6) then has no record of what is current, and no tie-break
    when two nodes report the same fragment.
- **One cycle's transactions are not atomic.**
  - The order Append, Delete, Update, DataReplacement as separate versions (§5.3 step 2) shows
    readers versions in between:
    - a `drop_after` withdrawal is visible as appended yields first (FRI 14; interfaces.md:1720,
      "Deletes come after the Append");
    - an upsert followed by a delete in the same cycle leaves the row alive (FRI 33; flagged at
      coverage.md:766 and not closed);
    - a crash between the k transactions leaves part of a cycle visible (FRI 6).
  - Fix: a rule for which intermediate versions readers may pin (for example, tag and notify
    only the cycle's last version), and the order of an upsert and a delete within one cycle.
- **Gaps in the duplicate-`_id` check** (5.2 step 2b, :1691). It does not cover:
  - 1→N yields with `key="id"`;
  - tables under the 50k-row index threshold;
  - two jobs writing one table at once.

  It also compares 64-bit hashes without confirming the ids: about n²/2⁶⁵ false `DuplicateId`
  errors, roughly 2.7% at 10⁹ ids. It keeps per-row state on the coordinator, which the memory
  note `plan-ahead-for-scale` rules out.

## Non-blocking issues

- **N14.** These invariants and items have no concrete rule in interfaces.md, though each
  should get one:
  - FRI 21: an actor `resume=` reply commits before its Future resolves.
  - Writer order for unions: correctness backlog 5a, where 45 of 85 rows were lost.
  - FRI 25 and FRI 32: `carry_cells`.
  - gc of files a node PUT but never published, after a crash or a fence: gc reads only
    `table_versions.files`, so those files leak.
- **N15.** Some current-code citations are wrong:
  - `N/execution/commit.rs:212-215`: the sink write is at :98-103.
  - `N/commit_log.rs:89-92`: that is `Held`'s `Drop`; the budget wait is at :168-185.
  - `C/coordinator.rs:1160-1174`: it counts coverage entries, not table rows.

  The last one changes the O1 analysis. A table with empty coverage sends the node to the
  catalog (`table.rs:675-680`), and that path is on the speech job's first-row path.
- **N16.** notes-digest.md leaves out the memory note `rewrite-process`, including rule 4:
  request counts only go down. Q16 (a) and Q17 raise counts.
- **N12. Smaller contradictions in interfaces.md.**
  - Rejoin grace is 60 s at :416 and `FG_REJOIN_GRACE_MS` = 10,000 at :1796.
  - `set_index` is deleted at :1497 and in §10, but is still in `ProjectHost` (:1074) and
    `Backend` (:1299).
  - The `declare` reply is `()` at :1072 and :1298, but "existing kind and definition" at :1497.
  - `cancelling` is "shown as running" at :929, but no such status exists at :1630. s4:220 and
    US022 still expect it as a status.
  - The changelog says "editable update in place", but §9.2 says a Lance `Update`.
  - The fragment size rule "rows / (4 × nodes)" (:1553) cannot be computed for sources and
    `follow=True` jobs.
  - Edits take `_pos` "from memory", and nothing persists it across a restart.
  - Other files still describe the old design:
    - s4 :124 and :247, usecases-api :113 and usecases-cluster :1222 still use `Merge` for op
      files;
    - usecases-cluster :1261 and usecases-storage :1167 still use 65,536-row fragments;
    - UA042 and UD026 still put the edit limit at 256 KB plus `reserve`.

    Mark them as superseded.
- **N13. Line budget.** §1 sums to about 35.8k lines, against about 20k in req §7 (28.6k after
  its own correction). The §1.4 prose figures disagree with the §1 tables:

  | Item | Prose | Table |
  |---|---|---|
  | `tables/*` | 1,610 | 2,300 |
  | `coverage.rs` | 250 | 300 |

  The owner wants a big cut in lines of code (memory note `internals-free-api-fixed`), so the
  excess needs the owner's explicit acceptance.
- **N9.** The test-mode `direct` worker transport (`docs/features/workers.md:279`, visible in
  `fg.workers.transport`) is deleted (interfaces.md :97, :2074). `fg.workers.transport` then
  shows a different value in test mode, so the docs need the new one.
- **N10.** The docs give compaction "every 64 commits" and fragments "≤ 65,536 rows"
  (`docs/features/tables.md:16, :57`). The plan changes both, and the docs are not listed for
  update.
- **N11.** interfaces §6.7 says only "`FG_*` stripped" from worker environments.
  `docs/features/secrets.md:16-17` also strips cloud credential variables (`AWS_PROFILE`,
  `GOOGLE_APPLICATION_CREDENTIALS`, ...). Name them.

- **N4. A commit error makes the commit handler forget its head.**
  - `HeadsHandler::commit` drops its head on any error (`crates/store/src/session.rs:333-336`).
  - Lance's "Ours" check after a lost success (`lance-13.0.0/src/io/commit.rs:1789-1820`,
    `:1867-1894`) never informs the handler. The next commit then pays a real LIST.
  - risks-lance R19 leaves this as a question. interfaces §5 should say that the head is
    re-recorded from the commit result.
- **N5. One rule in risks-lance R3 is too loose.**
  - What the plan says: commits do no extra I/O when sizes and row counts are set.
  - What the code also requires: `migrate_manifest` skips I/O only if every fragment's
    `num_rows()` is set (`lance-13.0.0/src/io/commit.rs:752-767`).
  - `num_rows()` returns None when a deletion file lacks `num_deleted_rows`
    (`lance-table-13.0.0/src/format/fragment.rs:573-585`).
  - The coordinator's deletion files must always set it; interfaces §4.2 does not say so.
- **N6. `DataReplacement` withdraws index coverage of the replaced fields on those fragments**
  (`lance-table-13.0.0/src/transaction/index_maintenance.rs:123-136`). Any index on op-output
  columns falls back to full scans of those fragments until the next delta. risks-lance R6 and
  interfaces §4 do not mention it.
- **N7. Fragment ids must come from the stored high-water mark.** Lance accepts any non-zero id
  that is not live (`check_fragment_ids`, `lance-13.0.0/src/io/commit.rs:784-795`). Coordinator-
  assigned ids must therefore be `Manifest::max_fragment_id()` + 1, the stored mark
  (`lance-table-13.0.0/src/format/manifest.rs:456-463`). The largest live id is not enough.
  interfaces §5.3 should name the function.
- **N8. Restart recovery reads are stated two ways.**
  - interfaces §5.6 step 3: one GET per newer version's transaction.
  - risks-lance R11: the manifest, plus a ranged GET when the manifest is over 64 KiB.
  - The manifest is written after the transaction (`lance-table-13.0.0/src/io/manifest.rs:183-208`).
    R11 matches the code.

- **N1. Wrong object_store version cited.** interfaces.md §8 Q15 and §9.3 cite
  `object_store-0.13.2/src/lib.rs:1813` for "no conditional multipart". Lance 13 and
  Fieldgraph's store link object_store 0.14.2 (Cargo.lock: `lance-io` depends on
  "object_store 0.14.2"; Cargo.toml:38). 0.13.2 is only DataFusion's copy (Cargo.toml:40). The
  conclusion still holds: `PutMultipartOptions` in 0.14.2 (`src/lib.rs:2016`) has no `mode`
  field either. The citation should still be corrected.
- **N2. Self-derived gates are circular.**
  - Many cases have no gate in redesign.md §4 or s4 §7. latency-jobs.md §16 gives them
    "derived = path / 0.75" (LJ039, LJ046, LJ047, LJ050, LJ051, LJ063).
  - A gate made from the plan's own path always passes. It shows nothing about whether the
    request count is minimal (criterion 3).
  - The floor should come from the minimum round trips the case needs, as redesign.md §4 does.
- **N3. Rounding at D is a reading, not the rule.**
  - req §6g rounds D to "the shortest round trip on that case's path". The README rule says
    "the link that case is measured at".
  - req §6g says the verdict flips for LJ052 and LJ059. Each such case should state both
    readings.
  - Without a 20 ms step on the path, rounding to 150 ms stretches D gates by far more than
    20%: boot 627 → 900 (+44%), and LJ054 and LJ057 427 → 600.
  - LJ055, now served by the coordinator, has a coordinator↔store step, so its allowed time is
    520, not 600. It passes either way.
- **N17. Stale totals and small arithmetic slips.**
  - latency-jobs §17, LJ016: 36 requests, 5.4 s, 10 steps. With req §6c F's 27 store
    requests it is 42 requests, 6.3 s, 13 steps.
  - LJ014 at D: 171.0 s, not 171.7.
  - LJ049 at D: 150.9 s, not 150.1.
  - interfaces.md:2238: "< 64 small" fragments gives ≤ 540, not 541.
  - latency-jobs.md:686 has about 90 connections, against k = 45 in req §6f.
  - Striping with k = BDP / 4 MiB carries 1 × BDP, while the `Pipe` window is 2 × BDP. State
    which one sizes k.
