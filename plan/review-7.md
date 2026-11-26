VERDICT: REJECT

# Review 7 of the rewrite plan (2026-11-25)

I ran nothing. I read files and library sources with read-only commands.

**Read in full:** `plan/README.md`, `plan/interfaces.md` §1–§9.8 (the §10 changelog only in
part; some §9.5–§9.7 table rows first through a 1,500-character line cut, then §9.6 again
whole), `redesign-requests.md`.

**Read in part:**
- `redesign.md` §4;
- `redesign-step4.md` §7;
- `plan/risks-lance.md` R16, "R16 settled", R17;
- `plan/usecases-cluster.md` UC007–UC016;
- `plan/usecases-streaming.md` US026;
- `plan/latency-jobs.md` LJ057;
- `plan/coverage.md`, by grep only;
- `~/fieldgraph-handoff/correctness-backlog.md`;
- `python/fieldgraph/__init__.pyi`, `apps/fg/src/lib.rs` (the commands), `crates/store/src/disk.rs:565-760`, `crates/store/src/session.rs:155-200`, `crates/coordinator/src/coordinator.rs:320-345`.

**Not read:** `notes-digest.md`, `latency-throughput.md`, `risks-network.md`,
`risks-fieldgraph.md`, `usecases-api.md`, `usecases-storage.md`, `invariants.md`.

Criterion 6 was checked only through the correctness backlog and the invariants the plan
cites, not through a full pass over `invariants.md` and `notes-digest.md`.

**Library sources checked:**
- lance-table-13.0.0: `transaction/validate.rs:19-360`, `transaction/manifest_build.rs:790-880`, `transaction/index_maintenance.rs:95-140`, `transaction/operation.rs:140-148`, `io/manifest.rs:46-110`;
- lance-13.0.0: `io/commit.rs:398-470`, `:3046-3086`; `dataset.rs:745-772`, `:4118-4160`; `dataset/builder.rs:295-299`, `:700-900`; `dataset/fragment.rs:1445-1470`, `:1600-1618`; `dataset/refs.rs:755-770`;
- lance-file-13.0.0 `versions/mod.rs:205-220`;
- lance-io-13.0.0 `object_writer.rs:28-72`, `object_store/providers/aws.rs:130-142`;
- object_store-0.14.2 `client/mod.rs:395-399`, `:750-758`, `aws/builder.rs:555-566`.

**Numbers I recomputed that hold:**
- k = 60 / 48 / 217 and k_open = 803 / 2,911;
- LJ022 2,285 ms; LJ058 675 ms;
- the 452 KB manifest bound → +4 CS round trips;
- LJ016 D 660;
- LJ052 C 1,050 (exactly at its allowance);
- LJ015 D 1,190 (its lease is ≈ 206 KB, so it fits 18 first windows even at MSS 1,448; see N10);
- the counter-block lifetimes;
- every allowed time of redesign-requests §6g that I spot-checked (boot, rerun, LJ044, LJ057, LJ052).

**Library claims I confirmed:**
- `Merge` validation keeps original fragments and row counts, and checks only new ids that remap an existing path (`validate.rs:204-252`, `:309-357`);
- `Update` keeps the first of two post-images that share an id (`manifest_build.rs:814-818`);
- `NullReader` serves fields that no file holds (`fragment.rs:1603-1615`);
- the reader maps columns only through `DataFile.fields` and `column_indices` (`fragment.rs:1457-1465`);
- an `Append` of no fragments commits (`io/commit.rs:3060-3084`);
- `TagContents` is serde (`refs.rs:755-770`);
- `data_file_columns` exists (`versions/mod.rs:215`);
- the `LANCE_UPLOAD_CONCURRENCY` and `LANCE_INITIAL_UPLOAD_SIZE` OnceLocks exist (`object_writer.rs:30-72`);
- `pool_idle_timeout` defaults to None (`client/mod.rs:397`);
- today's `Cached` sends the txn PUT in the background (`disk.rs:729-745`).

The plan has improved a lot. But the blocking issues below are spec gaps or numeric errors that the code cannot be written around in one pass, or that break a gate.

---

## Blocking issues

### B1. The cross-table "wave" and `cycle_end` rule has no definition the code can follow

**What is wrong.** §5.4 "Across tables" (interfaces.md:2197) says:
- `Committed` notices, `ControlPlane::head`, node SQL heads and `t.of(T)` use only versions that `table_versions` marks `cycle_end`;
- "the coordinator moves heads only to those";
- "A wave is the set of tables' commits the coordinator takes in one round (parts ready at the same time)";
- a version is `cycle_end` "when the last commit of its wave has landed".

But §5.3 (interfaces.md:2148-2155) starts each table's cycle on that table's own triggers:
- (a)–(d), or `commit_interval` after the first part entered that table's empty queue;
- with one cycle in flight per table (`Count(1)`, :2178).

Nothing in §5.3 forms a "round". The code cannot tell which commits belong to one wave.

**Evidence.**
- §2.2 `Committed` (interfaces.md:668) says notices go out "after each cycle-final commit". Every cycle is now exactly one version (§2.3 `CommitBatch`, :990-991), so "cycle-final" no longer selects anything.
- §5.3 step 6 (:2176) writes the `table_versions` row in that commit's own catalog transaction. At that point `cycle_end` cannot yet be known if a sibling table of the wave is still in flight. Nothing says the row is updated later.
- Restart "rolls an interrupted wave forward from the publish records of the tables that did commit" (:2197). No mechanism or property records wave membership. `fg.publishes` and `fg.ranges` (§4.6) name no wave.

**Questions the plan leaves open:**
- If table A's cycle k is in a wave with table B, and B is still waiting out `commit_interval`, may A start cycle k+1?
- Is A's k+1 then `cycle_end`, k, both, or neither?
- How long do readers and `Committed` notices on A wait? This is on the LJ044 / LJ045 follow path and the LJ063 committed-only reader path. If a reader can wait up to `commit_interval` (10 s) for an unrelated sibling table, those gates break.

**Fix.** Define the wave as a data structure:
- its id;
- its member (table, version) pairs;
- when it is closed: for example, all parts of one publish, or all tables that one `Publisher` take step selected;
- whether a member table may start its next cycle before the wave closes.

Also add:
- where `cycle_end` is stored and when it is updated (a second catalog statement, or a `fg.wave` property);
- the restart read that finds open waves;
- the worst-case reader wait, priced at A–D for LJ044, LJ045 and LJ063.

### B2. Fragments a job creates have no identity that crosses nodes

**What is wrong.** The types name fragments in two ways that do not meet:
- `RowKind::Cells { fragment: u64 }`, `FragmentEnd { fragment: u64, rows }` (interfaces.md:843-844) and `route(fragment: u64, ranges, p)` (:1523) need a Lance fragment id;
- a fragment the job creates has no id until the coordinator takes its Append (`FragmentRef::New`, assigned at take, :620-622, :2159);
- `CellWriters::add` takes a `FragmentRef` (:1575).

The rules contradict each other too:
- §4.2 "Who writes" says the writer of (fragment, op) is the node "whose lease range holds the fragment's partition" (`fragment_class(f) mod P`, §5.8). A new fragment has no f.
- §5.3 (:2180) says a fragment a job creates "is owned by the node that wrote its base file until that node's lease ends".

§5.2 step 5 (:2138) links a `FragmentRef::Base(path)` part only "to the earlier parts of its lease on the same table … The publish stream is ordered … the link never waits for a message". That holds only when the op file and the Append come from the same lease.

**Evidence: cases where they do not.**
- The speech job on 3 nodes (LJ029): `videos` rows are made by scrape on one node and its columns are computed downstream on another.
- S2 (two writers into `common`).
- S3 (trainer on m2 over rows made in the job on m1).
- Any column op whose stage set is on a different node from the 1→N producer of its table.

In each case:
- if the downstream node writes the op file, its `Base(path)` names an Append on another node's publish stream, with no ordering and no stated wait;
- if the base-file node writes it, the cells must be pushed back to it as `Cells{fragment: u64}`, which cannot name the fragment, and the push-back is an extra node↔node hop on the path that no step count includes.

**Fix.** Give every job-created fragment a cross-node id at creation, for example (generation, node, local counter) or the base path, in `RowKind::Cells`, `FragmentEnd`, `route` and `FragmentDeletes`. State who writes its op files and how its partition is chosen. Then:
- either extend the §5.2 step 5 link to parts of other leases, with the wait and void rules;
- or route the cells to the base writer and add that hop to the step counts of LJ029, S2 and S3.

### B3. A moved or restarted consumer stage loses rows it had acked

**What is wrong.** Edge acks release the sender's copy once the receiver's `Inbox` has dequeued a batch or spilled it (`EdgePush` row, interfaces.md:495). When the receiving node is lost, its stages restart elsewhere. But `Peers` carries only `moved: Vec<MovedProducer>` (:779-787). It tells consumers of a moved *producer* to rewind, and nothing tells a surviving *producer* to re-push to a moved *consumer*. Batches the lost consumer acked but whose results were never committed then exist nowhere, unless:
- they are stored and committed (then the new holder reads them from the store);
- or they still sit in the producer's `LiveLog`, which "evicts segments a `Committed` notice covers" (:1339-1341) and holds nothing for a `Bounded` (unstored) edge.

**Evidence.**
- The use cases assume a re-push that the interface has no message for:
  - US026 (usecases-streaming.md:569): "m1 re-pushes the rows from the restart cursor to the new placement";
  - UC016 (usecases-cluster.md:343-348): "uncommitted rows re-produced by their (re-leased) producers and pushed to the new node", although surviving producers are not re-leased.
- `NodeRuntime::repoint` (:1500-1503) only "updates `LeaseSpec.peers`" and applies `moved`.

**The same gap after a node process restart.** §5.6 "Node rejoin" (:2227-2231) says "(after a node restart or a network cut …)" and adopts the reported lease under the same generation. A restarted process has lost its in-memory inboxes, `LiveLog` and acked edge batches. Also, `Publish.seq` is "per (job, generation, node), from 1, no gaps" (:523), and nothing makes it durable. A restarted node whose spill is empty restarts seq at 1. §5.2 step 2 (:2127) then drops its new publishes as already committed. This is silent data loss, the same class of bug as invariant 10.

**Fix.**
- Add `MovedConsumer { edge, to_generation, from_pos }` to `Peers` (or a rule in `repoint`). The producer re-pushes from the consumer's committed input point: committed rows from the store, the rest from its `LiveLog`. A `Bounded` producer rewinds to that point.
- Define the consumer's committed input point per edge.
- Either refuse adoption after a process restart (new generation, with `Peers.moved` and the rule above), or make the node's lease state and last `seq` durable before each publish.
- Price both cases (path R).

### B4. `fg.publishes` cannot keep a bounded committed prefix per table

**What is wrong.**
- §4.6 (:2026) and §5.1 (:2112) keep, per (job, generation, node, **table**), "the contiguous committed prefix … and the committed seqs above it". `Publish.seq` counts every publish of the lease (:523).
- A publish that carries no part for table T never commits on T. T's prefix therefore stops at the first such seq, and every later seq that touches T goes into "seqs above".

**Evidence.** In the speech job, blob A/B/C publishes carry only `blobs.lance` parts, so on each of the 19 output tables the prefix stays below them. In a `follow=True` job with blob-only or cache-only publishes (Interval, SlowRow triggers), "seqs above" grows with every publish for the job's life. The claim "≤ 12 KB at 100 nodes … never by cycles or rows" (:2022) is then false. That breaks the manifest bound (§4.2 "Manifest bound", 12 KB for these properties) and every after-idle gate built on it (LJ005, LJ052). `Recovered.seqs` (:1447) has the same shape.

**Fix.** Define the prefix per table as "every seq ≤ p whose publish had a part on T is committed". The coordinator knows this at receipt, because publishes arrive in seq order. Alternatively, let each publish list the tables it touches, so a seq with no part on T counts as done on T. Then restate the size bound and the restart rule.

### B5. One coordinator disk caps throughput for ids given by value

**What is wrong.** Every part with `Part.ids` is checked on the coordinator against `__fg_id_idx` pages pinned on its local disk. No membership filter is used ("LT005's bloom idea is dropped", :1095, :2136). A BTree must read a page even to prove that an id is absent. The plan's own figures:
- ≈ 44 B per row;
- 45 GB of index per 1B rows;
- 512 ids per page, so ≈ 22.5 KB per page;
- "one cycle's probe reads at most the whole index from local disk (≈ 15 s at 3 GB/s)" (:2136).

**Evidence (recomputed for LJ020's 1B random 32-character ids in 9,150 s, 109k rows/s):**

| Quantity | Value |
|---|---|
| Ids per 15 s cycle | ≈ 1.64M |
| Index pages | P ≈ 1.95M |
| Distinct pages touched | P(1 − e^(−1.64/1.95)) ≈ 1.1M |
| Bytes read per cycle | ≈ 25 GB |
| Sustained random reads on the 1B-row table | ≈ 1.7 GB/s |

On a 10B-row table, almost every id is on its own page: 109k × 22.5 KB ≈ 2.5 GB/s.

Two things follow.

- **A central cap.** One coordinator disk caps the whole cluster's rate for sources with given
  ids, whatever the node count. The pinned index also grows by 45 GB per 1B rows on the
  coordinator. This breaks memory note `plan-ahead-for-scale` (100 machines) and criterion 4
  (throughput for any data size).
- **Hardware the plan never states.** LJ020 itself needs ≈ 1.7 GB/s of sustained random
  22.5 KB reads on the coordinator, about 75k IOPS. The plan assumes "3 GB/s" with no source
  and no measurement. Many cloud volumes cannot sustain that, so a gate case's throughput
  rests on an unstated machine.

(The page reads scale with the ids published, not with table size, so the plan's sentence
"never table size" holds; the issue is the cap and the unstated disk.)

**Fix.**
- Spread the id check over nodes by `_id` hash, with one owner per hash range and the coordinator only collecting verdicts; or keep a per-segment membership filter so new ids skip page reads.
- State the coordinator disk speed as an input, and price LJ020 at the rate it can sustain.

### B6. LJ057's coordinator route counts one read of a manifest that Lance reads in two steps

**What is wrong.** The `head{at: Job}` miss route of LJ057 at C is priced 75 + 150 + 150 (one CS read of the old version's manifest) + 150 + 75 = 600, exactly the allowance (§9.4 :2631; req §6g :695).

**Evidence.**
- Lance's `load_manifest` with a known size reads the last 64 KiB first. If the manifest is longer, it then reads the rest in a second, sequential step (lance-table-13.0.0 `io/manifest.rs:46-47`, `:75-88`; lance-13.0.0 `dataset.rs:750-770`). A table with more than ≈ 185 fragment entries (348 B each) has a manifest over 64 KiB.
- The plan itself counts "plus a ranged GET when it is over 64 KiB" at restart (§5.6 step 4, :2238), but not here.
- Without a size, `resolve_version_location` is a HEAD (builder.rs:878). `table_versions` (§4.7 :2049) has no manifest-size column, so the coordinator does not know the size of an old version unless it is still in `HeadsHandler`'s 1,024-entry size list (`session.rs:163-167`).
- Today's `Cached` keeps the last 64 KiB and the size of each manifest it writes
  (`written_once` covers `_versions/*.manifest`, `crates/store/src/disk.rs:246`, `:286-292`).
  But it keeps them in memory only, within `SMALL_FILES` = 256 MiB, oldest out first
  (`:248`): about 4,096 tails across all tables of the coordinator, and none after a
  coordinator restart.
- So the route is one CS read only while that tail is still held: exactly at the allowance,
  with no margin.
- The case the miss route exists for is a job the node has no notice for, typically an older
  job or one from before a restart. There the tail is gone and `table_versions` holds no
  size, so the route is a HEAD plus two sequential reads: 900 at C (or 750 without the HEAD)
  against 600, a miss.
- The node's hit route has the same second read for a cold manifest: 450 → 600, still a pass.

**Fix.**
- Add `manifest_size` to `table_versions` (it is known at commit, §4.5).
- Read old manifests in one ranged GET of the known full size through `Pipe<StoreRead>`, not through Lance's two-step read; or serve the old version's fragment entries from a per-version record.
- Price LJ054 and LJ057 for a table over 64 KiB of manifest.

---

## Non-blocking issues

- **N1. The node's commit handler is not specified.**
  - `Tables::open` claims "no LIST/HEAD" (:911).
  - `load_by_uri` with a serialized manifest still calls `resolve_version_location` (lance-13.0.0 `dataset/builder.rs:878`), which is a HEAD unless the handler knows the size (`HeadsHandler::named`, `crates/store/src/session.rs:176-193`).
  - The plan lists `HeadsHandler` as coordinator only (§2.3 :1048, :1068).
  - Fix: say that nodes install `HeadsHandler` and register `InputHead.manifest_size` (`know_size`) before each open. Otherwise boot first row gets +1 NS.
- **N2. The format of `InputHead.manifest` is unclear.**
  - It is "zstd manifest entries of the leased fragments only" (:796), but `with_serialized_manifest` decodes a whole `pb::Manifest` (builder.rs:295-299), schema included. risks-lance R16 says a filtered `pb::Manifest`; interfaces should say so.
  - How `InputHead.index_section` bytes reach Lance (the index list is read from the manifest file at `index_section`, risks-lance R16) is not specified, for example by seeding the block cache for that path and range.
  - How a reader applies `Committed.fragments` ("a manifest delta, zstd") is not specified either.
- **N3. Hit-only reruns serialize on `calls_recent`.**
  - `Maintenance::Records` is a `Maintenance` batch, "alone in its cycle" (:992, :2205), and `calls_recent` has one cycle in flight.
  - N concurrent hit-only reruns of a project therefore queue: the n-th waits n CS steps. Other jobs' `fg.calls` parts to `calls_recent` wait behind them too.
  - Fix: let one `Records` commit carry every job's pending records, and allow it in a cycle with ordinary parts.
- **N4. The background txn PUT still costs a request.**
  - Lance's `disable_transaction_file` is test-only (lance-13.0.0 `dataset.rs:4151-4155`), so the txn object stays one request per commit, sent in the background by `Cached`.
  - Since every reader takes the inline copy (`dataset.rs:1294`), `BlockWrap` could skip that PUT, saving 1 request per table per cycle (speech 88 → 66). That serves criterion 3 ("request counts minimal"). The plan should do it, or say why the object is needed.
  - Today's background PUT is also outside `Pipe` (no retry, no window): `disk.rs:737-743` only warns on error.
- **N5. A large publish can wait for an `Ack`.**
  - A publish can hold 64 inline parts of up to 256 KiB each plus `Part.ids`, which can pass `CONTROL_FLOOR` = 16 MiB (:378, :1778).
  - Then "no path waits for an `Ack`" (:1753) is false for the next publish, which waits up to 100 ms. Lower the per-publish inline cap, or count the wait.
- **N6. LJ057 D's miss route lists the wrong terms.** It lists the hit route's terms (75 + 170 + 170 + 75). The miss route is 75 + 150 (NC) + 20 (CS) + 170 + 75. Both are 490.
- **N7. `redesign-requests.md` keeps stale figures:**
  - §6c "Throughput" and §4 row 5 count 65,536-row fragments ("per 1M rows (16 fragments)", "R = 1M ints: 32 + 32");
  - §6e row 1 ("whole fragments (65,536 rows)");
  - the k = 4 MiB divisor in its changelog.
  
  interfaces.md wins, but the request caps the code must meet should be recomputed for 2^21-row fragments.
- **N8. The A-topology verdicts are conditional.** Every A verdict depends on unmeasured CPU budgets (§9.5). The plan says so honestly. It remains a condition on criterion 3, not a pass.
- **N9. LJ052 C has no margin.** It is exactly at the allowance (1,050 / 1,050), so any uncounted round trip (N10, a cold deletion-file read) makes it a miss. Re-derive it after N10.
- **N10. The ½-round-trip bound for path messages is off by a few KB, and its TCP figure is unsourced.**
  - m = 18 = ⌈256 KB / 14.6 KB⌉ (interfaces.md:479, :1775) uses MSS 1,460. Linux has TCP
    timestamps on by default, so MSS is 1,448 and the restart window is 14,480 B.
  - Each `Chunk` frame also carries ≈ 80–100 B of frame and JSON header, plus ≈ 22 B per TLS record.
  - 18 connections carry ≈ 258 KB in their first windows, not 263 KB, so "a message up to
    263 KB costs ½ round trip after idle" is false between ≈ 258 and 263 KB.
  - Units are mixed: inline parts are "under 256 KiB" (262,144 B, :1778), while the lease
    bound is "256 KB" (:852).
  - No plan file reads or measures the MSS (criterion 5).
  - No gate case flips today: LJ015's lease is ≈ 206 KB (Q15, :2561); LJ040 is C 600 of 1,050
    and D 340 of 560.
  - Fix: take m from MSS 1,448 with the overheads (19 for 256 KiB), or cap path messages at
    ≈ 258,000 B; use one unit throughout.
