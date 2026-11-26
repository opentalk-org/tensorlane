# Whole-job latency: requests per job, worked case by case (LJ001–LJ063)

Scope: the time from a user action to its result for whole jobs, edits, queries and
maintenance, in the target design (publish, coordinator-only commits, push streams, one
shared `Pipe`). Every case names each request, its link, and whether the end waits for it.
Sources: `redesign-requests.md` (§2–6f), `redesign-step4.md` (§1–10, gates in §7),
`redesign.md` (§3–4), `redesign-baseline.md`, `invariants.md` (owner's list, items by
line), `~/fieldgraph-handoff/fast-rewrite-invariants.md` (#1–53), memory notes, and the code
at `path:line`. Lance is version 13.0.0; Lance paths below are under
`~/.cargo/registry/src/index.crates.io-*/` and were read, not run. Nothing was run.

## 0. Conventions (fixed once; every case uses them)

### 0.1 Topologies and link prices

| Code | Topology | client↔coord | node↔coord | node↔store | coord↔store | node↔node | client↔node |
|---|---|---|---|---|---|---|---|
| A | 0.2 ms everywhere | 0.2 | 0.2 | 0.2 | 0.2 | 0.2 | 0.2 |
| B | 20 ms everywhere | 20 | 20 | 20 | 20 | 20 | 20 |
| C | 150 ms everywhere | 150 | 150 | 150 | 150 | 150 | 150 |
| D | 150/170/20 (`redesign-step4.md` §7.6) | 150 (assumed) | 150 | 170 | 20 | 150 (assumed) | 150 (assumed) |

- D names only node↔coordinator, node↔store and coordinator↔store. Client↔coordinator =
  150 ms follows `redesign-requests.md` §3 row N1 (submit 0.075 s). Node↔node and
  client↔node = 150 ms are my assumptions (nodes and clients far from each other); where a
  verdict would change with node↔node = 20 ms the case says so.
- Link names in step lists: **CC** client↔coordinator, **NC** node↔coordinator, **NS**
  node↔store, **CS** coordinator↔store, **NN** node↔node, **CN** client↔node (the data
  connection). `½` = one-way message, `1` = request with reply (README notation).
- Prices in ms:

| Step | A | B | C | D |
|---|---|---|---|---|
| ½CC, ½NC, ½NN, ½CN | 0.1 | 10 | 75 | 75 |
| 1NS | 0.2 | 20 | 150 | 170 |
| 1CS | 0.2 | 20 | 150 | 20 |
| 1CC, 1NC, 1NN, 1CN | 0.2 | 20 | 150 | 150 |

- For A, B and C every path is (C value) × r / 150, so A = C / 750 and B = C / 7.5.
- **Client legs.** I price client↔coordinator at the full link (½ = r/2), as
  `redesign-requests.md` §6d does. `redesign-step4.md` §7 uses the sim, where the client sits
  at r/2 from the coordinator (`redesign-baseline.md`:15–16), so its submit is r/4. Where
  this flips a verdict, the case says so (LJ009).
- **Bandwidth.** 10 Gbit = 1.25 GB/s on every link, as the sim (`redesign-baseline.md`:5).
- **Counts.** Total requests = every network request of the job, on or off the path (a
  request with its reply counts once; shm frames and the local catalog commit do not).
  Request time = sum of their round trips on their links. Sequential steps and path time =
  only what the end waits for. Wall time = path + user code + CPU.
- **Gates.** `redesign-step4.md` §7 table (0.2 / 20 / 150 ms) and `redesign.md` §4 (150 ms).
  D has a gate only for the speech job (§7 row 6). For every other case at D, and for cases
  with no row in either table, I derive the gate with `redesign.md` §4's rule: time ≤
  floor / 0.75, floor = compute + bytes / bandwidth + the minimum sequential round trips,
  each priced on its own link, counting submit and lease as one full RTT as §4 does. Such
  gates are marked **(derived)**.

### 0.2 Gates used

| Case kind | A | B | C | D (derived unless noted) | Source |
|---|---|---|---|---|---|
| Boot, first row | 0.8 | 80 | 600 | 150+150+170 = 470 → 627 | step4 §7 row 1 |
| Boot, done | 1.7 | 173 | 1300 | 470 + 3×20 + 75 = 605 → 807 | step4 §7 row 1 |
| Rerun, nothing new | 0.53 | 53 | 400 | 150 + 20 = 170 → 227 | step4 §7 row 2 |
| 1,000 new rows, first | 1.1 | 107 | 800 | 470 + 170 = 640 → 853 | step4 §7 row 3 |
| 1,000 new rows, done | 2.0 | 200 | 1500 | 640 + 60 + 75 = 775 → 1033 | step4 §7 row 3 |
| Per hop between nodes | 0.13 | 13 | 100 | ½NN 75 → 100 | step4 §7 row 4 |
| Throughput | ≥ 75% of min(compute, bandwidth) | | | same | redesign.md §4 row 5 |
| Speech S1 | user + 1.33 (derived) | user + 133 (derived) | user + 1000 | user + 1000 (given) | redesign.md §4; step4 §7 row 6 |
| TTS S4, one 5090 | | | | < 10 min, GPU-bound | step4 §7 row 7 |
| Edit (append/update/delete) | 0.8 | 80 | 600 | ½CC+2CS+½CC = 190 → 253 | derived |

All "+ op/0.75" where an op runs. Speech at A and B: the C floor is 0.75 s = 5 RTT, so the
derived floor is 5 RTT (A 1.0 ms, B 100 ms).

### 0.3 The 0.2 ms gates

At A every network path below fits its gate, and every case then **fails on CPU** unless the
framework's CPU on the path fits the margin (often 0.1–0.5 ms). `redesign-step4.md` §7
("CPU") says this step does not meet the 0.2 ms gates; boot spends about 0.55 s today
(debug). The local catalog commit is on every done path (`redesign-requests.md` §6c: "one
local transaction per job end, not counted"); with Postgres and an fsync it is likely
milliseconds (unverified: settled by timing it at step 8.7). Each case states its A margin
as the CPU budget; none is claimed met.

### 0.4 Lance and store facts the counts depend on (read in the source)

| # | Fact | Source | Effect on counts |
|---|---|---|---|
| L1 | Every commit attempt lists newer manifests through `CommitHandler::list_manifest_locations_since`, a trait method with a default | lance-table-13.0.0/src/io/commit.rs:970–977; called in `load_new_transactions`, lance-13.0.0/src/dataset.rs:3585, from `load_and_sort_new_transactions`, lance-13.0.0/src/io/commit.rs:1516, called at :1654 | O5 of redesign-requests.md §5 is **settled**: the coordinator's handler can answer from its in-memory head, 0 requests |
| L2 | Lance writes the transaction file, then the manifest (handler `commit`) | lance-13.0.0/src/io/commit.rs:1686–1690; lance-table commit.rs:983 | would be 2 sequential PUTs per commit |
| L3 | The transaction is also inlined in the manifest up to 20 MB, and Fieldgraph's store wrapper `Cached` already writes an inline-able `.txn` file beside the manifest, not awaited | lance-13.0.0/src/io/commit.rs:401–403; crates/store/src/disk.rs:724–745 | a commit costs **one** sequential PUT (the manifest) after its data file; the txn PUT still counts in totals. Superseded by interfaces.md §5.3 step 4 / redesign-requests.md §3b: a commit is data ∥ txn (1 step), then the manifest (1 step); the counts are the same, the txn is on the first step, not beside |
| L4 | `Tags::create` resolves the version, then **HEADs the manifest**, then `put_if_absent` | lance-13.0.0/src/dataset/refs.rs:234–251, :349–362, :147–164 | a tag cannot be written before its manifest exists: tags are **their own wave after the manifests**, not parallel with them as redesign-requests.md P4 and §6d C step 6 assume (step4 §4.4 agrees: "the last wave"). Superseded by interfaces.md §4.5, §5.5 step 4 / redesign-requests.md §3b P4: the coordinator PUTs the tag JSON itself (put-if-absent, no `Tags::create`, no HEAD) in parallel with the last manifest, and deletes it if that manifest fails; no tag wave |
| L5 | `Cached` keeps the tail of every manifest and data file this process wrote and answers HEAD from it | crates/store/src/disk.rs:286–292 (`written_once`), :747–764, :830–841; wrapper on every non-local store, crates/store/src/layout.rs:203–219 | the tag's HEAD costs 0 when the coordinator wrote the head manifest; a tag is 1 PUT. After a restart the head read refills it (disk.rs:845–862). Superseded by interfaces.md §4.5: tags no longer go through `Tags::create`, so no HEAD is made at all |
| L6 | A file read starts with its last 64 KB on cloud stores | lance-io-13.0.0/src/object_store.rs:98; lance-file-13.0.0/src/reader.rs:691–699 | an input file ≤ 64 KB is 1 GET; larger is 2 sequential GETs (tail, then pages) |
| L7 | Cloud reads: 64 requests in flight per store, IOPs up to 16 MiB | lance-io object_store.rs:83, :100–104, :814–818 (`LANCE_IO_THREADS`) | caps scans at 64 × request size / RTT (LJ056) |
| L8 | BTree index: `page_lookup.lance` then `page_data.lance`, 4096 entries per page; pages for many keys are read `buffer_unordered(get_num_compute_intensive_cpus())` or `buffered(...)` = cores − 2 | lance-index-13.0.0/src/scalar/btree.rs:91–93, :1705–1749, :1870–1893; lance-core-13.0.0/src/utils/tokio.rs:19–42, :65–67 | a probe of k keys on m uncached pages costs ⌈m / (cores − 2)⌉ sequential page GETs (LJ013, LJ014). Which of the two loops `SargableQuery::IsIn` takes through `search` (btree.rs:2509) is unverified; both are bounded by cores. Superseded by interfaces.md §4.3: 4,096 is Lance's default; Fieldgraph's op-cache index uses `KEYS_PER_PAGE` = 512 (≈ 10 KB pages), so page bytes in the cases below are 8× smaller; page counts for scattered keys (LJ014's ≈ 998) do not change. The sequential page loop is replaced by P10 (redesign-requests.md §3b) |
| L9 | Fieldgraph's probe searches index segments one after another and awaits one deletion vector per covered fragment, sequentially | crates/store/src/tables/handle/read.rs:472–485, :488–492 | today: + (segments − 1) + (fragments with deletion files) sequential requests per probe |
| L10 | Lance's multipart writer starts at 5 MiB parts and grows every 100 parts | lance-io object_writer.rs:28, :311 | the 16 MiB parts of redesign-requests.md §6c are Fieldgraph's own blob writer's choice; request counts below use 16 MiB |
| L11 | An `Append` carries `fragments: Vec<Fragment>`; whether its fragments may hold the base file and op files together in one commit is unverified | lance-table-13.0.0/src/transaction/operation.rs:42 | step4 §5 chose `Append` then `Merge` (two commits of one table, so two sequential waves); settled by reading Lance's Append validation. Superseded by interfaces.md §4.2, §5.3 step 2.1 / redesign-requests.md §3b P7: one `Append` carries each new fragment with its base and op files (risks-lance R6); `Merge` (`add_columns`) runs once per op definition, beside the path (§5.3 step 0) |

### 0.5 Findings that cut across cases

- **X1. Tag wave.** By L4/L5, every done path has data → manifest → tag: three coordinator↔store
  steps, not two. This adds 1 CS to every "done" below against `redesign-requests.md` §3/§6d.
  Fix if a margin needs it: write the tag file as Lance's tag JSON with put-if-absent in the
  manifest wave and delete it if the manifest PUT loses a conflict (Lance tag format becomes
  a contract to keep; unverified across Lance versions).
  Superseded by interfaces.md §4.5, §5.5 step 4 / redesign-requests.md §3b P4: this fix is the
  design; the tag PUT runs in parallel with the last manifest, so no "done" below pays X1.
- **X2. New fragments need two commits** (`Append`, then `Merge` of op files: step4 §5) for
  every table whose rows are new in the job (speech `videos`, `common`; S2 `common`; S4
  `takes`). +1 CS. Fix: one `Append` with multi-file fragments (L11, unverified).
  Superseded by interfaces.md §4.2, §5.3 step 2.1 / redesign-requests.md §3b P7: one `Append`
  per table per cycle with multi-file fragments; no `Merge` wave on any path below.
- **X3. Cache probes are CPU-bounded in Lance** (L8, L9). Fails LJ014 by about 11 s at C. Fix:
  the probe reads index pages through the `Pipe` (window by bytes, §6f), segments in
  parallel, and deletion vectors only for fragments holding a found row.
- **X4. Client uploads are per file** (has_blob, then upload, sequential: apps/py/src/client.rs:169–195,
  python/fieldgraph/project.py:940–947). LJ023 takes hours. Not in the target design
  (step4 §6 covers the bundle only). Fix in LJ023.
- **X5. A per-row blob crossing nodes costs request + stream** (1.5 NN per hop). Fails the
  per-hop gate (LJ029; big blobs in LJ022, LJ062). Fix: small blobs ride the edge push.
- **X6. TCP after idle and per-connection windows.** This host has
  `net.ipv4.tcp_slow_start_after_idle = 1` and `tcp_wmem` max 4 MiB (read from `/proc/sys`).
  A message over about 14.6 KB (10 segments) on a connection idle longer than its RTO pays
  ⌈log2(size / 14.6 KB + 1)⌉ − 1 extra RTTs (O6's 49 KB lease: 0.376 s instead of 0.075 s,
  redesign-requests.md §2.2). One connection carries at most send-buffer / RTT: 4 MiB / 0.15 s
  ≈ 28 MB/s at 150 ms, 2% of 10 Gbit. Invariant 45 (fast-rewrite-invariants.md: "no kernel
  settings") forbids sysctls. Production host values are unverified. Fix: keep messages on the
  path small, send bulk beside the path, and stripe bulk node↔node and client↔node transfers
  over several connections or a user-space transport whose windows the app sets.
  Superseded by interfaces.md §2.1, §9.3 / redesign-requests.md §6f: path messages ≤ 14 KB
  (lease by graph hash plus `LeaseMore`), bulk striped over k connections of the shared `Pipe`;
  no user-space transport.
- **X7. Scans are capped by 64 requests in flight** (L7). Fails LJ056 at C and D.
- **X8. Follow outputs wait for `commit_interval`** (10 s): fails LJ044 and LJ045.
- **X9. Doc slips found while recounting.** `redesign-requests.md` §6d N says 0.45 s; its own
  steps (½+½+1+1+½+½) are 4 RTT = 0.60 s at C. §4's "Cancel 0.45" against §6d Q's steps
  (½+½+½+1+1+½) = 0.60 s. Both are corrected below.

### 0.6 Standard blocks (used by name in the cases)

| Block | Steps | A | B | C | D |
|---|---|---|---|---|---|
| START | submit ½CC; lease ½NC | 0.2 | 20 | 150 | 150 |
| END3 (outputs on existing or new fragments) | last publish ½NC; W1 data files ∥ txn files 1CS; W2 manifests ∥ output tags 1CS; catalog commit (local); job_done ½CC | 0.6 | 60 | 450 | 190 |
| END4 | gone: equal to END3 (no `Merge` wave, X2) | 0.6 | 60 | 450 | 190 |
| END2n (all files already PUT by the node) | publish ½NC; W1 txn files of node-written tables ∥ `fg.calls` data ∥ txn 1CS; W2 manifests ∥ output tags 1CS; job_done ½CC | 0.6 | 60 | 450 | 190 |
| RERUN | submit ½CC; tags 1CS; job_done ½CC | 0.4 | 40 | 300 | 170 |

END3 and END4 above are corrected in place to redesign-requests.md §3b's end block
(½ + 1 + 1 + ½ = 450 ms at C, 190 ms at D). The case bodies below were priced with the old
blocks (END3 600 / 210 with a tag wave W3, END4 750 / 230 with a `Merge` wave W2b), so a
"done" path below that names W2b or W3 is 150–300 ms (C) or 20–40 ms (D) longer than the
design. Superseded by redesign-requests.md §6g / interfaces.md §9.4: the current target,
allowed time and verdict of every case are there; the step and request analysis here is kept.

After reviews 5 and 6 (interfaces.md §10): every cycle of a table is one Lance transaction
(`Update`, or one `Merge` carrying the whole cycle when it adds fields; no `add_columns`, no
`DataReplacement`); a commit is data, then manifest ∥ txn (the txn beside, as L3 found
`Cached` already does); a dependent part's data is PUT at receipt unless it carries `_cursor`,
only its manifest waits (interfaces.md §5.4 wave rule); a `blobs.lance` part starts its cycle
on arrival (§5.3 trigger (d), LJ026/LJ027). Verdicts that changed: LJ015 C 1,350 / D 1,190
(input rows in the lease, the node PUTs its cell, no coordinator route); LJ044 825 / 305
(notice after the edit's commit); LJ055 450 / 490 (on the data node, file tails prefetched);
LJ057 C 600 / D 490 on a `head` miss (pass); the rerun 300 / 170 (records as a property-only
`calls_recent` commit). The superseded notes below that name `add_columns`, `DataReplacement`,
"data ∥ txn" or a coordinator route for cells or lookups read as this paragraph says.

---

## 1. Boot and first row

### LJ001. Boot to first row, 1 new row, warm node and warm worker, 1 node
- User does: `t = p.table("t", rows)`; `t.append([{"id": "n1", "x": 1}])` (committed before);
  `t["y"] = stamp(t.x)`; `job = p.run(t.y)`; first row = `stamp` returns.
- Expected: `stamp` runs once, on the new row only; status `running` until LJ002.
- Data moves: input fragment store → node (GET); row → worker over shm; no other hop.
- Requests, step by step:
  1. submit, client → coordinator (½CC). Plan from memory: coverage shows one uncovered
     fragment; one local catalog transaction.
  2. `Lease`, coordinator → node (½NC): stages, generation, manifest of the 1 leased
     fragment, cache heads, segment page lookups (step4 §6).
  3. input fragment GET ∥ cache unindexed-tail GET (1NS). The new key's index page is on the
     node's disk (step4 §6: pushed lookups, pages kept on disk).
  4. first batch over shm, op runs.
- Counts: requests 2 messages + 2 store GETs = 4. Request time C 4 × 150 = 600; D 150 + 150 +
  2 × 170 = 640. Sequential steps 2 (½+½+1). Path A 0.4, B 40, C 300, D 320.
- Gate: 0.8 / 80 / 600 / 627 (derived) + op/0.75. **Meets** at B, C, D with margins 40, 300,
  307 ms left for CPU and dispatch; at A the 0.4 ms margin is the CPU budget (§0.3).
  With step4's sim client (r/4 submit) C is 262.5, as step4 §7.1's 1.75 r.
- Invariants / owner rules: invariants.md:18 (fast boot); redesign.md rule 11; memory
  `performance-target-80pct`.
- Today's code: about 39 sequential RTT, 6.17 s at 150 ms (redesign-baseline.md:33); planning
  opens tables and loads the index (`coordinator.rs:476–481`, `:799–806`), the node opens and
  probes (`redesign-baseline.md`:102–107).
- Target module: coordinator planning (in-memory coverage), node host (lease), stage driver.
- Covered by test: `benches/redesign_baseline.py` `case_boot` (boot-warm); none in tests/:
  new test needed: `test_boot_first_row_makes_two_store_requests`.

### LJ002. Boot, done after the last row (same job as LJ001)
- User does: `job.wait()` after LJ001.
- Expected: `succeeded`; `t.y` set on `n1`; `cache:stamp` has 1 entry; one `fg.calls` row;
  `t FOR VERSION AS OF '<job>'` opens after `wait()` returns (test_sql.py:41).
- Data moves: cell, cache entry and `fg.calls` row inline in the publish (each under 256 KB);
  the coordinator writes their files.
- Requests, step by step: LJ001 steps 1–4, then END3:
  5. last publish, node → coordinator (½NC).
  6. W1: `t` op file (`DataReplacement`, the row existed before the job) ∥ `cache:stamp` file ∥
     `fg.calls` file ∥ their 3 txn files (1CS) (interfaces.md §5.3 step 4).
  7. W2: 3 manifests ∥ output tag on `t` (the coordinator's own tag JSON, no HEAD;
     interfaces.md §4.5) (1CS); listing answered from memory (L1). Catalog commit (local).
  8. job_done (½CC). Input tags (`t` read version, cache snapshot) after this, beside.
- Counts: messages 5 (submit, wait, lease, publish, 1 progress); store: node 2, coordinator
  3 data + 3 txn + 3 manifests + 1 output tag + 2 input tags = 12; total 19.
  Request time C 19 × 150 = 2.85 s; D 5 × 150 + 2 × 170 + 12 × 20 = 1.33 s.
  Sequential steps 6. Path A 1.0, B 100, C 750, D 510 (+ op).
- Gate: 1.7 / 173 / 1300 / 807 (derived). **Meets**: margins A 0.7 (CPU budget), B 73,
  C 550, D 297. (Corrected 2026-11-25: the tag wave is gone, redesign-requests.md §3b P4.)
- Invariants: fast-rewrite-invariants #39 (records in Lance before the end), #9 (job tags
  as Lance tags), #47.
- Today's code: done 15.5 s at 150 ms, about 98 sequential RTT (redesign-baseline.md:33);
  commit log one-in-flight (`commit_log.rs:201–291`), cache index built before `finished`
  (`runtime.rs:940–950`).
- Target module: publish and group commit (coordinator), catalog.
- Covered by test: `case_boot` done time; new test needed:
  `test_boot_done_commits_three_tables_in_two_waves_with_the_tag`.

### LJ003. Boot with a cold worker (first job using this op on the node)
- User does: as LJ001, after the node's idle processes stopped (`idle_after` 5 min,
  `apps/fg/src/lib.rs:632–634`) or with a new op code.
- Expected: same results; `fg.workers.reason` shows the start time.
- Data moves: as LJ001.
- Requests, step by step: LJ001 steps 1–3; the worker start (spawn, imports, model load, W
  seconds) begins on the lease and overlaps step 3 (redesign.md rule 11). First row at
  START + max(1NS, W) + op. No env check per lease (step4 §6: once per lock or digest).
- Counts: requests as LJ001. Path = 150 + max(150, W) at C; 150 + max(170, W) at D.
- Gate: the §7 boot gate assumes a warm worker (step4 §7.1). With a cold worker it holds only
  while W ≤ gate − START − op: W ≤ 450 ms at C, 477 ms at D, 60 ms at B. A Python process
  that imports torch takes longer (unverified; measured in `fg.workers.reason` at 8.7). So
  **a cold worker misses the boot gate** whenever its imports exceed those bounds. Nothing in
  the design removes W; it only overlaps it and shows it. Fix: keep warm processes
  (step4 §6 deletes `Reap::Plain`); for the first job of a day this case stays open.
- Invariants: redesign.md rule 7 (no uncovered rows, no worker), rule 12 (reason shown).
- Today's code: no warm worker on main (redesign-baseline.md:51–55); `Reap::Plain`
  (`node/leases.rs:304–308`); `python -c` per lease (`env.rs:45`, `:68–70`).
- Target module: node host (workers), pool.
- Covered by test: none: new test needed: `test_second_run_reuses_the_worker_pid`
  (step4 §8.6 use case).

### LJ004. First run from a new script process, on a node that never saw the project
- User does: `python train.py` with `p = fg.project("x", cluster=...)` then `p.run(...)`;
  the bundle (project code, B bytes) is new to the store and to the node.
- Expected: as LJ001.
- Data moves: bundle client → coordinator (in submit, step4 §6) → node (in lease or from the
  store by hash).
- Requests, step by step:
  1. at `fg.project()`: TCP + TLS 1.3 to the coordinator, 2 CC RTT (outside the `p.run`
     gate; the client connects at construction, apps/py/src/client.rs:257–259).
  2. submit with the bundle (½CC + slow start: B = 2 MB on a new connection is
     ⌈log2(2 MB / 14.6 KB + 1)⌉ − 1 ≈ 7 extra RTT, X6).
  3. lease with the bundle (½NC + the same 7 RTT), or node GET of the bundle by hash ∥
     input read (1NS, beside).
  4. input GET (1NS). Env build if the lock is new (minutes; shown as a reason, not a
     network cost).
- Counts: requests 2 handshakes + 2 messages + 2–3 GETs. Path from `p.run` at C:
  75 + 1050 + 75 + 1050 + 150 = 2.40 s with the bundle in both messages; at D the same
  2.40 s (CC and NC are 150 ms).
- Gate: boot 600 / 627 + op. **Misses by about 1.8 s** at C and D with a 2 MB bundle (the
  size is an example; unverified for real projects). Fix: (a) start the bundle upload at
  `fg.project()`/first definition in the background, so submit carries only the hash;
  (b) the node fetches the bundle from the store by hash in parallel with the input read,
  never inside the lease. With both: LJ001's 300 / 320, meets.
  Superseded by redesign-requests.md §3b P8, §6g (LJ004 row) / interfaces.md §9.3 rule 1:
  both fixes are the design (the lease carries the graph by hash and stays ≤ 14 KB): 300 / 320.
- Invariants: fast-rewrite-invariants #28, #53 (bundle stored once, readable); #45.
- Today's code: `has_blob` ×2 and `settle` before submit (`client.rs:129–137`, `:161–187`);
  49 KB lease at 0.376 s (O6, redesign-requests.md §2.2).
- Target module: Python package (bundle), coordinator (submit), node host.
- Covered by test: none: new test needed: `test_bundle_uploads_before_run_and_lease_carries_only_its_hash`.

### LJ005. Boot: 1 new row appended to a 1B-row table (first row and done)
- User does: `big.append([row])` on a 1B-row table with a computed column `y = f(x)`, then
  `p.run(big.y)`.
- Expected: one row computed; nothing else read; `fg.edges.read` = 1.
- Data moves: the one new fragment (≤ 64 KB) store → node; one index page of `cache:f`
  store → node (a 1B-entry index, 244k pages of 4096 entries, L8, does not fit the node's
  disk budget, memory `local-node-disk-cache`).
- Requests, step by step:
  1. submit (½CC). Coverage per (column, fragment) in memory: 15,259 fragments
     (step4 §5); only the new one is uncovered.
  2. lease (½NC) with the manifest of that one fragment.
  3. input GET ∥ cache tail GET (1NS).
  4. index page GET for the key (1NS): the page lookup is on disk (pushed). Holds only if the
     probe searches the index segments in parallel and reads deletion vectors only for
     fragments with a found row (today it does neither, L9: + (segments − 1) + (fragments
     of `cache:f` with deletion files) sequential GETs).
  5. op over shm. Then END3: the `big` manifest PUT in W2 is the whole 1B-row manifest.
- Counts: first: requests 2 + 3 = 5; path A 0.6, B 60, C 450, D 490. Done: + END3; path
  A 1.4, B 140, C 1050, D 700.
- Gate: first 0.8 / 80 / 600 / 627: **meets**, margins 0.2 / 20 / 150 / 137. Done 1.7 / 173 /
  1300 / 807: **meets**, margins 0.3 / 33 / 250 / 107 if the coordinator→store connection is
  warm. The manifest's size at 15k fragments is unverified (step4 §5, step 8.7). If it is
  5 MB and the connection was idle, X6 adds about 8 RTT at CS: +1.2 s at C (**misses**),
  +160 ms at D (**misses** by 53). Fix: the commit pipe keeps the connection busy, or
  fragments grow (step4 §5's rule), measured at 8.7.
  Superseded by interfaces.md §4.2, §9.3 rule 2 / redesign-requests.md §6g: fragments of up to
  2^21 rows give ≤ 485 fragments at rest and a manifest ≤ 448,880 B (≈ 207 KB of entries;
  interfaces.md §4.2 "Manifest bound") at 1B rows (not 15,259 and 5 MB),
  3 extra CS round trips after idle; with the §0.6 end block done is C 900 warm, 1,350 after
  idle / D 680, 740: pass. Index pages hold 512 keys, not 4,096 (L8 note).
- Invariants: redesign.md rule 9 (work follows change), memory `performance-target-80pct`
  ("never wait minutes to process one row because an earlier table is big").
- Today's code: `index_search` sequential per segment and per deletion vector
  (`crates/store/src/tables/handle/read.rs:472–499`); only 1 and 100 fragments measured
  (redesign-baseline.md:123).
- Target module: op cache probe, coordinator coverage.
- Covered by test: none: new test needed: `test_one_new_row_on_a_15k_fragment_table_reads_one_fragment`.

### LJ006. Rerun with nothing new (1M rows, 1 node)
- User does: `p.run(t.y)` again, unchanged.
- Expected: `succeeded`; no op runs; `fg.calls.rows_cached` as before; no Lance commit
  (step4 §4.4); a job tag on `t`.
- Data moves: none.
- Requests, step by step (RERUN):
  1. submit (½CC); coverage in memory: nothing uncovered; no lease.
  2. tag PUT on each output (1CS); the coordinator's own tag JSON, no HEAD (interfaces.md
     §4.5). Catalog commit (local).
  3. job_done (½CC). Input tags after, beside.
- Counts: requests 2 messages + 1 output tag + 2 input tags = 5. Request time C 750;
  D 2 × 150 + 3 × 20 = 360. Steps 3. Path A 0.4, B 40, C 300, D 170.
- Gate: 0.53 / 53 / 400 / 227. **Meets**: margins 0.13 (CPU budget, §0.3), 13, 100, 57.
  With step4's sim client: C 225.
- Invariants: fast-rewrite-invariants #3 (`FOR VERSION AS OF '<job>'`), #28.
- Today's code: about 41 sequential RTT, 6.47 s at 150 ms, flat in rows (redesign-baseline.md:34–37).
- Target module: coordinator planning, publish and group commit (tags).
- Covered by test: `test_rerun_recomputes_nothing` (test_cache.py:33) for results; new test
  needed: `test_rerun_with_nothing_new_makes_one_store_request_on_the_path`.

### LJ007. Rerun with nothing new over a 1B-row input, 100 nodes joined
- User does: as LJ006 with a 1B-row input and 100 nodes in `fg.nodes`.
- Expected: as LJ006; no node gets a lease (redesign.md rule 7).
- Data moves: none.
- Requests, step by step: RERUN, unchanged by size or node count.
- Counts: as LJ006; path A 0.4, B 40, C 300, D 170.
- Gate: as LJ006, **meets** on the network. CPU: the coverage check must cost O(changed
  fragments), not O(15,259 fragments × columns): the coordinator keeps, per (table,
  column), the set of uncovered fragments, updated at each commit. With a scan over all
  fragments the A budget (0.13 ms) is gone (unverified cost; 8.7).
- Invariants: redesign.md rule 9; memory `ui-scale` (no O(rows) per refresh).
- Today's code: extrapolated 6.4 s at 1B, 150 ms (redesign-baseline.md:38).
- Target module: coordinator coverage.
- Covered by test: none: new test needed: `test_rerun_cost_does_not_grow_with_fragments`.

### LJ008. Rerun with an external input pinned to a snapshot
- User does: `p.view("ext", 'SELECT * FROM parquet."s3://b/d/" FOR VERSION AS OF 123')`
  feeding an op; rerun unchanged.
- Expected: as LJ006; the snapshot id is in the key and in `fg.jobs.inputs` (sql.md
  "External tables").
- Data moves: none.
- Requests, step by step: RERUN; the snapshot id is in the SQL, so coverage needs no read.
- Counts: as LJ006.
- Gate: as LJ006, **meets**.
- Invariants: redesign.md rule 9 ("external tables use their data file paths as fragments").
- Today's code: rerun as LJ006.
- Target module: coordinator coverage (external kinds).
- Covered by test: none: new test needed: `test_pinned_external_rerun_reads_nothing`.

### LJ009. Rerun with an external input at its current snapshot
- User does: an op or `store=False` view reads `iceberg.ns.t` without `FOR VERSION AS OF`;
  rerun unchanged. (sql.md rejects this only for stored views; whether a job may read an
  unpinned external table at all is unverified. If it may not, this case does not exist and
  O7 closes.)
- Expected: as LJ006 when the snapshot did not change.
- Data moves: none.
- Requests, step by step:
  1. submit (½CC).
  2. resolve the current snapshot (1 request from the coordinator; assumed at CS distance):
     Iceberg metadata GET, Delta log LIST, or Parquet directory LIST.
  3. tags (1CS). 4. job_done (½CC).
- Counts: requests 2 + 1 + 3 = 6. Path A 0.6, B 60, C 450, D 190.
- Gate: 0.53 / 53 / 400 / 227. **Misses** at A (0.07), B (7 ms) and C (50 ms); **meets** at
  D (37 ms). With step4's sim client C is 375 and meets: the verdict depends on the client
  convention. A Parquet directory of 100k files lists 1,000 keys per page: 100 sequential
  LISTs, 15 s at C (**misses** badly; S3 page size unverified for other stores).
  Fix: send the tag PUTs in parallel with the snapshot check; if the snapshot changed, rows
  are uncovered and the job computes, and its end replaces the tag (one more step only on
  that path, whose gate is larger). Path then RERUN: 300 at C, meets. A big Parquet
  directory cannot be checked without listing it, so it stays over the gate unless pinned
  (LJ008); planning should say so in its error or warning text.
  Superseded by redesign-requests.md §3b P9, §6g (LJ009 row): the fix is the design; 300 / 170
  against the allowed 600 / 280: pass (a 100k-file unpinned Parquet directory still misses).
- Invariants: redesign.md rule 9; owner rule "no hidden assumptions": O7 of
  redesign-requests.md §5.
- Today's code: about 41 RTT as LJ006.
- Target module: coordinator planning (external inputs).
- Covered by test: none: new test needed: `test_unpinned_external_rerun_checks_snapshot_beside_the_tags`.

### LJ010. Rerun with `keep=[op]` after a code edit
- User does: edits `score` (faster, same results); `p.run(takes, keep=[score])`.
- Expected: no recompute; `fg.ops.keeps` names the old op key; no GPU host is needed
  (redesign.md rule 7).
- Data moves: none.
- Requests, step by step: RERUN. The coordinator moves coverage to the new base in memory
  and in the catalog transaction (redesign.md rule 9 "keep=[op] moves coverage to the new
  base"); no Lance write.
- Counts: as LJ006.
- Gate: as LJ006, **meets**. Holds only if keep writes nothing per fragment; whether the
  stored `__fg_recipe_<c>` must change for cells to read as non-NULL under the new recipe
  (sql.md §"A query" item 5) is unverified. If a rewrite per fragment is needed it is a
  `DataReplacement` per fragment: + END3 (C +450).
- Invariants: memory `keep-approved`, invariants.md:17 (silent code update).
- Today's code: keep restamps (memory `no-patch-stacking`).
- Target module: coordinator coverage, catalog.
- Covered by test: `test_cells_kept_with_keep_by_an_earlier_release_stay_kept`
  (test_cache.py:515); new test needed: `test_keep_rerun_makes_no_lance_commit`.

### LJ011. S4: planning a run that adds one model to a store with about 18k takes
- User does: `run_benchmark(["new-model"], ...)` (tts-benchmark README; the store holds the
  takes of earlier models).
- Expected: only the new model's takes compute.
- Data moves: none in planning.
- Requests, step by step: submit (½CC); coverage in memory over `takes`' fragments: the old
  rows are covered, the new model's `requests` rows are not; lease (½NC). 0 store requests
  in planning (redesign.md rule 7: planning reads only catalog metadata and coverage).
- Counts: path to the lease A 0.2, B 20, C 150, D 150.
- Gate: part of boot (LJ001); **meets** on the network; CPU O(fragments of `takes`), whose
  count depends on how many appends built it (unverified; compaction merges them).
- Invariants: redesign.md rule 9; memory `benchmark-run-speed` (8-minute re-probe × 3
  restarts).
- Today's code: the cache check reads every input row except for a leaf table on one machine
  (`table.rs:688`; redesign.md §5 C).
- Target module: coordinator coverage.
- Covered by test: none: new test needed: `test_adding_a_model_reads_no_existing_take`.

## 2. Appends and new rows

### LJ012. `t.append(1,000 rows)` alone (an edit, no job)
- User does: `t.append([{"x": i} for i in range(1000)])` on a 1M-row editable table.
- Expected: returns the new version; rows visible to SQL and to later jobs.
- Data moves: rows (about 30 KB) client → coordinator inline; the coordinator writes the file.
- Requests, step by step (redesign-requests.md §6d O):
  1. append with the rows, client → coordinator (½CC).
  2. data file PUT ∥ txn PUT (1CS) (interfaces.md §5.3 step 4, §3.3 `append`).
  3. manifest PUT (1CS), listing from memory (L1).
  4. reply (½CC).
- Counts: requests 1 message + 3 store = 4. Request time C 600; D 150 + 60 = 210. Steps 4.
  Path A 0.6, B 60, C 450, D 190.
- Gate: no row in §4 or §7; derived 0.8 / 80 / 600 / 253. **Meets**: margins 0.2 / 20 / 150 / 63.
  Today's route, client → node → node writes → coordinator commits (or any route through a
  node, for rows over 256 KB): ½CN + 1NS + ½NC + 1CS + ½NC + ½CN = C 600 (margin 0: **misses**
  with any CPU), D 490 (**misses** by 237). So edits must go to the coordinator inline; the
  256 KB cut is a publish rule, and for edits an inline limit of 16 MiB keeps D at 190 +
  bytes / bandwidth.
  Rows that carry `id` add the `DuplicateId` check (`existing_rows`,
  `crates/store/src/tables/handle/write.rs:149`) through `__fg_id_idx` (built at ≥ 50,000 rows,
  `crates/store/src/tables/indexes.rs:26–28`): 1,000 ids hit about 240 of the 244 pages.
  With the pages on the coordinator's disk (about 24 MB; page size unverified) it is 0; cold,
  L8 makes it ⌈240 / (cores − 2)⌉ sequential CS: 60 on a 6-core coordinator, +9 s at C,
  +1.2 s at D (**misses**). Fix: X3.
- Invariants: fast-rewrite-invariants #7 (`DuplicateId`), #33.
- Today's code: 3.0–3.2 s at 150 ms, about 21 RTT-equivalents (redesign-baseline.md:43);
  `client.rs:374–383` (`data_call` "append"), `crates/node/src/node/peers.rs:572–595`.
- Target module: coordinator (edits), publish and group commit.
- Covered by test: `benches/append.py`; new test needed: `test_append_is_one_message_and_two_store_steps`.

### LJ013. 1,000 rows appended to a 1M-row table, then a job: first output and done
- User does: LJ012, then `p.run(t.y)`.
- Expected: 1,000 rows computed; `fg.edges.read` = 1,000.
- Data moves: the new fragment (1,000 ints, about 8 KB) store → node; rows to the worker in
  batches over shm; cells (8 KB) inline in the publish.
- Requests, step by step: as LJ001 then LJ002 (the rows exist before the job, so a
  `DataReplacement` only; interfaces.md §4.2). The probe of 1,000 keys needs about 240 of the 1M-entry index's 244 pages; they are
  on the node's disk (about 24 MB, inside a 3 GB budget) after the first run.
- Counts: as LJ002, 19 requests. First: A 0.4, B 40, C 300, D 320. Done: A 1.0, B 100, C 750,
  D 510 (+ op time of 1,000 rows).
- Gate: first 1.1 / 107 / 800 / 853: **meets**, margins 0.7 / 67 / 500 / 533. Done
  2.0 / 200 / 1500 / 1033: **meets**, margins 1.0 / 100 / 750 / 523. Holds only with the index
  pages on disk; cold (first run on a node), L8 adds ⌈240 / 14⌉ = 18 sequential NS on a
  16-core node: +2.7 s at C (**misses**). Fix: X3.
  Superseded by redesign-requests.md §3b P10 / §6g (LJ013 row): the pages are read through the
  `Pipe` in one step; cold 450 / 490, pass.
- Invariants: redesign.md rule 9.
- Today's code: 6.12 / 16.0 s at 1M, 150 ms (redesign-baseline.md:41).
- Target module: stage driver, op cache.
- Covered by test: `test_a_rerun_reads_only_the_rows_appended_since` (test_cache.py:568).

### LJ014. 1,000 rows appended to a 1B-row table, then a job: first output and done
- User does: as LJ013 on a 1B-row table whose op cache has 1B entries.
- Expected: as LJ013.
- Data moves: new fragment store → node; index pages store → node (24 GB of pages: never
  on disk).
- Requests, step by step:
  1–3. START, input GET ∥ tail GET (1NS).
  4. probe: 1,000 random keys hit about 998 distinct pages of 244k (expected distinct
     = 244k × (1 − e^(−1000/244k))). Lance reads them `cores − 2` at a time (L8): on a
     16-core node 14 in flight, so ⌈998 / 14⌉ = 72 sequential NS.
  5. op; END3.
- Counts: requests 2 + 2 + 998 page GETs + END3's = about 1,015. First path A 14.8, B 1,480,
  C 11,100, D 12,560 ms.
- Gate: first 1.1 / 107 / 800 / 853: **misses** at every topology, by 13.7 ms, 1.37 s,
  10.3 s and 11.7 s. Done misses by the same. This is the "first new row never waits for
  the size of an upstream table" rule (redesign.md §1) broken by the cache's size.
  Fix (not in step4; needed): (a) the probe reads the page byte ranges itself through the
  `Pipe`, window by bytes (2 × 1.25 GB/s × 0.17 s = 425 MB at D ≥ 998 pages × about 96 KB,
  page size unverified), so all pages are one step; Lance's `lookup_page` is private
  (btree.rs:1755), so this needs either Lance exposing a page read or Fieldgraph reading
  `page_data.lance` ranges from the page lookup it already holds; (b) the first batch is
  small (rule 11: dispatch first rows as soon as read), so the first row waits for 1 page.
  With both: first START + 1NS + 1NS = C 450 (margin 350), D 490 (363), B 60 (47), A 0.6;
  done C 1050 (450), D 700 (333). `LANCE_CPU_THREADS` (tokio.rs:24) would also raise the
  bound but changes every Lance CPU pool of the process (owner: no hacks).
  Index segments: one delta segment per 64k unindexed entries (step4 §5) makes 15k segments
  at 1B unless they are merged; each adds a page read per probe. The merge policy
  (`num_indices_to_merge`) is unverified at that count.
  Superseded by interfaces.md §4.3 / redesign-requests.md §3b P10, §6g: pages hold
  `KEYS_PER_PAGE` = 512 keys (≈ 10 KB, not ≈ 96 KB); segments are merged in tiers so ≤ 8 stay
  live; with the §0.6 end block done is C 900, D 680 (not 1,050 / 700): pass.
- Invariants: memory `performance-target-80pct`; redesign.md rule 9.
- Today's code: L9 (`read.rs:472–499`); not measured above 1M (redesign-baseline.md:123).
- Target module: op cache, `Pipe`.
- Covered by test: none: new test needed: `test_probe_of_many_keys_is_one_step_of_page_reads`.

### LJ015. 1,000 rows whose input fragment is over 64 KB and whose cells are over 256 KB
- User does: as LJ013 with 200-byte text rows (input 200 KB) and an op returning 300 bytes
  per row (cells 300 KB; cache values 316 KB).
- Expected: as LJ013.
- Data moves: input tail then pages store → node; column file and cache file node → store
  (over 256 KB, so not inline); `fg.calls` inline.
- Requests, step by step:
  1–2. START. 3. input tail GET (1NS). 4. input pages GET (1NS) (L6). op.
  5. column file PUT ∥ cache file PUT, node → store (1NS).
  6. publish (½NC). 7. W1: `t` and `cache` txns ∥ `fg.calls` data ∥ txn (1CS).
  8. W2: 3 manifests ∥ `t` tag (1CS). 9. job_done (½CC). (END2n.)
- Counts: messages 5; store: node 2 GET + 2 PUT, coordinator 1 data + 3 txn + 3 manifests +
  1 + 2 tags = 10; total 19. First path A 0.6, B 60, C 450, D 490. Done A 1.4, B 140, C 1050, D 850.
- Gate: first 1.1 / 107 / 800 / 853: **meets**, margins 0.5 / 47 / 350 / 363. Done 2.0 / 200 /
  1500 / 1033: **meets**, margins 0.6 / 60 / 450 / 183.
  X6 risk: if the node→store connection sat idle through the op (longer than its RTO), the
  300 KB PUT pays ⌈log2(300 / 14.6 + 1)⌉ − 1 = 4 extra RTT: C 1650 (**misses** by 150),
  D 1530 (**misses** by 497). Also: at D the coordinator writing the file (CS 20 ms) is
  faster than the node (NS 170 ms): inline would give D 700. The 256 KB cut should depend
  on the links, not be fixed (the coordinator's inbound bytes bound it).
  Superseded by interfaces.md §3.1, §9.3 rule 4, §9.4 / redesign-requests.md §6g: the 256 KB
  cut stays fixed and cells over it stay node PUTs (the coordinator route pays the same slow
  start on the idle NC link); the D after-idle verdict is in interfaces.md §8 Q15 and §9.4.
- Invariants: step4 §1 item 4 (one writer per fragment).
- Today's code: R5 (node prepares cell files: HEAD, GET, PUT, redesign-requests.md §2.1).
- Target module: file writer, publish.
- Covered by test: none: new test needed: `test_cells_over_256kb_are_put_by_the_node_once`.

## 3. Hand-off between nodes

### LJ016. One row through 3 ops on m1 → m2 → m3 (also on 3 of 100 nodes)
- User does: `t["a"] = op1(t.x)`; `t["b"] = op2(t.a)`; `t["c"] = op3(t.b)`, with workers
  `w1` on m1, `w2` on m2, `w3` on m3 (`hosts=`); `p.run(t)` after a 1-row append.
- Expected: `fg.workers` shows w1/w2/w3 on m1/m2/m3; `succeeded`.
- Data moves: row m1 → m2 → m3 on push streams (credit granted at edge setup, step4 §3.1);
  each cell published inline by the node that computed it; the coordinator writes one file
  per (fragment, op) from the inline parts (redesign-requests.md §4 row 4).
- Requests, step by step:
  1. submit (½CC). 2. leases to m1, m2, m3 in parallel (½NC).
  3. input GET on m1 (1NS). op1. 4. push m1 → m2 (½NN). op2. 5. push m2 → m3 (½NN). op3.
     Beside: m1 publishes op1's cell, m2 op2's.
  6. m3 publishes (½NC). 7. W1 (1CS). 8. W2 (1CS). 9. W3 tag (1CS). 10. job_done (½CC).
  Superseded by interfaces.md §5.3 step 2, §9.2 / redesign-requests.md §6d F: `t`'s three op
  files are three `DataReplacement` transactions in sequence (one per field set), the tag
  rides the last manifest: 13 steps, done C 1,500 / D 740 (allowed 1,800 / 1,220, req §6g).
  With 100 nodes joined: leases go to the 3 nodes only; segment page-lookup pushes to the
  project's nodes run beside. Same path.
- Counts: messages 2 + 3 leases + 4 pushes (batch + end, 2 edges) + 3 publishes + 3
  progress = 15; store 27 (redesign-requests.md §6c F). Request time C 42 × 150 = 6.3 s; D:
  CC 2 × 150, NC 9 × 150, NN 4 × 150, NS 170, CS 26 × 20 = 2.94 s.
  Per hop: ½NN = A 0.1, B 10, C 75, D 75. op3's output: A 0.6, B 60, C 450, D 470.
  Done (old waves, superseded above): A 1.4, B 140, C 1050, D 680 (+ ops).
- Gate: per hop 0.13 / 13 / 100 / 100: **meets**, margins 0.03 / 3 / 25 / 25. With
  node↔node = 20 ms at D: 10 against 13.3, still meets. Done (derived: 450 + 2 × 75 + 450 + 75
  = 1125 → 1500 at C; D 470 + 150 + 60 + 75 = 755 → 1007): **meets**, margins C 450, D 327.
  If op3's cell must go to the fragment owner m1 first (step4 §7.4's form, needed when the
  cell is over 256 KB and the owner writes the file): +½NN on the done path.
- Invariants: invariants.md:15 (shared protocol, efficient transport), #10 (`_pos`).
- Today's code: hop ≈ 5 RTT, 16.4 s done at 150 (redesign-baseline.md:44–45); stop-and-wait
  push (`split.rs:342–347`); home node calls remote workers (step4 §3.1).
- Target module: stage driver (stages on their workers' nodes), node host (push stream),
  `Pipe`.
- Covered by test: `test_generator_calls_run_on_the_node_their_worker_is_placed_on`
  (test_partitions.py:383) for placement; new test needed:
  `test_three_node_chain_makes_no_store_or_coordinator_request_per_batch` (step4 §8.5).

### LJ017. Ordered reader over a table with two writers
- User does: `common` with writers `hf_x` (m1) and `hf_y` (m2); `train = fg.op(lib.train,
  stream=["examples"])` on m3 reads `common` (N→M, ordered by `_pos`: writer order, then each
  writer's order, redesign.md rule 4).
- Expected: the trainer sees writer 1's rows, then writer 2's, the same on every reread;
  `fg.edges` shows writer 2's rows waiting with a reason.
- Data moves: both writers push to m3; writer 2's rows spill on m3 until writer 1 ends
  (step4 §3.3).
- Requests, step by step:
  (a) writer 1 has nothing new (its rows committed and covered by the trainer's cursor):
  START, writer 2's input read (1NS), its first row pushed (½NN): first trainer input at
  C 375, D 395 + op.
  (b) both writers have new rows: writer 2's first row reaches the trainer after writer 1's
  last row: a wait by definition of the order, not a request.
- Counts: as LJ016 per edge.
- Gate: (a) boot + one hop (600 + 100 at C, derived): **meets**, margin 325. (b) has no gate:
  the order is the feature; the wait is shown. A never-ending writer ranked before a finite
  one under an ordered reader is a planning error (step4 §3.3).
- Invariants: #12 (stream readers in table order), #10.
- Today's code: `ReadOrder::Arrival` fallback (`live.rs:301–317`) makes the order depend on
  timing; deleted.
- Target module: stage driver (ordered inbox).
- Covered by test: none: new test needed: `test_ordered_reader_over_two_writers_reads_writer_order`.

## 4. Throughput and data size

### LJ018. 1M rows, 1 op, 1 node: steady rate and the fixed cost around it
- User does: `t["y"] = inc(t.x)` (batched, `v + 0`), 1M ints in 16 fragments of 65,536
  rows; `p.run(t.y)`. (65,536 is the minimum fragment size of interfaces.md §4.2; a table
  written by one big append or job has fewer, larger fragments, which lowers the
  per-fragment counts below.)
- Expected: 1M cells; rerun computes nothing.
- Data moves: input read ahead whole fragments (512 KB each, so tail then pages, L6);
  batches over shm, 2 per process (step4 §3.2); per fragment the node PUTs its column file
  (512 KB) and cache file (about 2 MB) beside the stage and publishes names.
- Requests, step by step:
  1. submit (½CC). 2. lease (½NC). 3. first fragment tail (1NS). 4. its pages (1NS).
     Batches over shm; later fragments read ahead through the `Pipe` (window 2 × 1.25 GB/s ×
     L ≥ the whole 8 MB input at every topology); closed fragments PUT and published beside.
  5. last fragment's files PUT (1NS; under 16 MiB, one PUT).
  6–9. END2n: publish (½NC), W1 (1CS), W2 with the tag (1CS), job_done (½CC).
- Counts: store requests: input 32 + files 32 + commits 7 per cycle (1–16 cycles: 7–112) + 3
  tags = 74–179 (redesign-requests.md §6c G gives ≤ 179); messages 3 + ≤ 16 publishes + ⌈D⌉
  progress. Sequential steps 9 plus R / rate. Fixed path A 1.4, B 140, C 1050, D 850 ms.
- Gate: rate ≥ 75% of min(compute, bandwidth) (redesign.md §4 row 5); redesign-requests.md
  §6e states it as ≥ 75% of the in-process rate at 150 ms. The relative form **meets by
  design**: no request per batch, in flight ≥ 2 × rate × L on every link. The absolute form
  (op 0.025 µs and 30 B per row, about 0.05 s for 1M rows) **misses** for this op unless the
  framework's per-row CPU (cache key hash, recipe and key columns, Arrow over shm, the Python
  batch call) is under about 0.03 µs per row; it is 16.4 µs today in a debug build
  (redesign-baseline.md:46), the target value is unmeasured (step 8.5). For any op costing
  more than the framework's per-row work the absolute form is reachable. The fixed part
  (derived floor 150+150+150+150+150+300+75 = 1125 → 1500 at C; D 925 → 1233) **meets**:
  margins C 450, D 383, B 60, A 0.6.
- Invariants: invariants.md:9 (batching); redesign.md rule 10.
- Today's code: 75.7 µs per row at 150 ms, about 1.7 RTT per 4096-row batch
  (redesign-baseline.md:46–48); per-write `commit()` (`commit.rs:201–205`), one request per
  process (`pool.rs:109–117`).
- Target module: stage driver, `Pipe`, file writer.
- Covered by test: `benches/redesign_baseline.py` throughput; new test needed (step4 §8.5):
  `test_no_store_or_coordinator_request_per_batch_over_200k_rows`.

### LJ019. 1M rows, 1 op, 3 nodes (fragment-set leases)
- User does: as LJ018 with the op's worker `count=3` over m1–m3 (`hosts="*"`).
- Expected: same cells; `fg.nodes.leases` shows fragment sets 6/5/5.
- Data moves: each node reads and writes only its own fragments; no node → node rows.
- Requests, step by step: leases to 3 nodes in parallel (½NC); each node as LJ018 steps
  3–5; the coordinator waits for 3 final publishes; one transaction per table per cycle
  (a `DataReplacement` for the op field set; interfaces.md §5.3 step 2) carries the files of
  all 3 nodes (step4 §4.2).
- Counts: store as LJ018; messages + 2 leases + 3 × progress. Fixed path as LJ018 plus the
  wait for the slowest node's last fragment (a fragment set's last unit ≤ 1/16 of its work,
  fast-rewrite-invariants #52).
- Gate: as LJ018, with compute = R / (3 × rate). **Meets** if leases are fragment sets.
- Invariants: #51, #52; memory `plan-ahead-for-scale`.
- Today's code: chunk polls `next_chunk`/`chunk_done` (`node/leases.rs:164–256`); hash
  partitions rewrite every fragment's column (`handle/write.rs:698–835`), 211–1,024×
  (step4 §5).
- Target module: coordinator leases, publish and group commit.
- Covered by test: `test_a_slow_node_keeps_its_leases_and_takes_a_small_share`
  (test_partitions.py:270).

### LJ020. New column over 1B rows on 100 nodes (commit fan-in)
- User does: `big["z"] = g(big.x)`; `p.run(big.z)` with 100 nodes.
- Expected: 1B cells; each fragment's column written once (step4 §5).
- Data moves: 15,259 fragments, about 153 per node; per fragment 2 GETs in, 2 PUTs out; 30 GB of
  input in total, 0.3 GB per node.
- Requests, step by step: per node as LJ018. The coordinator keeps one commit in flight per
  table; each cycle takes every queued part. A cycle on the path of nothing but itself:
  manifest PUT (1CS; data node-written, txn beside, listing in memory). So at most 1/CS
  cycles per second: D 50/s, C 6.7/s, and each cycle rewrites the whole manifest (Lance has no
  delta manifest).
- Counts: input 30.5k GETs, 30.5k PUTs, publishes ≤ 15,259 × 1 + intervals, progress 100/s,
  commits 2 tables × cycles × 2 (manifest + txn). Cache index: 1B entries make 15,259 delta
  builds of 64k (step4 §5), 4 requests each, beside.
- Gate: ≥ 75% of compute. Bandwidth per node (0.3 GB) is 0.24 s, so compute-bound; **meets
  if** a cycle's manifest write stays cheap. Back-to-back cycles at D with an M-byte manifest
  write 50 × M per second: 250 MB/s for M = 5 MB (unverified size; step 8.7). Fix: start a
  cycle only when a part waits and at most once per M / (10% of the coordinator's bandwidth);
  redesign.md §4 asks commits "batch per partition and per time window" so 100 nodes stay
  under about 12 commits/s per table (speed report). Delta segments must be merged or LJ014's
  probe grows with them (unverified policy).
  Superseded by interfaces.md §4.2, §4.3, §5.3 (pacing), §9.3 rule 2: fragments of up to
  2^21 rows give ≈ 477 fragments (≈ 4.77 per node), not 15,259; the manifest is ≤ 448,880 B
  at rest (≈ 207 KB of entries), not 5 MB, and the caches' ≈ 119 KB while the job runs, since
  base files close each T and a running job's covered fragments are compacted (interfaces.md
  §4.2 "Base files", "Manifest bound", "Compaction", R10-B1); a cycle runs at most once per `commit_interval` per table while nobody waits;
  index deltas merge in tiers (≤ 8 live); a commit is data ∥ txn, then manifest. Per-fragment
  GET and PUT counts scale down by the same factor; the slowest node finishes ≈ 4.8% after
  the mean (interfaces.md §9.3).
- Invariants: invariants.md:12 (10–100 machines, 1B objects); fast-rewrite "Lance limits".
- Today's code: speed report: about 12 commits/s per table at 20 ms
  (`~/fieldgraph-handoff/speed-report-2026-11-13.md`:52); per-log lanes with stale retry
  (`host.rs:351–540`).
- Target module: publish and group commit.
- Covered by test: none: new test needed (step 8.7): `bench: manifest bytes and commit time at 15k fragments`.

### LJ021. An op that writes three 2 GB files (1 node)
- User does: `exp = p.table("exports", export(models.ckpt))` where `export` returns a 2 GB
  file per row, 3 rows.
- Expected: 3 blobs in `blobs.lance`; rows name them; `p.get` returns them.
- Data moves: worker writes to the node's disk (a blob is a path over shm); the node PUTs
  16 MiB parts while the worker writes (L10: the 16 MiB size is Fieldgraph's blob writer's,
  Lance's own writer would start at 5 MiB); parts on parallel connections.
- Requests, step by step:
  1. START. 2. input GET (1NS). Parts PUT during the write, window 2 × BDP: 375 MB = 23 parts
     at C, 425 MB = 27 at D.
  3. last part PUT (1NS). 4. complete multipart (1NS). 5. publish (½NC).
  6. W1: `blobs.lance` rows file ∥ the rows' data file ∥ their txns (1CS).
  7. W2: `blobs.lance` manifest (1CS). 8. W3: rows' manifest ∥ tags (1CS): after W2,
     fast-rewrite-invariants #47. 9. job_done (½CC).
- Counts: part PUTs 3 × (2 + 128) = 390; coordinator 3 + 3 + tags; messages ≈ 5 + 3
  publishes + ⌈D⌉ progress. Fixed path A 1.6, B 160, C 1200, D 870 ms, plus 6 GB / 1.25 GB/s
  = 4.8 s overlapping the write. (Corrected 2026-11-25: no separate tag wave,
  redesign-requests.md §6d H; total C 6.0 s, D 5.67 s as in §6g.)
  Superseded by interfaces.md §2.1 (striping) / redesign-requests.md §6f: "23 parts in flight"
  is not 1.25 GB/s on its own; with a 4 MiB send buffer per connection, 23 connections carry
  ≈ 643 MB/s at C (review-1 N4). The `Pipe` stripes store PUTs over k = ⌈rate × rtt / 4 MiB⌉
  = 45 connections at 1.25 GB/s and the window grows past 23 parts, so the link rate holds;
  the per-part arithmetic here is not the sizing rule.
- Gate (derived): floor = op + 4.8 s + 8.5 RTT (submit, lease, read, last part, complete,
  data, blob manifest, rows manifest, ½ status): C 4.8 + 1.275 → 8.1 s; path 6.0 s
  (**meets**, margin 2.1 s; still meets at 75% of the link: 7.6 s). D: floor 4.8 + 0.94 →
  7.65 s; path 5.67 s (**meets**). Holds only if `put_blob` moves the file into the node
  cache by rename or hard link, not a copy (redesign-requests.md §6b "Big files").
- Invariants: #47; requirement 2 (checkpoints).
- Today's code: the node commits `blobs.lance` itself, 11 sequential requests per pack (R6,
  redesign-requests.md §2.1); `put_blob` copies.
- Target module: blobs and disk cache, file writer.
- Covered by test: none: new test needed: `test_two_gb_blob_is_put_once_in_parallel_parts`.

### LJ022. A 2 GB blob read on another node (checkpoint hand-off)
- User does: a checkpoint row yielded on m2 is read by an op on m1 (S3/S5 pattern).
- Expected: m1's op gets a local path.
- Data moves: row m2 → m1 (push); blob bytes m2 → m1 (peer); the store only if no node holds it.
- Requests, step by step: 1. row push (½NN). 2. blob request to m2 (1NN), then a stream with
  credit (window ≥ 2 × BDP = 375 MB, an ack per MiB). 2 GB / 1.25 GB/s = 1.6 s.
- Counts: 2 messages + 2,048 credit acks. Path C 75 + 150 + 1,600 = 1,825 ms; D the same.
- Gate (derived): floor ½NN + bytes = 1,675 → 2,233. **Meets** (margin 408) only if one
  node↔node connection carries 1.25 GB/s. X6: with a 4 MiB send buffer (this host's
  `tcp_wmem` max) one connection carries 4 MiB / 0.15 s ≈ 28 MB/s: 2 GB in about 75 s,
  **misses** by about 73 s. Fix: stripe the stream over k = ⌈BDP / 4 MiB⌉ = ⌈187.5 MB /
  4 MiB⌉ = 45 connections (redesign-requests.md §6f, interfaces.md §2.1 `PipeOpts.stripe`;
  corrected 2026-11-25 from "2 × BDP / 4 MiB ≈ 90" and "or a user-space transport"); kernel
  settings are ruled out (#45). Production host values unverified. Pushing the bytes with the row (no
  request) saves 150 ms (margin 558).
- Invariants: requirement 5 (smart networking); #45.
- Today's code: `Fetch` per blob when the worker asks (redesign-requests.md §6e).
- Target module: blobs (peer fetch), `Pipe`, transport.
- Covered by test: `benches/tensor_handoff.py`; new test needed: `test_peer_fetch_rate_at_150ms_is_75_percent_of_0_2ms`.

### LJ023. The client uploads 100k files of 30 KB (`p.table` rows naming local files)
- User does: `p.table("clips", [{"id": i, "audio": Path(f)} for i, f in enumerate(files)])`.
- Expected: 100k rows, 100k blobs, uploaded once (content-addressed).
- Data moves: client → node (data connection) → store.
- Requests, step by step, today: per file `has_blob` (1CN) then `upload` (1CN+), one file
  after another (`apps/py/src/client.rs:169–195`; `python/fieldgraph/project.py:289`,
  `:940–947` call `put_blob` per value).
- Counts today: 200k requests; path A 40 s, B 4,000 s, C 30,000 s (8.3 h), D 30,000 s.
- Gate (derived): floor 3 GB / 1.25 GB/s = 2.4 s + about 4 RTT → C 4.0 s. **Misses** by four
  orders. Not in the target design: step4 §6 covers the bundle only. Fix (to add):
  1. hash files locally (BLAKE3, cached by size and mtime like op hashes, step4 §6),
     overlapped with sending;
  2. one `has_blobs` request per chunk of hashes (1CN);
  3. stream the missing files packed (16–64 MiB packs) through the `Pipe` to the node;
  4. the node PUTs packs in parallel parts and publishes once; the rows go inline or as one
     node-written file; `blobs.lance` commits before the rows (#47).
  Path with the fix at C: 150 + 2,400 + 150 + 150 + 75 + 450 + 75 ≈ 3.45 s, **meets** by
  0.55 s, if the client↔node stream reaches the link rate (X6: one connection at 28 MB/s
  gives 107 s, **misses**).
  Superseded by redesign-requests.md §3b P11, §6f, §6g (LJ023 row): the fix is the design with
  64 MiB packs and the client → node stream striped by the `Pipe`: 3.45 s against 4.8 s: pass.
- Invariants: requirement 21 (client never materializes data); #28.
- Today's code: as above.
- Target module: Python package and apps (client upload), blobs.
- Covered by test: none: new test needed: `test_upload_of_many_files_is_one_check_and_one_stream`.

### LJ024. An op produces 100k blobs of 30 KB (cut segments)
- User does: `segs = cut(audio)` yielding 100k 30 KB segment files.
- Expected: 100k rows naming blobs.
- Data moves: blob = path over shm (`put_blob`); the node packs blobs into 64 MiB packs (a
  choice stated here; the design names packs, not their size); packs PUT in 4 parts.
- Requests, step by step: per pack: create + 4 parts + complete (6 NS), beside the stage;
  publish per pack while none is in flight. End after the last blob: last pack's last part
  (1NS) + complete (1NS), publish (½NC), W1 (pack rows ∥ rows' data), W2 (`blobs.lance`
  manifest), W3 (rows' `Append`), W3b (`Merge` if the rows carry op columns, X2), W4 tags,
  job_done.
  Superseded by interfaces.md §5.3 step 2.1, §5.4 / redesign-requests.md §6d H: the rows'
  txn goes in W1, then `blobs.lance` manifest, then the rows' manifest ∥ tags (op columns ride
  the same `Append`, no W3b): tail C 300 + 75 + 450 + 75 = 900 ms, D 340 + 75 + 60 + 75 = 550 ms.
- Counts: 46 packs × 6 = 276 store PUT-class requests; `blobs.lance` 3 per cycle. Tail after
  the last blob (old waves): C 300 + 75 + 600 + 150 + 75 = 1,200 ms; D 340 + 75 + 100 + 75 = 590 ms.
  The last partial pack goes inline when it is under 256 KB (then the first two steps go).
- Gate: ≥ 75% of min(op rate, 1.25 GB/s): 3 GB in 2.4 s. **Meets by design** (23–27 parts in
  flight, no per-blob request). Per-blob inline parts would push 3 GB through the coordinator:
  only the last partial pack may be inline.
- Invariants: #47; memory `performance-target-80pct` (many small files at link rate).
- Today's code: `pack`/`commit_pack` with the node's own `blobs.lance` commits (R6).
- Target module: blobs and disk cache.
- Covered by test: none: new test needed: `test_small_blobs_go_up_in_packs`.

### LJ025. An op reads 100k blobs of 30 KB that no node holds
- User does: an op over `clips.audio` after the nodes' disk caches evicted them
  (`FG_DISK_CACHE=3GB`, memory `local-node-disk-cache`).
- Expected: same values as from cache.
- Data moves: store → node, coalesced ranged reads.
- Requests, step by step, today: `Fetch` per blob when the worker asks: 100k sequential NS:
  A 20 s, B 2,000 s, C 15,000 s, D 17,000 s.
  Target: the next batches' blobs are located through `blobs.lance` (hash → pack, offset,
  length; 100k rows = 25 index pages, kept on disk) and read ahead through the `Pipe`;
  blobs of consecutive rows written by one op sit together in packs, so they coalesce into
  ≤ 16 MiB ranged GETs: 3 GB / 16 MiB = 179 GETs, 26 in flight at D.
- Counts: 179 GETs + 1 index read. Path ≈ 1NS + 2.4 s.
- Gate: ≥ 75% of min(op, bandwidth). **Meets** when blobs coalesce. When a batch's blobs are
  scattered over many packs each is its own 30 KB GET: the link needs 41k GET/s; S3-class
  stores cap a prefix near 5,500 GET/s (unverified for R2), so the rate stops near 165 MB/s,
  **misses** (13%). No fix inside Fieldgraph except writing blobs read together into the same
  pack; recorded as a limit of the store.
- Invariants: requirement 5.
- Today's code: `Fetch` per blob (redesign-requests.md §6e row 3).
- Target module: blobs, `Pipe`.
- Covered by test: none: new test needed: `test_blob_reads_are_coalesced_and_read_ahead`.

## 5. The speech job (S1)

Shape (redesign.md §2 S1; bench graph `benches/redesign_baseline.py`:73–125): 15 ops,
`yt_search` row → scrape (1→N) → rate → `good_videos` (`store=False` view) → download (blob A,
320 KB) → transcribe → diarize → cut (1→N, blob B 32 KB) → asr1–3, denoise (blob C 32 KB) →
mos, style, voice → prompt → phonemize; 19 tables written (outputs, 15 caches, `fg.calls`,
`blobs.lance`); user code U = 1.6 s in the bench. `videos` and `common` get rows new in the
job, so X2 applies to them. (Superseded by interfaces.md §5.3 step 2.1: their op files ride the
`Append`, so X2 no longer applies; see the notes in each case.)

### LJ026. S1 at 150 ms (C): the end waves decide the verdict
- User does: `p.run(p.table("common"))` after `yt_search` gets one row.
- Expected: `succeeded`; every column of `common` set; rerun computes nothing.
- Data moves: every hand-off in process or shm (redesign-requests.md §2); blob A PUT by the
  node (over 256 KB); blobs B, C inline in publishes; everything else inline at the end.
- Requests, step by step:
  1. submit (½CC) 75. 2. lease (½NC) 75.
  3. input row: 0 if on the node's disk (the bench wrote it, redesign-requests.md §3 N3);
     else 1 GET (the file is under 64 KB, L6) 150. step4 §7.6 counts 2 GETs; that holds only
     for a file over 64 KB.
  U = 1.6 s over shm. Beside: blob A pack PUT; publishes of A, B, C; their `blobs.lance`
  commits. Condition: blob C, published at 1.4 s, is committed at 1.4 + 0.075 + 0.15 + 0.15 =
  1.775 s; the rows' manifests start at 1.6 + 0.075 + 0.15 = 1.825 s: margin 50 ms (as
  redesign-requests.md §6d E); if missed, up to 0.375 s more.
  4. last publish (½NC) 75. 5. W1: 19 data files (1CS) 150. 6. W2: manifests, `Append` for
  `videos`/`common` (1CS) 150. 7. W2b: `Merge` of their op files (1CS) 150 (X2).
  8. W3: 3 output tags (1CS) 150 (X1). Catalog commit. 9. job_done (½CC) 75.
- Counts: messages about 10 (submit, wait, lease, 4 publishes, about 3 progress); store about
  92 (redesign-requests.md §3's 88 + 2 tables × (txn + manifest) for the `Merge`); total about
  102. Request time 102 × 150 = 15.3 s. Sequential steps 8 (warm) or 9. Path U + 900 (warm),
  U + 1,050 (1 GET), U + 1,200 (2 GETs).
- Gate: U + 1,000 (redesign.md §4, 150 ms). **Warm meets** (margin 100). **Cold misses**: by 50
  with one GET, by 200 with two. Fixes, both needed for cold: (a) one `Append` with multi-file
  fragments (X2, L11 unverified): −150; (b) tags in the manifest wave (X1): −150. With both:
  warm U + 600 (400), cold U + 750 (250). redesign-requests.md §3's U + 0.64 counts tags in
  parallel with manifests (L4 rules that out) and no `Merge` wave.
  Superseded by interfaces.md §4.5, §5.3 / redesign-requests.md §3b P4, P7, §6d E, §6g (speech
  row): fixes (a) and (b) are the design (tag JSON PUT by the coordinator with the last
  manifest; op files in the one `Append`), so the path is 6 steps, U + 600 warm, U + 750 with
  the input read from the store (allowed U + 1,200): pass. Store requests are req §6c E's 88,
  not 92.
- Invariants: requirement 13 (streams), #47, #39; S1 story.
- Today's code: 10.25 s wall for 1.6 s of user code, 173 store requests, 48 sequential
  (redesign-requests.md §2.1, §2.3).
- Target module: publish and group commit, stage driver, blobs.
- Covered by test: `tests/test_speech.py`; bench `redesign_baseline.py speech 1 150`; new
  check needed: trace shows ≤ 9 sequential steps.

### LJ027. S1 at 150/170/20 (D): the txn file written beside, against step4 §7.6
- User does: as LJ026.
- Expected: as LJ026.
- Data moves: as LJ026.
- Requests, step by step: the LJ026 steps priced at D: 75 + 75 + [0 | 170 | 340] + U + 75 +
  20 + 20 + 20 + 20 + 75. Blob C condition: committed at 1.4 + 0.075 + 0.02 + 0.02 = 1.515 s;
  rows' manifests start at 1.6 + 0.075 + 0.02 = 1.695 s: margin 180 ms.
- Counts: as LJ026. Request time: 10 × 150 + 1 × 170 + 91 × 20 = 3.49 s.
  Path U + 380 (warm), U + 550 (1 GET), U + 720 (2 GETs).
- Gate: U + 1,000 (step4 §7 row 6). **Meets**: margins 620 / 450 / 280. step4 §7.6 says
  U + 0.84 because it counts the txn PUT on the path; `Cached` already moves it beside (L3).
  Superseded by interfaces.md §5.3 step 4 / redesign-requests.md §6g (speech row): the txn
  goes with the data files (data ∥ txn), and with no `Merge` or tag wave the path is
  75 + 75 + U + 75 + 20 + 20 + 75 = U + 340 warm, U + 510 with one input GET: pass.
- Invariants, today's code, module, tests: as LJ026.

### LJ028. S1 at 0.2 ms and 20 ms (A, B): the CPU budget decides the verdict
- User does: as LJ026.
- Requests, step by step: the LJ026 steps; A = C / 750, B = C / 7.5.
- Counts: path A U + 1.2 (warm) / 1.4 (1 GET); B U + 120 / 140 ms.
- Gate (derived, 5-RTT floor): A U + 1.33, B U + 133. Network: warm **meets** (A 0.13, B 13
  ms left); 1 GET **misses** (A by 0.07, B by 7). CPU: planning 15 ops, building 19
  manifests and the catalog commit must fit in 0.13 ms (A) and 13 ms (B): A **misses**
  (§0.3); B unmeasured (step 8.7). With fixes (a)+(b) of LJ026: A 0.8 / 1.0, B 80 / 100.
  Superseded by redesign-requests.md §3b, §6g / interfaces.md §9.4: fixes (a)+(b) are the
  design, so the network path is A U + 0.8 / 1.0, B U + 80 / 100; the A and B verdict is the
  framework CPU row of req §6g (open until step 8.7).
- Invariants, today's code, module, tests: as LJ026.

### LJ029. S1 on 3 nodes (CPU ops m1, GPU m2, scorers m3), C and D
- User does: as LJ026 with workers placed: scrape/rate/download on m1; transcribe, diarize,
  cut, asr1–3 on m2; denoise, mos, style, voice, prompt, phonemize on m3.
- Expected: as LJ026; `fg.workers` shows the placement.
- Data moves: two cross-node hops on the row's path: m1 → m2 (a video row and blob A 320 KB),
  m2 → m3 (segment rows and blobs B). Cells for `common`'s fragments: inline publishes from
  each node.
- Requests, step by step: LJ026's, plus per hop: row push (½NN) + blob request to the peer
  (1NN; bytes negligible) = 1.5 NN = 225 ms. If small blobs ride the push (X5 fix): ½NN = 75.
- Counts: + 2 pushes + 2 peer fetches + 2 leases + 2 publishes. Path: C U + 900 + 450 =
  U + 1,350; D U + 380 + 450 = U + 830. With the push fix: C U + 1,050, D U + 530.
- Gate: speech gate + 2 hop gates (derived): U + 1,200 at C and D. Path: C **misses** by 150,
  D **meets** (370). Per-hop gate 100: 225 **misses** at C and D; with node↔node 20 ms at D,
  30 against 13.3, still **misses**. With the push fix: C meets (150), D meets (670), per hop
  75 meets. Blobs over a set size (GB checkpoints) stay request + stream (LJ022).
  Superseded by redesign-requests.md §3b P12, §6g (LJ029 row) / interfaces.md §3.1: with the
  corrected end block the path is C U + 1,050 (U + 750 with P12), D U + 790 (U + 490); blobs
  up to the 1 MiB push batch limit ride the push, so blob A (320 KB) rides it too and each
  hop is 75 (interfaces.md §3.1 "Blobs on edges", review-9 B1).
- Invariants: requirement 5, 13; invariants.md:15.
- Today's code: `Fetch` per blob (redesign-requests.md §6e); stop-and-wait push.
- Target module: node host (edges), blobs.
- Covered by test: none: new test needed: `test_small_blob_rides_the_edge_push`.

### LJ030. S1 on 100 nodes, 1,000 channels (steady state and the job's tail)
- User does: `yt_search` gets 1,000 rows; `p.run(common)` on 100 nodes.
- Expected: as LJ026 for every row.
- Data moves: rows spread by fragment leases; hops as LJ029 with the push fix.
- Requests, step by step: per node publishes per fragment or per 10 s; per table one commit in
  flight, each cycle takes every queued part; `blobs.lance` takes packs of 100 nodes in one
  `Append` per cycle; rows naming new blobs commit one wave after them (#47). Tail after the
  last row of the slowest node: publish, W1, W2 (`blobs.lance`), W3 (`Append`), W3b (`Merge`),
  W4 tags, job_done: C 75 + 750 + 75 = 900; D 75 + 100 + 75 = 250.
  Superseded by interfaces.md §5.3 step 2.1, §5.4, §5.5 step 4: no W3b (op files ride the
  `Append`) and no tag wave (tags with the last manifest): W1 data ∥ txns, W2 `blobs.lance`
  manifest, W3 rows' manifests ∥ tags: C 75 + 450 + 75 = 600; D 75 + 60 + 75 = 210.
- Counts: progress 100/s; publishes ≤ 100 × (19 tables / 10 s) parts; commits per table ≤ 1/CS
  per second (LJ020).
- Gate: ≥ 75% of GPU compute. **Meets by design** (no wait per batch); the tail is a constant.
  Risk: as LJ020, back-to-back manifest rewrites of `common` and `blobs.lance` as they grow.
- Invariants: requirement 12.
- Today's code: commit-log per machine, one in flight (`commit_log.rs`).
- Target module: publish and group commit.
- Covered by test: none (cluster scale): sim with 3 nodes plus a count check per cycle.

### LJ031. S1 with a stored GROUP BY view listed in the job
- User does: `p.view("speakers", "SELECT speaker, count(*) n FROM common GROUP BY speaker")`;
  `p.run(common, p.table("speakers"))`.
- Expected: `speakers` matches `common` at the job's end version (invariant #22: empty until
  its first commit, never half).
- Data moves: the view runs on `common`'s ended live log on the same node (step4 §3.3), before
  the node's last publish, so its rows ride that publish inline.
- Requests, step by step: LJ026, with the view's data file in W1 and its manifest in a wave
  after `common`'s `Merge` (a dependent part, step4 §4.3), then tags: W1, W2, W2b, W3 (view
  manifest), W4 tags.
- Counts: + 3 store requests (data, txn, manifest) + 1 tag. Path C U + 1,050 (warm); D U + 400.
- Gate: U + 1,000. C **misses** by 50; D **meets** (600). With LJ026's fixes: C U + 750 (250).
  redesign-requests.md §6d L says +2 steps; it is +1 when the view's rows exist at the last
  publish, which holds when the view runs on the node where its input ends.
  Superseded by redesign-requests.md §6d L, §6g (speech + GROUP BY row): with no `Merge` wave
  and tags in the last manifest wave the path is C U + 750, D U + 360: pass.
- Invariants: #22, #23; redesign.md rule 5.
- Today's code: set-based readers wait for `done` and read the latest version (`view.rs:639`,
  `:654`); the view stage reruns the query twice after a streaming run (`view.rs:1800–1825`).
- Target module: views (set-based), publish (dependent parts).
- Covered by test: `test_set_based_views_and_system_records_commit_through_the_logs`
  (test_partitions.py:1283) for results; new test needed: `test_group_by_view_commits_one_wave_after_its_input`.

## 6. The TTS benchmark (S4) on one 5090

### LJ032. S4: one new model, start to last score (GPU-bound)
- User does: `run_benchmark(["new-model"], voices=voices)` (tts-benchmark README:6–9) on a
  rented 5090 node; coordinator and store remote (priced at D).
- Expected: the model's takes, scores, `limits` and `ranking`; under 10 minutes.
- Data moves: `requests` rows (new model only) store → node; reference audio and the
  checkpoint weights (a blob, size Wb) store → node in parallel ranged GETs; synthesis on the
  GPU writes audio to the node's disk; scorers read it by path over shm (same node); packs
  PUT beside.
- Requests, step by step:
  1. submit (½CC) 75; planning as LJ011, 0 store requests.
  2. lease (½NC) 75.
  3. in parallel (1NS): `requests` fragment; reference audio (26 clips, coalesced); weights
     Wb / 1.25 GB/s on parallel range GETs (2 GB example: 1.6 s); env checked once per lock
     (step4 §6).
  4. model load to the GPU (unverified seconds), then GPU work G: batched synthesis
     (memory `batch-where-possible`), 2 batches queued per process (step4 §3.2), scorers warm
     (class ops stay, step4 §6); no request per batch.
  5. END of LJ033.
- Counts: messages ≈ 3 + publishes (audio packs: 260 takes × about 400 KB ≈ 2 packs) +
  ⌈D⌉ progress; store: reads ≈ 3 + 128 weight ranges, pack PUTs ≈ 12, commits ≈ 7 tables × 3 +
  dependent waves, tags. Framework path ≈ 150 + 170 + 1,600 (weights) + 270 ≈ 2.2 s + model
  load + G.
- Gate: < 10 min, GPU-bound (step4 §7 row 7). **Meets if** G + model load ≤ about 597 s and the
  GPU stays ≥ 75% busy. G is unverified: takes per model ≈ 7,004 / 27 ≈ 260
  (tts-benchmark README:123; the notes also say 17–18k takes in all) at an unmeasured audio
  length; at 100× real time (memory `benchmark-run-speed`) 600 s covers 60,000 s of audio.
  Settled by step 8.7's run on one rented 5090. The framework's share (≈ 2–3 s) is under 1%.
- Invariants: memory `benchmark-run-speed`, `batch-where-possible`, `gpu-rental-criteria`;
  redesign.md rule 7 (fractional `gpu=` keeps scorers beside the generator).
- Today's code: 3 h for beetle-256k: 8-min cache re-probe × 3, 2 processes at 22% GPU, OOM
  with 5 (memory `benchmark-run-speed`).
- Target module: workers (2 batches, warm processes), coordinator coverage.
- Covered by test: none (GPU): step 8.7 run, `--label fieldgraph-step4-tts`.

### LJ033. S4: the job's end with dependent waves (`limits`, `ranking`)
- User does: the same job's end: `takes` (rows new in the job, `scores` column),
  `limits = calibrate(calib, takes.scores)` (N→M, yields with cursors), `ranking` (stored
  set-based view over `takes` and `limits`).
- Expected: `limits` and `ranking` name only committed rows (#6); `FOR VERSION AS OF` the job
  shows all of them.
- Data moves: all inline or node-written before the last publish; the coordinator fills the
  cursor version of inline yields (step4 §4.3), no extra round trip.
- Requests, step by step: publish (½NC); W1 all data files (1CS); W2 `takes` `Append`, caches,
  `fg.calls` (1CS); W2b `takes` `Merge` of `scores` (1CS, X2); W3 `limits` manifest after
  W2b, since its rows derive from `scores` (#6) (1CS); W4 `ranking` manifest (1CS); W5 tags
  (1CS); job_done (½CC).
- Counts: path A 1.4, B 140, C 1,050, D 270 ms.
- Gate: inside S4's 10 minutes, so **meets**; against a boot-done-shaped derived gate (807 at
  D) it also meets. With X1/X2 fixes: 4 waves.
  Superseded by interfaces.md §5.3 step 2.1, §5.4 / redesign-requests.md §6d J, L: W2b and W5
  go (`scores` files ride the `takes` `Append`; tags ride the last manifest), but each
  dependent level (`limits` after `takes`, `ranking` after `limits`) is txn then manifest
  once its inputs commit, so "4 waves" does not hold; the path is at most the old C 1,050 /
  D 270.
- Invariants: #4 (call reads exact rows), #6, #22.
- Today's code: serial yield-table commits (memory `cell-storage-decision`).
- Target module: publish (ordered parts).
- Covered by test: none: new test needed: `test_dependent_parts_commit_one_wave_after_their_inputs`.

## 7. Adding a dataset (S2)

### LJ034. S2: one more dataset joins `common` (one new writer, 2 nodes)
- User does: `names = ["xyz", "abc", "n"]`; the loop of redesign.md §2 S2; `p.run(hf_xyz,
  hf_abc, hf_n, common)`; `common`'s column ops (the shared pipeline) run on m2's GPU.
- Expected: `hf_xyz`, `hf_abc` not run (their source calls are covered); `hf_n` downloads;
  `common` gains `n`'s rows with `_source = "hf_n"`; earlier rows stay cached.
- Data moves: `hf_download` (1→N) and the writer arm `to_common` on m1 in process (sql.md
  "an input produced in the job ... streams"); m1 → m2 push for the column ops; new writer's
  rank and reserved `_pos` range in the planning transaction (catalog, local).
- Requests, step by step:
  1. submit (½CC). 2. leases to m1, m2 (½NC).
  3. first `hf_n` row (external HTTP: user time); `to_common` in process; push m1 → m2
     (½NN); column op on m2.
  4. END3: both nodes' last publishes (½NC; the coordinator waits for both), W1 data ∥ txns,
     W2 manifests (`hf_n` and `common` `Append`s, op files inside) ∥ tags, job_done.
- Counts: messages ≈ 10 (2 + 2 leases + 2 publishes + 2 pushes + progress); store ≈ 17
  (`hf_n` 3, `common` 3, 2 caches × 3, `fg.calls` 3, 2 tags). Path (+ user and op time):
  A 0.9, B 90, C 675, D 415.
- Gate (derived: boot done + one hop): 1.83 / 186 / 1,400 / 907. **Meets**: margins 0.93 /
  96 / 725 / 492. (Corrected 2026-11-25: no `Merge` wave or tag wave, interfaces.md §5.3
  step 2.1, §5.5 step 4.)
- Invariants: S2 story; api-rework-approved (sources run only when listed); #30 (writers keep
  ranks).
- Today's code: per-writer view stage (`compute_sources`, sql.md "Writers that copy tables");
  10 s source fan-out (redesign.md §5 C).
- Target module: coordinator planning (writers), stage driver.
- Covered by test: `benches/writers.py`; new test needed: `test_adding_a_writer_runs_only_its_source`.

### LJ035. S2: two new datasets on two nodes write `common` at once
- User does: first run of `hf_x` (m1) and `hf_y` (m2), each with its `to_common` writer.
- Expected: both writers' rows in `common`, in writer order by `_pos`; one version per
  commit cycle holding both.
- Data moves: each node runs its writer where its input is (no node → node data,
  redesign-requests.md §4 S2); each publishes its own fragments.
- Requests, step by step: START; both nodes compute; both last publishes (½NC, in parallel);
  one `Append` for `common` takes both nodes' parts, op files inside (step4 §4.2,
  interfaces.md §5.3 step 2.1); W1 data ∥ txns, W2 manifests ∥ tags; job_done.
- Counts: messages 2 + 2 leases + 2 publishes + progress; store per cycle `common` 3 + caches
  + `fg.calls`. Path A 0.8, B 80, C 600, D 340 (+ user time).
- Gate: boot done 1.7 / 173 / 1,300 / 807: **meets**, margins 0.9 / 93 / 700 / 467.
  (Corrected 2026-11-25: no `Merge` wave or tag wave; redesign-requests.md §6g lists LJ035
  at 750 / 510 with the user's input read.)
- Invariants: #31 (no two writers of one column without `RecipeConflict`), #33.
- Today's code: two commits of one table in flight conflict and retry: R8, 9 requests,
  0.9 s at 150 ms (redesign-requests.md §2.1).
- Target module: publish and group commit.
- Covered by test: none: new test needed (step4 §8.1 use case):
  `test_two_nodes_appending_one_table_make_one_commit_per_cycle`.

## 8. Recompute part, or reuse (S6)

### LJ036. S6: `refresh={score: pl}` with `keep=[score]`
- User does: `pl = p.view("pl", "SELECT _id FROM takes WHERE lang = 'pl'", store=False)`;
  `p.run(takes, keep=[score], refresh={score: pl})`.
- Expected: Polish rows' `scores` recomputed; other rows kept; replaced keys tombstoned in
  `cache:score` (redesign.md rule 8).
- Data moves: the slice is evaluated at job start on the node (planning reads no rows,
  redesign.md rule 7): `takes.lang` read (zone maps, then pages); Polish rows' audio by path or
  store; old `scores` of the touched fragments read for rows not refreshed (step4 §5
  `merged_with_old`).
- Requests, step by step:
  1. submit (½CC). 2. lease with the slice SQL (½NC).
  3. `takes.lang` read (1NS). 4. audio of the slice's rows ∥ old `scores` column (1NS). GPU.
  5. publish (½NC). 6. W1: `takes` `scores` files (`DataReplacement`) ∥ new `cache:score`
     entries ∥ tombstones ∥ `fg.calls` (1CS). 7. W2: manifests (1CS).
  8. W2b: only if tombstones are a `Delete` and not appended rows: a second kind on
     `cache:score` (1CS). The representation is open in redesign.md rule 8 (unverified).
  9. W3 tags (1CS). 10. job_done (½CC).
- Counts: messages 5; store ≈ 2 + 3 tables × 3 + tags. Path (+ G): A 1.6 / 1.4, B 160 / 140,
  C 1,200 / 1,050, D 720 / 700 (Delete / appended tombstones).
- Gate (derived: 4 reads' RTT + 3 commit RTT + ½): 2.0 / 200 / 1,500 / 1,033. **Meets**:
  margins C 300 / 450, D 313 / 333, B 40 / 60, A 0.4 / 0.6.
  Superseded by interfaces.md §4.3 (cache deletes), §5.3 steps 2 and 4: replaced cache keys
  are a `Delete` part resolved by the coordinator (no tombstone rows), a second transaction on
  `cache:score` (txn, then manifest), and the tags ride its manifest instead of W3. The
  path is the Delete column: C 1,200, D 720; the appended-tombstones column is gone.
- Invariants: redesign.md rule 8; memory `keep-approved`.
- Today's code: `refresh=[op]` recomputes whole (pyi `run` docstring); slices are new
  (redesign.md §6 item 1).
- Target module: coordinator (slices), stage driver, op cache (tombstones).
- Covered by test: none: new test needed: `test_refresh_slice_recomputes_only_its_rows`.

### LJ037. S6: `refresh={synthesize: bad}` (a chain with new blobs)
- User does: `bad = p.view("bad", "SELECT _id FROM takes WHERE wer > 0.5", store=False)`;
  `p.run(takes, refresh={synthesize: bad})`.
- Expected: bad takes resynthesized; their `scores` (and `wer`) recomputed in the same job;
  other rows untouched.
- Data moves: slice read as LJ036; new audio blobs (packs PUT beside); scorers read the new
  audio by path over shm.
- Requests, step by step: LJ036 steps 1–5; then W1 data files and pack rows (1CS); W2
  `blobs.lance` manifest (1CS, #47); W3 `takes` `DataReplacement` for `audio` ∥ caches (1CS);
  W3b a second `DataReplacement` for `scores` if one transaction cannot carry two field sets
  (lance-table operation.rs:114–127 says "same field set"; unverified for two groups) (1CS);
  W4 tags (1CS); job_done.
- Counts: path (+ G): C 1,200 / 1,350; D 720 / 740; A 1.6 / 1.8; B 160 / 180.
- Gate (derived as LJ036): **meets**: C 300 / 150, D 313 / 293, A 0.4 / 0.2, B 40 / 20.
  Superseded by interfaces.md §5.3 step 2.4, §5.4: one `DataReplacement` per field set is the
  design, so W3b always runs; it is txn then manifest, and the tags ride its manifest instead
  of W4. The path is the second column: C 1,350, D 740.
- Invariants: #47; redesign.md rule 8 ("plus the cells that read them").
- Today's code: as LJ036.
- Target module: as LJ036, blobs.
- Covered by test: none: new test needed: `test_refresh_slice_of_a_blob_op_recomputes_its_readers`.

### LJ038. S6: `p.run(one)` then `p.run(takes)`: hits reuse computed values
- User does: the last four lines of redesign.md §2 S6.
- Expected: in the second run, `v1`'s takes are hits (no GPU work), the rest compute.
- Data moves: hit values read from `cache:synthesize` (a `take` of the entry rows) and written
  into `takes`' new fragments; misses go to the GPU at once.
- Requests, step by step: START; input read (1NS); probe (pages on disk: an 18k-entry cache is
  5 pages); hits: value `take` (1NS), beside the misses; GPU for misses; END3 (`takes` rows
  are new: one `Append` with the `audio` and `scores` files, interfaces.md §5.3 step 2.1).
- Counts: + 1 take request per batch of hits. All-hit path: C 450 + 450 = 900; D 490 +
  190 = 680. (Corrected 2026-11-25 from END4's 750 / 230.)
- Gate (derived, 1,000-row done shape: 150+150+150+150 + 450 + 75 = 1,125 → 1,500 at C; D
  775 → 1,033): **meets**, margins C 600, D 353. With misses the GPU time dominates and hits
  never delay them.
- Invariants: redesign.md rule 1 (one key, one value), rule 8.
- Today's code: hits read through `OpCache::lookup` (`crates/store/src/cache/store.rs:111–130`).
- Target module: op cache, stage driver.
- Covered by test: `test_rerun_is_a_hit_and_a_new_row_is_a_new_call` (test_streaming.py:244).

## 9. Cancel, node loss, coordinator restart

### LJ039. Cancel a running job (1 node)
- User does: `job.cancel()`.
- Expected: the cancel is durable at once (cancel flag in `jobs.json`); status shows
  `running` until the job ends `cancelled` (interfaces.md §4.7, §5.7: no `cancelling`
  status); finished rows committed; the next run computes only the rest (#38).
- Data moves: the node's final publish (inline parts of finished rows).
- Requests, step by step:
  1. cancel (½CC); cancel flag appended to `jobs.json` (local).
  2. `Cancel` push (½NC) (`calls.rs:417`); the node stops dispatch; in-flight batches are not
     waited for (their rows recompute next run; step4 §4.5 says only "stop dispatch and send
     their final publish": that in-flight results are dropped is my reading, unverified).
  3. final publish (½NC). 4. W1 data ∥ txns (1CS). 5. W2 manifests ∥ tags (1CS).
  6. reply (½CC).
- Counts: messages 3 + store X × 2 (no txn file, interfaces.md §5.3) + T_out tags. Path A
  0.8, B 80, C 600, D 340.
  redesign-requests.md §4 gives 0.45 s; its §6d Q steps sum to 0.60 s (X9). (Corrected
  2026-11-25: no tag wave, interfaces.md §5.5 step 4; was 0.75 s.)
- Gate: none in §4 or §7. No step can be removed (a durable cancel needs the commit), so the
  derived floor is the path itself: gate = path / 0.75: **meets** with 25% for CPU.
- Invariants: #38; redesign.md rule 12.
- Today's code: cancel flag polled every 200 ms (`runtime.rs:236–242`); cancel only in
  process mode (redesign.md §5 H).
- Target module: coordinator jobs, node host.
- Covered by test: `test_cancel_takes_effect_while_failed_rows_wait_for_their_retries`
  (test_jobs.py:654).

### LJ040. Cancel a job running on 100 nodes
- User does: `job.cancel()` on a 100-node job.
- Expected: as LJ039; one version per output table holds every node's finished rows.
- Data moves: 100 final publishes, each up to 256 KB inline.
- Requests, step by step: LJ039 with the `Cancel` pushed to 100 nodes in one ½ step; the
  coordinator waits for 100 final publishes; one transaction per kind per table. A node that
  does not answer is fenced after a deadline (redesign.md rule 12; value unverified).
- Counts: messages 1 + 100 + 100; store X × 2 (no txn file) + tags. Inbound 100 × 256 KB = 25.6 MB: 20 ms
  at 10 Gbit. Path as LJ039 plus the slowest node.
- Gate: as LJ039 (derived). **Meets** with warm connections. X6: progress goes once a second,
  longer than the RTO, so each node↔coordinator connection is "idle" when the final publish
  goes; a 256 KB publish pays ⌈log2(256 / 14.6 + 1)⌉ − 1 = 4 extra RTT: +600 at C, so 1,350
  against 1,000, **misses**. Fix: send inline parts in earlier publishes (as blob packs are)
  so the final one stays under about 14 KB; or keep a node→coordinator stream busy.
  Superseded by interfaces.md §5.7, §8 Q18, §9.4 / redesign-requests.md §6g (LJ040 row): the
  final publish goes in path chunks (½ NC after idle); with the coordinator's CS data PUTs
  (+4) and manifest (+2 to +4) priced, the path is 600 warm and C 1,500-1,800 / D 460-500
  after idle; D passes 560; C after idle **misses** 1,050 by 1.43-1.71× and is recorded
  (A and B likewise), a limit with no fix inside the rules (≤ 14,480 B slices still give
  9 round trips, C 1,350, interfaces.md §8 Q18); the fence deadline is 30 s; keep-warm traffic is ruled out (risks-network).
- Invariants: #38; memory `plan-ahead-for-scale`.
- Today's code: as LJ039.
- Target module: coordinator jobs, publish.
- Covered by test: none (scale): sim with 3 nodes plus the message-size check.

### LJ041. A node is lost mid-job (3 nodes, per-row op)
- User does: nothing; m2 dies while it holds a fragment set.
- Expected: `succeeded`; no committed cell computed again (`fg.calls.rows_cached`); readers on
  other nodes keep running (step4 §4.5).
- Data moves: m2's uncovered fragments read again by a live node.
- Requests, step by step:
  1. detection: immediate on a closed connection; for a silent machine loss it depends on a
     heartbeat or keepalive whose interval I did not find in the code (unverified).
  2. `FG_REJOIN_GRACE_MS`, default 10,000 ms (`crates/coordinator/src/server.rs:321–329`).
  3. re-lease to a live node, new generation (½NC); m2's old publishes refused
     (`check_generation`, `server/leases.rs:706–724`).
  4. reads of those fragments (1NS, or 2 over 64 KB); recompute rows not committed.
- Counts: + 1 lease + 1–2 GETs per fragment. Added path: C 10 s + 75 + 150–300; D 10 s + 75 +
  170–340 (+ detection + recompute of at most one commit interval of work).
- Gate: none in §4. The 10 s grace is a chosen constant that dominates; the network part is
  1.5–2.5 RTT.
- Invariants: requirement 8; #34, #42.
- Today's code: a lost home node fails the job (`crates/coordinator/src/server/nodes.rs:280–286`);
  partition leases requeue (`nodes.rs:233–243`).
- Target module: coordinator (node loss), stage driver (inbox dedupe, `split.rs:134–138`).
- Covered by test: `test_a_lease_node_lost_while_tailing_a_source_leaves_no_gaps`
  (test_partitions.py:597); step4 §8.1 use case.

### LJ042. A node feeding a `resume=` trainer is lost (S3 with resume)
- User does: S3 with a `resume=` trainer on m2 reading rows from m1; m1 dies.
- Expected: the trainer rewinds to its last committed yield and replays; `FOR VERSION AS OF
  '<call>'` returns exactly the rows read (#4).
- Data moves: m1's fragments re-read by a live node; rows re-pushed; the trainer restores its
  `resume=` value (a checkpoint blob, 2 GB example) from a peer or the store.
- Requests, step by step: LJ041 steps 1–4; push to m2 (½NN); m2 rewinds (`call.rs:332–394`)
  and loads the checkpoint (1NN + 1.6 s, X6 caveat of LJ022).
- Counts: path C ≈ 10 + 0.075 + 0.3 + 0.075 + 0.15 + 1.6 ≈ 12.2 s + training since the last
  committed yield (≤ one commit interval, 10 s).
- Gate: none. The lost work is bounded by the commit interval (step4 §4.3: committed yields
  name only committed inputs).
- Invariants: #4, #14, #20.
- Today's code: rewind exists (`call.rs:332–394`).
- Target module: publish (ordered parts), stage driver.
- Covered by test: `test_a_restarted_trainer_keeps_only_its_last_attempts_yields`
  (test_streaming.py:120); step4 §8.3 use case.

### LJ043. The coordinator restarts mid-job
- User does: nothing (`fg update`, or a crash).
- Expected: jobs continue; no publish committed twice (#34).
- Data moves: rows keep moving node to node and node to worker; only commits pause.
- Requests, step by step:
  1. process start (R, unverified) and `jobs.json` (local) (`server.rs:400–420`).
  2. per table: resolve the head (1–2 CS: listing, or version hint) and GET its manifest (1CS);
     recent transaction properties are inline in it (L3); all tables in parallel, 64 in flight.
     The GET refills `Cached`, so the next tag's HEAD is free (L5).
  3. nodes reconnect: TCP + TLS 1.3 (2 NC RTT) plus their retry delay (unverified).
  4. nodes resend unacknowledged publishes (½NC); committed seqs acknowledged, others
     committed (2 CS).
- Counts: per table 2–3 CS; 100 tables = 200–300 requests in 4–5 waves. Added path: C R +
  (450 + 300 + 75 + 300) ≈ R + 1.1 s (+ 600 for 100 tables); D R + 60 + 300 + 75 + 40 ≈ R +
  0.48 s.
  Superseded by interfaces.md §5.6 (coordinator restart), §4.5: per table written by a running
  job the coordinator reads only the versions after the catalog's last `table_versions` row
  (one LIST, then one GET per newer transaction, usually 0–1 versions; risks-lance R11), and
  tags are PUT without a HEAD, so step 2's "next tag's HEAD is free" no longer matters.
- Gate: none in §4; the nodes buffer publishes within the disk budget (step4 §4.5).
- Invariants: #34, #36.
- Today's code: rejoin window (`server.rs:400–422`).
- Target module: coordinator (restart), publish.
- Covered by test: `test_a_partitioned_job_is_leased_again_after_a_coordinator_restart`
  (test_partitions.py:227).

## 10. Follow jobs

### LJ044. A `follow=True` job reacts to an outside edit
- User does: `job = p.run(reviewed.ok, follow=True)` with `reviewed["ok"] = check(edits.text)`;
  another client calls `edits.append([row])`.
- Expected: `ok` computed for the new row; visible in `p.sql` and to other jobs after its
  commit.
- Data moves: edit rows client → coordinator inline (LJ012); the coordinator pushes "edits is
  at W" to the nodes reading `edits`, with the new rows inline when under 256 KB (else the
  node reads them, 1NS).
- Requests, step by step:
  1–4. the edit, LJ012 (½CC, 1CS, 1CS, ½CC reply ∥ step 5).
  5. notice with the rows, coordinator → node (½NC) (step4 §3.3). op.
  6. publish: only when a fragment closes, an ordered part is ready, the stream ends, or the
     oldest unpublished row reaches `commit_interval` = 10 s (step4 §4.1). A single edit
     waits up to 10 s.
  7. W1, W2 (2CS). No job tag per cycle.
- Counts: edit 4 requests; notice 1; then publish 1 + 2 tables × 3. Edit → computed:
  A 0.6, B 60, C 450, D 190 (+ op; + 1NS when not inline). Edit → visible: + up to 10 s +
  ½NC + 2CS.
- Gate: none in §4. Derived floor edit → durable output: ½CC + 2CS + ½NC + op + ½NC + 2CS =
  C 825 → 1,100; D 305 → 407. **Misses** by up to about 9.7 s because of the interval. Fix:
  also publish when a stage's input queue is empty (an idle flush), still one commit per table
  in flight; then C 825 (margin 275), D 305 (102). step4 §4.1's "a reader outside the job
  needs it sooner" does not say how the node learns of that reader, so it does not cover this.
  Superseded by redesign-requests.md §3b P13, §6g / interfaces.md §2.6 (`Trigger::Idle`): the
  idle flush is the design; notices carry new rows inline only up to 14 KB (interfaces.md §2.2
  `Committed`, §9.3 rule 1), not 256 KB; edit → durable C 825, D 305: pass.
- Invariants: #18 (follow readers never skip or hang); requirement 32 (human in the loop);
  memory `performance-target-80pct` ("boot almost instant").
- Today's code: `follow_edits` polls every 200 ms (`table.rs:1055–1124`); settle by flush and
  `latest_version` (`table.rs:1131–1162`); node commits every 10 s.
- Target module: coordinator (notices), publish (idle flush), stage driver.
- Covered by test: none: new test needed: `test_follow_job_publishes_an_edit_without_waiting_the_interval`.

### LJ045. A followed set-based view over an edited table
- User does: LJ044 plus `p.view("summary", "SELECT ok, count(*) n FROM reviewed GROUP BY
  ok")` in the same follow job.
- Expected: `summary` recomputed at each settled version; invariant #23 (settles only where
  every edit's cells are computed).
- Data moves: settled(W) markers on the edges (step4 §3.3); the view runs in memory on the
  node; its output is a dependent part.
- Requests, step by step: LJ044, then the view runs after the marker; its data in W1, its
  manifest one wave after `reviewed`'s (1CS).
- Counts: + 3 store requests. Edit → `summary` durable: C 975, D 325 with the idle flush;
  up to 10 s more without it.
- Gate: derived C 975 → 1,300; D 325 → 433. **Misses** without the idle flush; **meets** with it
  (C 325, D 108 left).
- Invariants: #23, #24.
- Today's code: `ViewStage::run_followed` waits for each table to settle (sql.md "Followed
  views"); 200 ms poll.
- Target module: views, stage driver.
- Covered by test: none: new test needed (step4 §8.4 use case).

## 11. Actors

### LJ046. Actor call without `resume=` (warm actor)
- User does: `chat = p.actor("chat", Chat)`; `chat.reply("hi").result()` after earlier calls.
- Expected: the reply; the call and reply logged as rows of `chat`.
- Data moves: client → node over the data connection; reply back; log rows published beside.
- Requests, step by step: 1. call (½CN) (`client.rs:809`, `node/actors.rs:75`). op.
  2. reply (½CN).
- Counts: 1 request; beside: per cycle 6 store requests (call log 3, `fg.calls` 3). Path A 0.2,
  B 20, C 150, D 150 (+ op).
- Gate: none in §4; the derived floor is one CN RTT, so the gate is 1.33 × path: **meets** with
  25% for CPU (C 50 ms).
- Invariants: requirement 27 (agents); #21 does not apply (no `resume=`).
- Today's code: `flush_behind` (`actor.rs:538–556`) becomes the next publish.
- Target module: node host (actors).
- Covered by test: `test_calls_run_in_order_one_at_a_time` (test_actors.py:266).

### LJ047. Actor call with `resume=`
- User does: as LJ046 on a class whose method returns a `resume=` value.
- Expected: the `Future` resolves only after the call-log row and the resume value are
  committed (#21).
- Data moves: log row and resume value inline in a publish (a big value is PUT by the node
  first).
- Requests, step by step: 1. call (½CN). op. 2. publish (½NC). 3. W1 data (1CS). 4. W2
  manifest (1CS). 5. ack (½NC). 6. reply (½CN).
- Counts: 2 messages + publish/ack + 3 store (+3 `fg.calls` in the same wave). Path A 0.8,
  B 80, C 600, D 340 (+ op). redesign-requests.md §6d N gives 0.45 s; its steps sum to 0.60 s
  (X9). A 2 GB resume value adds its multipart PUT: 2NS + 1.6 s.
- Gate: none in §4. Each step is required (durable before the reply; the coordinator is the
  only committer), so gate = path / 0.75: **meets** (C 200, D 113 left for CPU).
- Invariants: #21.
- Today's code: flush before `answer` (`actor.rs:761–778`).
- Target module: node host (actors), publish.
- Covered by test: `test_a_rerun_past_the_log_catches_up_from_the_last_resume_value`
  (test_actors.py:360); step4 §8.3 use case.

### LJ048. Actor first call (cold)
- User does: `chat = p.actor("chat", Chat)` (starts nothing); first `chat.reply("hi")`.
- Expected: the actor starts on a node; if the call is already in the log (a rerun script),
  the logged reply comes back without starting a worker.
- Data moves: as LJ046 after the start.
- Requests, step by step (today's route, `client.rs:603–627`):
  1. start, client → coordinator (½CC). 2. call-log lookup by call hash (1CS; the log's index
     page; 0 if the coordinator holds the log's recent rows).
  3. lease to the chosen node (½NC) ∥ data ticket back to the client (½CC)
     (`TICKET_TTL`, `server.rs:319`).
  4. TCP + TLS 1.3 client → node (2CN). Worker start W overlaps 3–4.
  5. call (½CN). op. 6. reply (½CN).
- Counts: path C 75 + 150 + 75 + 300 + 75 + 75 = 750 + max(0, W − 375) + op; D 75 + 20 + 75 +
  300 + 75 + 75 = 620.
- Gate (derived floor: ½CC + 1CS + ½NC + ½CN = C 375 → 500; D 245 → 327): **misses** by 250
  (C) and 293 (D), from the connection setup on the path. Fix: the first call rides the start
  request and the lease through the coordinator (relay, LJ050) while the direct connection
  opens beside: C 75 + 150 + 75 + 75 + 75 = 450 (**meets**, 50 left), D 320 (7 left) with a
  warm worker. A logged reply: ½CC + 1CS + ½CC = C 300, no worker.
  Superseded by redesign-requests.md §3b P14, §6g (LJ048 row): the relayed first call is the
  design: C 450, D 320 against the allowed 600 / 400: pass.
- Invariants: requirement 27; pyi `actor` ("starts nothing: the first call starts it").
- Today's code: as above.
- Target module: coordinator (actors), client apps.
- Covered by test: `test_a_rerun_with_the_same_calls_is_all_hits` (test_actors.py:347).

### LJ049. 1,000 actor calls sent without waiting
- User does: `futs = [chat.step(i) for i in range(1000)]`; `[f.result() for f in futs]`; op
  1 ms per call.
- Expected: replies in order.
- Data moves: as LJ046 per call.
- Requests, step by step: calls stream; the handle blocks while 64 calls are unanswered
  (test_actors.py:311 `test_at_most_64_unanswered_calls`); each call is answered after ½CN +
  op + ½CN.
- Counts: 1,000 requests. Rate = min(1 / op, 64 / RTT): C and D 427 calls/s, B 3,200/s,
  A 320,000/s. With `resume=`, each call holds its slot for the LJ047 path (600 ms at C):
  64 / 0.6 = 107 calls/s.
- Gate: ≥ 75% of the op's rate (1,000/s). **Misses** at C and D (43%, and 11% with `resume=`);
  meets at A and B. Fix: the bound comes from the `Pipe` window, ≥ 2 × rate × RTT (300 calls at
  C; 1,000 calls of 600 ms with `resume=` need 1,200), not a fixed 64. The pyi names only "a
  bounded queue", so the number is internal.
  Superseded by redesign-requests.md §3b P15, §6g (LJ049 row): the `Pipe` window bound is the
  design; 1,000/s (op-bound) with and without `resume=`: pass.
- Invariants: redesign.md rule 10; §6e.
- Today's code: fixed bound of 64 (test above).
- Target module: client apps (actor handle), `Pipe`.
- Covered by test: `test_at_most_64_unanswered_calls` (changes); new test needed:
  `test_actor_call_rate_at_150ms_is_75_percent_of_0_2ms`.

### LJ050. Actor call through the coordinator's relay
- User does: as LJ046 from a client that cannot reach the node (AGENTS.md Architecture: the
  coordinator relays the data connection, TLS end to end).
- Expected: as LJ046.
- Data moves: client → coordinator → node, bytes passed on unread.
- Requests, step by step: ½CC, ½NC, op, ½NC, ½CC.
- Counts: path A 0.4, B 40, C 300, D 300 (+ op).
- Gate: derived floor on this route is the path: **meets** with 25% for CPU.
- Invariants: requirement 29 (hosted training through one coordinator).
- Today's code: the relay (AGENTS.md "Architecture", coordinator bullet).
- Target module: coordinator (relay), transport.
- Covered by test: `tests/test_transport.py` (relay); new test needed for the count.

## 12. Edits

### LJ051. `t.update(row_id, ...)` on a 1M-row editable table
- User does: `t.update("r7", x=2)`.
- Expected: the row changes; downstream cells of the row carry over (#32).
- Data moves: inline to the coordinator.
- Requests, step by step:
  1. update (½CC). 2. `_id` lookup in `__fg_id_idx` (1CS; 0 when the page is on the
     coordinator's disk). 3. read the old row's cells to carry them (1CS).
  4. new row data file ∥ deletion file (1CS). 5. manifest (1CS). 6. reply (½CC).
- Counts: 1 message + 4–5 store requests (+ txn beside). Path A 1.0 / 0.8, B 100 / 80, C 750 /
  600, D 230 / 210 (cold / warm id page).
- Gate: derived; each step is required by Lance's row addresses (no delete by `_id` without
  finding it), so gate = path / 0.75: **meets** with 25% for CPU.
  Superseded by interfaces.md §4.2, §9.2 / redesign-requests.md §6g: an update is a Lance
  `Update` (deletion file ∥ data file ∥ txn, then manifest; 4 store requests, 3 round trips),
  + 1 CS when a partial update reads the row's other columns or the `_id` page is cold:
  C 450–600, D 190–210. The request cap for updates is interfaces.md §8 Q17.
- Invariants: #7, #32, #33.
- Today's code: client → node → `existing_rows` (`write.rs:149`) → coordinator.
- Target module: coordinator (edits).
- Covered by test: none: new test needed: `test_update_is_one_message_and_three_store_steps`.

### LJ052. `t.delete(row_id)` on a 1B-row editable table
- User does: `t.delete("r7")`.
- Expected: the row is gone in the new version; older versions keep it.
- Data moves: a deletion file for one fragment; the whole manifest rewritten.
- Requests, step by step: 1. delete (½CC). 2. `_id` page (1CS; the 1B id index's page lookup on
  the coordinator's disk). 3. the fragment's existing deletion file (1CS, if it has one).
  4. new deletion file (1CS). 5. manifest of about 15k fragments (1CS). 6. reply (½CC).
- Counts: 1 message + 4 store + txn. Path A 1.0, B 100, C 750, D 230.
- Gate: as LJ051, **meets** while the coordinator→store connection is warm. X6: a 5 MB manifest
  (unverified size) on an idle connection: +8 CS: C 1,950 (**misses**), D 390 against 307
  (**misses** by 83).
  Superseded by interfaces.md §9.3 rule 2, §9.4 / redesign-requests.md §6g (LJ052 row): the
  1B-row table has ≤ 485 fragments at rest and a manifest ≤ 448,880 B (≤ 4 extra CS after
  idle, not 8; interfaces.md §4.2 "Manifest bound");
  C 750 warm, 1,200 after idle; D 230, 290 after idle; allowed 1,200 / 380: pass.
- Invariants: #9 (plain Lance readers), redesign.md §4 (1B rows).
- Today's code: client → node → coordinator (as LJ012).
- Target module: coordinator (edits).
- Covered by test: none: new test needed with a many-fragment table (step 8.7 size).

## 13. `p.sql` and `fg.*` tables

### LJ053. `p.sql("SELECT * FROM fg.jobs ORDER BY started DESC LIMIT 5")` (catalog only)
- User does: the query in a Python session that already has its coordinator connection.
- Expected: the last five jobs; no node involved.
- Data moves: catalog rows coordinator → client.
- Requests, step by step: the client sees only catalog tables (`CATALOG_TABLES` =
  jobs, ops, recipes, tables, versions, workers, `crates/coordinator/src/catalog_tables.rs:13`)
  and sends the query to the coordinator (`client.rs:244–249`, `catalog_only`): 1CC.
- Counts: 1 request. Path A 0.2, B 20, C 150, D 150.
- Gate: rerun-shaped (one RTT floor): 0.53 / 53 / 400 / 227 (D derived). **Meets**: margins
  0.33 / 33 / 250 / 77.
- Invariants: docs/features/sql.md (system tables).
- Today's code: as above.
- Target module: coordinator (catalog), client apps.
- Covered by test: `tests/test_sql.py` (system tables); new check: one request per catalog query.

### LJ054. `p.sql` over a project table or `fg.calls` (first query and later ones)
- User does: `p.sql("SELECT model, avg(wer) FROM takes GROUP BY model")` on a 20k-row table.
- Expected: the result at the latest committed version.
- Data moves: the query runs on a node near the store; the result streams node → client.
- Requests, step by step (later queries, the client's node connection open):
  1. query (½CN). 2. the node's view of the head: pushed by the coordinator at each commit
     (step4 §4.2), so 0; else 1NC. 3. column pages (1NS; the table is under 64 KB per column
     file, so 1 GET each, in parallel, L6). 4. result (½CN).
  First query in a session: + ticket from the coordinator (1CC) + TCP + TLS 1.3 to the node
  (2CN) = + 450 at C and D.
- Counts: 2 messages + 1–2 store waves. Path: head pushed C 300, D 320; head fetched C 450,
  D 470; today's open (Lance resolves the head: listing or hint, then manifest GET, then the
  read) C 600, D 660.
- Gate: rerun-shaped: C 400, D 427 (derived). Pushed head **meets** (100, 107). Fetched head
  **misses** (50, 43). Today's open **misses** (200, 233). Fix: the coordinator pushes the
  manifest (or the new fragments' entries) to the nodes with each commit notice, so a read
  needs no head lookup. First query: 750 / 770, a one-off per session (no gate).
  Superseded by redesign-requests.md §3b P16, §6g (LJ054 row): the pushed head is the design
  (new fragments' entries, never the whole manifest): C 300, D 320; allowed 600 / 600: pass.
- Invariants: requirement 26 (`p.sql` any time); #9.
- Today's code: `checkout_latest` per query (redesign-requests.md §2.1).
- Target module: SQL (node), coordinator (commit notices).
- Covered by test: none: new test needed: `test_sql_after_a_commit_reads_no_manifest_from_the_store`.

### LJ055. Point lookup by `_id` on a 1B-row table
- User does: `p.sql("SELECT * FROM big WHERE _id = 'r123456789'")`.
- Expected: one row.
- Data moves: `__fg_id_idx` page lookup (on the node's disk: about 244k entries × 16 B ≈ 4 MB,
  size unverified) then one page, then the row's columns.
- Requests, step by step: ½CN; index page (1NS; 0 if on disk); row columns via `take`
  (1NS: the fragment's column file tail is cached by the node after the first read, else +1NS);
  ½CN.
- Counts: 2 messages + 1–3 GETs. Path: C 450 (page cold, tail warm) / 300 (page warm) / 600
  (all cold); D 490 / 320 / 660.
- Gate: derived floor ½CN + 1NS (the row's bytes) + ½CN = C 300 → 400; D 320 → 427.
  Page warm **meets** (C 100, D 107). Page cold **misses** (C 50, D 63); all cold misses by 200 /
  233. Fix: the index's page-lookup file and its hot pages on the node's disk (the disk cache
  of LJ013); with a 3 GB budget (memory `local-node-disk-cache`), a 1B-row index (about 24 GB
  of pages) cannot stay whole, so random lookups pay 1NS. That is a limit of the budget,
  recorded, not a code fix.
  Superseded by interfaces.md §9.3 rule 3, §9.4 / redesign-requests.md §6g (LJ055 row): `_id`
  point lookups go to the coordinator when its store round trip is shorter (D: 150 + 20 per
  CS read, 170–210); C 300–600 against the allowed 600: pass. `__fg_id_idx` pages are on
  the coordinator's disk cache, not only the node's.
- Invariants: requirement 26; #9.
- Today's code: L9: segments one after another, deletion vectors one by one
  (`read.rs:472–492`): + 1NS per segment and per covered fragment.
- Target module: SQL, op cache (shared index reader).
- Covered by test: none: new test needed with a many-segment index (step 8.7 size).

### LJ056. Full scan of a 1B-row table (`SELECT count(*) WHERE x > 5`, 8 GB column)
- User does: the query on a 1B-row table, 15,259 fragments.
- Expected: one number.
- Data moves: 8 GB of one column store → node.
- Requests, step by step: ½CN; per fragment tail (64 KB) then pages (512 KB, one IOP)
  = 30.5k GETs; ½CN.
- Counts: 30.5k GETs. Lance runs 64 in flight on cloud stores (L7: `object_store.rs:83`). Rate =
  64 × 512 KB / RTT: C 64 × 0.5 MB / 0.15 s ≈ 213 MB/s; time ≈ 15,259 × 2 / 64 × 0.15 ≈ 72 s
  if tail and pages alternate, ≈ 38 s with tails cached. D (NS 170): ≈ 41–81 s. B 5.1–9.5 s.
  A 1.3 s plus CPU.
- Gate: ≥ 75% of min(CPU, 1.25 GB/s) → 8 GB in ≤ 8.5 s. **Misses** at C (by 30–64 s) and D;
  B misses by 0–1 s; A **meets**. Fix: requests in flight ≥ 2 × bandwidth × RTT / request size:
  2 × 1.25 GB/s × 0.15 s / 0.5 MB = 750 at C (850 at D). `LANCE_IO_THREADS`
  (`object_store.rs:814–818`) sets it per process, but it is the process's whole I/O pool, so
  the scan should go through the `Pipe` window instead. X6 applies per connection: 64 + KB
  reads on many connections, so the 4 MiB cap is not the bound here.
  Superseded by interfaces.md §4.2, §9.3 rule 2 / redesign-requests.md §3b P18, §6g (LJ056
  row): a 1B-row table has ≤ 485 fragments at rest, not 15,259, so the scan is ≈ 16k page
  GETs (8 GB / 0.5 MB) + ≤ 485 tails ≈ 16.5k GETs, not 30.5k; through the `Pipe` window the path
  is 6.85 s (C) / 6.89 s (D) against the allowed 10.35 s: pass.
- Invariants: requirement 5; memory `performance-target-80pct` ("also at 150 ms links").
- Today's code: Lance's defaults.
- Target module: SQL (scan through `Pipe`).
- Covered by test: none: bench needed at 1B (step 8.7).

### LJ057. `FOR VERSION AS OF '<job id>'`
- User does: `p.sql("SELECT * FROM takes FOR VERSION AS OF 'j_42'")` (sql.md, "Time travel").
- Expected: `takes` as job `j_42` ended it.
- Data moves: as LJ054 at an old version.
- Requests, step by step, as Lance does it: ½CN; tag file GET (1NS: `Tags::get`, refs.rs); the
  version's manifest GET (1NS); pages (1NS); ½CN.
- Counts: 2 messages + 3 store waves. Path C 600, D 660.
- Gate: rerun-shaped C 400, D 427. **Misses** by 200 and 233. Fix: resolve job → version from
  the catalog (`fg.versions` holds it, `catalog_tables.rs:13`) and send the version with the
  query; the node keeps old manifests it read: C 300 (warm manifest) / 450, D 320 / 490
  (meets warm; cold misses by 50 / 63, as LJ054).
  Superseded by interfaces.md §4.5 / redesign-requests.md §3b P17, §6g (LJ057 row): job →
  version comes from the catalog's `table_versions`; no tag is read; C 300–450, D 320–490
  against the allowed 600 / 600: pass (the version source on the node is open in P17).
- Invariants: #9 (job tags as Lance tags stay for plain Lance readers).
- Today's code: sql.md "Time travel".
- Target module: SQL.
- Covered by test: `tests/test_sql.py` time travel; new count check needed.

### LJ058. A 100 MB query result streamed to the client (Python)
- User does: `p.sql("SELECT * FROM takes").to_arrow()` returning 100 MB.
- Expected: the whole table in the client; the client never holds more than its batches
  (requirement 21, streaming result).
- Data moves: node → client, one data connection.
- Requests, step by step: ½CN query; pages read through the `Pipe`; batches streamed.
- Counts: path C 150 + 100 MB / 1.25 GB/s (80 ms) + slow start.
- Gate: derived 300 + 80 = 380 → 507 at C. One connection under X6: 4 MiB / 0.15 s ≈ 28 MB/s →
  100 MB in about 3.6 s; **misses** by about 3 s. Fix: as X6 (stripe the result over several
  connections, or a user-space transport).
  Superseded by interfaces.md §2.1 / redesign-requests.md §6f, §6g (LJ058 row): results are
  striped by the shared `Pipe` (no user-space transport): 150 + 80 = 230 + ramp against the
  allowed 750: pass when the connections are warm.
- Invariants: #45 (no kernel settings).
- Today's code: one data connection per client (`client.rs:374–407`).
- Target module: transport.
- Covered by test: none: new test needed: result rate at 150 ms.

### LJ059. Fleet tables `fg.nodes` and `fg.edges` on 100 nodes
- User does: `p.sql("SELECT * FROM fg.edges WHERE job = 'j_42'")`.
- Expected: one row per edge with `read`, `waiting`, `reason` (step4 §3.3).
- Data moves: edges and nodes live in the coordinator's memory (step4 §4.2 progress).
- Requests, step by step: fleet tables are not in `CATALOG_TABLES` (`catalog_tables.rs:13`), so
  the client sends the query to a node (`client.rs:244–249`): ½CN; the node asks the coordinator
  (1NC); ½CN.
- Counts: 3 hops. Path C 300, D 300, A 0.4, B 40.
- Gate: derived (the data is on the coordinator: 1CC floor) C 200, D 200. **Misses** by 100 at
  C and D. Fix: add the fleet tables to the coordinator's list so they route as LJ053: 150.
  Superseded by redesign-requests.md §3b P19, §6g (LJ059 row): the fix is the design; 150
  against the allowed 300 (derived gate 200 × 1.2 rounded up): pass.
- Invariants: design-from-user-stories (system tables answer "why is it slow" fast).
- Today's code: as above.
- Target module: coordinator (catalog), client apps.
- Covered by test: none: new test needed: `test_fleet_tables_are_answered_by_the_coordinator`.

## 14. gc

### LJ060. `p.gc()` on a table with 1,000 versions
- User does: `p.gc()` (or `fg gc`) after 1,000 commits since the last gc.
- Expected: unreachable files removed; jobs' tagged versions kept (#9).
- Data moves: manifests read to find which files each version lists.
- Requests, step by step, as Lance's cleanup works: list versions (1CS, plus pages of the
  listing, unverified count); read every manifest older than the window, 64 in flight (L7):
  ⌈1,000 / 64⌉ = 16 waves; tags read (1CS); list data files (1CS); deletes (batched, 1CS).
- Counts: 1,000 manifest GETs + listings + deletes. Path C 150 × (1 + 16 + 1 + 1 + 1) = 3.0 s;
  D 20 × 20 = 0.4 s (+ ½CC each way).
- Gate: none in §4. Derived (the files to drop are known to the coordinator, which wrote them):
  ½CC + 1CS + ½CC → C 400, D 227 (as the rerun gate). **Misses** at C by 2.6 s and D by 0.2 s.
  Fix: the coordinator keeps, per table, the files each version added and dropped (it built
  every transaction), so gc needs a listing check and the deletes only. Lance's own
  cleanup must stay usable by plain Lance users, so this is a Fieldgraph gc path beside it.
  Superseded by interfaces.md §4.7 (`table_versions.files`) / redesign-requests.md §3b P20,
  §6g (LJ060 row): the fix is the design: C 450, D 190 against the allowed 600 / 280: pass.
- Invariants: #9; memory `never-delete-rating-data` (gc never deletes a tagged version).
- Today's code: `gc.rs` (GC_INTERVAL 3,600 s, `gc.rs:108`).
- Target module: gc.
- Covered by test: `tests/test_gc.py`; new count check needed.

### LJ061. Hourly gc during a running job
- User does: nothing; gc runs on its hour while a job publishes.
- Expected: the job's commits go on; no file a commit is about to name is deleted.
- Data moves: gc's deletes; the job's commit cycles.
- Requests, step by step: gc takes the table's commit slot for its own manifest-free work only
  (deletes need no commit), but must see every file named by in-flight parts: the
  coordinator holds them (publish queue), so no wait. If gc writes a `cleanup` manifest field
  or a version, it is one commit cycle in the table's queue: + 1CS on the job's next commit.
- Counts: + 0–1 CS on the job's path. Job done C 900–1,050 against 1,300: **meets**.
- Gate: boot done (the job's own): **meets** (C 250 left at worst; D 550 against 807, 257 left).
  Cost not on the path: Lance's cleanup compares listed files with the referenced set, O(all
  files of the table); at 1B rows (15k fragments × 2 files) per hour that is fine, but the
  op cache (1B entries) lists far more. Fix: only consider files older than the window, by
  listing with a prefix by date (unverified whether Lance's names allow it).
  Superseded by interfaces.md §4.2, §4.7, §5.3 step 5 (gc through the queue, K-GCQUEUE) and
  the §0.6 end block: job done is C 750–900, D 510–530; gc reads the coordinator's
  `table_versions.files`, not Lance's full listing; a 1B-row table has ≤ 485 fragments at rest.
- Invariants: #34, #47.
- Today's code: gc between jobs.
- Target module: gc, publish.
- Covered by test: none: new test needed: `test_gc_during_a_job_deletes_nothing_the_job_names`.

## 15. Training (S3) and the loop (S5)

### LJ062. S3: a trainer on another node yields a checkpoint; a reader on m1 uses it
- User does: `models = p.table("models", train(examples))` with `train` on m2 (GPU) and `resume=`;
  `eval` on m1 reads `models.ckpt`.
- Expected: each checkpoint row visible to `eval` once committed; `FOR VERSION AS OF` the call
  shows the rows the trainer had read.
- Data moves: checkpoint (2 GB) PUT by m2 in parallel parts, beside training; the row pushed
  to m1; m1 fetches the blob from m2 (LJ022).
- Requests, step by step, after the trainer's write of the checkpoint ends: 1. last part
  (1NS). 2. complete multipart (1NS). 3. publish (½NC). 4. W1 `blobs.lance` rows file ∥
  `models` data file (1CS). 5. W2 `blobs.lance` manifest (1CS). 6. W3 `models` manifest (1CS,
  after W2: #47). Visible: C 150 + 150 + 75 + 450 = 825; D 170 + 170 + 75 + 60 = 475.
  7. To `eval` on m1: row push (½NN) + blob fetch (1NN + 2 GB / 1.25 GB/s = 1.6 s): C 825 + 75 +
  150 + 1,600 = 2,650 after the write; D 2,300.
  Job end after the last checkpoint: tags ride W3 (interfaces.md §5.5 step 4) + job_done
  (½CC): C 900, D 550. (Corrected 2026-11-25: no tags wave; was C 1,050, D 570.)
- Counts: parts 130 per checkpoint; per checkpoint 3 coordinator waves, about 8 store requests.
- Gate: none for checkpoint visibility in §4; requirement 2 asks that the trainer never wait:
  it does not (every step is beside training). Job end against boot done (derived D 807):
  **meets**. X6 caveat on step 7 as LJ022.
- Invariants: #4, #14, #20, #47; requirement 2.
- Today's code: R6 (11 requests per pack); `Fetch` per blob.
- Target module: blobs, publish.
- Covered by test: `test_a_restarted_trainer_keeps_only_its_last_attempts_yields`
  (test_streaming.py:120); step4 §8.3 use case.

### LJ063. S5: one round of the generate → score → train loop on 2 nodes
- User does: `generate` on m1 reads the latest `models` row; `score` and `train` on m2; `train`
  yields a new model that `generate` picks up (redesign.md §2 S5).
- Expected: the loop runs without the user; each round's model reads the rows scored with the
  previous one.
- Data moves: rows m1 → m2 (push); the model m2 → m1 (inline in the row when small, a blob
  when big).
- Requests, step by step, from the yield to `generate` using it. `generate` may read only
  committed rows of `models` (#6, #39), so the commit is on the loop's path:
  1. publish (½NC). 2. W1 data (1CS). 3. W2 manifest (1CS). 4. the coordinator's commit notice
     to m1 carries the new row inline (½NC; step4 §3.3 notices).
  Big model: the LJ062 steps 1–7 instead.
- Counts: small model 2 messages + 3 store requests; path A 0.6, B 60, C 450, D 190.
  Big model (2 GB): C 2,650, D 2,300 (LJ062).
- Gate: none in §4. Derived: every step above is required (commit before use), so the floor is
  the path: gate C 600, D 253. Small model **meets** with 25% for CPU (C 150, D 63). If the
  notice goes to m2 and m2 pushes the row (ack ½NC + ½NN), C 525: still **meets** (75).
  Big model: bytes dominate; X6 cap as LJ022 (**misses** on one connection; striped by the
  `Pipe` per interfaces.md §2.1 it is bandwidth-bound).
- Invariants: #6, #39; requirement 2.
- Today's code: the node commits every 10 s, so a round waits up to 10 s.
- Target module: publish (ordered parts), coordinator (notices).
- Covered by test: none: new test needed (step4 §8.3 use case, loop form).

## 16. Verdicts at a glance (path in ms unless marked; gate from the case)

Superseded by redesign-requests.md §6g / interfaces.md §9.4: the verdict table that stood
here held the pre-fix numbers (with `Merge` and separate tag waves, 15,259-fragment tables
and the old edit route) and is removed. The one authoritative table of target, allowed time
(gate × 1.2, rounded) and verdict per case is redesign-requests.md §6g; the cases that §6g
recorded as missed or open, and their decisions, are interfaces.md §9.4 and §8 Q14–Q18.
Cases with no row there (LJ039, LJ046, LJ047, LJ050, LJ063: gate = path / 0.75, which tests
only the CPU allowance, review-1 N2) keep their case text above.

## 17. Totals per case: requests, request time, sequential steps

Request time = sum of every request's round trip on its link (§0.1 "Counts"); A = C / 750 and
B = C / 7.5 because every link has the same RTT there. Where a case gives a range or a
symbol, the row takes the concrete instance named after the numbers. Steps are the sequential
steps on the measured path (a ½ step counts as one step).

Superseded by redesign-requests.md §6c (caps) and §6d (named steps): those are the counts the
implementation is held to. Rows here whose case priced a `Merge` wave or a separate tag wave
count 2 store requests per `Merge` and one step per removed wave too many; rows of cases
corrected in place on 2026-11-25 (LJ002, LJ005, LJ013, LJ016, LJ021, LJ034, LJ035, LJ038,
LJ039) and the slips of
review-1 N17 (LJ014, LJ016, LJ049) are fixed below. Rows counting 15,259 fragments (LJ020,
LJ056) are superseded by interfaces.md §9.3 rule 2 (≤ 485 fragments at 1B rows at rest, interfaces.md §4.2 "Manifest bound").

| ID | Requests | Request time C | Request time D | Steps on the path | Instance |
|---|---|---|---|---|---|
| LJ001 | 4 | 600 ms | 640 ms | 3 | – |
| LJ002 | 19 | 2.85 s | 1.33 s | 6 | – |
| LJ003 | 4 | 600 ms | 640 ms | 3 + worker start | – |
| LJ004 | 6–7 | 0.9–1.05 s | 0.94–1.11 s | 5 + about 13 slow-start rounds | 2 MB bundle |
| LJ005 | 5 first, 20 done | 3.0 s | 1.50 s | 4 first, 8 done (+ 3 slow-start rounds after idle, interfaces.md §9.3 rule 2) | – |
| LJ006 | 5 | 750 ms | 360 ms | 3 | – |
| LJ007 | 5 | 750 ms | 360 ms | 3 | – |
| LJ008 | 5 | 750 ms | 360 ms | 3 | – |
| LJ009 | 6 | 900 ms | 380 ms | 4 | snapshot check priced as CS at D |
| LJ010 | 5 | 750 ms | 360 ms | 3 | – |
| LJ011 | 2 (to the lease) | 300 ms | 300 ms | 2 | 0 store requests in planning |
| LJ012 | 4 | 600 ms | 210 ms | 4 | – |
| LJ013 | 19 | 2.85 s | 1.33 s | 3 first, 6 done | index pages on disk |
| LJ014 | about 1,015 | 152 s | 171.0 s | 75 first, 80 done (4 / 9 with the fix) | 16-core node |
| LJ015 | 19 | 2.85 s | 1.63 s | 4 first, 9 done | – |
| LJ016 | 42 | 6.3 s | 2.94 s | 6 to op3's output, 13 done | – |
| LJ017 | about 32 | 4.8 s | 3.32 s | 4 to the trainer's first row | 3 nodes, 2 writers |
| LJ018 | about 199 | 29.9 s | 16.2 s | 9 + R / rate | 16 commit cycles |
| LJ019 | about 205 | 30.8 s | 16.8 s | 9 + R / (3 × rate) | 3 nodes |
| LJ020 | about 76,000 + commits | 9,150 s (beside, 100 nodes) | 10,370 s | 9 + R / rate | 15,259 fragments |
| LJ021 | about 415 | 62 s | 68.9 s | 9 + 4.8 s transfer | 3 × 2 GB |
| LJ022 | 2 (+ credit acks on the stream) | 300 ms | 300 ms | 2 + 1.6 s transfer | 2 GB |
| LJ023 | 200,000 today; about 290 with the fix | 30,000 s today | 30,000 s today | 200,000 today; about 7 with the fix | 100k × 30 KB |
| LJ024 | about 342 | 51 s | 54.2 s | 9 after the last blob | 46 packs |
| LJ025 | 100,000 today; 180 target | 15,000 s today; 27 s | 17,000 s today; 30.6 s | 100,000 today; about 8 target | coalesced packs |
| LJ026 | about 102 | 15.3 s | – | 8 warm, 9 or 10 cold | – |
| LJ027 | about 102 | – | 3.49 s | 8 warm, 9 or 10 cold | – |
| LJ028 | about 102 | A 20.4 ms, B 2.04 s | – | 8 warm, 9 cold | – |
| LJ029 | about 110 | 16.5 s | 4.69 s | 12 warm | 2 hops |
| LJ030 | per cycle: 57 store + up to 100 publishes | – | – | 7 after the slowest node | 19 tables |
| LJ031 | about 106 | 15.9 s | 3.57 s | 9 warm, 10 cold | – |
| LJ032 | about 780 (605 progress messages) | – | 115.7 s | 3 + G + 8 | 600 s job |
| LJ033 | about 32 | 4.8 s | 0.9 s | 8 | 7 tables |
| LJ034 | about 27 | 4.05 s | 1.84 s | 7 | – |
| LJ035 | about 25 | 3.75 s | 2.14 s | 6 | – |
| LJ036 | about 20 | 3.0 s | 1.35 s | 9 (Delete) / 8 | – |
| LJ037 | about 27 | 4.05 s | 1.79 s | 10 / 11 | – |
| LJ038 | about 20 | 3.0 s | 1.50 s | 4 first, 8 done | 1 take batch |
| LJ039 | 15 | 2.25 s | 0.69 s | 6 | X = 3 tables, T_out = 3 tags |
| LJ040 | 213 | 32 s | 30.4 s | 7 | 100 nodes, 3 tables |
| LJ041 | 7–13 | 1.05–1.95 s | 1.17–2.19 s | 3 after the grace | 6 fragments re-leased |
| LJ042 | 9–15 | 1.35–2.25 s | 1.47–2.49 s | 5 + 1.6 s transfer | 2 GB checkpoint |
| LJ043 | about 211–311 | 31.7–46.7 s | 5.45–7.45 s | 7–8 + restart | 100 tables, 3 nodes |
| LJ044 | 12 | 1.8 s | 0.76 s | 4 to computed, 7 to visible (+ interval) | – |
| LJ045 | 15 | 2.25 s | 0.82 s | 8 | – |
| LJ046 | 7 | 1.05 s | 270 ms | 2 | – |
| LJ047 | 8 | 1.2 s | 420 ms | 6 | – |
| LJ048 | 7 | 1.05 s | 920 ms | 7 | – |
| LJ049 | about 1,006 | 151 s | 150.9 s | 16 waves of 64 | op 1 ms |
| LJ050 | 2 | 300 ms | 300 ms | 4 | – |
| LJ051 | 5–6 | 750–900 ms | 230–250 ms | 5–6 | – |
| LJ052 | 6 | 900 ms | 250 ms | 6 | – |
| LJ053 | 1 | 150 ms | 150 ms | 1 | – |
| LJ054 | 4–6 | 600–900 ms | 640–980 ms | 3–5 | 2 columns |
| LJ055 | 3–5 | 450–750 ms | 470–810 ms | 3–5 | – |
| LJ056 | about 30,500 | 4,578 s | 5,188 s | 477 waves (239 with tails cached) | 64 in flight |
| LJ057 | 5 | 750 ms | 810 ms | 5 | – |
| LJ058 | 8 | 1.2 s | 1.34 s | 2 + transfer | 7 × 16 MiB reads |
| LJ059 | 2 | 300 ms | 300 ms | 3 | – |
| LJ060 | about 1,010 | 151.5 s | 20.5 s | 22 | 1,000 versions |
| LJ061 | job's own + 0–1 | + 0–150 ms | + 0–20 ms | job's own + 0–1 | – |
| LJ062 | about 141 | 21.2 s | 22.9 s | 7 + 1.6 s transfer | 2 GB checkpoint |
| LJ063 | 5 | 750 ms | 360 ms | 4 | small model |

## Consistency pass 2026-11-25

Against interfaces.md and redesign-requests.md (README "Which file wins"; review-1 B5, N2,
N4, N12, N17; review-2 N4, N7):
- §0.4 L3, L4, L5, L8, L11 and §0.5 X1, X2, X6: superseded notes (commit = data ∥ txn, then
  manifest; tag JSON PUT with the last manifest, no HEAD; one `Append` with op files, `Merge`
  once per op definition; 512 keys per op-cache index page; ≤ 14 KB path messages and
  striping, no user-space transport).
- §0.6: END3 corrected to req §3b's end block (450 / 190); END4 marked gone; END2n wording
  (txn before manifest); a note that case bodies priced with the old blocks are superseded by
  req §6g.
- Corrected in place (no tag or `Merge` wave): LJ002, LJ006 step 2, LJ010, LJ012, LJ013,
  LJ015 step list, LJ019, LJ021, LJ034, LJ035, LJ038, LJ039 (no `cancelling` status; path
  600 / 340), LJ062. LJ022 striping count 90 → 45 connections (k = ⌈BDP / 4 MiB⌉).
- Superseded notes with current numbers: LJ004, LJ005, LJ009, LJ013, LJ014, LJ015, LJ016,
  LJ020, LJ021 (part arithmetic, review-1 N4), LJ023, LJ024, LJ026–LJ031, LJ033, LJ036,
  LJ037, LJ040, LJ043, LJ044, LJ048, LJ049, LJ051, LJ052, LJ054–LJ061.
- LJ018: 65,536 rows named as the minimum fragment size.
- §16 verdict table removed; pointer to req §6g and interfaces.md §9.4.
- LJ026 title no longer names the tag and `Merge` waves (ID unchanged).
- §17: superseded note; rows of corrected cases updated (LJ002, LJ005, LJ013, LJ021,
  LJ034, LJ035, LJ038, LJ039); review-1 N17 slips fixed (LJ016
  42 requests, 6.3 s, 13 steps; LJ014 D 171.0 s; LJ049 D 150.9 s).
- Left open on purpose (interfaces.md §8 Q14–Q18 still open): LJ015 D after idle, LJ040
  after idle, edit request caps; no kernel setting is offered anywhere in this file.
