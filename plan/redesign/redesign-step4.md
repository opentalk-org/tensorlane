# Redesign step 4: streaming hand-off, pipelining and boot (design, 2026-11-24)

Implements `redesign.md` rules 3, 4, 10, 11 and the §4 gates, on top of step 1 (coverage per
(column, fragment), fragment-set leases), step 2 (view classes) and step 3 (worker release, waits
with reasons). No user-facing option changes. Lines are on `main` at dcd2dfa9; r is the link RTT;
the sim's client sits at r/2 from the coordinator (`redesign-baseline.md`).

## 1. The mechanism

1. **Rows move only on edges.** Inside a node, as today (`edge.rs:157`, spill at
   `edge.rs:258–276`). Between nodes, one push stream per edge with a credit window, no reply
   per batch. Every read of a committed version inside a job is deleted (list in §2).
2. **Nodes write files, the coordinator only commits.** A node PUTs its data files and sends a
   *publish*: a list of files and small inline rows. The coordinator is the only process that
   commits Lance versions, so it builds each transaction on the head it holds in memory. No
   transaction is ever prepared on an old version, so there is no stale retry.
3. **One ordering rule.** A publish part that carries a `_cursor`, a `resume=` value, a call's
   end, a set-based view's output or blob references names what it depends on; the coordinator
   commits it after that. Every other part commits in parallel. Readers never wait for it.
4. **A fragment has one writer per job.** The node that holds a fragment's lease writes one
   file per (fragment, op) when it has that op's cells for all the fragment's rows, or once per
   commit interval while it is still working on them.
5. **A lost node's fragments are leased again.** Only its stages restart; re-produced rows keep
   their `_pos`, and readers drop positions they already got (§4.5).

## 2. What today's code waits on, and what replaces it

| Wait today | Where | Replaced by |
|---|---|---|
| Lease nodes find upstream rows by polling the latest committed version every 200 ms | `table.rs:1018–1044`, `TAIL_POLL` `:1426` | rows pushed on the edge (§3.1) |
| Push from a lease to home: one batch in flight, the reply is the ack | `node.rs:861–878`, `split.rs:342–347` | credit window (§3.1) |
| A worker process takes one request at a time | `pool.rs:109–117`, `process.py:320–349` | two batches per process (§3.2) |
| Set-based readers wait for `done`, then read the latest committed version | `view.rs:639`, `:654`, `:1394`, `:1580–1581`, `stream.rs:126–127` | the ended live log (§3.3) |
| `_parent` join flushes the parent sink and rereads its latest commit for every batch | `view.rs:1658–1669` | in-job index by `_id` (§3.3) |
| Later passes read `latest_version` without waiting for the producer's flush (a live bug) | `feed.rs:357–359`; flush at `stream.rs:441–444` | the live log, open until the last pass ends (§3.3) |
| Follow settle: flush, then `latest_version`, plus a 200 ms poll | `table.rs:1122`, `:1131–1162` | settle markers on the edges (§3.3) |
| Cancel flag polled every 200 ms | `runtime.rs:236–242` | a watch set by the pushed `Cancel` (`calls.rs:417`) |
| A `next_chunk`/`chunk_done` pair per chunk, 200 ms retry | `node/leases.rs:164–256`, `:190` | one lease message naming its fragments |
| Commit log: one log in flight per node, built by the coordinator, stale retry with no cap | `commit_log.rs:201–291`, `:586–657`, `:611`; `host.rs:351–540` | publish (§4) |
| Whole-column rewrite of every touched fragment, on hash partitions spanning all fragments | `handle/write.rs:698–835`; `docs/features/partitions.md:47–49` | fragment-owned column files (§5) |
| Cache-key index built at job end, before `finished` | `runtime.rs:940–950` → `coordinator.rs:1572` → `cache/store.rs:411–424` | built in the background (§5) |
| Planning opens tables, tags them and snapshots caches; job end tags outputs | `coordinator.rs:476–481`, `:799–806`, `:908–914`, `:1234` | in-memory heads; tags after the reply (§6) |
| `python -c` on every lease; plain-function workers killed at job end | `env.rs:45`, `:68–70`; `node/leases.rs:304–308` (`Reap::Plain`) | env remembered; warm workers kept (§6) |

## 3. Hand-off

### 3.1 Edges between nodes

- **Stages run where their op's workers run.** Today a home node calls remote workers, so
  op2 → op3 on two other nodes costs a reply to home plus a new request (1 r). Each node now
  runs the stages of the ops placed on it (placement is in memory, `placement.rs:338`), and a
  cross-node edge is a push stream: today's lease → home push (`split.rs:59–95`) for every edge.
  An op with workers on several nodes runs one stage per node, fed by credit (`by=` by hash, as
  today); a streaming or N→1 call runs on its worker's node, DDP ranks on theirs.
- **Credit window.** The receiver grants 2 × (bandwidth × RTT), at least 64 MiB (`STORED_WINDOW`,
  `core/src/memory.rs:22`), and returns credit in cumulative acks (≤ one per MiB) as its stage
  dequeues; a sender waits only when credit runs out. A `Stored` edge spills instead of blocking
  (`edge.rs:258–276`), so the window costs disk, not memory.
- **Batches** carry `_id`, `_pos`, the read columns and their `Kind` (`edge.rs:30–46`); inboxes
  keep their generation check and drop resent positions (§4.5). A cell computed on another node
  goes to its fragment's lease holder on the same connection, beside the path.

### 3.2 Workers

Each process holds up to two batches: one computing, one queued with its inputs decoded and
its blobs fetched. `busy` (`pool.rs:109–117`) becomes a counter capped at 2. The Python side
already reads requests into a queue (`process.py:320–349`), and results return in order per
process, so a GPU op never waits for IPC between batches. `concurrency=` keeps its meaning
(threads per process, `misses.rs:400–404`): 2 is queue depth, not parallelism.

### 3.3 Cases that broke earlier rounds

- **`_pos` order.** Positions are `[rank] ++ _pos` (`protocol/src/graph.rs:297`, `:347–355`)
  from reserved ranges (`catalog/db.rs:286–295`), so they never depend on timing. Per-row readers
  take arrival order. Ordered readers (`stream=` calls, N→1, `limit=`, anything with a cursor)
  read writer by writer in rank order, then each writer's `_pos`, merging lease ranges as
  `split.rs:155` does; rows of writer k+1 wait in the spill until writer k ends, a wait shown in
  `fg.edges`. Once committed they leave the spill and are read back from their fragments; the
  spill is bounded by the node disk budget, and a full budget pauses writer k+1 with a reason.
  A writer that never ends (follow, loop, actor) ranked ahead of a finite one under an ordered
  reader is a planning error naming both. With these, the LiveLog's `ReadOrder::Arrival`
  fallback (`live.rs:301–317`) is not needed and is deleted: today it makes an ordered reader
  over a union depend on timing, and a continue then rewinds to 0 (`stream.rs:987–991`).
- **Set-based steps and later passes** read the input's ended live log, never the store. The
  LiveLog (`runtime.rs:1053–1068`) stays open until the job's last pass or set-based reader ends,
  not until the edge ends. It spills like an edge; under disk pressure (step 3 budget) a segment
  whose rows are committed leaves the spill, and a later pass reads those rows from the committed
  fragment, at the version the coordinator names as covering its `_pos` range. Every pass sees
  the same rows, and the bug at `feed.rs:357` goes away.
- **`_parent` joins with two live sides.** The join keeps an index by `_id` of the parent
  columns it reads, fed by the parent's live stream (cell batches by `_id` included). A child
  batch probes it; a child whose parent columns are not all there yet waits in the stage
  (spilled if needed). A parent entry is dropped when its 1→N call has ended and its children
  have passed; a left join emits childless parents then. This deletes `view.rs:1658–1669` and the
  `against_committed` scan at `view.rs:1743`.
- **`follow=True`.** Outside edits commit through the coordinator as today; it pushes "T is at W"
  to the job's nodes reading T, and `follow_edits` (`table.rs:1055–1124`) diffs on that push, not
  a 200 ms poll. Each stage forwards a *settled(W)* marker after the last row derived from W; a
  followed set-based view runs when every input has passed the same marker, replacing flush plus
  `latest_version` (`table.rs:1131–1162`). Other jobs read committed versions; a set-based view's
  output is a dependent part (§4.3), so invariant 23 holds for them too.
- **Feedback loops.** In-job loop readers already read the LiveLog (`loop_rows.rs:42–67`); edits
  bump an epoch and a call that read past them rewinds (`live.rs:9–12`, `call.rs:494–521`),
  unchanged. A generator's cells are keyed by the checkpoint identity they read (rule 1), so a
  restart may recompute them but never mislabels them. A trainer's yields carry cursors, so they
  commit after the candidates they cover (§4.3).
- **Actor results.** A `resume=` reply is answered after its part commits, as today's flush before
  `answer` (`actor.rs:761–778`): a publish plus one commit, about 3 r. Other replies return at
  once; `flush_behind` (`actor.rs:538–556`) becomes the next publish.

## 4. Durability: publish and commit

### 4.1 Publish

- **When.** A node publishes a table when a fragment closes (65,536 rows or 64 MB, `handle.rs:57–60`), an ordered
  part is ready, a stream ends, the oldest unpublished row reaches `commit_interval` (10 s,
  `config.rs:20`), or the job ends or is cancelled.
- **Parts.** Each is (table, kind, files, inline rows, depends-on). Files are already PUT under
  UUID names; parts under 256 KB go inline and the coordinator writes their file, as small
  `cache:` and `fg.*` appends do today (`partitions/write.rs:553`, `:580`).
- **Identity.** Each publish carries (job, generation, node, table, seq), is idempotent by it, and
  is kept by the node until acknowledged, then resent after a reconnect.
- **Kinds.** New fragments, cache entries and `fg.calls`/`fg.errors`/`fg.logs` rows → `Append`.
  An op's file for a fragment that lacks its fields → `Merge` with `f.files.push`
  (`handle/write.rs:820–830`); a later file for the same fields → `DataReplacement` (same field
  set, `lance-table operation.rs:114–127`). Row deletes and `drop_after` → `Delete`.

### 4.2 Group commit

- **Queues.** One per table. While a commit of the table is in flight, parts queue. The next
  commit takes all of them as at most one transaction per kind, so at most 3 Lance commits per
  cycle whatever the node count.
- **Cost.** A plain Lance commit is three sequential requests: a listing of newer manifests
  (`load_and_sort_new_transactions`, `lance io/commit.rs:1516`, called at `:1653`), the
  transaction PUT (`:1232`), the manifest PUT; skipping the transaction file is test-only
  (`dataset.rs:4151`). The coordinator's commit handler overrides `list_manifest_locations_since`
  (a `CommitHandler` method with a default, `lance-table io/commit.rs:970`) to answer from its
  in-memory head; the manifest write keeps Lance's conflict check (`commit`, `:983`), so a foreign
  writer shows as a conflict, and after a `CommitConflict` the handler falls back to the default
  listing so the retry sees the real new manifests. A commit is then 2 requests: 25 cycles/s per
  table at 20 ms.
- **Test mode** has no coordinator: the runtime calls this group commit (`commit.rs:325–378`).
- **Fencing and records.** Fencing is today's `check_generation` (`server/leases.rs:706–724`),
  per publish. Each version's transaction properties hold the publishes it took as (job,
  generation, node, table, seq) and each producer's committed `_pos` ranges, which a restart
  reads (§4.5); the catalog rebuild reads them as today (`partitions.md`).
- **Compaction** skips leased fragments, so a column file lands on its layout. A fragment's lease
  ends once every op of the job on it is done, in follow jobs, loops and actors too; then it
  compacts as today (`handle.rs:62`, `order.rs:283`).

### 4.3 Ordered parts (rule 4)

- **Depends-on.** A part may name a blob pack, or (table, `_pos` p): "every row of this job in
  that table at positions ≤ p is committed". The coordinator tracks, per job and table, the
  committed prefix of each producer's reserved range; publishes state which ranges they complete,
  gaps included (state per range, never per row). Dependent parts wait in the coordinator's
  queue, never on a node.
- **Waves.** Blob packs commit first, then plain parts in parallel, then dependent parts. The
  depth is the longest cursor chain in the graph: a constant per graph, never per batch.
- **`_cursor` version.** A yield's cursor needs the input version that holds the rows it read
  (`stream.rs:999–1036` compares exactly those). The coordinator pushes each commit's (table,
  version, covered ranges) to the job's nodes; a node writes a cursor-bearing file only once the
  covering version is known, so nothing is guessed or refused. An inline part (under 256 KB)
  needs no wait: the coordinator writes its file and fills the version in. First-pass cursors stop
  being 0 (`feed.rs:354–355`); the call-level cursor (`feed.rs:216–227`) takes the covering
  version, not `latest_version`. A set-based view's output names the input positions its run
  covered (its settled marker).
- **Call end and `resume=`.** A call's `Succeeded` catalog record is written after its output
  parts and its inputs' covering parts commit. `last_resume` (`call.rs:292–328`) reads committed
  yields, which name only committed inputs.
- **Blobs.** A pack's rows in `blobs.lance` commit before the rows naming them (invariant 47).
  Packs are content-addressed and PUT before the publish.

### 4.4 Job end and records

- **Order.** A node's last publish is its "lease done". The coordinator commits the last waves,
  writes status, call, version and progress records in one catalog transaction, and replies.
  `fg.calls`, `fg.errors` and `fg.logs` rows commit in the same wave as their data, so `wait()` still returns after they are in Lance (invariant 39), at no extra sequential cost.
- **Tags.** Job tags are the last wave before the reply, one per output table in parallel
  (`coordinator.rs:1234`). A job id is new, so the coordinator calls Lance's tag `create`, not
  `Tables::tag`'s update-then-create (`versions.rs:187`), its commit handler answering the version
  resolve (`refs.rs:346–354`): one PUT, +1 r. SQL resolves job refs by tag (`engine.rs:773–774`),
  gc keeps tagged versions (`gc.rs:314–345`), tests open `lance.dataset(version=<job id>)` after
  `wait()` (`test_sql.py:63`, `test_tables.py:678`, `:697`). Index builds run after the reply.
- **One visible change.** `fg.*` rows commit beside their data, so polling `fg.calls` during a
  job may show `Succeeded` a moment before its data is visible. The ordered record (resume,
  hits, `wait()`) is the catalog's, written after the wave; `fg.calls`'s docs say so. A job with
  nothing to compute makes no Lance commit: tags and catalog rows only (`catalog_tables.rs:13`).

### 4.5 Crash, partial, cancel

- **Node lost.** After the rejoin grace (`FG_REJOIN_GRACE_MS`, `server.rs:317`), the lost node's
  fragment leases go back to the queue under new generations, as chunks do today
  (`nodes.rs:233–243`); its publishes of the old generation are refused. Only the stages that
  ran on it restart elsewhere, from committed state (coverage skips committed cells; its
  streaming calls resume from committed cursors, `stream.rs:746–755`). Re-produced rows keep
  their `_id` and `_pos` (positions come from parents and reserved ranges), and every inbox drops
  positions at or before the last one it passed on (`split.rs:134–138`, `sent`). Readers on other
  nodes keep running, non-`resume=` trainers, N→1 calls and DDP groups included; a `resume=`
  reader that consumed the lost node's uncommitted rows rewinds to its last committed yield (the
  existing rewind, `call.rs:332–394`). A re-produced value differs only for a non-deterministic op,
  the allowed non-determinism of a retry. A re-produced 1→N call (a scraper, an LLM) may yield
  other children: the inbox compares the re-produced child `_id` set per parent with the set it
  already passed on, and on a mismatch restarts only the readers that consumed the old set
  (`resume=` readers rewind to their last committed yield). Row sets, and so cursors, stay exact. A reader's
  committed progress never runs ahead of its inputs' durability (§4.3): what earlier designs
  lacked.
- **Coordinator restart.** It loads `jobs.json` (`server.rs:400–420`), reads each table's head
  once and the last (node, table, seq) and committed `_pos` ranges from recent transaction
  properties, then accepts publishes. Nodes keep running through the rejoin window as today
  (`server.rs:400–422`), buffer publishes within the step 3 disk budget and resend them; a resent
  committed seq is acknowledged, not committed twice.
- **Another writer of the same table.** Edits, `p.drop`, gc and compaction all run on the
  coordinator (§1 item 2), so its heads stay current. External tables stay read-only (rule 9).
  `fg gc` without `FG_CLUSTER` runs on the store directly today (`apps/fg/src/lib.rs:785`); it
  refuses while a cluster owns the store (the coordinator's owner record, `host.rs:1156–1190`).
- **Failed rows** get NULL cells, no cache entry, and `fg.errors` rows in the same part. Status
  comes from `rows_outcome` (`host.rs:1543–1565`) after the last wave, so `partial` stays
  `partial`.
- **Cancel.** The catalog status becomes `cancelling` at once (durable), `Cancel` is pushed
  (`calls.rs:417`), nodes stop dispatch and send their final publish, the coordinator commits it
  and sets `cancelled`. The next run computes only the rest.

## 5. Cell writes within Lance 13

**Why today costs 211–1,024×.** `_id` hash partitions touch every fragment (`partitions.md:47–49`);
each log tick rewrites each touched fragment's whole column (`handle/write.rs:698–835`, old values
merged back, `:840–905`); two such writes conflict (`conflict_resolver.rs:508–517`), go stale and
retry (`commit_log.rs:586–657`), and wait behind compaction (`handle.rs:216–218`).

**Decision: one path, so nothing to measure before choosing.**
- **Owner.** A lease is a set of fragments (step 1). Its holder writes every cell of its fragments
  for the job; cells computed elsewhere are pushed to it (§3.1). Rows of one fragment are still
  spread over nodes; only writing is per fragment.
- **Layout.** One data file per (fragment, op) holds the op's columns plus their `__fg_key_*` and
  `__fg_recipe_*`, the same layout on every fragment, as a `DataReplacement` over many fragments
  needs (`operation.rs:114–127`).
- **When.** The column file is written when the op has a cell, hit or failure for every row of
  the fragment; at most once per `commit_interval` (10 s) for a fragment with new cells; and at
  job end or cancel. Rows not yet done keep their stored value, read by the probe with
  `__fg_key_<c>` (`compute.rs:38–55`): `merged_with_old` stays only for this, with no second scan.
  Cells are durable and visible to SQL within 10 s, and their `cache:<op>` entries commit in the
  same wave, as today; plain Lance, DuckDB and Polars readers see ordinary column files.
- **Amplification.** 1× for an op that finishes a fragment within 10 s. A slower op rewrites at
  most one 65,536-value column per open fragment per 10 s (about 3 MB at 50 B a value): bounded
  by time, not by cells, against 211–1,024× today. No cell has two writers.
- **Appended fragments** get their base file in an `Append`; op files follow as a `Merge` in the
  same cycle (two commits), not relying on multi-file fragments in an `Append`.
- **Manifest size.** Each commit rewrites the whole manifest (Lance has no delta manifest). At 1B
  rows, 65,536-row fragments give about 15,259 (`cell-storage-decision.md`), each with a base file
  plus one per op. Step 8.7 measures manifest bytes and commit time on a 15k-fragment table
  first. Fragments stay at 65,536 rows unless one commit there takes over 100 ms at 20 ms to the
  store (2.5× the 40 ms of its two requests, under 10 commits/s per table); only then they grow,
  to the smallest size that brings it under 100 ms.

**Rejected by measurement:** `DataOverlay` (release readers refuse the dataset, "Flags: 64",
`cell-storage-decision.md`); per-column cell logs (built to M1, speech 94 → 98 s at 2k rows and
144 → 160–167 s at 20k, from rereading tails; memory note `cell-storage-decision`).

**Cache probes** stay as today (`cache/store.rs:82–125`) but only on uncovered rows (step 1),
with the unindexed tail read once per lease, prefetched with the input. The index grows in the
background by a delta segment whenever 64k entries are unindexed
(`OptimizeOptions.num_indices_to_merge`, `lance-index optimize.rs:15–24`), replacing
`max(10 000, indexed/4)` (`store.rs:387`), which lets 250M keys stay unindexed at 1B rows.

## 6. Boot: `p.run` to first row

**Client.** Op-code hashes, the parsed `uv.lock` (by content hash) and the git state are cached on
disk beside the blob cache (today per process or uncached: `keys.py:179`, `:462`;
`project.py:886–889`; two git subprocesses per run, `keys.py:636–651`), reused while no project
file changed size or mtime (the walk already stats every file, `workers/bundle.py:91–92`).
`submit` carries the bundle hash and call-site pickle inline, and the bundle bytes only when the
on-disk record for that store lacks the hash: `has_blob` ×2 and `settle` go (`client.rs:161–187`,
`:129–137`; `bundle.py:140`).

**Coordinator.** It plans from memory: the local catalog (about 0 RTT), the heads it committed,
and coverage (step 1). Catalog writes become one transaction (today sequential,
`coordinator.rs:503–518`, `:527–733`); `resolve_writers` and `plan_stores` run once, not twice
(`calls.rs:683`/`host.rs:1044`, `calls.rs:706`/`host.rs:1050`). `set_index`, op-cache snapshots
and the `latest_version` sweep leave planning (`coordinator.rs:476–481`, `:799–806`, `:908–914`).
With nothing uncovered the job ends with its tag wave (§7.3). Otherwise one `Lease` is pushed per
node: its stages, the generation, per input a manifest of only the leased fragments (small at any
table size), the op caches' heads and unindexed fragments, position ranges, and new bundle bytes.

**Node.**
- Opens inputs from those bytes (`with_serialized_manifest`, `builder.rs:295`; its commit handler
  answers `resolve_version_location`, `builder.rs:879`): no LIST or HEAD. Reads uncovered
  fragments in parallel: under 64 KB one GET, else two (tail, then pages), size from the manifest
  (`lance-file reader.rs:691–699`; 64 KB cloud block, `lance-io object_store.rs:98`).
- A BTree segment is `page_lookup.lance` then `page_data.lance` (`lance-index
  scalar/btree.rs:91–92`, `:1248`): about 2 sequential r cold. The coordinator pushes each new
  segment's page lookup to the project's nodes, which prefetch it, so a probe pays at most one
  page GET. Unindexed key tails are read with the input; index pages stay in the disk cache.
- Dispatches first rows as soon as they are read. The env is checked once per lock or image
  digest and remembered: no `python -c` per lease (`env.rs:45`, `:68–70`).
- **Warm workers.** `Reap::Plain` (`node/leases.rs:304–308`) stops plain-function processes at job
  end, which is why the baseline never saw a warm worker; it is deleted. Every process stays for
  `idle_after` (5 min, `apps/fg/src/lib.rs:632–634`), step 3's admission stops idle ones when room
  is needed, and a job reuses a process with the same env digest and op code (`pool.rs:109–117`
  checks `runs(op) == Some(code)`). A cold start overlaps the input read (`fg.workers.reason`).

## 7. Round-trip budgets per case

- **Gate.** Time ≤ floor / 0.75, floor = op + bytes / bandwidth + RTTs × r. §4 counts submit and
  lease as one RTT each; in the sim they are one-way legs (r/4, r/2), so a path can beat §4's floor.
- **Done floors.** §4 gives none, so this design sets one: the first-row floor + 3 RTT (output
  PUT plus Lance's two commit PUTs) + 0.5 RTT status. No job can be durable with less.
- **CPU.** At 0.2 ms each gate is about 1 ms of framework CPU; today boot spends about 0.55 s
  (0.56 s measured, 39 × 0.2 ms of it RTT, debug build). This step does not meet the 0.2 ms gates,
  and 20 ms boot passes only if CPU on the path is ≤ 25 ms; 8.7 reports what is left.

| Case | Floor | Gate 0.2 / 20 / 150 ms | Budget at 150 | New path |
|---|---|---|---|---|
| 1 Boot, first row | 3 RTT + op | 0.8 / 80 / 600 ms + op/0.75 | 4 r | 1.75–3.75 r |
| 1 Boot, done | 6.5 RTT + op | 1.7 / 173 / 1300 ms | 8.7 r | 6.5–8.5 r |
| 2 Rerun, nothing new | 2 RTT | 0.53 / 53 / 400 ms | 2.7 r | 1.5 r |
| 3 1,000 new rows, first / done | 4 / 7.5 RTT + op | 1.1 / 107 / 800; 2 / 200 / 1500 ms | 5.3 / 10 r | 2.75–3.75 / 7.5–8.5 r |
| 4 One row, 3 ops on 3 nodes | 3 one-way hops + compute | per hop 0.13 / 13 / 100 ms | 0.67 r per hop | 0.5 r per hop |
| 5 Steady throughput | min(compute, bandwidth) | ≥ 75% of it | 0 RTT per batch | 0 per batch |
| 6 Speech (150/170/20 ms) | user code + 0.755 s | user code + 1.0 s | — | user code + 0.84 s |
| 7 TTS benchmark, one 5090 | GPU compute | < 10 min | — | GPU-bound (§7.7) |

### 7.1 Boot, first row (warm node, 1 new row)

1. client → coordinator: `submit` with graph, hashes from the disk cache, pickle inline (r/4);
2. coordinator: plan in memory, one catalog transaction (0);
3. coordinator → node: `Lease` push (§6) (r/2);
4. node → store: the uncovered fragment, 1 or 2 GETs; in parallel the unindexed cache tail, the
   bundle from disk, a warm worker or a cold start (1–2 r);
5. node → store: an index page if not in the disk cache, its lookup pushed (§6) (0–1 r);
6. node → worker: first batch over shm (`frame.rs:41`) (op).

1.75–3.75 r + op: 263–563 ms at 150 ms against 600 ms. Today it is about 39 round trips.

### 7.2 Done after the last row (cases 1 and 3)

1. node → coordinator: last publish, with column, cache and `fg.calls` parts, inline under
   256 KB, else the node PUTs the file first in place of step 2 (r/2);
2. coordinator → store: data file PUT (r);
3. one commit wave, all tables in parallel: transaction PUT then manifest PUT, the listing
   answered from memory (§4.2) (2 r);
4. job tags, one PUT per output table in parallel (r);
5. catalog: status, call and version records (0); then `finished` to the client (r/4).

4.75 r after the last row. Today it is about 60 round trips (`redesign-baseline.md`).

### 7.3 Rerun with nothing new

`submit` (r/4); coverage in memory finds nothing uncovered; job tags on the outputs in parallel
(r); one catalog transaction (0); `finished` (r/4). Total 1.5 r (225 ms at 150 ms), no Lance open
or commit; an external input adds its LIST first (2.5 r, under 2.7). Today: about 41 round trips.

### 7.4 One row through 3 ops on m1 → m2 → m3

Boot to op1 on m1 (§7.1); op1 → op2 is a push m1 → m2 with credit already granted (r/2); op2 → op3
a push m2 → m3 (r/2); op3's cell goes to the fragment owner m1 (r/2; op2's went earlier, beside
the path); m1 publishes, then §7.2 (4.75 r). Each hop is 0.5 r against a 0.67 r gate (today about
5 r). Done is boot + 6.25 r + compute.

### 7.5 Steady throughput

No request per batch: reads ahead, local probes, 2 batches per worker, cells buffered into
fragment files, publishes per fragment, a 2 × BDP window. The measured 1.7 r per batch is
inferred (`redesign-baseline.md`) and comes from paths this step deletes: the per-write `commit()`
on a cluster (`commit.rs:201–205`, awaiting `apply` and the log budget, `commit_log.rs:89–92`),
the push reply, or a probe; step 8.5 counts requests per batch. Wire bytes per row are what the
files hold (input, value, 16 B key `cache/store.rs:87`, recipe, cache entry); the commit log's
second pass through the coordinator (`host.rs:359`) goes.

### 7.6 Speech job (node↔coordinator 150, node↔store 170, coordinator↔store 20 ms)

`submit` 0.075 + `Lease` 0.075 + first read (2 GETs at 170) 0.34 + user code. Hand-offs,
set-based steps, `_parent` joins and the GROUP BY view are in memory or spill (0), and
intermediate publishes run beside the path. Then the last publish 0.075; inline parts written
(0.02); waves at 2 requests each (§4.2): blobs, `Append` of new fragments, `Merge` of their op
files, views and cursor yields, then tags (one PUT): 4 × 0.04 + 0.02; `finished` 0.075. Total
user code + 0.84 s against + 1.0 s (+ 0.92 s with Lance's plain 3-request commit). The last
yields are inline, so the coordinator fills their cursor version (§4.3): no extra round trip.

### 7.7 TTS benchmark on one 5090

Floor: GPU time. Two batches per process keep the GPU fed (§3.2), warm class-op processes keep
models loaded (§6), commits stay off the path; step 1 removes the 8-minute cache check (§5 C).

## 8. Steps inside step 4

One change per step, accepted by a use case (test mode or 3-machine sim); `timeout 120` on every
command, only new tests plus 2–3 affected files; nothing timed before 8.7.

1. **Publish replaces the commit log** (§4.1, §4.2, §4.5). Deletes `commit_log.rs`,
   `partitions/log.rs`, `appends.rs`, the log build in `host.rs:351–540`, `Built::Stale` and
   `is_stale`. *Use cases:* on 2 sim nodes, S2 adds a third dataset while compaction runs: the job
   `succeeded`, every row and cell is present, a rerun computes nothing. A node killed mid-job:
   its fragments are leased again, a non-`resume=` trainer on another node keeps running, the
   job ends `succeeded`, and no committed cell is computed again (`fg.calls.rows_cached`).
2. **Fragment-owned cell files** (§5). Deletes cross-lease unit merging, `carry`,
   `only_new_columns`/`join_cells` (`cells.rs:483–552`). *Use case:* S6, `p.run(takes)` on 2
   nodes, `cancel`, rerun: the rerun computes only the rest, and `StoreProxy`
   (`tests/conftest.py:118`) shows each fragment column written once, plus at most one rewrite per
   interval.
3. **Ordered parts** (§4.3). *Use cases:* S3 with `resume=`, trainer's node killed after some
   yields: it resumes from the last committed yield, and `FOR VERSION AS OF '<call>'` returns
   exactly the rows read. S5 runs 3 loop rounds with a node kill in round 2. An actor's `resume=`
   reply survives a node kill.
4. **Live reads instead of committed reads** (§3.3). Deletes the `wait_done` + latest reads, the
   `_parent` flush, the tail poll, the `ReadOrder::Arrival` fallback, `feed.rs:357`'s latest read.
   *Use cases:* S1 in test mode with a stored GROUP BY view, a two-live `_parent` join, a 2-epoch
   trainer whose passes see the same rows, and a `follow=True` edit reaching a set-based view. S2:
   an N→1 call over `common` gives the same value whatever the writers' timing.
5. **Pipelining** (§3.1, §3.2). Credit window, 2 batches per process, stages on their workers'
   nodes; pushes replace the cancel, lease and chunk polls (`runtime.rs:236–242`,
   `node/leases.rs:164–256`, `CHUNK_TIME` `table.rs:1464`). *Use case:* the case 4 shape on 3 sim
   nodes: `fg.workers` shows w1/w2/w3 on m1/m2/m3, and the request log shows no store or
   coordinator request per batch over 200k rows.
6. **Boot** (§6). *Use cases:* a second `p.run` on a warm node reuses the worker (same pid in
   `fg.workers`, one `started`); a rerun with nothing new makes 0 store requests; a code edit
   uploads only the changed bundle.
7. **One measurement.** Every §4 case at 0.2/20/150 ms with `benches/redesign_baseline.py` on a
   release build, the speech job at 150/170/20, and S4 on one rented 5090
   (`--label fieldgraph-step4-tts`, destroyed after the run), plus manifest bytes and commit time
   on a 15k-fragment table (threshold in §5). Reported per case: time, sequential requests, CPU left.

## 9. What is deleted

| File or function | Lines today | After |
|---|---|---|
| `node/src/commit_log.rs` (stale units, `carry`, `merged`, tests); `partitions/log.rs` | 1347 | 0 |
| `store/src/partitions/write.rs` (`prepare` on latest, `after`, `adds_a_column`, rows path) | 851 | ≈ 250 (file writers) |
| `host.rs` log build and seal (`:351–540`); `appends.rs` (100 ms window) | ≈ 300 | ≈ 120 (group commit) |
| `execution/commit.rs` `CommitSink` interval loop | 397 | ≈ 150 (publish buffer) |
| `table.rs` tail poll, `follow_system` poll, chunk timer | ≈ 110 | 0 |
| `split.rs` stop-and-wait push, `node.rs:861–878` | ≈ 150 | ≈ 80 (window) |
| `node/leases.rs` chunk loop; `server/leases.rs` chunk queue and hand-off records (`:278`, `:489–584`) | ≈ 350 | ≈ 60 (fragment sets) |
| `view.rs` parent flush and `against_committed` | ≈ 60 | ≈ 120 (live `_id` index) |
| `cells.rs` `only_new_columns`, `join_cells`, `write_cells` as rows; `live.rs` arrival fallback; `feed.rs` latest reads | ≈ 180 | 0 |
| client `has_blob` ×2 and `settle`; `env.rs` `python -c`; `Reap::Plain` | ≈ 80 | ≈ 60 (disk caches) |
| new: lease requeue and rewind on node loss, cell push to owner, ordered-part tracker, commit handler, index-lookup push | 0 | ≈ 300 |
| `runtime.rs:638–704` wiring: stages per node, cross-node edges | ≈ 70 | ≈ 270 |

That is about −4,000 lines and +1,350, a net of about −2,650, to be counted on the diff.

## 10. Riskiest assumptions

1. **Framework CPU.** At 20 ms the boot gate leaves about 25 ms of CPU for client planning, the
   catalog transaction, lease handling and dispatch; at 0.2 ms under 1 ms. Today it is about 0.5 s
   (debug). The requests behind most of it go (Lance opens, index loads, sequential SQL,
   `python -c`, git subprocesses); the rest is unmeasured until 8.7.
2. **The coordinator's in-memory heads stay current**: every write goes through it, it reloads
   them after a restart (§4.5), and a bypassing writer surfaces as a put-if-absent conflict.
