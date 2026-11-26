# Open risks about today's code, settled by reading it (2026-11-25)

Every open item and "unverified:" claim in the plan about how today's Fieldgraph code behaves,
checked against the source on main. Nothing was run: no build, test, bench or script. Line
numbers are today's tree.

Sources of the items: `redesign-requests.md` §5 (O1–O8); `plan/interfaces.md` §8 and its
"unverified:" lines; `plan/usecases-api.md` §15 (U1–U7) and its "unverified:" lines;
`plan/usecases-streaming.md` §14; `plan/usecases-storage.md` "Open items" (U1–U9);
`plan/usecases-cluster.md` K1–K16 and its "unverified:" lines; `plan/latency-throughput.md` §6;
`plan/notes-digest.md` §4 and §6.

Each item:

- **Claim**: what the plan says or left open.
- **Code**: the lines read.
- **Verdict**: confirmed, refuted or partly, and the exact behaviour.
- **Plan**: the plan file and section it changes.
- **Rewrite**: the fix in the rewrite.

"Unsettled" means reading cannot decide it; the line says what will.

Short names: `N/` = `crates/node/src/`, `C/` = `crates/coordinator/src/`, `S/` = `crates/store/src/`,
`P/` = `crates/protocol/src/`, `PY/` = `python/fieldgraph/`, `APY/` = `apps/py/src/`.

Owner decision received while writing: all old data is reimported into the rewrite. Items
about reading, migrating or refusing stores, catalogs or tables written by today's code are
dropped (section 9). They are not code-read.

---

## 1. Index

| # | Item | Verdict | Plan sections changed |
|---|---|---|---|
| O1 | 1.1 s between lease and first batch | **settled by the second read (§11)**: the expand stages' `delete_orphans` prologue runs SQL on the node, 3 sequential catalog queries on a lazily opened Postgres pool; no missed wake-up, no `uv.lock` | requests §5; usecases-cluster §A; latency-jobs §1 |
| O2 | 0.6 s before blob B's PUT | **settled (§11)**: slow start of the 352 KB PUT body, not a wait | requests §5 |
| O3 | 0.65 s before the conflict retry's LIST | settled in risks-lance R4 (Lance's `SlotBackoff`) | requests §5 |
| O4 | dispatch awaits `progress` | refuted for whole jobs; **settled (§11)**: cut's batch waited for one GET of its cache's `page_lookup.lance` | requests §2.2, §5 |
| O5 | Lance `list_manifest_locations_since` answered from memory | confirmed: exists, used on commit, already answered from memory on the coordinator | requests §5; interfaces §5.3 |
| O6 | the 49 KB lease | **mostly settled (§11)**: JSON frame; manifests are written as JSON number arrays (≈ 3.2 B per byte); exact split needs one print | requests §5; usecases-cluster K15 |
| O7 | rerun with an external input over its gate | a design decision, not code | requests §5 |
| O8 | the trace predates two commits | needs a run | requests §5 |
| R1 | `put_blob` copies or links | confirmed: hard link, copy if that fails | usecases-storage §5 |
| R2 | editable update and delete storage | settled: update in place, delete by deletion file, re-append = Lance `Update` | interfaces §8 Q3, §4 |
| R3 | `Reap::Plain` | refuted: gone; processes stay warm 5 min | usecases-api U6, UA014 |
| R4 | where duplicate `_id` is checked | settled: six places; prepared parts are not re-checked at the coordinator commit | usecases-api U2, UA006, UA043 |
| R5 | `last_resume` flushes before a resume retry | confirmed | usecases-streaming §14 #12 |
| R6 | `actor_open` polls every 50 ms | confirmed, and opens are serialized across projects | usecases-streaming §14 #5 |
| R7 | secrets fetch path | confirmed: one coordinator round trip per batch per secret, no cache | usecases-api U3, UA041; usecases-cluster §J |
| R8 | `p.diagram` reads table bytes on the coordinator | confirmed; the test does not cover it | usecases-api U4, UA081 |
| R9 | refresh slice SQL at planning | confirmed: the coordinator runs it | usecases-storage U1 |
| R10 | "up to N rows" | confirmed: whole-table row counts, read from the store | usecases-api UA074, UA087 |
| R11 | stored-recipe lookups before submit | confirmed: 1 + 2 × jobs sequential requests plus a blob read | usecases-api UA065, UA086, UA087 |
| R12 | queue order of jobs | confirmed: `HashMap` order | usecases-cluster K7 |
| R13 | `jobs.json` rewrite | confirmed, and it also holds every plan's manifests, files and blob bytes | usecases-cluster K11 |
| R14 | protocol version check | partly: a version filter only after `fg update` | usecases-cluster K10 |
| K1 | immediate re-lease on node disconnect | confirmed | usecases-cluster K1 |
| K2 | split home loss fails the job | confirmed | usecases-cluster K2 |
| K3–K16 | other cluster items | section 4 | usecases-cluster |
| §4 bugs | open bugs of notes-digest §4 | section 8: each row says present, partly, fixed or unsettled | notes-digest §4 |

---

## 2. Path items O1–O8 (`redesign-requests.md` §5)

### O1. 1.1 s between the lease and the first batch

- **Claim**: sp.proc 523–537: stages start at 428.31 and the first progress comes at 429.52. Nothing is in
  either log for 1.1 s.
- **What the trace cannot see.** Two channels are in neither log:
  - The node's catalog queries. The sim's catalog is Postgres on the coordinator's machine
    (`benches/cluster_sim.py:636` `FG_CATALOG=postgres://fg@coord:…`). `set_rtt` puts every link at
    150 ms (`benches/redesign_baseline.py` `set_rtt`). So each node catalog query costs at
    least 0.15 s, and the store log (`sp.log`) and the message log (`sp.proc`) show none of them.
  - The shm frames between node and worker.
- **Code path from `Lease` to the first `Batch` (a warm worker; the 150 ms run is the second job
  of `case_speech`, after a cold run at 0.2 ms, `benches/redesign_baseline.py:336–372`):**
  1. `N/node/coordinator.rs:182–228`: `register`, then a task runs `lease`.
  2. `N/node/leases.rs:79–92`: `project()`, cached after the first lease
     (`N/node/coordinator.rs:290–347`: on a cold project, `Store::open_with`, `Catalog::open`,
     `load_placement`). `load_placement` runs again only when the plan has stores or the node
     placed some (`:85–87`). `latest_version` runs for each live table (`:90–94`).
  3. `N/node/coordinator.rs:349–369` `start_share` → `ensure_workers`
     (`N/node/processes.rs:103–176`) → `resolve_env` (`N/node/processes.rs:13–75`):
     - caches `plan.blobs` (`:22–26`);
     - unpacks the bundle if it is not marked unpacked (`:44–51`);
     - when the code root has `uv.lock`, runs `env::build`, which calls `python.request_and_version()`
       before it checks `.fg-ready` (`N/env.rs:110`, `:116`). For the node's own Python that spawns
       `python -c "import sys; print(sys.version)"` (`N/env.rs:68–82`) on every lease.
       unverified: whether the bench code root has a `uv.lock`; the bench writes its module to a
       temp dir, so most likely not, and the path then returns at `N/node/processes.rs:62–69`.
  4. `N/node/processes.rs:566–630` `assign_all`/`assign`: one `Assign` per op of the worker
     (15 in the speech job) is sent with no reply awaited. The process is then marked assigned
     (`:629`).
  5. The stages start (`N/node/leases.rs:288–311`). The first batch takes a process through
     `JobPool::acquire` (`N/pool.rs:356–422`). That loop tries `try_local`, then waits on
     `node.notify` with a 1 s timeout (`:420`). A wake-up that is missed costs up to 1 s.
     unverified: whether a wake-up is missed here. `assign_all` calls `notify_waiters` (`N/node/processes.rs:580`),
     and the `Notified` future is created before each try (`N/pool.rs:368`). So no miss is visible in the code.
  6. Worker side (`PY/workers/process.py:355–371`): one receive loop handles `Assign`
     synchronously before any `Batch` behind it.
     - `_Code.load` (`:149–186`): for a bundle not unpacked in the worker's own cache
       (`~/.cache/fieldgraph/bundles`, separate from the node's), it fetches the bundle and untars
       it (`:155–166`). For a new `entry` (call sites; new per job), it fetches the entry and
       unpickles it (`:177–186`). Unpickling imports the op modules.
     - For a class op, the instance is built on Assign (`:364–366` → `PY/workers/inprocess.py:388–397`),
       which runs the user's `__init__`. The speech bench has no class op.
  7. Catalog queries the node makes during a job (each ≥ 0.15 s in the sim; where they run is
     below):
     - `S/sql/engine.rs:357–360`: `current_recipes` for every SQL query without pinned recipes.
     - `S/sql/engine.rs:452`: `catalog.view(local)` for every table a query names.
     - `N/execution/stages/table.rs:680`: `coverage` when the plan carries none for the table
       (it carries none over 10,000 rows: `C/coordinator.rs:1166`).
     - `N/execution/stages/view.rs:516, 782, 908, 1183, 1197`: call and drop lookups.
     - `N/execution/stages/view.rs:596`: `reserve_positions`.
- **Verdict: partly.**
  - The code path is known.
  - No sleep or poll on it explains 1.1 s for a warm worker, except the 1 s acquire timeout if a
    wake-up is missed.
  - Node catalog round trips (≥ 0.15 s each in the sim) are a candidate only. None of the
    calls in step 7 is shown on the path of the first op's first batch:
    - `yt_search` has 2 rows, so its coverage comes from the plan (`C/coordinator.rs:1166`),
      not from `table.rs:680`;
    - the view-side calls are downstream of `rate`;
    - `scrape` runs in the expand stage, whose start makes no catalog call
      (`grep catalog` in `N/execution/stages/expand.rs` and `N/execution/runtime.rs` finds only
      `fg_catalog_now`, a clock).
  - So the candidates are, in no order:
    - a missed wake-up in `acquire` (≤ 1 s);
    - the worker's `Assign` handling;
    - `python -c` in `env::build`, if a `uv.lock` exists;
    - catalog calls not found by this read.
  - No split of the 1.1 s over them is derived here.
  - Unsettled until one run logs: catalog query start and end on the node; the worker's `Assign`
    start and end; the first `Batch` send. **Superseded by §11 O1: settled by reading; the
    expand prologue's `delete_orphans` SQL makes 3 catalog queries (the "no catalog call" line
    above is wrong).**
- **Plan**:
  - `redesign-requests.md` §2.3 and §5 O1.
  - `usecases-cluster.md` §A (line 149: "their time").
  - `latency-jobs.md` §1 (boot).
  - Each count of node requests must add node↔catalog queries, which no plan file counts today.
- **Rewrite**:
  - Nodes make no catalog queries; everything a stage needs comes in the lease (step4 §6 "plans
    from memory"). Recipes, views, coverage, drops and positions go in `LeaseSpec`.
  - Assign carries everything; the worker loads call sites off its receive loop, so a `Batch` is
    never queued behind an import.
  - The env check reads `.fg-ready` before it spawns Python.
  - Acquire waits on a channel, not on a 1 s poll.

### O2. 0.6 s before blob B's PUT, after the cell PUT

- **Claim**: sp.log 435 → 436.
- **Code**:
  - `put_blob` from a worker → `N/node/worker_link.rs:410–415` → `S/blobs.rs:153–176`
    `put_file_later`: hash, link into the disk cache, add to `pending`. It writes nothing to the
    store.
  - A pack is written by `settle_where` (`S/blobs.rs:218–244`) in three cases:
    1. The commit-log flush of the log whose rows name the blob: `N/commit_log.rs:391–394`
       `tables.settle_blobs_of(&writes)`, run in parallel with the cell prepares
       (`try_join`). It goes through `S/tables/handle/stores.rs:98–124` → `settle_these`.
    2. More than 256 MiB pending (`S/blobs.rs:34`, `:178–193`).
    3. `put_result` for call values (`N/execution/runtime.rs:76–92`).
  - Before its PUT, `write` (`S/blobs.rs:293–379`) runs `lookup(&hashes, true)`: a fresh
    dataset open (`:485–507`) and a filtered scan of `blobs.lance` (`:447–483`).
  - `settle_where` holds the per-process `writing` lock (`:219`). Only one pack is written at a
    time per process.
  - The node's log task sends one log at a time. It waits for `flush` (`N/commit_log.rs:262–285`).
    A log not marked urgent waits for the next tick of `commit_interval` (`:240–245`, `:224–227`).
- **Verdict: partly.**
  - The trigger is the log flush. The PUT starts after `lookup(fresh)` returns, and after any
    other settle holding `writing`.
  - The cell PUT and the blob PUT of one flush start together. So a 0.6 s gap means one of these:
    - (a) `lookup` took 0.6 s with no store request: an open and a scan served from the Lance
      session cache, or CPU. That is unlikely at that size.
    - (b) Another settle held `writing`: a `put_result` or an earlier log's pack.
    - (c) The cell PUT and the blob PUT belong to different logs. Blob B's log then waited for
      the previous log's flush and its tick or 20 ms urgent window.
  - Unsettled: tell them apart with a log line at `settle_where` entry, at `writing` acquired and
    at the PUT, and the log sequence number of each PUT. **Superseded by §11 O2: none of the
    three; slow start of the 352 KB body.**
- **Plan**: `redesign-requests.md` §5 O2: the cause is one of the three above; P1 (pack inline)
  removes all three.
- **Rewrite**: blobs ride the publish. A pack under 256 KB goes inline; a larger pack is PUT by
  the node as soon as it is full, with no lookup first (the coordinator dedups by hash at commit).
  No per-process writer lock.

### O3. 0.65 s before the conflict retry's LIST

- **Claim**: sp.log 521 → 522: Lance's retry backoff.
- **Verdict**: not settleable by reading Fieldgraph. The retry is inside Lance's
  `commit_transaction` loop (lance-13.0.0 `src/io/commit.rs:1582` onward). P2 (one commit per
  table in flight) removes the conflict, so the backoff never runs.
- **Plan**: none beyond §5.

### O4. Cut's first batch waited for progress replies

- **Claim**: sp.proc 666–683; "progress must never be awaited".
- **Code**:
  - Every stage reports through `ctx.control.progress(...)`
    (`N/execution/stages/expand.rs:619`, `table/compute.rs:139, 442`, …).
  - On a cluster it is `RemoteControl::progress` → `ProgressReports::add`
    (`N/node.rs:1069–1075`): it is synchronous, adds to a map and wakes a reporter task.
  - The reporter task (`N/node/leases.rs:116–125`) sends one `progress` request per op,
    joined (`N/node.rs:1083–1094`).
  - Only `take()` waits on sends: at a partition lease's end (`N/node/leases.rs:255`) and the
    final `flush.send()` at job end (`:296`, `:314`).
- **Verdict: refuted** for an unsplit job. Dispatch never awaits progress.
  - The expand stage awaits its sink write before it sends children downstream
    (`expand.rs:610–613`). A sink write on a cluster is `commit(...)` per write
    (`N/execution/commit.rs:212–215`). That call waits only for room in the node log's budget
    (`N/commit_log.rs:89–92`, 2 × `commit_bytes`), not for a log.
  - What cut's first batch actually waited on is unsettled. The progress reply right before it
    may be a coincidence on a single connection. Settle with a log line at cut's `acquire`
    start and end and at its `Batch` send. **Superseded by §11 O4: one GET of the cache's
    `page_lookup.lance`.**
- **Plan**: `redesign-requests.md` §2.2: drop the "1 step 0.15" progress line from the speech path
  count until a run shows a wait.
- **Rewrite**: progress stays fire-and-forget, sent at most once per second (redesign §6f).

### O5. Lance's "newer manifests" listing answered from memory

- **Code**:
  - The method exists on Lance's `CommitHandler` (lance-table-13.0.0 `src/io/commit.rs:970`).
  - Lance calls it on every commit, through `load_new_transactions` (lance-13.0.0
    `src/dataset.rs:3585`), which `commit_transaction` calls (`src/io/commit.rs:1522`).
  - Fieldgraph's `HeadsHandler` already answers it from memory: an empty stream when the head
    it holds equals `since_version` (`S/session.rs:297–310`).
  - `head()` answers only when the handler is trusted (`S/session.rs:170–175`). The coordinator
    sets that (`C/server.rs:562` `trust_heads()`).
- **Verdict: confirmed**, and already done today on the coordinator.
- **Plan**: `redesign-requests.md` §5 O5 is closed; interfaces §5.3 step 4 holds.
- **Rewrite**: keep `HeadsHandler` (`S/session.rs`) as the coordinator's commit handler.

### O6. The 49 KB lease

- **Code**:
  - `Message::Lease` carries the whole `JobPlan` (`N/node/coordinator.rs:182–193`).
  - `JobPlan` (`P/graph.rs:463–560`) holds:
    - `graph`;
    - the manifests of every head (`C/coordinator.rs:1156–1159`);
    - `files`: the caches' manifests and index files, up to 12 KiB (`C/coordinator.rs:41`, `:1150–1155`);
    - `coverage` rows for tables up to 10,000 rows (`:1160–1174`);
    - `slices`;
    - `blobs`: the bytes of every blob the client sent with the run (`C/host.rs:1120`, `:1137`).
  - The plan has no `serde(skip)` field (`P/graph.rs`).
- **Verdict: partly.**
  - The contents are known.
  - The split of the 49 KB over graph, manifests, files and blobs is unsettled.
  - unverified: whether a rerun's client sends its bundle again. Settle by printing the sizes of
    the serialized plan's fields once. **Superseded by §11 O6: the bundle is sent once per
    client; manifests travel as JSON number arrays; only the exact split needs a print.**
- **Plan**: `redesign-requests.md` §5 O6; `usecases-cluster.md` K15; interfaces §3 `Lease` row.
- **Rewrite**:
  - `LeaseSpec` without the graph when the node has its hash (interfaces Q9).
  - Manifests of the leased fragments only.
  - No blob bytes in the lease: a node fetches the bundle by hash from the client's upload or the
    store.

### O7. Rerun with an external input, 0.45 s against a 0.40 s gate

- **Verdict**: a design choice: a tag PUT in parallel with the LIST, or a gate exception. There is
  no code question. Decide before step 8.6.

### O8. The trace predates 13caa5f0 and 6dc8ef1e

- **Verdict**: needs one speech run on main. Not settleable by reading.

---

## 3. Named items

### R1. `put_blob`: copy or link into the node cache

- **Code**:
  - A local worker sends a path (`PY/workers/process.py:49–50`).
  - The node runs `put_file_later` (`N/node/worker_link.rs:410–415`).
  - `S/blobs.rs:153–176`: BLAKE3 over an mmap; `hard_link(path, tmp)`, then `copy` if the link
    fails; then `rename(tmp, cached)`. The file is pinned in the disk cache and added to `pending`.
  - A remote worker uploads 8 MiB chunks (`N/node/worker_link.rs:374–387`, `P/transport/data.rs:70–90`).
  - The worker remembers files it was handed and skips `put_blob` for an unchanged one
    (`PY/workers/inprocess.py:216–250`).
- **Verdict: confirmed: a hard link**, a copy across file systems. A blob is durable only at the next
  settle (O2).
- **Plan**: `usecases-storage.md` §5: count 0 bytes copied for a same-filesystem `put_blob`.
- **Rewrite**: keep link-then-copy. Durability moves to the publish.

### R2. How editable updates and deletes are stored (`S/tables/editable.rs`)

- **Code**:
  - **Append** (`:162–168`): rows get new `_pos` values from `reserve` → `prepare_upsert`
    (`S/tables/handle/write.rs:279–328`). When none of the ids exist, it is a Lance `Append`.
    When some exist, `replacing` (`write.rs:588–628`) builds one Lance `Update` with
    `UpdateMode::RewriteRows`: the old rows are deleted and the new fragment is added in one
    commit.
  - **Update** (`:195–214`): `prepare_cells` (`S/tables/handle/cells.rs:102–170`) rewrites the
    changed columns' files of the fragment holding the row. That is `DataReplacement`, or
    `Merge` for new columns (`write.rs:875–889`). The row keeps its fragment, address and `_pos`.
    The whole column file of that fragment is rewritten for one row.
  - **Delete** (`:215–225`): `prepare_delete` (`write.rs:333–349`), a Lance `Delete` (a
    deletion file).
  - **Literal rows** (`:169–194`): an upsert of all rows at positions `0..n`, plus one `Delete` of
    the ids no longer present, plus a `literal-<hash>` tag.
- **Verdict: settled.** An update is in place (option a of interfaces Q3); a re-append of an
  existing `_id` is a delete plus an append in one Lance `Update`. (interfaces §8 Q3 chose the
  `Update` form for edits too, since in place needs a read of the old file first; that file wins.)
- **Plan**: `interfaces.md` §8 Q3: choose (a) for updates; §4 storage layout: re-appends use
  `Update`/`RewriteRows`. Section 5.3's "deletes first" order still holds.
- **Rewrite**: the same three Lance operations. The cost of updating one row is one column file per
  changed column of its fragment.

### R3. Does `Reap::Plain` still exist?

- **Code**:
  - `grep -rn Reap crates apps` finds nothing.
  - Job end: `N/node/leases.rs:320–375`. `job_ended` → `reap_later(project, idle_after)` stops
    a project's processes only after `worker_idle` with no job of the project. The default is
    300,000 ms (`apps/fg/src/lib.rs:626–628`); an actor's job uses 0.
  - Cancel stops only the processes no other job uses (`:377–426`).
- **Verdict: refuted.** Plain-function processes stay warm 5 minutes after a job, like class ops.
- **Plan**: `usecases-api.md` U6 and UA014: drop the job-end reap; template counts need no worker
  start for a second job within 5 min.
- **Rewrite**: keep warm reuse with `worker_idle`.

### R4. Where duplicate `_id` is checked

- **Code** (six places; the coordinator checks only rows it writes itself, item 6):
  1. Client edits: `check_unique` on append and literal rows (`S/tables/editable.rs:41–49`,
     `:131`, `:165`). It runs where `Tables::edit` runs: a node runtime, or in-process in test
     mode.
  2. Yields: `N/execution/stages/yields.rs:97–110`, per batch (`seen`). The id is `idval` from
     `key=` or `<parent _id>:<index>` (`:102`); with writers, `<writer>:<id>` (`:103–105`). The
     worker supplies `__fg_idval` (`PY/workers/inprocess.py:617–630`).
  3. Store writes:
     - `dedupe_rows` within one write (`S/tables/handle.rs:405–425`);
     - `check_duplicates` against committed rows (`S/tables/handle/read.rs:505–518`), called in
       `prepare_upsert` (`write.rs:303–304`). That runs on the node at prepare time.
     - The rule in `duplicate` (`handle.rs:381–392`): an error only for the same job at another
       `_pos`, or another `_parent`. Otherwise the later row wins.
  4. Views:
     - per batch in `finish_batch` (`N/execution/stages/view.rs:569–577`);
     - for views whose ids may repeat (unions, arms not keeping their driving input's `_id`):
       a full `GROUP BY _id HAVING count(*) > 1` query after the flush (`view.rs:1866–1868`,
       `:2010–2030`). That is after the rows are committed.
  5. The Python client has no duplicate check (`grep -i duplicate` in `PY/*.py`,
     `PY/graph/*.py` and `PY/tables/*.py` finds none).
  6. `write_rows` (`S/tables/handle/write.rs:93–160`): `dedupe_rows` when it creates a table
     (`:120–122`), `dedupe_rows` plus `check_duplicates` for `Rows::New` (`:147–149`), and the same two for `Rows::Merge` into an existing table (`merge_rows`, `:393–402`). It runs
     in the process that writes rows unprepared. On a cluster that includes the coordinator: an
     edit's unprepared upsert in `commit_edit` → `upsert_rows` (`S/tables/editable.rs:258`,
     `write.rs:9–11`). The prepared parts of a node's log are not checked again at the
     coordinator's commit.
- **UA043**: for literal rows, `coord.reserve(table, 0)` (`editable.rs:134`) runs before
  `check_unique` (`:167`). `reserve` writes a catalog `tables` row of kind `editable`
  (`C/host.rs:1070–1073`). So a refused duplicate literal leaves a declared, empty, editable
  table: "nothing written" is false today.
- **Verdict: settled.** Prepared writes are checked on the node at prepare time; only rows the coordinator writes itself (unprepared edits) are checked there. A view whose ids may repeat
  finds duplicates only after commit.
- **Plan**:
  - `usecases-api.md` U2 and UA006: today, the node at prepare for job writes; the coordinator only for unprepared edit rows.
  - UA043: today the check is on the node, after a catalog write; the target checks in the
    client before sending.
- **Rewrite**:
  - The client checks literal and appended rows before sending.
  - The node checks within its parts.
  - The coordinator's commit checks across parts (interfaces §5.3), before the manifest, so no
    duplicate is ever committed.
  - No catalog write before the check.

### R5. `last_resume` flushes the call's table before a resume retry

- **Code**: `N/execution/stages/stream/call.rs:292–303`: `ctx.sink(t).flush().await` before
  `yield_points`. It is called on each retry (`:267`) and at call start (`stream.rs:751`).
- **Verdict: confirmed.** Each retry waits for a commit of the yields so far.
- **Plan**: `usecases-streaming.md` §14 #12 stands as written.
- **Rewrite**: resume from the node's in-memory last yield while the node lives; read the store only
  after a node loss.

### R6. `actor_open` polls every 50 ms

- **Code**:
  - `C/server/actors.rs:22–62`: a global `OPEN` mutex (`:18`) serializes every actor open
    across all projects, through `submit`. It then polls `home_of(job)` every 50 ms (`:60`), up
    to 120 s.
  - On the node, `actor()` (`N/node/actors.rs:34–60`) waits on `pn.actors.wait(…, 200 ms)`, or
    sleeps 50 ms while the project is not open.
- **Verdict: confirmed.** It adds up to 50 ms after placement. Opens of unrelated actors wait for
  each other.
- **Plan**: `usecases-streaming.md` §14 #5. Add: the global open lock.
- **Rewrite**: reply when placement picks the node (a notify). Lock per (project, actor name).

### R7. Secrets fetch path

- **Code**:
  - Worker: `_secret` reads `os.environ`, then `self.project._runtime.secret(name)`
    (`PY/workers/inprocess.py:410–418`), with no cache. `_resolve(node.consts)` runs in
    `_setup` for every batch (`:422–433`, called at `:499`, `:665`). A class op resolves `init`
    once per instance (`:388–397`).
  - Node: `worker_request` "secret" calls the coordinator each time (`N/node/worker_link.rs:432–439`).
  - Coordinator: `host.secret` is a catalog lookup (`C/server/calls.rs:325–328`, `C/secrets.rs:47`).
- **Verdict: confirmed.** A per-row or batched function op with an `fg.secret` constant costs one
  node → coordinator round trip per batch per secret, unless the worker's environment has the
  variable.
- **Plan**:
  - `usecases-api.md` U3 and UA041: per batch, not per process.
  - `usecases-cluster.md` §J (line 1173) and K9: add a cap.
- **Rewrite**: the coordinator puts the sealed secrets the job's ops name in the lease. The worker
  gets them with `Assign`.

### R7b. `Value` arguments

- **Code**:
  - `_NodeServices.get` (`PY/workers/process.py:52–63`) sends a "value" request on every call.
  - The node asks the coordinator `latest_call` each time (`N/node/worker_link.rs:417–431`).
  - Per batch for a function op through `_resolve` (above).
- **Verdict: confirmed: no cache.**
- **Plan**: `usecases-api.md` line 887.
- **Rewrite**: the lease names each Value's result blob; the worker caches it per job.

### R8. `p.diagram` store reads on the coordinator

- **Code**:
  - A cluster client sends "draw" (`APY/client.rs:497`). The coordinator handles it in
    `C/server/calls.rs:561–564` → `C/host.rs:1386` → `C/diagram.rs:63–67` → `sample`
    (`:336–410`).
  - `sample` runs one query per box, one after another: `SELECT * FROM t ORDER BY _pos LIMIT n`.
    The coordinator's own `SqlEngine` runs them, which reads table data files from the store.
    `ORDER BY _pos LIMIT` scans every row's `_pos` (a top-k).
  - `tests/test_workers.py:2497–2531` (`test_the_coordinator_reads_no_table_or_blob_bytes`)
    covers uploads, `p.sql` and `p.get` only, not `draw`.
- **Verdict: confirmed.** The coordinator reads table bytes for `p.diagram`, sequentially per box.
- **Plan**: `usecases-api.md` U4 and UA081.
- **Rewrite**: sample rows come from a data node, as `p.sql` does. One query for all boxes; first
  rows by fragment order, not a top-k. Extend the named test to call `p.diagram`.

### R9. Refresh slice SQL at planning

- **Code**: `C/coordinator.rs:1175–1186`, `slice_ids` (`:1224–1246`). The coordinator runs
  `SELECT _id FROM (<slice>)` on its own SQL engine for each sliced op, sequentially. It ships
  every id in `JobPlan.slices` (no size bound).
- **Verdict: confirmed.** The coordinator reads table bytes, and the plan grows with the slice.
- **Plan**: `usecases-storage.md` U1 and UD014: today the coordinator reads; lines 355 and 387 are
  settled.
- **Rewrite**: the leased node evaluates the slice at the job's pinned versions. The lease carries
  the SQL, not the ids.

### R10. The "up to N rows" count

- **Code**:
  - Coordinator planning error: `C/coordinator.rs:1619–1632`. For each table the stale step reads,
    `self.tables.latest(t)` then `count_rows(None)`, sequential store reads.
  - Client stored-recipe error: `PY/project.py:678–687` runs one more `p.sql` on `fg.tables.rows`.
- **Verdict: confirmed.** N is the whole row count of the tables read, not the rows to redo, and it
  costs store or coordinator requests on the error's path.
- **Plan**: `usecases-api.md` UA074 and UA087 as written.
- **Rewrite**: N from the row counts of the heads the coordinator holds. No request.

### R11. Stored-recipe lookups before submit

- **Code**:
  - `PY/project.py:625–638` `_stored_columns`: one `p.sql` on `fg.recipes`.
  - Then per defining job, `_recipe_column` (`:652–692`): `job_graph` (`:655–657`, cached per
    job), `_sites` (`:721–738`): `job_code` and a blob read of the call-site pickle, plus a full
    `reached()` re-walk of the op's code (`:670`).
  - All sequential.
- **Verdict: confirmed:** 1 + 2 × (defining jobs) client↔coordinator requests plus one blob
  read each, before submit.
- **Plan**: `usecases-api.md` UA065, UA086 and UA087 as written.
- **Rewrite**: one lookup returning, per stored column, its recipe, graph node, call-site blob hash
  and row count.

### R12. Queue order of jobs (K7)

- **Code**: `C/server.rs:282` `jobs: Mutex<HashMap<String, JobEntry>>`.
  `lease_waiting` (`C/server/nodes.rs:298–320`) iterates that map.
- **Verdict: confirmed.** Waiting jobs are leased in hash order, not in submit order.
- **Plan**: `usecases-cluster.md` K7 and UC072 as written.
- **Rewrite**: a queue ordered by submit time (or a `BTreeMap` keyed by `(submitted, id)`).

### R13. `jobs.json` rewrite (K11)

- **Code**:
  - `C/server.rs:437–448` `save`: serializes every unfinished `JobEntry` and writes the whole
    file, then a rename. It is synchronous `std::fs::write` inside async handlers. There are
    17 call sites in `C/server*.rs`.
  - `JobEntry` (`C/server.rs:126–150`) holds the full `JobPlan`. The plan has no skipped field
    (O6). So each save also writes every unfinished job's graph, manifests, cache files, coverage
    and the client's blob bytes.
- **Verdict: confirmed, and worse than K11 says.** The bytes per save grow with the plans, not
  just with the number of jobs.
- **Plan**: `usecases-cluster.md` K11 and UC071; interfaces §5.6 (restart recovery).
- **Rewrite**: persist only ids, generations, cancel flags and the run request's hash, appended
  per change. A plan is rebuilt from the catalog and Lance on restart.

### R14. Protocol version check (K10)

- **Code**:
  - `Message::Hello` (`P/message.rs:82–100`) has no protocol version.
  - A node sends its release in `join` (`N/node.rs:503`). The coordinator records it
    (`C/server/nodes.rs:127`).
  - The coordinator uses it only in `working_nodes` (`C/server/nodes.rs:367–372`) when an
    `fg update` version is set. Otherwise `current` is always true (`C/server/version.rs:22–27`).
  - Clients and worker processes send no version.
- **Verdict: partly.** A node of another release gets no new work only after `fg update`. Nothing
  else checks.
- **Plan**: `usecases-cluster.md` K10 and §Q.
- **Rewrite**: `Hello` carries a protocol number. A mismatch is refused with a message that names
  both versions.

### K1. A dropped node connection re-leases at once

- **Code**:
  - When a node's connection ends, `node_left` runs (`C/server.rs:715–717`).
  - Its partition leases go back to the queue (`C/server/nodes.rs:236–247`).
  - Its unsplit jobs lose `home` (`:263–270`) and `lease_waiting` re-leases them immediately
    (`:296`).
  - The grace `rejoin_until` applies only to jobs reloaded at coordinator start
    (`C/server.rs:291–295`, `:428`; `nodes.rs:305–309`).
  - Dead-peer detection: TCP keepalive after 2 s idle, 2 s interval, 4 probes; `TCP_USER_TIMEOUT`
    10 s (`P/transport/liveness.rs:14–28`).
  - A node rejoins with backoff from 100 ms, doubling to 2 s (`N/node/coordinator.rs:101–131`).
- **Verdict: confirmed.** A short network blip re-runs the node's unsplit jobs elsewhere while
  the old node may still run them. The old node's writes are then fenced by generation
  (`check_generation`, `C/server/calls.rs:262`).
- **UC (line 399)**: a node killed after its last log but before `finished` re-runs the job: the
  job loses `home` and is leased again (`nodes.rs:263–270`). Its committed cells make the re-run
  mostly cache hits.
- **Plan**: `usecases-cluster.md` K1, UC007 and line 399.
- **Rewrite**: the grace G applies to every lost connection (redesign-step4 §4.5), not only after
  a restart.

### K2. Losing the home node of a split job fails it

- **Code**: `C/server/nodes.rs:248–287`: `orphaned` jobs are removed and recorded `NodeLost`
  ("the node runtime running its non-per-row steps … was lost"), then `finish(Failed)`.
- **Verdict: confirmed.**
- **Plan**: `usecases-cluster.md` K2, UC010 and UC016.
- **Rewrite**: re-lease the home part. The leases keep running and resend from their unacked
  window.

---

## 4. Other cluster items (`usecases-cluster.md`)

### K3. A cut between two nodes that both reach the coordinator

- **Code**:
  - `PushOutlet::push` (`N/node.rs:954–972`) awaits one `push` call per batch (stop-and-wait,
    `N/execution/split.rs:342–347`).
  - It returns the call's error, which fails the lease's run (`N/node/leases.rs:226–242`).
  - Nothing retries.
- **Verdict**: confirmed: a failed push fails the lease. That settles UC line 578. There is no
  rule for the cut itself.
- **Plan**: `usecases-cluster.md` K3, UC029 and line 578.
- **Rewrite**:
  - The `Pipe` retries with the same key and delivers in order (§6f).
  - After the store-wait deadline (K5), the lease is re-leased to a node that reaches the home.

### K4. A stopped (SIGSTOP) node is not detected

- **Code**:
  - `P/transport/liveness.rs:6–7`: "A stopped (SIGSTOP) process still has its kernel answer for
    it".
  - Only partition leases have a clock: hand-off after `FG_HANDOFF_MS`, default 30 s
    (`C/server/leases.rs:4–12`). An unsplit job's home has none.
- **Verdict**: confirmed. Settles UC line 420.
- **Plan**: `usecases-cluster.md` K4 and UC020.
- **Rewrite**: lease liveness from progress. A lease with no progress or publish for a deadline is
  re-leased.

### K5. Store waits need a deadline

- **Code**: `crates/store` sets no `RetryConfig` or `ClientOptions` (`grep` finds none), so
  object_store's defaults apply.
- **Verdict**: confirmed: no deadline of Fieldgraph's own. Settles UC line 604.
- **Plan**: `usecases-cluster.md` K5, UC030 and UC031.
- **Rewrite**: one store client with a per-request deadline. When it expires, the wait shows its
  reason (redesign rule 12).

### K6. `fg wait` and a new `cancelling` status

- **Code**:
  - `apps/fg/src/lib.rs:761–766`: succeeded 0, queued/running 2, partial 3, everything else 1.
    So `cancelling` would exit 1.
  - A connection error exits 1 too: `main` returns `anyhow::Result` (`apps/fg/src/main.rs:1–3`).
- **Verdict**: confirmed. Settles UC line 1369.
- **Plan**: `usecases-cluster.md` K6 and UC073: no new status value, as that file decides.
- **Rewrite**: keep the exit codes.

### K7. Queue order

See R12.

### K8. `job.logs(follow=True)` re-reads every line

- **Code**: `PY/project.py:146–160`. Each loop:
  - re-reads every line of the job (`SELECT line FROM fg.logs WHERE job = ?`);
  - asks `status` once more;
  - waits 0.2 s.
- **Verdict**: confirmed. The work per loop grows with the job's log.
- **Plan**: `usecases-cluster.md` K8 and UC074.
- **Rewrite**: query only lines after the last time seen (`time > ?`), and wait on the job's end or
  new lines.

### K9. No §6c cap for some requests

- **Code**:
  - `secret`: see R7.
  - `check_peer`: once per incoming connection, not cached across connections
    (`N/node/peers.rs:6–21`, `:85–90`). Settles UC line 1130.
  - `check_ticket`: once per client data connection (`N/node/peers.rs:128`).
- **Verdict**: confirmed as the plan says.
- **Plan**: `redesign-requests.md` §6c: add caps.
  - `secret`: 0 per job once the lease carries secrets.
  - `check_peer`: 1 per new peer connection.
  - `check_ticket`: 1 per client data connection.
- **Rewrite**: secrets in the lease. A node caches peer answers per certificate for the
  connection's life.

### K10. Protocol version check

See R14.

### K11. `jobs.json` rewrite

See R13.

### K12. A restarted coordinator does not know fragment leases

- **Code**: `JobEntry.chunks` and `placed` are `#[serde(skip)]` (`C/server.rs:136–141`).
- **Verdict**: confirmed.
- **Plan**: `usecases-cluster.md` K12 and UC022.
- **Rewrite**: running nodes report their leases in `Hello`/rejoin. Rejoin already sends
  `(job, generation)` for whole jobs (`N/node/coordinator.rs:104–112`); extend it to fragment
  leases.

### K13. The docs disagree

- **Code**:
  - The relay joins after 1 s (`P/transport/data.rs:112` `RELAY_AFTER`). The direct dial gives up
    after 3 s (`:110` `DIRECT`). Both docs are half right. Settles UC line 639.
  - Token revoke is implemented: `fg token revoke ID` (`apps/fg/src/lib.rs:222–225`,
    `:870–871`). `docs/features/auth.md:158` is stale. Settles UC line 1083.
- **Verdict**: settled.
- **Plan**: `usecases-cluster.md` K13, UC032 and UC059: use 1 s / 3 s; token revoke exists.
- **Rewrite**: keep both. The docs are fixed with the rewrite.

### K14. Docker kill and k3s pod delete are untested

- **Code**:
  - Docker `kill_at` is tested against a mock Engine API (`N/docker.rs:79` onward, `:187–195`).
  - `kube::delete_pod` (`N/kube.rs:29`) has no test; the module test covers pod creation only.
- **Verdict**: partly.
- **Plan**: `usecases-cluster.md` K14 and UC038.
- **Rewrite**: keep the code. New test: a mock API server for `delete_pod`, as the Docker one.

### K15. The 49 KB lease paid slow start

See O6.

### K16. `test_continuous_dedup_resumes_from_its_last_yield_after_a_node_kill` fails with `VersionGone`

- **Code**: the test exists and is not skipped (`tests/test_workers.py:1562`).
- **Verdict**: the cause is unsettled by reading; a run settles it.
- **Plan**: `usecases-cluster.md` K16 and UC012.
- **Rewrite**: the resume path (R5) and gc pinning must make it pass.

### Other cluster lines

- **TLS round trips** (UC line 22):
  - Both ends use rustls with `with_safe_default_protocol_versions` (`P/transport/tls.rs:148`,
    `:177`), so TLS 1.3 is negotiated: one round trip. A dial is 3 steps.
  - Plan: as written. Rewrite: keep.
- **Client data connection reuse** (UC line 1247):
  - Confirmed: `APY/client.rs:106–124` keeps `data` and redials only when it is closed.
  - Plan: 1 RTT per later query, as written. Rewrite: keep.
- **A node blocks compute when its log is not acked** (UC line 621):
  - Confirmed. Commits hold node buffer room until their log is registered, at most 2 ×
    `commit_bytes` (`N/commit_log.rs:89–92`, `:127–134`). Submitters wait for room (`:194`, up to
    `LONG` before a warning).
  - Plan: UC line 621. Rewrite: the publish buffer keeps the same bound (2 × the part size), so a
    slow coordinator slows compute, with the wait named.
- **Order of `finish` and the cancel flag** (UC line 717): partly.
  - `cancel` sets `j.cancelled` and saves `jobs.json`. It ends the job at once only if no node runs
    it, and sends `Cancel` to the project's nodes (`C/server/calls.rs:516–550`).
  - `finished` takes the node's status as given (`:270–274`). For an unsplit job it does not check
    `j.cancelled`. So a job that ends `succeeded` on its node just as a cancel arrives is recorded
    `succeeded`.
  - Plan: UC line 717.
  - Rewrite: the coordinator's cancel flag wins over a later `succeeded`.
- **Test hook to stop the coordinator between the manifest PUT and the ack** (UC line 489):
  - None exists: no crash or fail-point variable in `crates`, `apps` or `PY`.
  - Plan: UC line 489.
  - Rewrite: a test-only hook (an env variable read once at start) in the commit path.
- **Re-lease after the node's last log but before `finished`** (UC line 399): see K1.

---

## 5. `usecases-api.md` items

U1, U2 and U7 are design decisions, not code; U2's "today" is R4. U3 is R7, U4 is R8, U6 is R3.

### U5. Params switch back: `Restore` or a rewrite

- **Code**:
  - `earlier` (`N/execution/stages/view.rs:903–962`) finds the earlier succeeded run by key
    (`call_by_key`, a node catalog query).
  - It scans that version's rows and stages them with this job's `_job`.
  - `commit` (`:965–`) writes them again.
- **Verdict**: settled: a rewrite of every row, not a Lance `Restore`.
- **Plan**: `usecases-api.md` UA054: today's count is a full read and write of the view.
- **Rewrite**: commit a data-free copy of the earlier manifest's fragments, plus `_job` as a
  column file when it must change.

### UA005. Where yield ids are derived

- **Code**: `N/execution/stages/yields.rs:95–110` (R4, item 2).
- **Verdict**: settled.
- **Plan**: UA005 "Today's code".
- **Rewrite**: keep the id rule.

### UA020. The cost call

- **Code**: `costs` (`N/execution/stages/misses.rs:321–346`) sends `call_costs`, a `Batch` of mode
  `costs`, and awaits it before packing.
- **Verdict**: confirmed: its own shm round trip.
- **Plan**: UA020: one more shm round trip per request; 0 network.
- **Rewrite**: the worker returns costs as part of the first reply of a queue window, or computes
  them in the same frame. Keep it one shm round trip at most.

### UA023. The retry loop

- **Code**: `N/execution/stages/mod.rs:130–170`. The backoff starts at 100 ms, doubles per
  attempt, and is at least half the last attempt's time (`:139`, `:162`).
- **Verdict**: settled.
- **Plan**: UA023: 100 + 200 ms holds for fast attempts.
- **Rewrite**: keep.

### UA037. The fused router

- **Code**: the row split is on the node: `JobPool::fused_slots` and `dispatch` (`N/pool.rs:322–336`,
  `:754–816`). There is no fused router in the Python worker.
- **Verdict**: settled.
- **Plan**: UA037: "Today's code" names `pool.rs`.
- **Rewrite**: keep routing on the node.

### UA040. The reduce stage file

- **Code**: N→1 calls run in `N/execution/stages/stream.rs` (with `runtime.rs` and `worker.rs`).
  There is no separate reduce stage file.
- **Verdict**: settled.
- **Plan**: UA040: "Today's code" names `stream.rs`.
- **Rewrite**: the stage driver's N→1 variant.

### UA043

See R4.

---

## 6. Streaming and storage items

### `usecases-streaming.md` §14

- **#5**: R6. **#12**: R5.
- **#2 / US017. Two concurrent first runs of one call.**
  - Code: `drop_after` (`N/execution/stages/stream/call.rs:330–392`) deletes the partition's yields
    whose `_call` is not one of this run's calls (`:357–361`). It does not check whether that call
    is still running. `record_call` upserts with no owner check (`C/coordinator.rs:2107–2128`).
  - Verdict: confirmed: the second job can delete the first's yields.
  - Plan: `usecases-streaming.md` US017 and §14 #2; streaming line 393 ("Today's code") is settled.
  - Rewrite: the later job waits for the call's end (the rule §14 proposes), checked by the
    coordinator from the call's `Running` record.
- **Loops are not split** (streaming line 771).
  - Code: `partitionable` returns false when `plan.loops` is not empty (`C/server/leases.rs:31–40`).
  - Verdict: confirmed.
  - Plan: streaming line 771.
  - Rewrite: keep (a loop runs on one node).
- **`keep=` refusal for a DDP op** (streaming line 587).
  - Code: `C/coordinator.rs:344–352` refuses any op that is not 1→1, a DDP group included, with
    "not a per-row (1→1) op".
  - Verdict: confirmed refused.
  - Plan: streaming line 587.
  - Rewrite: keep.
- The other §14 rows (1, 3, 4, 6–11, 13–16) are Lance rules, design rules or owner decisions.
  Fieldgraph's source has no code for them to read.

### `usecases-storage.md` open items

- **U1**: R9.
- **U9. `p.get` of a blob on a cluster.**
  - Code: `blob_path` → `fetch` (`APY/client.rs:148–166`, `:576–591`) streams 8 MiB chunks from
    the client's data connection to a node runtime. It is stop-and-wait per chunk
    (`P/transport/data.rs:43–66`).
  - Verdict: settled: through a node. Settles storage line 1053.
  - Plan: UD060.
  - Rewrite: keep through a node, with several chunks in flight (the shared `Pipe`).
- **U8. A publish naming a blob gc just erased.**
  - Code: `prune_blobs` (`S/cache/gc.rs:711–758`) removes old unreferenced blobs by a time cutoff
    only (`:144`, `:237`). Nothing compares commit blob hashes with the erased set.
  - Verdict: confirmed open today.
  - Plan: UD048.
  - Rewrite: the coordinator checks publish blob hashes against gc's erased set (as U8 proposes).
- **Line 713. Does the coordinator hold every output open?**
  - Code: with `trust_heads` the coordinator keeps the latest head of every table it committed
    (`S/session.rs:72–76`, `:170–175`). No open dataset object per output is held.
  - Verdict: partly. Heads are known, so no HEAD request is needed.
  - Plan: storage line 713: count no HEAD for the coordinator's own outputs.
  - Rewrite: keep heads in memory.
- **U2, U4, U6, U7**: Lance's source or a run (step 8.7). Fieldgraph's source does not settle them.
- **U3, U5**: design decisions.

---

## 7. `interfaces.md` §8 and `latency-throughput.md` §6

### `interfaces.md` §8

- **Q1**: dropped (section 9).
- **Q2**: needs a build. Not settleable by reading.
- **Q3**: R2: (a) for updates.
- **Q4, Q7–Q13**: design choices; no code to read.
  - Q8 note: today's log reply already carries the built manifests up to 32 KiB inline
    (`C/server/calls.rs:46`, `:146–166`).
- **Q5. `DataReplacement` after a deletion file in the next version.** Lance's rule; the S2 use
  case in step 8.1 settles it. **Settled by reading: risks-lance R7 (allowed) and "R8 settled"
  (one `Update` per cycle).**
- **Q6. Extra I/O in a Lance commit.**
  - Code: each `commit_transaction` calls `load_all_indices` of the read version (lance-13.0.0
    `src/io/commit.rs:1620–1622`; Lance's comment says it is usually a cache hit). On a retry it
    calls `rebase.load_current_lineage` (`:1665`).
  - Verdict: confirmed that the code reads more. Whether those reads make store requests with
    `HeadsHandler` and the session cache is unsettled. The `Counting` store
    (`S/disk.rs:1060–1080`) in a test settles it. **Settled by reading: risks-lance R3 (no
    extra request when conditions (a)–(d) hold).**
  - Plan: interfaces §5.3 step 4 and Q6.
  - Rewrite: the `Head` carries the index metadata, so a commit needs no index read.

### `latency-throughput.md` §6

1. **`_id` byte length on edges.**
   - Code: user ids for literal rows; `<parent>:<index>` for yields
     (`N/execution/stages/yields.rs:102`); `<writer>:<id>` with writers (`:103–105`).
   - Verdict: not a constant; the 32-hex assumption is wrong in general. A child's id is longer than
     its parent's by `:` plus the index digits per level.
   - Plan: latency-throughput §2 (edge row size): use the data's ids.
   - Rewrite: no change.
2. Manifest bytes per data file: needs a run (step 8.7). **Settled by reading: risks-lance
   "R5 settled" (79 B per op file, 101 B per base file, 348 B per fragment at D = 4).**
3. **Socket settings.**
   - Code: Fieldgraph sets only `TCP_NODELAY` (`P/transport/net.rs:171`, `:415`) and the
     keepalive options (`P/transport/liveness.rs`). There are no socket buffer sizes (no
     `SO_RCVBUF`, `SO_SNDBUF` or `set_recv_buffer_size` in `P/`).
   - Verdict: settles throughput line 461. The host sysctls still need each host.
   - Rewrite: the `Pipe` window in bytes; set `SO_SNDBUF`/`SO_RCVBUF` to the window where the host
     allows it.
4. Provider documentation.
5. and 6. Lance's source, not Fieldgraph's.
7. and 8. Need a run.
9. object_store's source. Fieldgraph sets no client options (K5). **Settled by reading:
   risks-network N1 (no connection cap; idle connections dropped after 90 s).**

### Other `latency-throughput.md` lines settled by the code

- **Line 409. Peer blob fetch.**
  - Code: one `Fetch` of 8 MiB (`BLOB_CHUNK`, `crates/core/src/lib.rs:29`) at a time
    (`P/transport/data.rs:43–66`). Upload works the same way (`:70–90`).
  - Verdict: confirmed: stop-and-wait.
  - Plan: line 409.
  - Rewrite: the shared `Pipe` with a byte window.
- **Line 530. Edge flush timer.**
  - Code: `recv_batch` joins only what is already queued, up to 1 MiB (`N/execution/edge.rs:396–410`).
  - Verdict: confirmed: there is no flush timer.
  - Plan: line 530.
  - Rewrite: hold a sub-batch until it reaches 1 MiB or 1 ms passes, as line 530 proposes.
- **Line 221. Ranged reads and the block cache.**
  - Code: ranged reads go through the block cache only for files the disk cache keeps
    (`disk_cache=True` datasets, transient use). Other files get an in-memory tail read and
    otherwise go to the store (`S/disk.rs:818–880`).
  - Verdict: partly.
  - Plan: line 221: read-ahead lands in memory unless the table is `disk_cache=True`.
  - Rewrite: read-ahead of input pages lands in the block cache, counted against the node's disk
    budget.

---

## 8. Open bugs of `notes-digest.md` §4 that the rewrite must close

Source of each row:

- Rows marked ✓ were read for this file.
- Unmarked rows with code lines come from a separate read-only pass over the code. Their lines
  were not all re-read here.
- Rows marked "unverified" cannot be settled by reading; the named test or run settles them.

"Present" means the code still behaves as the bug says. The owner's rule (memory note
`no-release-with-known-bugs`) counts documented limits as bugs too, so 8c lists them.

### 8a. Bugs with code lines

| Bug (notes-digest §4) | Code | Today | Rewrite part that closes it |
|---|---|---|---|
| Panic → exception not wrapped (4b) | `caught()` only at `APY/runtime.rs:62–71` (used by `block`, `:40`); unguarded `block_on` at `APY/client.rs:99,114,156,186,211,286,526,560`, `:705–707` (`next`), `APY/link.rs:85,126,158,178,215,256`, `APY/actor.rs:335,377`; SQL stream `BlockingReader::next` `APY/runtime.rs:644–645` | present | Python binding: one guarded entry for every call |
| Pickle fallback types (4b) | aware `time` → pickle ✓ (`PY/tables/codec.py:165`); `bytes \| bytearray \| memoryview` → binary ✓ (`:156`); complex and range fall to pickle (no case in `_kind`, `:141–170`) | partly (bytearray native; aware time, complex, range pickled) | codec: native kinds for aware time (time + offset), complex (struct of two floats), range (struct) |
| W2 unstored view evaluated twice | `reconcile` gone; the view stage queries once (`N/execution/stages/view.rs:860–895`); a `store=False` view is recomputed each time SQL reads it (`S/sql/engine.rs:452–470`) ✓ (engine) | partly: a job with the view stage and a reader of the view still computes it twice | planner/views: an unstored view is one stage whose output its readers share |
| Later passes read `latest_version` without waiting (RS4) | `ctx.wait_done(table)` before `latest_version` (`N/execution/stages/feed.rs:357–359`) ✓ | fixed | keep |
| `ReadOrder::Arrival` and rewind to 0 (RS4) | set on out-of-`_pos` arrival `crates/graph/src/streaming/live.rs:313–315`; a continue resets the offset to 0 `N/execution/stages/stream.rs:983–987` | present | streaming reads: writer order (RD rule 4), offsets per writer |
| C hand-off (4f): polls, slow source hand-off | tail poll 200 ms ✓ (`N/execution/stages/table.rs:1376`, `:1762` `TAIL_POLL`); edit wait 200 ms ✓ (`table.rs:1456`); lease answer held 200 ms ✓ (`C/server/calls.rs:43` `LEASE_WAIT`); a node’s log goes out per `commit_interval`: 10 s by default (`crates/core/src/config.rs:20`), 200 ms in tests and the sim (`:32`) ✓; `N/commit_log.rs:240–245`, so a split job's source rows reach other machines at that rate | present | streaming hand-off: node-to-node streams, no polls (RS4) |
| D: DataReplacement conflict message not handled (4f) | `is_stale` matches "commit conflict" and three `Merge` messages only ✓ (`S/tables/handle.rs:438–447`) | **settled by reading (§11)**: Lance 13's text for a `DataReplacement` that loses to a compaction is "Retryable commit conflict ... preempted by concurrent transaction Rewrite", which matches; the exhausted-retries text "Commit conflict for version ..." (capital C) does not | commit: one commit per table in flight (P2) removes the conflict; match error variants, not text |
| Bug 24: a resend during the first build builds the log twice (4e) | commit log | closed by design: the commit log is deleted | publish + coordinator-only commit |
| Bug 26: stale prepare forever (4e) | stale units re-queued with `stale + 1`, warn every 10 (`N/commit_log.rs:38`, `:649–667`) ✓; no bound | present | closed by design: the commit log is deleted; the coordinator commits against its own head |
| E: envs built at lease for cached ops (4f) | `lease` → `start_share` → `ensure_workers` → `resolve_env` for every placed worker of the job on this node ✓ (`N/node/coordinator.rs:349–369`, `N/node/processes.rs:103–111`), before any stage knows its misses | present | node admission: start a worker's env when its first miss is known |
| E: GPU placement per device (4f) | the coordinator sums fractions per node ✓ (`C/server/placement.rs:40`, `:94–105`); the node packs per device ✓ (`N/node/processes.rs:668–685` `pick_gpus`: a fraction goes on one device with room) and otherwise waits with "gpu: needs …, every GPU of <host> is held" ✓ (`:393`, `:419–420`) | present: three 0.6-GPU processes on a 2-GPU node pass the coordinator (1.8 ≤ 2); the node places two and the third waits | placement: the coordinator places per device |
| E: GPU memory kept until job end (4f) | `release` only marks a process free (`N/pool.rs:527–531`); `stop_idle_processes` skips every worker a running job lists ✓ (`N/node/processes.rs:479–500`); processes stop only after job end (`N/node/leases.rs:315–371`) or on cancel (`N/pool.rs:1336–1341`) | **present (second read, §11)** | workers: release at end of input (RD rule 7) |
| F: poisoned lock (4f) | `std::sync::Mutex` with `.lock().unwrap()` throughout (e.g. `N/pool.rs`, `N/node/*.rs`); a panic while holding one poisons it | present (cause of the reported one not found) | runtime: no panic while a lock is held; `parking_lot`-style locks that do not poison |
| F: ENOSPC message (4f) | no handling of "No space left" anywhere in `crates` (grep) ✓ | present | node disk budget: a named error that says which directory and budget |
| F: link-drop recovery, orphans (4f) | the node keeps leased work and rejoins, reporting whole-job leases only (`N/node.rs:774–779`, `N/node/coordinator.rs:100–133`); the coordinator calls `node_left` at once on a closed connection (`C/server.rs:715–716`, `C/server/nodes.rs:227–299`); no `PR_SET_PDEATHSIG` or process-group kill, `kill_on_drop` only (`N/node/processes.rs:548`); a worker exits at socket EOF (`PY/workers/process.py:350–355`) | **present (§11)**: partition work still running on a rejoined node is not reported and runs twice (fenced by generation); whether a job is adopted or cancelled on rejoin depends on whether it was re-leased first, which is timing (needs the RS3 §4 tests) | node runtime |
| H: node labels from the token, cert tied to the token (4f) | the cert is bound to the token at join ✓ (`C/server/nodes.rs:106–108` `bind_cert`); labels come from the token when its grant names hosts, else from the join message ✓ (`:13–28`) | fixed for node tokens that name hosts; a token without hosts lets the node choose | keep; document that a node token should name its hosts |
| I: `information_schema` fails (4f) | `with_information_schema(false)` ✓ (`S/sql/engine.rs:338`) | present | SQL engine: enable it, or a clear error naming `fg.tables` |
| I: "batching queue stopped" (4f) | a bare error when the queue task is gone ✓ (`N/batching.rs:111–113`) | present: it does not say why the queue stopped | batching: the queue's own error is returned |
| I: `fg.calls` lags `fg.edges` (4f) | `fg.edges` is computed on read from progress the coordinator holds (`S/system/fleet.rs:115–160`); `fg.calls` rows are buffered in `SystemWriter`, flushed every `commit_interval` and committed at the commit log's next tick (`S/system/writer.rs:162–197`, `N/execution/runtime.rs:448–460`, `N/commit_log.rs:240–245`) | **present, structural (§11)**: up to ≈ 2 × `commit_interval` (≈ 20 s by default, 0.4 s in tests) | system tables |
| C-QUAL-031 whole-result `_id` sets (4g) | `S/tables/diff.rs:112–113` HashMap of every `_id`; `view.rs:99` `Fresh.ids`; `:1427–1428`; `:1844–1861` `all` ✓; `drop_unwritten` `:2033–2056` Vec of every unwritten `_id` ✓ | partly (fixed in `of.rs:63–78`, `expand.rs:181–195`) | views/diffs: per-fragment work, delete by fragment coverage |
| C-SYS-013 `gpu_seconds` = 0 (4g) | `gpu_seconds: 0.0` at `N/execution/stages/actor.rs:624`, `source.rs:314`, `expand.rs:456`, `table/compute.rs:267`, `loop_rows.rs:397`, `stream/call.rs:161,227`; column `S/system/writer.rs:269` | present | the worker reports GPU time per call; `fg.calls` stores it |
| C8 int overflow found late (4a) | per-batch checks `PY/tables/codec.py:149–150`, `:426–427`, `:111–123` | present: the error comes at the batch holding the value | codec: literal and appended rows are checked whole in the client before sending; computed values stay per batch. The owner asked for the first batch: open, decide in the codec design whether a declared return type (`-> int`) makes the column Int64 from the first batch and refuses a larger int there |
| E1 `Any`, bare `np.ndarray`, `torch.Tensor` columns only once rows exist (4c) | `_hint` returns null kind `PY/tables/codec.py:234–283`; dropped at `:310`; `PY/tables/tensors.py:265–283` | present | schema from types: declare such fields at definition (pickle or tensor column) |
| `store=False` view columns not readable by another view (4c) | a `store=False` view registers its SQL as a nested frame (`S/sql/engine.rs:452–470`) | **present for computed columns (§11)**: plain SQL columns of an unstored view are readable (the engine recurses, `S/sql/engine.rs:452–474`; `tests/test_sql.py:550–560`); computed columns are added only by `register_dataset` for stored tables (`engine.rs:1019–1029`), so "No field named y" (CB:51–52) | SQL planner |
| Follow: a row appended right after start read while the start version is recorded (4c) | the coordinator records each live table's version at planning in `fg.jobs.inputs` (`C/coordinator.rs:934–958`); a follow job's first read is `ctx.latest` at stage start, because `planned` is `None` when `plan.follow` ✓ (`N/execution/stages/table.rs:649–656`) | **present (§11)**: the recorded version can be older than the first read; only whether a given test hits the window is timing | run rule / inputs recording: record the version the first read used |
| Reads out of `_pos` order for tables with writers or upserts, `by=` outputs, non-split readers (4c) | committed reads merge overlapping fragments by `_pos` (`S/tables/handle/read.rs:205–241`, `S/tables/order.rs:1–8`, `:146–157`); feeds use `ORDER BY _pos` (`N/execution/stages/feed.rs:407`); live logs switch to `Arrival` (`crates/graph/src/streaming/live.rs:302–316`); the split-job tail drops rows at or before the last `_pos` read (`N/execution/stages/table.rs:1313–1376`, `:1765–1772`) | **mostly fixed (§11)**; present: the split-job tail would drop a later-committed lower `_pos` silently; whether such fragments reach the tail depends on commit interleaving across ranks (a run) | table reads in `_pos` order |
| `->>` / `json_get_str` (4h) | none in `S/sql/*.rs`; no JSON function crate in Cargo | present | SQL engine: register JSON functions |
| Failed-row representation (§6 #15) | cell NULL, row kept: no cache entry `N/execution/stages/table/compute.rs:229–233, 271–274`; `__fg_failed:<col>` mask `table.rs:1647–1654`; readers of that cell drop the row `table.rs:152–198`; test `tests/test_jobs.py:567–570, 618`; a failed 1→N parent yields no children (`expand.rs:451–453`) | settled: the FIX2-P:8 ruling is today's behaviour | keep |
| A streaming call raising on every attempt left `succeeded` (4c) | `broken` is a generator over `Iterable[dict]` (a streaming call) and the test asserts `failed` ✓ (`tests/test_streaming.py:1006–1017`); `rows_outcome` `C/host.rs:1647–1673` | fixed | keep the test |
| `p.diagram` step status (4c) | none in `C/diagram.rs` or `crates/graph/src/diagram.rs` | present (not built) | graph JSON: a status per box from the planner's stale check |
| `fg.calls.op_key` omits count (4g) | `fg.ops` uses `group_op_key` (`C/streaming.rs:725–736`); stream and actor calls write the same (`stream/call.rs:149,215`, `actor.rs:612`); per-row calls write the plain key | **settled by reading (§11)**: present. A per-row call never runs as a group, but one op used both as a stream/reduce group and per row in one graph gets `group_op_key` in `fg.ops` and the plain key in its per-row `fg.calls` rows | op keys: one function for both |
| Literal and appended rows `_job` NULL (4g) | `system_rows` sets `job: None` (`S/tables/editable.rs:361–375`, used `:166`, `:181`) | present (DES:336–337 calls it by design) | editable tables: the edit's id in `_job`, or keep and document |
| `inflight_batches` 4 stalls a stage (4i) | default `crates/core/src/config.rs:23`; caps rows in flight `N/execution/stages/table.rs:1199–1201`, `:1914–1925` | present | runner: window in bytes (§6f `Pipe`) |
| 885 `/etc/hosts` and 158 cgroup reads per job (4i) | no explicit `/etc/hosts` read; every dial calls `TcpStream::connect((host, port))` ✓ (`P/transport/net.rs:167`); an IP literal skips the resolver, a host name (the sim uses `coord` and node names) goes through the system resolver, which reads `/etc/hosts`; cgroup read at join and project open (`crates/core/src/memory.rs:104–120`), `cgroups_delegated` cached (`N/launch.rs:316–334`) | partly settled (§11): fg-protocol dials per job are 0 for a warm 1-node job and ≤ N(N − 1) node↔node dials per process lifetime; Postgres pool and store HTTP connections resolve names outside `net.rs`, so the 885 count still needs `strace -e openat` | transport: resolve each peer once per connection pool |
| Node without `FG_CATALOG` opens its own SQLite file (4i) | lease carries `host.catalog_url` (`C/server/leases.rs:270,353,459`); a SQLite path by default (`C/host.rs:223–233`); the node opens it with `mode=rwc` (`N/node/coordinator.rs:310` ✓, `S/catalog/db.rs:69–77`) | present | closed by design: nodes open no catalog (O1 rewrite) |
| `definitions()` leaves out writer tables (4i) | writer tables record only the last writer's op and leave out `WriterRows::Table` writers (`S/system/definitions.rs:232–238`); each SQL table reference does `catalog.view` (`S/sql/engine.rs:452` ✓) | partly; query counts settled by reading (§11): a statement over k plain tables makes 1 + k catalog queries, `fg.tables` 6 + ⌈graphs / 100⌉ + T, each one catalog round trip, in sequence (§11) | catalog: definitions from the coordinator's memory |
| Cross-project reads do not tag versions (4i) | gc keeps versions only from this project's `fg.calls` cursors (`S/cache/gc.rs:242–252`, `:314–320`) | present | gc + cross-project reads: a reading job pins the other project's version through its coordinator |
| GC race: a commit names an erased blob (4i) | `prune_blobs` by time cutoff only (`S/cache/gc.rs:711–758`; `S/blobs.rs:840–857`) | present | gc + commit: the coordinator checks publish blob hashes against gc's erased set (storage U8) |
| Edit lock held by a node that stops reading (4d) | `commit_edit` holds `edit_order` through `announce` (`C/host.rs:1083–1106`) ✓; `announce` awaits `send_message` to every node with no timeout (`C/server/calls.rs:671–673`, `P/transport/conn.rs:233–235`) | present | coordinator: edits announced after the lock, with a bounded send queue per node |
| `PeerFeed` / `by=` readers read no blobs ahead (4i) | `by=` feeds use `fetching_blobs` (`N/execution/stages/stream/call.rs:72–82`, `feed.rs:440–448, 512–535`); `PeerFeed` has none, one `Read` per call (`N/node.rs:821–853`) | partly | streaming hand-off: blob read-ahead in the shared `Pipe` |
| Concurrent same-key calls delete each other's yields (4i) | `drop_after` `N/execution/stages/stream/call.rs:330–392`, `:357–361` ✓ | present | streaming calls: call ownership (US017) |
| `test_continuous_dedup_…` `VersionGone` (4c) | test at `tests/test_workers.py:1562`, not skipped; gc runs first 1 h after host open with 7-day retention (`C/host.rs:333–344`, `S/cache/gc.rs:105–108`); `Tables::at` maps every load failure except `DatasetNotFound` to `VersionGone` (`S/tables/handle/versions.rs:265–285`); gc tags cursor versions only of calls not `running` ✓ (`S/cache/gc.rs:243–252`) | **needs a run (§11)**: gc is not the cause in this test; which version the resumed call asks for and why it fails to load depends on what the killed process had committed. Separately present: a continuous job running past retention can lose cursor versions of a call still marked `running` | resume / gc: tag cursor versions of running calls too |
| pyo3 "interpreter not initialized" at exit (4c) | `Python::attach` on runtime threads with no finalization check (`APY/workers.rs:65`, `:101`); no `atexit` hook | present | Python binding shutdown: an atexit hook that stops the runtime first |
| View SQL validated at planning: a view over a column computed in the same job, or over a live input (4b) | planning parses view SQL with sqlparser only: shape, wait-forever check, `_id` selected (`C/coordinator.rs:556–558`, `C/streaming.rs:375–395`, `:509–620`, `S/sql/classify.rs:584–590`, `PY/project.py:386–392`); no column resolution against input schemas | **present (§11)** | planner: resolve view columns against input and job output schemas at planning |

**Plan sections these rows change.** Every row closes an item of `notes-digest.md` §4. Each row
also changes the plan file below.

- `redesign-step4.md`, closed by design (no commit log):
  - bug 24;
  - bug 26;
  - node SQLite catalog;
  - D.
- `usecases-streaming.md`:
  - `ReadOrder::Arrival`;
  - C hand-off;
  - same-key yields (US017);
  - `PeerFeed` read-ahead;
  - `VersionGone` (K16);
  - follow start version.
- `usecases-api.md`:
  - panic wrapping;
  - pickle fallback types;
  - C8;
  - E1;
  - `->>`;
  - `information_schema`;
  - `p.diagram` status (UA081);
  - failed rows;
  - streaming `failed`;
  - `op_key`;
  - `_job` NULL;
  - view SQL at planning;
  - `store=False` views;
  - pyo3 at exit;
  - "batching queue stopped".
- `usecases-storage.md`:
  - W2;
  - C-QUAL-031;
  - cross-project tags;
  - GC race (U8);
  - `definitions()`;
  - `_pos` order;
  - `fg.calls` lag.
- `usecases-cluster.md`:
  - envs at lease;
  - GPU placement;
  - GPU memory;
  - poisoned lock;
  - ENOSPC;
  - link drop;
  - labels (§Q);
  - edit lock (K9);
  - `/etc/hosts`.
- `latency-throughput.md`:
  - `inflight_batches`;
  - C-SYS-013 `gpu_seconds` (cost reporting).
- Each row of 8c changes the "Limits" list of the file named in its rewrite column. When nothing
  else changes, the change is `usecases-api.md` §15 (documented behaviour).

### 8b. Items only a run or a test settles

Each stays open until the named run or test.

- **4d**:
  - `test_a_job_committing_often_keeps_its_table_compacted` has one passing run only;
  - the cost of a5672f2's wait was never measured.
  - Settle both with runs.
- **4g**:
  - C-EXEC-006 (Postgres catalog races);
  - C-SCALE-004/005/014/015;
  - C-PERF-006;
  - C-ACT-057 and C-ACT-063 (hardware);
  - the four partition tests under `-n 4`.
  - Each needs its run.
- **4g, the never-rechecked list; 4h F3, F5, exp1 and speech_fakes**: each needs the test
  notes-digest §4 names.
- **4g, docs**:
  - C-DOC-002: `docs/architecture.md` no longer contains "GPU-pinned" (grep; the one "pinned" at
    `:298` is about gc), so that part is fixed. The QUAL-031 limit is still undocumented.
  - C-CLI-005 (sim tests skipped by default) is an owner choice.
- **4i, bench-reported problems** (3 nodes slower than 1, manifests growing with the square of
  commits, pack count, and the rest): each needs its bench at step 8.7. Code causes that this file
  names:
  - the commit log and its stale retries (bug 26);
  - stop-and-wait pushes and fetches (K3, latency-throughput line 409);
  - `inflight_batches` (above).

### 8c. Documented limits (notes-digest §4i, DES §10)

These are in the docs, not hidden; the owner's rule still counts them.

| Limit | Today's code | Rewrite part |
|---|---|---|
| UNION ALL order and live reads timing-dependent | `ReadOrder::Arrival` (8a) | streaming reads: writer order |
| Loops run on one node, cached whole | `partitionable` refuses loops (`C/server/leases.rs:31–40`) ✓ | loops (kept by design; document) |
| One hot `by=` key is one process | by design of `by=` | `by=` routing (kept; document) |
| Joins of two live inputs wait | design §3.7 | views (US070 rule) |
| Set-based SQL recomputes in full; `now()` views not stored; `store=False` view columns not stored | view stage (`N/execution/stages/view.rs:860–895`) | views (kept; document) |
| Catalog-backed system tables read once in continuous jobs | **present (§11)**: only `fg.calls`, `fg.errors`, `fg.logs` are live in continuous jobs (`S/system/writer.rs:13`, `S/system/catalog_tables.rs:13`, `N/execution/stages/view.rs:126–138`); `follow_system` polls by row offset (`N/execution/stages/table.rs:1530–1546`), so in-place updates are missed | system tables |
| Disk cache bound is soft | `evict` after writes (`S/disk.rs:164–169`) | node disk budget (hard bound, FRD §5) |
| Orphan and gone-row deletion unbounded; DataFusion hash join does not spill | `drop_unwritten` collects every `_id` (8a) | views/diffs; SQL engine memory limit |
| Coverage: a table with readers in the job reads every row | **partly fixed (§11)**: covered fragments are skipped only when every reader has a consumer identity (a sole row-local view or a sole simple 1→N expand); any other reader makes the stage read every fragment (`N/execution/stages/table.rs:659–712`, `:1052–1105`) | coverage (RD rule 9) |
| Concurrent streaming calls in test mode share RNG | **present (§11)**: the `_DRAWS` lock covers per-row requests only; a streaming call is seeded once and advances on its own thread (`PY/workers/inprocess.py:320–322`, `:473–483`, `:783–800`) | test-mode worker |
| Moving a table while another job writes it unsupported | **present (§11)**: `relocate` copies files and updates this process's `placed` map only, with no check for writers and no notice to other processes (`S/tables/handle/stores.rs:161–214`, `C/host.rs:958–973`) | store roots |
| Local-disk root only on the coordinator machine or a shared mount | by design | store roots (kept; document) |
| Rebuilt catalog knows only project-store tables | **present (§11)**: the rebuild lists commit logs and `tables/` of the project's store only (`C/host.rs:666–680`, `:825–834`) | catalog rebuild (interfaces Q11) |
| Actors replay by position; outside readers see compacted versions only; dynamic code invisible to keys; `t.of(T)` exact; epoch trainers retrain | by design (DES §10) | kept; documented |

One more notes-digest §6 item is settled. #24 (split rule): a job splits by fragment when more
than one node sees the store and the plan is partitionable, and by rows when the fragments are
fewer than 2 × nodes (`C/server/leases.rs:204–213`) ✓. That matches RS1 Changes 1f.

---

## 9. Dropped: owner reimports old data

- interfaces Q1 (refuse a store with unbuilt commit logs; `recover_logs`; a log reader; a migration script):
  dropped: owner reimports old data.
- Testing the rating data on a scratch copy of a store written by today's code (interfaces Q1, last line):
  dropped: owner reimports old data.
- Legacy op keys and old pickles (`legacy_op_key`, `Op.__setstate__` "pickled by an earlier release",
  `PY/graph/ops.py:233–251`, `:289–294`; notes-digest §6 #21 key migration): dropped: owner reimports old data.

Not dropped, because they are about the rewrite's own catalog rebuild, not old data:
interfaces Q11 and usecases-storage U6.

---

## 10. Still unsettled after reading, and what settles each

Updated by the second read (§11). Only the rows marked **open** remain; the others name where
they were settled.

| Item | Status | What settles it / why reading cannot |
|---|---|---|
| O1: which candidates fill the 1.1 s | settled (§11 O1) | the `delete_orphans` prologue; only the split inside the 3 catalog queries (connect, prepare, execute) is **open**: it is timing, one log line per query |
| O2: lookup, writer lock or another log | settled (§11 O2) | none of the three: slow start of a 352 KB body |
| O4: what cut's first batch waited on | settled (§11 O4) | one GET of `cache/cut.lance` `page_lookup.lance` |
| O6: byte split of the 49 KB lease | mostly settled (§11 O6); exact split **open** | which manifests the coordinator held at that moment is run state; one print of the field lengths |
| O3 | settled (risks-lance R4) | |
| O8: trace predates two commits | **open** | needs a run of today's main; reading cannot replay timing |
| interfaces Q2 (shared `target/`) | **open** | Cargo's config merging and metadata hashing are not in the sources listed for this read (Cargo's own source is not in the registry); one build |
| interfaces Q5, Q6 | settled (risks-lance R7, R3, and "R8 settled") | |
| `fg.calls.op_key` vs `fg.ops` | settled (§11) | present: keys differ for an op used both as a group and per row |
| K16 `VersionGone` | **open** (8a row) | reading rules out gc in this test (first gc 1 h after open); which version the resumed call requests and why its load fails depends on what the killed process had committed, which is run state |
| `definitions()` cost | settled (§11) | 1 + k queries per statement over k plain tables |
| bench code root `uv.lock` | settled (§11 O1) | no `uv.lock`; `env::build` is never reached |
| `/etc/hosts` reads per job | partly settled (§11); **open** for the count | Postgres and HTTP clients resolve names outside Fieldgraph's code; `strace -e openat` |
| Lance text of a `DataReplacement` conflict (8a, D) | settled (risks-lance "Lance's conflict texts") | |
| GPU memory release, `fg.calls` lag, `store=False` computed columns, the follow start version, view SQL at planning (8a) | settled by reading: **present** (8a rows) | each now has its code lines and a rewrite rule; the named tests become regression tests, not investigations |
| link-drop and orphans (8a) | present; **open** only for adopt-or-cancel on rejoin | depends on whether the job was re-leased before the node came back: timing |
| `_pos` order (8a) | mostly fixed; **open** for the split-job tail | depends on how commits of different ranks interleave: timing |
| every "unverified" row of 8c | settled by reading (8c rows): present or partly fixed | |
| every row of 8b | **open** | bench timings, Postgres races under load, hardware (C-ACT-057/063), flaky partition tests under `-n 4`: each is timing or hardware |

## 11. Second read (2026-11-25): current-code items the reviews said reading settles

review-1 B4 and review-2 B8 listed items this file left to runs. Read-only helper agents traced
them; I re-read the lines each verdict rests on (marked ✓); lines without ✓ are the helper's.
The 8a and 8c rows updated in this pass (GPU release, link drop, `fg.calls` lag, `store=False`
views, follow start version, `_pos` order, view SQL at planning, K16, and the 8c limits) carry
their sources in the rows themselves. Trace lines are from the 150 ms
speech run the plan already cites (`sp.log`, `sp.proc`; times below drop the `1795572` prefix).
Nothing was run.

### O1 settled. The 1.1 s is the expand stages' orphan check, three catalog queries

- **Question.** What fills the 1.1 s between the lease (428.30) and the first progress (429.52)?
- **Source.**
  - `ExpandStage::run` calls `delete_orphans` before its input loop and flushes right after it
    (`N/execution/stages/expand.rs:126–134` ✓). `delete_orphans` runs
    `SELECT _id FROM "<table>" WHERE _parent IS NULL OR _parent NOT IN (SELECT _id FROM "<parent>")`
    through `ctx.query` (`:241–255` ✓), which passes no pinned recipes
    (helper: `N/execution/runtime.rs:261–290`).
  - The SQL engine then queries the catalog in sequence: `current_recipes` when the snapshot has
    no recipes (`S/sql/engine.rs:357–360` ✓), then `view()` for each named relation (`:452`),
    here `videos` (or `common`) and `yt_search` / `videos`.
  - The node's catalog pool opens lazily, up to 16 connections, with no ping
    (`S/catalog/db.rs:40–62` ✓), so the first queries of a job also pay new connections.
  - Trace: `STAGE start op=scrape` / `op=cut` at 428.304–428.307; `FLUSH ... at=crates/node/src/execution/stages/expand.rs:133`
    at 429.518 (cut → `common`) and 429.521 (scrape → `videos`); the first progress at 429.522
    (`sp.proc:523–537` ✓). The store log shows no request from the node (10.77.0.12) between
    428.394 and 429.598 (`sp.log` ✓, 0 lines). The view stage `good_videos` flushes at 429.213 (`view.rs:1484`), also
    after catalog lookups.
  - Not the cause: no `uv.lock` in the bench's client root (the bench writes only
    `pyproject.toml` and the module; helper: `benches/cluster_sim.py:715–725`,
    `PY/workers/bundle.py:46–57`), so `env::build` and its `python -c` are never reached
    (`N/node/processes.rs:60–75`); no missed wake-up in `JobPool::acquire`: `notified()` is
    created before each try (`N/pool.rs:368`) and every state change happens before its
    `notify_waiters` (helper: `N/node/processes.rs:580`, `:629`; `N/pool.rs:529–540`;
    `N/node/worker_link.rs:131–140`, `:185–193`).
- **Answer.** The 1.1–1.2 s is the orphan-check prologue of the expand stages: 3 sequential
  catalog queries (≥ 0.45 s at 150 ms) plus new Postgres connections (TCP, startup and auth) on
  the lazily opened pool. The earlier statement in O1 above ("`scrape` runs in the expand stage,
  whose start makes no catalog call") is wrong. Only the split between connection setup and
  query execution inside it needs a log line; the cause does not.
- **Plan change.** req §5 O1: "partly settled ... no split derived" becomes "settled: node SQL
  over the catalog in the expand prologue". The rewrite's rule "nodes make no catalog queries"
  (interfaces §2.6, O1 Rewrite above) removes it, but only if the orphan check itself moves:
  interfaces §2.6 must say where orphan deletion runs (decided at planning from the coverage the
  lease carries, or committed by the coordinator as a Delete part), because a node SQL query
  needs recipes and views. latency-jobs §1 boot counts no catalog step once that holds.

### O2 settled. The 0.6 s before blob B's PUT is slow start of its body

- **Source.** The sim store reads the whole request body (`benches/cluster_sim.py:464–465` ✓)
  before it stamps `t0` (`:444` ✓), so a PUT's log time is when its last byte arrived.
  `sp.log` ✓: the lookup's GETs end at 431.600–431.601; the 1,881 B cell PUT is logged at 431.753
  (75 ms one way after ≈ 431.678); the 352,000 B blob PUT at 432.354.
- **Answer.** Both PUTs left together at ≈ 431.678. 352 KB from a 10-segment window
  (≈ 14.6 KB) needs ⌈log2(352 / 14.6 + 1)⌉ − 1 = 4 extra round trips (latency-jobs X6):
  431.678 + 4 × 0.150 + 0.075 = 432.353, the logged 432.354. A wait on the `writing` lock or a
  later log would have made it later. (a), (b) and (c) are ruled out; the 0.6 s is the X6
  after-idle rule, already counted by the plan.
- **Plan change.** req §5 O2: settled; P1 (packs under 256 KB inline, larger PUT early) and
  interfaces §9.3 already cover it. Only a socket trace (`ss -ti`) would confirm the window, and
  no decision depends on it.

### O4 settled. Cut's first batch waited for one index GET

- **Source.** `sp.proc:663–683` ✓: a `Result` received at 430.790, then a `Batch` sent at
  430.944 (that these are diarize's result and cut's batch is the helper's reading); `sp.log:413`
  ✓: the GET of `cache/cut.lance/_indices/.../page_lookup.lance` logged at 430.866 (arrival; it
  left ≈ 430.791). That file was PUT at job start (`sp.log:312` ✓, 746 B). The probe opens the op cache lazily (helper: `N/execution/stages/expand.rs:300`,
  `N/execution/runtime.rs:174–192`). `page_lookup.lance` was not in the lease's `files`: the
  15 cache manifests (≈ 11.4 KB) fill the 12 KiB budget first, then index files smallest first
  (helper: `S/disk.rs:347–381`, `C/coordinator.rs:41`).
- **Answer.** One store round trip for an index file the lease did not carry. The progress reply
  at the same time is a coincidence (also one round trip from 430.79).
- **Plan change.** req §2.2 / §5 O4: settled. interfaces §8 Q10 (`IndexPages` pushed) and §2.2
  `LeaseSpec`: the lookup file of every op cache the job probes must reach the node before its
  first probe (pushed `IndexPages` or carried by hash), not inside a byte budget that manifests
  fill first.

### O6 mostly settled. Why the lease is 49 KB

- **Source.** A frame is `len ‖ kind ‖ hlen ‖ JSON header`; the `Lease` with its `JobPlan` is
  the JSON header (`P/frame.rs:148–160` ✓, `serde_json::to_vec`). `JobPlan.manifests:
  BTreeMap<String, (u64, Vec<u8>)>` has no encoding adapter (`P/graph.rs:520–523` ✓), so
  serde_json writes each manifest byte as a decimal number and a comma; `files` and `blobs` use
  `base64_files` (zstd, then base64) (`:524–531` ✓, helper `:712–749`). The warm lease frame is
  48,973 B (`sp.proc:507` ✓), the cold one 26,437 B (`sp.proc:85` ✓). Client blobs are
  sent once per client, so a rerun does not resend its bundle (helper: `apps/py/src/client.rs:199`, `:413–431`).
- **Answer.** JSON size per field: a string is len + 2; a `Vec<u8>` without adapter is
  Σ(digits + 1) + 2, ≈ 3.2 B per byte for protobuf manifests; a `files`/`blobs` entry is
  key + 4 + ⌈zstd(len) / 3⌉ × 4. The speech job's 4 table manifests are 898 + 2,100 + 2,762 +
  4,735 B raw (helper, from `sp.log`), ≈ 34 KB as JSON numbers if all were carried; `files` is
  ≈ 10–13 KB of JSON. Warm − cold = 22.5 KB, so not all manifests were carried; the graph is most
  of the cold 26 KB. The open part is which manifests `held_manifest` returned at that moment
  (run state, `S/tables/handle/versions.rs:69–83`).
- **Plan change.** usecases-cluster K15, req §5 O6: settled as "JSON with manifests as number
  arrays, plus graph and cache files". The rewrite's lease (interfaces §2.2, §3.1) carries
  binary fields as bytes in the frame body, never as JSON arrays: rule for `LeaseSpec.inputs`
  manifests and every `Vec<u8>` in a control message. The lease bound (now 256 KB, interfaces §2.2
  "Lease size"; every binary field a control-body row, §3.1) is checked against binary sizes
  (≈ 348 B per leased fragment, risks-lance R5).

### Dials per job (8a, `/etc/hosts`)

- **Source** (helper; `P/transport/net.rs:163–174` ✓ is the one dial function): client →
  coordinator once per client (`apps/py/src/client.rs:222–239`); client data peer, plus a relay
  after 1 s (`P/transport/data.rs:169`, `:179`); `actor_open` once per open
  (`client.rs:783`); node → coordinator once per process (`N/node.rs:484`); node → node cached
  in `peers` (`N/node/worker_link.rs:444–456`); a worker on another host once per process
  (`apps/py/src/link.rs:86`; local workers use a Unix socket).
- **Answer.** A warm 1-node job dials 0 fg connections; a new client 2 (4 with the relay); an
  N-node job at most N(N − 1) node↔node dials per process lifetime. So Fieldgraph's own dials do
  not explain 885 `/etc/hosts` reads per job. The rest come from the Postgres pool (≤ 16 per
  process, `S/catalog/db.rs:40–62` ✓) and the store HTTP clients (`risks-network.md` N1), whose
  resolvers are outside Fieldgraph's code.
- **Plan change.** 8a row: partly settled; the count needs `strace -e openat`. The rewrite's
  "resolve each peer once" covers only fg dials; nodes with no catalog (O1) and pooled store
  connections (risks-network N1) remove most of the rest.

### `fg.calls.op_key` against `fg.ops` (8a)

- **Source.** `ranks` > 1 only for Stream, Reduce or Actor call nodes of an op with `by=None`
  and `store` (`C/streaming.rs:44–58` ✓). The call shape is chosen per call site (helper:
  `PY/graph/ops.py:438–446`) and is not part of `op_key` (helper: `ops.py:262–288`).
  `recorded_op_key` takes the max over all call nodes (helper: `C/streaming.rs:725–736`), so
  `fg.ops` and recipes get `group_op_key`; per-row calls write the plain key (helper:
  `N/execution/stages/table/compute.rs:251`; `stream/call.rs:149`, `:215` with `ranks = 1`).
- **Answer.** A per-row call never runs as a group, but when one op is used both as a group
  (stream/reduce with several workers) and per row in one graph, `fg.ops` holds the group key
  and the per-row `fg.calls` rows hold the plain key. Present; no test needed to know it.
- **Plan change.** 8a row: settled, "present". The rewrite's "one function for both" stands.

### `definitions()` and catalog queries per SQL statement

- **Source.** One `current_recipes` per statement without pinned recipes (`S/sql/engine.rs:357–360` ✓);
  one `view()` per distinct relation name, deduplicated (`:1070–1079` ✓, `:452`); one
  `catalog.table()` per relation with no dataset and no declared schema (helper: `:497`).
  `fg.tables` → `definitions()`: 6 queries (`all_recipes`, `drops`, `jobs`, `job_graphs`,
  `latest_commits`, `tables`) + ⌈uncached graphs / 100⌉ + one `sources()` per table T; `fg.ops`
  7 + T; `fg.recipes` 2; `fg.jobs` 1 (helper: `S/system/definitions.rs:195–345`,
  `S/system/catalog_tables.rs:62–140`).
- **Answer.** A statement over k plain tables makes 1 + k sequential catalog queries; a view
  computed when read adds its own recursively.
- **Plan change.** 8a `definitions()` row and usecases-api SQL cases: SQL latency on a node or
  client = (1 + k) catalog round trips + the Lance opens (risks-lance R20). The rewrite's
  "definitions from the coordinator's memory" makes it 0 catalog queries.

### The full list of open, unverified and "measured at 8.x" items (risks-*, interfaces §8, req §5)

| Item | Where | Status after this read |
|---|---|---|
| R3, R5, R8, R12, R13, R14, R16, R17, R19, X1 tag, L8, L11 | risks-lance; latency-jobs §0.4 | settled by reading (risks-lance second-read section; L11 by R6); open only: R5 wall time, `__fg_id_idx` FSST ratio |
| Store idle reconnect (review-1 B7), `SO_RCVBUF` (review-2 N3), pool cap (lt §6 item 9) | risks-network | settled by reading (N1–N3), except the provider-side idle close (provider docs or a run) and the kernel doc text (not on host; design no longer needs it) |
| lt §6 items 5, 6 | latency-throughput §6 | settled: risks-lance R15, R13 (partly: per column) |
| lt §6 items 1, 3, 10 | latency-throughput §6 | settled earlier (§7 above; risks-network) |
| lt §6 item 2 | latency-throughput §6 | settled: risks-lance "R5 settled" (348 B per fragment) |
| lt §6 item 4 (S3/R2 prefix rates) | latency-throughput §6 | **open**: provider documentation, not source |
| lt §6 items 7, 8 (CPU per message, per row) | latency-throughput §6 | **open**: CPU time needs a run; operation counts for the manifest are in risks-lance R5 |
| O1, O2, O4, O6 | req §5 | settled by reading (§11), with the small timing parts noted |
| O3, O5, O7 | req §5 | settled earlier (R4, R1, design) |
| O8 | req §5 | **open**: a run of today's main |
| O9 bytes per entry; "ramp of k fresh striped connections after idle" | req §5 | bytes settled (R5). Ramp, by arithmetic: each connection starts at 10 segments (14.6 KB) and doubles per round trip up to its send buffer (4 MiB, risks-network); 14.6 KB × 2^n ≥ 4 MiB gives n = ⌈log2(4,194,304 / 14,600)⌉ = 9 round trips before a stripe carries its full window (8 to reach 2 MiB). k stripes ramp in parallel, so a bulk transfer after idle loses ≈ 8–9 round trips of full rate, plus +2 round trips to connect when the connections are new (risks-network N2). Whether a case then meets its gate is a gate question for latency-throughput (LJ022, LJ058), not a source question |
| O10 | req §5 | settled: one `Update` per cycle (risks-lance R8), 900 / 620 |
| Q2 | interfaces §8 | **open**: needs a build; Cargo source not in the read set |
| Q5, Q6 | interfaces §8 | settled (R7, R3, R8) |
| Q7 | interfaces §8 | settled: 348 B per entry, ≈ 194 KB at 1B rows |
| Q13 (1,024-row push batch fills the window) | interfaces §8 | **open**: a throughput property of the running system; the window is in bytes, so only per-batch overhead depends on it |
| Q14, Q15, Q16, Q17, Q18 | interfaces §8 | design or owner decisions, not source questions; inputs from this read: Q14 bytes (R5: 701 KB at D = 16), Q15/Q18 the +2 RTT reconnect rule (risks-network N2), Q17 the cold `__fg_id_idx` lookup of 6 rounds (risks-lance R14) |
| interfaces §5.3 :1726 txn overlap | interfaces §5.3 | settled: no overlap (risks-lance table) |
| interfaces §9.3 rule 2 "step 8.7 must confirm" | interfaces §9.3 | settled: ≈ 194 KB < 219 KB (risks-lance R5) |
| interfaces §9.4 framework CPU at 0.2 ms | interfaces §9.4 | **open** for time; manifest-build operations counted (risks-lance R5) |
