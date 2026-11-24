# Partitions, commit logs and fencing

This page covers scale-out on a cluster (design §7): how rows map to partitions, how a job
runs as partition leases across node runtimes, the per-machine commit logs node runtimes
write instead of committing to Lance, and how the coordinator fences stale lease holders.
The code is in `crates/store/src/partitions` (writes and the log format), `crates/core`
(`partition_hash`, `PartitionRange`), `crates/coordinator/src/server.rs` (leases, fencing) and
`crates/coordinator/src/host.rs` (building logs into Lance), and `crates/node` (the node
side).

## Partitions

- A split job divides its tables by fragment when they hold at least two fragments per
  node: fragment `id` belongs to partition `fragment_class(id) mod P`, a Fibonacci hash of the
  id into 0..65536, so each lease reads only its own fragments, spread all along the table.
- With fewer fragments (small tables) it divides them by row: a row belongs to partition
  `hash(root _id) mod P`, BLAKE3 of the root `_id`, its first 8 bytes as a little-endian
  integer, modulo 65536, modulo P, and every lease reads the table and keeps its rows. A 1→N
  child's root is its `_parent` (one level). The coordinator picks the mode per job
  (`JobPlan.split_rows`); `fg.calls.partition` is always the row's root `_id` partition.
- P is fixed when a project is created: `FG_PARTITIONS` of the `fg server` that creates it
  (default 1024, a power of two up to 65536). A server started later with a different
  `FG_PARTITIONS` refuses the project ("the partition count is fixed").

## Partition leases

```
┌──────────────────────────┐  next_chunk  ┌──────────────────┐  next_chunk  ┌──────────────────┐
│ coordinator              │<─────────────┤ node a           │              │ node b           │
│ queue: [0,170) [170,341) │─────────────>│ runs the plan    │              │ runs the plan    │
│ running: lo, node, gen   │  range, gen  │ over its range   │              │ over its range   │
│ (LeaseClock ages)        │<─────────────┼──────────────────┼──────────────┤                  │
└────────────┬─────────────┘  chunk_done  └────────┬─────────┘              └────────┬─────────┘
             │ catalog `leases`                    │ commit logs, one PUT             │
             v                                     v per interval                     v
        running / done / moved / failed      store/logs/<node>/<seq>.fglog
```

- A job splits by partition when every listed node is a per-row op (1→1, 1→N) over
  committed tables: no streaming, source or value calls, views, loops, live tables,
  `follow=True` or `limit=`. It needs two or more ready node runtimes.
- A job whose listed 1→1 ops are over committed tables, or over a table its listed
  source fills in this job ("Tailing a source" below), next to other listed steps (1→N
  ops, streaming calls, N→1 and value calls, views, that source), splits too: its 1→1 ops
  run in partition leases, the rest on its home node, which reads their rows as they come
  ("Streaming into the home node" below). Its leases go to the nodes other than the home
  node that can host the per-row ops' workers (the home node runs every other step and
  the merge), and each such node runs them on its own share of those workers' processes
  (at least one each), so a lost node loses no other node's rows. It needs such a node.
- Everything else runs whole on one node runtime.
- The coordinator cuts the P partitions into four ranges per node runtime, so a slow node
  holds a small share when the others finish (one per node for a split job: the home node
  merges the leases' rows by `_pos` and every range has rows all along the table, so a
  queued lease would stall the merge), and sends every
  ready node a lease marked `chunked`. Each node asks `next_chunk`, runs the plan with
  `JobPlan.partition` set (its table scans keep only rows of the range), reports
  `chunk_done`, and asks again. "Wait" means leases still run elsewhere and one may come
  back; nothing means the job is over for that node. A lease of the job that comes after
  the node stopped asking (a restarted coordinator leases its partitioned jobs again)
  makes it ask again.
- **Locality.** A node asking `next_chunk` gets first a queued range overlapping one it
  last finished in that project, whose data its disk cache likely holds (design §7);
  else the front of the queue. The coordinator remembers one holder per range, in memory.
- **Hand-off.** When the queue is empty, an idle node gets the lease on another node
  whose last commit log (or its start) is oldest and older than `FG_HANDOFF_MS` (default
  30 s), under a new generation. A lease that commits a log at each commit interval is
  making progress and keeps its node, however long it runs; `FG_HANDOFF_MS` must exceed
  `FG_COMMIT_INTERVAL_MS`. The old holder's commits are refused from then on; its
  `chunk_done` does not count. Each hand-off of a range doubles the time before it can
  move again, so a stalled range does not move between idle nodes forever.
- **Lost node.** Its running leases go back to the front of the queue. Entries of its
  leases built later are refused ("Fencing" below); the node that takes the range computes
  their rows again. A restarted node joins under its old id
  (`docs/features/workers.md`, "Failures"), so its logs stay in one directory and the
  locality of its ranges holds.
- **Lease clock.** Lease ages advance only while the coordinator runs (a 100 ms tick that
  adds at most two ticks per step), so a stopped coordinator hands no lease off when it
  resumes.
- The job ends when every lease is done, when one failed and none still runs, or when it
  was cancelled. Every lease is a row of the catalog's `leases` table.
- `fg.calls.partition` of a per-row batch is the partition of its first computed row: a
  batch can hold rows of every partition of its lease.

## Commit logs

- On a cluster, a node runtime's commit sinks hand each write to the node's commit log of
  the project at once instead of writing Lance (`CommitLog` in `fg-node`). The log is
  written on ticks `FG_COMMIT_INTERVAL_MS` apart, at a phase taken from the node's name (so
  nodes started together do not build logs at the same moment), or at 64 MB, in one PUT,
  or within 20 ms when a sink flushes (a stage ends, a reader needs the rows).
- A partition lease's end is no flush: its last writes go in the node's next tick log,
  while the node runs its next lease. The log goes within 20 ms instead when the
  coordinator has no next lease for the node (none left, or "wait"), or when three of the
  node's leases ended since its last log. The node reports the lease done (`chunk_done`)
  once that log is built, so the coordinator never counts a lease done whose rows are not
  in Lance.
- Writes of one job, lease generation and table that follow each other in a log are
  prepared together: one entry and one manifest commit per table and log, or one per
  column for cells of several columns. Cells of the job's other leases on the node join
  them: the entry lists those generations too (`merged`), so a lease ending and the next
  one write one column file per fragment and log, where two would be stale against each
  other.
- Commits waiting for their log hold their bytes of the node's buffer budget, and at most
  two logs' worth (128 MB) wait: when the coordinator builds logs slower than the node
  writes them, the stages writing wait (one commit larger than that goes alone).
- A log is self-describing (`crates/store/src/partitions/log.rs`): entries, then a JSON footer
  naming the project, node, sequence and, per entry, the job, lease generation (and the
  `merged` generations whose cells it holds too), table, kind, partitions and byte range,
  then the footer length and a magic. The coordinator reads a log it builds in one GET;
  recovery reads only footers, with ranged reads.
- Appends and cells of project tables are written in two phases. Before writing the log,
  the node runtime writes them as Lance files on the table's latest version: new rows of
  an existing table whose columns they fit as new fragments, and cells as one new column
  file per fragment touched (`docs/features/tables.md`).
  The entry (`prepared`) carries the Lance transaction naming those files, no rows, and the
  coordinator commits it as a manifest commit. Every other write carries its rows as Arrow
  IPC and is applied by the coordinator: upserts, deletes, views, the first rows of a
  table, rows adding a column, a column's first cells, cells widening a column's type,
  cells of rows the table does not hold yet (rows written earlier in the same log, which
  the coordinator writes once it built those rows), and appends of up to 4 MB to op
  caches and `fg.*` tables (cache entries, system records). Cells carried as rows follow
  the prepared cells they were written with: a column added before them would make every
  prepared cell write of that log stale. A log then costs its node one PUT for itself plus
  one per data file of its project tables' writes.
- A prepared cell write is stale when a commit since it was prepared rewrote one of its
  fragments' columns (another node's cells of the same fragment, a compaction): committing
  it would drop that commit's values. Its result is `stale`, not refused.
- The node runtime prepares a stale write again on the latest version, first in its next
  log. That log goes at the next tick, or within 20 ms when a sink flushes.
- The write goes with every other stale write of its entry's unit and the next cells of
  the same job and table. They form one entry per column, never two entries of one column
  that would be stale against each other.
- A flush queued after the stale write waits for that log too, so that log goes within
  20 ms. The write's commit resolves once that log is built.
- Files of an entry the coordinator refuses (a stale lease, or a node that dies before its
  log is registered) are referenced by no version; retention deletes them once they are older
  than Lance's 7-day threshold for unreferenced files, so files of a log still in flight
  are never deleted.
- The node then calls `log` on the coordinator. The coordinator checks every entry's
  generation, builds the fresh ones into Lance (one commit per job and table in the log,
  tables in parallel), records the commits, and adds the log to the catalog's `logs` table
  (applied and rejected counts). That table is the only index of logs. A log with no
  applied entry (every entry refused or stale) is not added.
- A built log is replaced by its footer and each entry's result (the version it made, or
  why it was refused): its rows are in Lance, and a node retrying the log after a
  coordinator restart gets the same results without the log being built twice.
- Building a log, cells of rows the same log writes join those rows, and rows upserted into
  a table that had no version when the job was planned are appended when none of the
  job's work was handed out twice (they cannot exist yet). Their `_id`s are looked up
  first: a row of the job with the same `_id` at another position fails the build, and
  the job, with `DuplicateId` in `fg.errors`.
- Everything a node runtime commits goes through it: rows and cells of tables, cache
  entries, set-based views (one prepared write of the whole view: files, no rows), and
  system records (`fg.calls`, `fg.errors`, `fg.logs`). System records do not wait for
  their log, except at the end of a run, which waits until they are in Lance. An op
  cache's key index the coordinator brings up to date too: when it plans a job, before it
  tags the version the job probes (`fg_store::cache::snapshot`), and when a node runtime asks
  (`index_cache`) after a run wrote entries.
- The coordinator compacts every table it commits rows to, project tables included,
  after every 64 such commits ([tables.md](tables.md), "Compaction"). Cells nodes prepared
  on the fragments it rewrites are refused as stale and prepared again (above).
- A log's appends to an op cache, `fg.calls`, `fg.errors` or `fg.logs` wait up to 100 ms
  for other logs' appends to the same table, and all go in one commit (a commit costs
  about 1.8 ms of coordinator CPU, debug, whatever its rows). At most one log per node
  joins a commit, since a node waits for its log's reply. The log is durable before its
  build, so the wait delays only the reply and when the rows become visible (up to 100 ms
  after the log's project table commits). When the joined commit fails, each log's rows
  go alone, so one log's rows never fail another's. A log built again after a crash
  appends at once.
- Test mode keeps committing to Lance directly.

## Streaming into the home node

```
┌──────────────────┐ push (table, lo, gen) ┌───────────────────────────────┐
│ node a: lease    ├──────────────────────>│ home node                     │
│ [0, 341)         │  rows in _pos order   │ inbox: one stream per lease,  │
└──────────────────┘                       │ newest generation only        │
┌──────────────────┐                       │ merge by _pos, drop rows at   │
│ node b: lease    ├──────────────────────>│ or before the last passed on  │
│ [341, 682)       │                       │       │                       │
└──────────────────┘                       │       v                       │
┌──────────────────┐                       │ the table's readers: stream   │
│ node c: lease    ├──────────────────────>│ calls, views (live logs)      │
│ [682, 1024)      │                       └───────────────────────────────┘
└──────────────────┘
```

- Each lease's table stage gives its rows, in table order and with their failed cells
  marked, to one more reader: a request `push` to the home node over the node-to-node
  connection (or straight into the home node's inbox when it runs the lease itself). The
  rows go as they leave the stage, before the lease commits them; a lease pushes its end
  once its run ended and its commits are built.
- The home node runs every listed step but the leases' 1→1 ops, its 1→N ops included. In place of the stage of
  a table those ops compute, it merges the leases' streams by `_pos` (k-way, one head batch
  per lease) and hands the rows to the table's readers, each taking its part as the table
  stage would.
- **Fencing and dedupe.** Each push names its lease's range and generation. A newer
  generation of a range replaces the older one's stream: the older one's queued rows and
  later pushes are dropped. The merge drops a row at or before the last position it passed
  on from that row's range, so a lease run again from the start of its range (a lost node,
  a hand-off) adds no row twice and misses none.
- A lease scans the job's version of the table in table order ([tables.md](tables.md),
  "Table order"), whatever the fragments' ids after a compaction or a source that grew, and
  merged where their `_pos` ranges overlap (rows an upsert replaced, `by=` outputs). A
  lease's rows that still come out of table order fail the job: the merge could pass them
  on only out of order, or not at all.
- The job ends when every lease is done and the home node's steps finished. A failed lease
  cancels the home node's steps; a failed or cancelled home node cancels the leases. A lost
  home node fails the job (not re-leased).

## Tailing a source

```
┌───────────────────────┐ commit logs ┌─────────────┐ new fragments ┌──────────────────┐
│ home node: source     ├────────────>│ coordinator ├──────────────>│ lease: 1→1 ops   │
│ writes `events` rows  │             │ builds them │ (Lance)       │ over its range   │
│                       │  reports v  │ into Lance  │  asks for v   │ push to the home │
│ last flush ───────────┼────────────>│ table: v    │<──────────────┤ node, end at v   │
└───────────────────────┘             └─────────────┘               └──────────────────┘
```

- A listed 1→1 column of a table whose listed source runs in the same job splits when
  the source has no `resume=` and the table had no version when the job was planned
  (`JobPlan::new_tables`): its rows are then appends, in table order. Any other listed
  producer keeps the job on one node, and so does leasing the job again (a coordinator
  restart): the source run again rewrites rows it wrote.
- The home node runs the source, which commits its rows through the node's commit log;
  no table stage reads them there. Once the source's last flush is built into Lance, the
  home node reports that version of the table to the coordinator (`report_produced`).
- Each lease reads the table as it commits: every 200 ms it opens the latest version and
  scans the fragments it has not read, keeping its partitions' rows after the last
  position it read (a compaction rewrites fragments it read before). It asks the
  coordinator for the reported version (`produced`) and ends once it read a version at or past it.
- Rows reach the leases once their log is built: a commit interval after the source
  wrote them, or at 64 MB.
- A lease waiting for the source's commits writes no log, yet is not handed off: every
  lease of the job ends with the source, so no node of the job is idle before then. A
  lost lease node's range waits in the queue until another lease ends, then runs again
  from the start of its range.

## Reads before commits

Rows of one table move through the per-row ops a node runtime runs on it in memory: a
downstream op takes row r as soon as the op before it returns, before the log holding r
is written (a commit interval later). Readers on other node runtimes and `p.sql` see rows
once their log is built into Lance.

## Fencing

An entry is refused when its job is no longer running (except the ended job's own system
records), or when its generation is neither the job's lease generation nor that of a
partition lease still running. An entry holding several leases' cells is applied only if
every generation it lists passes; refused, it goes again in the node's next log as one
entry per lease, never merged again, so a lease handed off does not take a fresh lease's
cells with it. Refused entries are
never applied, so no row computed after a lease moved appears in any version. Their rows
are not lost: the lease or job run under the newer generation reads the table as Lance
holds it, so the refused cells miss the cache and are computed again. The coordinator's
warning `refused log entries under stale leases` counts these entries, not rows, and not
the stale ones, which go again.

## Rebuilding the catalog

`fg server` opening a project whose catalog has no tables while its store holds commit
logs rebuilds the records from the store (the logs' footers and the Lance datasets): one table per dataset (an op output when a log
wrote it, else editable), each Lance version as a commit (with the job and computed
columns of the log entries that made it, else the job whose tag is on it), one job per job
id in the logs (`succeeded` when it tagged an output, else `failed`), the code key of each
step a job computed and whether it ran with `limit=` (each log entry carries those of its
job and table, `LogEntry::codes` and `LogEntry::limited`), and the log index. The run rule
then tells steps whose code is behind, or that hold a sample, as before (design §3.4). The rows a log carried (cache entries, system records) are in
Lance from the moment it was built, before it was replaced by its footer.
`FOR VERSION AS OF '<job>'` then reads what it read before. Not rebuilt: view definitions,
recipes, ops, calls and job inputs, which only the coordinator records, and tables kept in
other store roots (`store=` a URI): the rebuild reads only the project's store.

A log no coordinator built (it died between the node's PUT and the build) is built when the
project opens:
- After a rebuild, every log the store holds is a candidate. With a catalog, each node's
  logs after its newest one in the index are: a node waits for a log's reply before it
  writes the next, so they are few.
- Logs are built in the order they were written, one at a time.
- Logs and leases fence them: a generation of a job is stale when the catalog records its
  lease as handed off or put back in the queue, or when a log or catalog lease of that job
  holds a higher generation over an overlapping partition range. The job's own generation
  (no range) is stale when a log holds a higher one with no range; the catalog does not
  record those.
- Rows upserted are taken to possibly exist.
- A node retrying the log gets the results of that build.
- A prepared cell write found stale then stays unapplied: only its node holds its cells,
  and a job the coordinator no longer runs does not take them again. A rerun computes
  those cells.
- A build that fails is final: the log is sealed with every entry refused (its node's
  commits failed), and no later open builds it again.
- A coordinator that dies during a build leaves the log unsealed, so the next open builds
  it again, writing each row once:
  - Every Lance commit of a build that adds rows (op cache and `fg.*` appends, prepared
    writes) carries the log's node, its sequence number, the log entries its writes come
    from and its index among their commits in its transaction properties.
  - The second build reads those properties of each table's versions, newest first, back
    to a commit of the node's previous log, and skips a commit when any of its entries
    holds it (the fence may group the entries otherwise the second time).
  - A skipped project table commit is recorded in the catalog when the catalog lacks it.
  - Every other write (upserts, cells, deletes, views) runs again: each is idempotent.

## Generator calls across machines

- `by=` buckets and DDP ranks run on the processes of their worker on every node
  (`docs/features/workers.md`, "Generator calls and stream parameters"); the home node
  runs their stage and commits their yields.
- When a machine holding workers of a running job is lost and the job's home node is
  still up, the coordinator places the job's workers again over the nodes up now and sends
  the new placement under the same generation. A bucket's next attempt resumes from its
  last yield (`resume=`) on its new process; a DDP group restarts whole on the new
  placement.
- A lost home node re-leases the whole job, as for any job.

## Coordinator restarts

`fg server` writes its unfinished jobs and the generation counter to
`<FG_STATE_DIR>/jobs.json`. Node runtimes keep running when the coordinator goes away and
dial it again; see `docs/features/workers.md` ("Failures").

## Simulating machines

`benches/cluster_sim.py` runs a cluster whose machines are as isolated from each other as
real hosts, on one Linux box without root:

```
┌─ fabric: one user namespace, bridge br0 (10.77.0.1) ─────────────────────────────────────┐
│                                                                                          │
│  ┌──────────────────┐  ┌──────────────────┐  ┌──────────────────┐  ┌──────────────────┐  │
│  │ s3               │  │ coord            │  │ m1               │  │ mN               │  │
│  │ moto S3          │  │ fg server        │  │ fg node          │  │ fg node          │  │
│  │ core 0           │  │ Postgres, core 0 │  │ core 1           │  │ cores 1-5        │  │
│  └─────────┬────────┘  └─────────┬────────┘  └─────────┬────────┘  └─────────┬────────┘  │
│            └─────────────────────┴─────────────────────┴─────────────────────┘           │
│            veth pairs to br0, tc netem on both ends of each                              │
└─────────────────────────────────────────────┬────────────────────────────────────────────┘
                                              │ relay: 127.0.0.1:P on the host
                                    ┌─────────┴────────┐
                                    │ client: pytest   │
                                    │ or the bench     │
                                    └──────────────────┘
```

- Each machine is a network, mount and UTS namespace: its own IP, host name, `/etc/hosts`
  (every machine's name), `/dev/shm` and disk (a tmpfs over its root directory), and
  `taskset` cores. Processes reach each other only over TCP through the bridge.
- `tc netem` shapes both ends of every machine's link (`Link(rtt_ms, rate)`); the same
  qdisc drops packets to and from chosen machines for a cut.
- Faults: `Machine.kill()` (kill -9 of every process on it), `stop()` / `cont()`
  (SIGSTOP), `cut(*others)` and `heal()`; `Sim.kill_server()` and `start_server()`.
- Nodes and clients use tokens and the cluster CA, as on a shared cluster.
- A machine starts only while the host has 3 GB available: the host's OOM killer picks
  from all of the user's processes, its session's D-Bus broker too.
- Not simulated: separate kernels and page caches, clock skew, disk failures, the uv
  cache (shared, as with a package mirror), and test counter files, which live on the
  shared disk.

```sh
uv run --project python python benches/cluster_sim.py 20000 1,2,4
uv run --project python pytest tests/test_partitions.py -m sim
```

## Not implemented

- Two-phase upserts, deletes and views: their logs carry rows, and the coordinator writes
  them into Lance.
