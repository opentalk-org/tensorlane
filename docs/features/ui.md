# UI

This document covers `fg ui`: a page that draws the graph `fg diagram` draws, with each
op's counters, estimated throughput and cache hits while a job runs, what the store holds
and the machines that run the project. It covers what the page shows, where its numbers
come from and how the server guards access.

## Running it

```text
fg ui [--store DIR | --cluster URL] [--project P] [--port N] [--listen ADDR]
```

- It prints one line, the page's URL with a token: `http://127.0.0.1:7766/?t=<32 hex>`.
- `--listen` (default `127.0.0.1`) is the address it listens on. `--listen 0.0.0.0` serves
  other machines; the URL then names this machine's host name.
- The store, cluster and project default to `FG_STORE`, `FG_CLUSTER` and `FG_PROJECT`, as
  for `fg diagram`. On a cluster it uses `FG_TOKEN` and opens the project it names within
  that token's organization (an owner token names `org.project`); `fg.nodes` shows the
  machines serving that organization.
- `--port 0` takes a free port.

## What the page shows

- **Boxes and edges** are `fg diagram`'s: a card per table, view and op, and an edge per
  dependency, every long one included. Each column an op writes is a small square card of
  its own (`samples.generated`) between the op and the ops and views that read it, so the
  drawing shows rows going into a table and out of it.
- **Borders** say what is on disk: solid for what the store keeps (tables, and ops and views
  with their rows and cache), dashed for what it does not (unnamed ops, `store=False` views,
  and their columns: their readers compute them in each job). A 1→N op is solid
  whether or not it is named: the node runtime commits and caches its rows either way.
- **Layout.** ELK's layered algorithm (elkjs 0.9.3, vendored in
  `features/ui/vendor/elkjs` under EPL-2.0 and served at `/elk.js`) lays them out left to
  right:
  - Coffman–Graham layering keeps ops that read the same input in one column;
  - Brandes–Köpf placement centres each card among its neighbours;
  - edges route orthogonally, each entering and leaving a card at its own point;
  - machines are compound nodes around their cards.

  The graph fits the window when it loads; `fit` or `f` fits it again.
- **A card** shows its kind, its name without the hash suffix, and what the op writes
  (`→ table.column`) or the table's columns. With a job, an op or view card adds the rows it
  finished, a bar of computed, cached and failed, the rows waiting, and while the job runs
  its rows/s.
- **Running cards** pulse and say `● running`: rows wait for them, or they finished some
  in the last 5 s. While a job runs, the other cards fade and the edges into running cards
  turn blue.
- **Dots** are rows. Each row an op or view finished since the last poll (1 s) is a dot on
  its edges, coloured computed, cached (a hit) or failed, sent out over the next second.
  Above 12 rows/s on the busiest op, one dot stands for several rows; the status line
  says how many.
- **Machines** are dashed borders; **workers** are a tag on each op card. A worker is a tag
  and not a border, so the cards of one worker keep their places in the flow.
  - An op belongs to the worker process its job's calls ran on (`name@host:pid` in
    `fg.calls`, most calls first); without calls, to its `on <worker>` line and that worker's
    host in `fg.workers`. The page reads at most 20000 of a job's calls for this.
  - An op whose calls ran on several machines (partition leases, `by=` buckets, DDP ranks)
    stays outside them, tagged with how many machines; its tooltip adds the processes. The
    count reads `≥` past the 20000 calls.
  - A column, and a table one op writes (a 1→N output), belongs to that op's machine. Views
    belong to the job's home node (its lease without partitions in `fg.nodes`), else to the
    only machine the ops ran on. Other tables stay outside.
  - A machine's label: its host, up or down, CPU, GPU, memory, `--memory` budget and labels
    from `fg.nodes`; in test mode `fg.nodes` is empty and the label says so.
  - A tag's tooltip: the worker's status (and `reason`), live processes, CPU, GPU, memory,
    transport and environment from `fg.workers`. A worker without a live process is tagged
    in red.
  - Labels and tags refresh every 5 s; a card that changes machine lays the graph out again.
- **The machines view** ("machines" in the top bar) lists every machine in `fg.nodes`: up or
  down, CPU, GPU, memory, live and total processes, workers and the leases it holds of the
  job shown; a click lists its processes from `fg.workers` with their status and reason. It
  refreshes with the tags, every 5 s.
- **A job picker** lists `fg.jobs`, newest first. "Follow newest job" switches to each new
  job.
- **"All data"** in the picker draws every job's definitions at once, without counters, and
  only what holds data:
  - one box per output and op: jobs that ran the same op share its box. An output's
    earlier ops stack behind its current op's box (`+ 2 older versions`); its popup lists
    them with their caches' rows. An earlier op whose output's current op holds no data
    keeps a box of its own, faded and marked `replaced`, under its full name;
  - a table or stored view is drawn when it has rows; an op, when its column or table in
    the latest version, or its cache, has rows;
  - an edge through a hidden box joins the boxes on either side.

  The page reads `/storage` for this, once each time the view opens.
- **Clicking a card** opens a popup in the middle of the window (Esc or a click outside
  closes it), refreshed every 3 s while the job runs. Its header shows the kind, the status
  in this job (running, done, all cached, failed, not run) and the name. Its sections:
  - the call's arguments, shape, worker and output, and the cards it reads and feeds, as
    links;
  - this job: computed, cached, failed and waiting rows, rows/s and hit rate, or that the
    op did not run in it;
  - storage of the table, view or written column, the blobs it references included: its
    total bytes, the table's rows and the bytes per row, and per column when opened;
  - calls: time per row (p50, p95, max), running calls, last finish, retries, and the
    calls per worker process (`cache` for calls every row of which was a hit), from
    `fg.calls`;
  - outputs: the fields of 200 rows evenly spaced over the table (`/sample`), structs and
    JSON strings unfolded, with the last row's value, mean, min and max of numbers, the
    most common other values and how many rows lack each field; the last row opens as a
    tree;
  - errors from `fg.errors`, grouped by message, with the newest traceback;
  - the newest `fg.logs` lines;
  - source: the op's function or class as the job that defined it ran it, uncommitted edits
    included, then each function and class of the project it reaches (`fg.ops.reaches`),
    from that job's code bundle (`/source`), with the job's git commit, whether it had
    uncommitted edits and the host it came from (`fg.jobs`);
  - code: the docstring, and the op key, hashes, packages and init from `fg.ops`.
- **The storage view** ("storage" in the top bar) lists what the store holds, from every
  job, loaded when it opens:
  - totals: all bytes on disk, the tables' latest versions, their old versions (kept for
    time travel until retention or `fg gc` removes them), op caches, `blobs.lance` and the
    system tables;
  - every table and view: rows, size with the blobs it references, bytes per row and old
    versions; a click lists its columns with the op writing each (`input` for columns a
    client wrote, `system` for `_id`, `_pos`, …) and their sizes;
  - every op in `fg.ops` or with a cache: the columns it writes in the latest versions and
    their size, its cache's rows and bytes, and the last job that defined it. An op whose
    columns another op writes now is marked `replaced`.
  - every system table (`fg.calls`, `fg.errors` and its tracebacks, `fg.logs`): rows, size
    of the latest version with the blobs it references, bytes on disk and of old versions.
  - The current definitions name the op writing each column; an older recipe names the op
    of its op key, which several ops running the same function share. A blob two tables
    reference counts in both.

## Where the numbers come from

```text
┌──────────────┐  GET /           ┌──────────────────────────┐   --store: the catalog and
│ browser      │  GET /graph?job  │ fg ui (features/ui)      │   the tables, read in this
│ boxes, SVG,  │  GET /progress   │ 127.0.0.1:<port>         │   process
│ estimates    │  GET /sizes      │ token + Host check       │   --cluster: the coordinator's
│              │  GET /storage    │                          │   graph, status and progress
│              │  POST /sql       │                          │   calls; queries and sizes on
└──────────────┘  <── JSON        └──────────────────────────┘   the node runtime it names
```

- `/graph` is `fg_coordinator::graph`: the boxes, edges and sample rows `fg diagram` draws, with
  no counters; without a job, every job's definitions with an op box per output and op.
  The page fetches it once per job it shows.
- `/progress` is the job's status and per-op counters (`rows_in`, `done`, `cached`,
  `failed`), as `job.progress()` reads them. The page polls it every second while the job
  runs.
  - On a cluster they are the coordinator's, live.
  - On a local store they are the catalog's. The process running the job writes them at
    each commit when they changed (test mode commits every 200 ms), and the final ones
    when the job ends.
- `/sizes?tables=a,b` is `{tables: {table: {version, rows, bytes, columns, blobs}}}` for
  each table that has been written, for the popup's storage section. Its cost follows the
  number of data files and a fixed sample, never rows or bytes, and each answer is kept
  until the table's version changes:
  - `rows` is Lance's row count from the manifest;
  - `bytes` and `columns` are Lance's per-field statistics of the latest version: the
    compressed bytes of its data files, struct children summed into their column,
    internal columns in `bytes` only;
  - `blobs` (`{rows, sampled, columns}`, or null for a table without blob columns) is the
    bytes of the blobs each column references, from the sizes of the blobs of 256 rows
    evenly spaced over the table, scaled to all rows (exact up to 256 rows). The sizes come
    from the blobs' descriptions in `blobs.lance`; no blob bytes are read. A blob
    referenced twice counts twice.
- On a cluster the node runtime the coordinator names answers `/sizes` and `/storage`
  (its `sizes` and `storage` calls, `Tables::sizes` and `Tables::storage`), reading the
  shared store as any node does; the coordinator holds no table data.
- `/storage` is `/sizes` of every table and op cache (`cache:<op>`) the project's store
  holds, each with `on_disk`, the bytes of all its versions (one listing of its
  directory), `system_tables`, the same of each system table, and `blobs` and `system`, the
  bytes of `blobs.lance` and the system tables.
  It costs one listing per dataset and the cached `/sizes`; the page asks for it when the
  storage view opens.
- `/sample?table=t&columns=a,b` is `Tables::sample`: 200 rows of the latest version taken
  by position, evenly spaced, the last row last, so its cost follows the 200 rows and not
  the table. A view kept as position references gives its first 200 rows. Kept until the
  table's version changes; on a cluster a node runtime answers it.
- `/source?job=j&names=a,b` is, for each `module.qualname` of `names` (the op's
  `fg.ops.reaches`), the file of job `j`'s code bundle (`fg.jobs.bundle`) defining it: the
  longest module prefix that is a file in the bundle, or a file whose path ends with it.
  Packages and code outside the bundle are left out. It reads the whole bundle blob once;
  on a cluster a node runtime serves it. The page cuts each definition out of its file.
- `/sql` runs a read-only query as `fg sql` does and answers at most 1000 rows. The page
  uses it for the job list and the box details. The calls, errors and logs of an op read
  `fg.calls`, `fg.errors` and `fg.logs` filtered by job and op, through their BTREE on
  `job` (`docs/design.md` §8, "Indexes").
- **Estimates.** The page computes rows/s from each op's counters over the last 60 s,
  or since the job started while it is younger. Counters move at commits, often a batch
  at a time, so a shorter window would read 0 between batches. The time shown after the
  queued rows is their count over that rate; rows the op has not read yet are not in it.
- **Counters are per op, not per edge.** An op with two inputs animates both edges at its
  own rate.

## Access

- The server listens on 127.0.0.1 unless `--listen` names another address.
- Every request must carry the token: `?t=` for the page, the `X-Fg-Token` header for its
  data requests. Without it the answer is 403.
- On 127.0.0.1, `Host` must be `127.0.0.1:<port>` or `localhost:<port>`, so a page on
  another site cannot reach the server through DNS rebinding. On another address any
  `Host` is answered, as other machines name this one in their own ways; the token alone
  guards it, sent over plain HTTP.
- The page loads nothing from outside; its Content-Security-Policy allows only its own
  inline script and style and requests to its own origin.
- The endpoints are internal to the page, not an API (design §10). `/graph` answers the
  JSON of `fg diagram --json` (`docs/features/graph.md`).
