# UI

This document covers `fg ui`: a page on 127.0.0.1 that draws the graph `fg diagram` draws,
with each op's counters, estimated throughput and cache hits while a job runs. It covers
what the page shows, where its numbers come from and how the server guards access.

## Running it

```text
fg ui [--store DIR | --cluster URL] [--project P] [--port N]
```

- It prints one line, the page's URL with a token: `http://127.0.0.1:7766/?t=<32 hex>`.
- The store, cluster and project default to `FG_STORE`, `FG_CLUSTER` and `FG_PROJECT`, as
  for `fg diagram`. On a cluster it uses `FG_TOKEN`, so it sees only that token's project.
- `--port 0` takes a free port.

## What the page shows

- **Boxes and edges** are `fg diagram`'s: a card per table, view and op, and an edge per
  dependency, every long one included. The page lays them out itself, left to right,
  connected parts one below the other:
  - a card goes one layer right of its furthest input; a card with no inputs sits just
    before its nearest output;
  - an edge spanning several layers runs in a lane between the cards of each layer it
    crosses;
  - median sweeps order each layer, keeping the order with the fewest crossings;
  - each card and lane takes the height nearest the centers of its neighbours that the
    order allows;
  - a card's edges leave and enter it spread out, in the order of where they go.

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
- **Machines and workers** are dashed outlines. An op belongs to the worker process its job's
  calls ran on (`name@host:pid` in `fg.calls`, most calls first); without calls, to its
  `on <worker>` line and that worker's host in `fg.workers`. Views belong to the job's home
  node (its lease without partitions in `fg.nodes`), else to the only machine the ops ran
  on. Tables stay outside: they live in the store.
  - A machine's label: its host, up or down, CPU, GPU, memory, `--memory` budget and labels
    from `fg.nodes`; in test mode `fg.nodes` is empty and the label says so.
  - A worker's label: its name, status (and `reason`), live processes, CPU, GPU, memory,
    transport and environment from `fg.workers`. A machine with one worker has one
    outline with both labels.
  - The cards of one machine, and within it of one worker, sit next to each other in each
    column, so outlines do not overlap; they refresh every 5 s.
- **A job picker** lists `fg.jobs`, newest first. "Definitions" draws every job's
  definitions without counters. "Follow newest job" switches to each new job.
- **Clicking a card** opens a panel, refreshed every 3 s while the job runs:
  - the call, shape, worker and output, and the cards it reads and feeds, as links;
  - the job's counters and hit rate;
  - time per row (p50, p95, max), retries, running calls and workers, from `fg.calls`;
  - the fields of the newest 200 values it wrote, JSON strings and structs unfolded, with
    the newest value, mean, min and max of numbers, the most common other values, and how
    many rows have each field;
  - the job's `fg.errors` for it, grouped by message, with the newest traceback;
  - its newest `fg.logs` lines and its code version from `fg.ops`.

## Where the numbers come from

```text
┌──────────────┐  GET /           ┌──────────────────────────┐   --store: the catalog and
│ browser      │  GET /graph?job  │ fg ui (features/ui)      │   the tables, read in this
│ boxes, SVG,  │  GET /progress   │ 127.0.0.1:<port>         │   process
│ estimates    │  POST /sql       │ token + Host check       │   --cluster: the coordinator's
└──────────────┘  <── JSON        └──────────────────────────┘   graph, status and progress
                                                                  calls; queries on the node
                                                                  runtime it names
```

- `/graph` is `fg_jobs::graph`: the boxes, edges and sample rows `fg diagram` draws, with
  no counters. The page fetches it once per job it shows.
- `/progress` is the job's status and per-op counters (`rows_in`, `done`, `cached`,
  `failed`), as `job.progress()` reads them. The page polls it every second while the job
  runs.
  - On a cluster they are the coordinator's, live.
  - On a local store they are the catalog's. The process running the job writes them at
    each commit when they changed (test mode commits every 200 ms), and the final ones
    when the job ends.
- `/sql` runs a read-only query as `fg sql` does and answers at most 1000 rows. The page
  uses it for the job list and the box details.
- **Estimates.** The page computes rows/s from each op's counters over the last 60 s,
  or since the job started while it is younger. Counters move at commits, often a batch
  at a time, so a shorter window would read 0 between batches. The time shown after the
  queued rows is their count over that rate; rows the op has not read yet are not in it.
- **Counters are per op, not per edge.** An op with two inputs animates both edges at its
  own rate.

## Access

- The server listens on 127.0.0.1 only.
- Every request must carry the token: `?t=` for the page, the `X-Fg-Token` header for its
  data requests. Without it the answer is 403.
- `Host` must be `127.0.0.1:<port>` or `localhost:<port>`, so a page on another site cannot
  reach the server through DNS rebinding.
- The page loads nothing from outside; its Content-Security-Policy allows only its own
  inline script and style and requests to its own origin.
- The endpoints are internal to the page, not an API (design §10).
