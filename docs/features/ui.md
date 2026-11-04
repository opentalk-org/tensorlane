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

- **Boxes and edges** are `fg diagram`'s: one box per table, view and value, one edge per
  input of a node (the rows of `fg.edges`). Boxes sit in the layers and order of the text
  layout (`fg_graph::place`), layers left to right, connected parts one below the other.
- **Per op in a box:** rows computed, cached, failed and queued, a bar of the three, and
  while the job runs, the estimated rows/s and the time to finish the queued rows.
- **Dots** run along each input edge of an op, and along a lane under the op in its box,
  while it finishes rows, coloured by what it finishes: computed, cached (a hit) or failed. Their rate grows with the logarithm of
  rows/s, so 10 and 10 000 rows/s both stay visible.
- **A job picker** lists `fg.jobs`, newest first. "Definitions" draws every job's
  definitions without counters. "Follow newest job" switches to each new job.
- **Clicking a box** shows the `fg.ops` rows of its ops (`op_key`, `code_hash`, `packages`,
  `reaches`) and the job's newest `fg.errors` for them.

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

- `/graph` is `fg_jobs::graph`: the boxes, flows and sample rows `fg diagram` draws, with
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
  own rate. An edge without an op (a `t.of(T)` selection) has no dots.

## Access

- The server listens on 127.0.0.1 only.
- Every request must carry the token: `?t=` for the page, the `X-Fg-Token` header for its
  data requests. Without it the answer is 403.
- `Host` must be `127.0.0.1:<port>` or `localhost:<port>`, so a page on another site cannot
  reach the server through DNS rebinding.
- The page loads nothing from outside; its Content-Security-Policy allows only its own
  inline script and style and requests to its own origin.
- The endpoints are internal to the page, not an API (design §10).
