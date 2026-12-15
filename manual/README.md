# Fieldgraph manual

Fieldgraph is a dataflow and ML pipeline runtime. You declare tables and how each column is computed; Python functions do the heavy work, SQL does the relational work, and Fieldgraph runs it, caches every computed cell, stores everything as versioned Lance tables, and keeps the full history of every run queryable with SQL. The runtime is Rust; Python is the client API and the worker processes that run your code.

This manual describes the code on branch `where-is-flake` (from `fieldgraph` at `f58b4edf`, version 0.5.0). It documents what the code does today. The design documents in [`docs/`](../docs/) describe intended behaviour, some of it not built yet; where the two differ, this manual follows the code and [known-issues.md](known-issues.md) lists the gap.

## The model in one example

```tlane
from python("ops:clean.py") import (normalize)

type Call {
  id: str
  text: str
}

let calls $= Call                        // a root table; rows come from a .tvar seed or appends

let cleaned $= {
  from calls                             // one row per call
  norm $= normalize(cleaned.text)        // a column computed by a Python op
}

let long = sql`SELECT _id, norm FROM ${cleaned} WHERE length(norm) > 20`
```

```sh
fg run pipeline.trun::prep          # computes only cells that aren't cached yet
fg sql pipeline.trun "SELECT * FROM calls.pipeline.cleaned"
```

By design, editing `normalize` recomputes only `norm`, reverting the edit makes every cell a cache hit again, and changing batch sizes or moving the op to a GPU worker recomputes nothing, because placement never enters a cache key. On this build, local reruns execute unchanged 1→1 ops again even though `fg plan` reports them cached; see [known-issues.md](known-issues.md).

## Concepts

| Concept | What it is | Read more |
|---|---|---|
| Pipeline files | `.tlane` declares tables, types and ops; `.trun` says where and how to run; `.tvar` holds values and seed rows; `fg.toml` names Python sources | [language.md](language.md), [trun.md](trun.md) |
| Table | Ordered rows with `_id` (identity) and `_pos` (order), stored as Lance files. Named `<project>.<file>.<table>` | [sql.md](sql.md) |
| Tier | How long a result lives: `=` memory only, `~=` cached, `$=` stored, `$~=` stored plus a local disk copy | [language.md](language.md) |
| Op | A Python function or class that computes a column, child rows, or a value over a stream. Its signature decides its shape | [ops.md](ops.md) |
| Op key | The identity of an op: the code it reaches, its constants and init arguments, and its locked packages. With the input values it forms the cache key of every cell | [caching.md](caching.md) |
| Job | One execution of run targets. Every job is recorded with its exact code, inputs and outputs in `fg.jobs` | [cli.md](cli.md), [sql.md](sql.md) |
| Branch and ref | Runs advance `refs/heads/<branch>`; failures and tags get their own refs; SQL can join across branches | [caching.md](caching.md) |
| Store | A directory or bucket holding one project's tables, cache and catalog | [architecture.md](architecture.md) |
| Local and cluster mode | Without a cluster, `fg run` hosts a coordinator and a node in its own process; a cluster splits them across machines | [architecture.md](architecture.md), [cluster.md](cluster.md) |

## How a run flows

```text
.tlane/.trun/.tvar ──► fg (check, op keys, graph) ──► coordinator: plan, cache probe, leases
                                                            │
                                         only missing cells ▼
                                    node ──► Python workers (your ops), Arrow batches
                                                            │
                                                            ▼
                              store: Lance files + catalog commit + fg.jobs/calls/errors/logs
```

## Manual map

| Chapter | Contents |
|---|---|
| [getting-started.md](getting-started.md) | Dev shell, building, a first project end to end, inspecting a run |
| [language.md](language.md) | `.tlane`, `.tvar` and `fg.toml` reference, checker rules |
| [trun.md](trun.md) | `.trun` runtime manifest: project, tune, storage, worker, run |
| [ops.md](ops.md) | Writing Python ops: shapes, batching, classes, streams, dependencies, assets |
| [python-api.md](python-api.md) | The `fieldgraph` Python client API |
| [cli.md](cli.md) | Every `fg` command and option |
| [environment.md](environment.md) | Every environment variable |
| [sql.md](sql.md) | SQL dialect, table naming, every system table, query cookbook |
| [caching.md](caching.md) | Op keys, cache reuse, keep and refresh, branches, pins, garbage collection |
| [architecture.md](architecture.md) | Processes, job lifecycle, execution, transport, storage, crate map |
| [cluster.md](cluster.md) | Coordinators, nodes, remote machines, object stores, tokens, secrets |
| [tools.md](tools.md) | Run IDE, VS Code extension, language server, agent skill |
| [development.md](development.md) | Repository layout, building, testing, budgets, examples |
| [known-issues.md](known-issues.md) | What is broken or differs from the design today |

## Status

Fieldgraph is young and moves fast: about 1,450 commits between October and December 2026, all on the `fieldgraph` branch. The core (language, local runs, caching, SQL, history) works; the test suite and the bundled examples have failures, and several designed features are not built. Read [known-issues.md](known-issues.md) before relying on a feature in production.
