# Reduction inventory (2026-11-30)

Read-only inventory of `next/` against a ~40k rewrite with the same API and features. Details per area are in `reduction/`. Estimates are from reading code, about ±25%, and exclude tests.

## Result

| Area | Now | Estimate | Detail |
|---|---:|---:|---|
| node `execution/` | 21.9k | ~14.3k | [node-execution.md](reduction/node-execution.md) |
| node rest, protocol, Python | 28.0k | ~15.9k | [node-protocol-python.md](reduction/node-protocol-python.md) |
| coordinator, graph | 24.2k | ~14.5k | [coordinator-graph.md](reduction/coordinator-graph.md) |
| store, core | 28.3k | ~15.2k | [store-core.md](reduction/store-core.md) |
| apps (not inventoried) | 4.2k | ~3k | |
| **Total** | **~107k** | **~63k** | includes ~1.7k for features the docs require but are not built |

40k is not reached by this design. Most of the cut comes from removing duplicated code, not from the call model:
- The call model ("every op is one call over an ordered input") removes the separate engines per op shape: about 7.6k in node and about 2.3k in coordinator.
- Removing duplicated code and merging plumbing removes another ~30k.
- What stays is real work any design needs: deletes and rewinds, consistent multi-input views under follow, loops cached as one unit, `by=` position ranges, rank groups, stale-retry fencing, ordering across calls, OOM split, and fragment skipping.
- Store code that looks replaceable by stock Lance exists to save round trips at 150 ms. Replacing it adds 1–3 sequential requests per open, commit or tag.

## Biggest single design change

Column files address rows by (base table, `_pos`) instead of by uncommitted fragment ids. Two commit-wait kinds in `publish.rs` (Append, Cells) and the partial-merge code then disappear (~730 lines), and the commit path gets simpler. See coordinator-graph.md §2.1 P6/P9.

## Bugs found on the way

- Blob range read exists twice with different behaviour: `node/src/processes.rs:1973` caps at the chunk size, `node/src/peers.rs:1854` reads the whole blob when no length is given.
- OOM is detected by matching error text (`node/src/pool.rs:2211`, `python/fieldgraph/workers/worker.py:262`); split/retry depends on it.
- GC holds every live cell key in memory (`store/src/gc.rs:293`): ≥16 GB at 1B cells.
- `node/src/peers.rs:978` polls with a 50 ms sleep.

## Probably dead

- `store/src/tables/sizes.rs` (575 lines) and `node/src/peers.rs:1312-1320`, unused since `fg ui` was removed. Verify before deleting.

## Owner decisions

- Postgres catalog: dropping it saves only ~150–250 lines; a direct SQLite driver is what makes catalog snapshots possible.
- Release: `.github/workflows/release.yml` still ships the v1 root workspace (`python/` → `apps/py`). `next/` is not packaged. v1 (~74k Rust) can only be deleted after the release switches to `next/`.
