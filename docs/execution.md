# Choosing what to keep

## Which outputs survive a run

Suppose `expand` produces megabytes per row and `reduce_size` needs only one pass. Storing the intermediate saves recomputation but adds a write on every miss.

```tlane
from "leaf.py" import expand, reduce_size
external raw: { x: int }
let payload = expand(raw.x)
let answer = reduce_size(payload.value group all)
```

Bindings and `extend` columns follow a 4-tier persistence ladder from weakest to strongest: `temp < auto (default) < store < disk`. Inline prefixes (`temp`, `store`, `disk`) work on `let` (including destructuring `let (a, b) = ...`) and on columns in `extend { ... }`; `store` and `disk` are contextual keywords so they remain usable as variable or column names. Inline prefixes set the author default, and `tune` rules override them with `persist = "temp" | "auto" | "store" | "disk"` by standard `tune` precedence.

Run `tl --json plan pipeline.tlane:answer` and inspect `persistence`. Selecting a different target can change the decision.

| Form or `tune` override | Tier and behavior for `payload` |
| --- | --- |
| `temp let payload = ...` or `tune payload { persist = "temp" }` | `temp`: stream/RAM only; never written to durable storage; worker local disk cache off. The store keeps the fingerprints needed to validate the computation without writing the intermediate payload. Rejected as a direct run target, by SQL, `latest`, `external`, and `?` optional spread fields. |
| Default `let payload = ...` or `tune payload { persist = "auto" }` | `auto`: cost-based durable storage using the store's unified `gc_pricing` cost model (including optional per-worker or per-profile `workers` overrides) plus demand-based (`auto`) worker local disk cache (admits on 2nd access). With prior telemetry, the planner decides up front; on cold start with valid pricing and a live-attached consumer, deferred-commit pilot sampling observes two non-overlapping windows while streaming row 1 to the consumer with zero stall and switches to transient before Block 0 if both windows justify dropping (or conservatively stores on fast-exit, small `< 64`-row jobs, missing pricing, or no live consumer). Drops are recorded atomically in `auto_drops` so retries remain deterministic. Automatically promoted to `store` when required by hard constraints: an explicit run target, SQL, `latest`, `loop` capture, fan-out to 2+ selected consumers, non-deterministic actor, or non-droppable compute shape. Querying an auto-dropped intermediate via SQL reports an error suggesting adding `store` or running it directly. |
| `store let payload = ...` or `tune payload { persist = "store" }` | `store`: always persisted durably (local store or R2) plus demand-based (`auto`) worker local disk cache. |
| `disk let payload = ...` or `tune payload { persist = "disk" }` | `disk`: always persisted durably and pinned in the worker local disk cache (`pin` from the 1st read). |
| Project with `pick` or `omit` | The projection reuses the source columns and writes no additional table. |

Using two columns in the same consumer still counts as a single consumer. When shared aliases refer to the same computation, they merge by the strongest requirement (`temp < auto < store < disk`). See the [cost model](runtime.md#cache-and-cost) for automatic retention and [publication](storage.md#publication) for when results become visible.

## Read a repository file

```tlane
type Order { key id: int, amount: int, note: str? }
let incoming: Order = jsonl("orders.jsonl")
```

Use `parquet("orders.parquet")` for Parquet. Resolve both paths from the declaring project’s root, the directory holding its `tl.toml`. Pin the file in the same snapshot as its declaration so a checkout edit cannot change an admitted run.

## Read an external URL

For local `file://` inputs, set `TL_INPUT_ROOT` to an absolute directory dedicated to readable data. Hosted jobs cannot use laptop-local files.

For public inputs, set `TL_INPUT_ORIGINS` to space-separated HTTPS origins on the host and node. Each entry allows every path on that origin. Approve redirects and resolved S3 or Hugging Face origins separately. Keep credentials and signed query strings out of project files.

Require a strong ETag and content length. Pin the version for each range. External version checks may still be necessary on a cache hit.

## Worker inputs

Use `path.stat().st_size` for size and `path.open("rb")` for ranges. Request a local path only for a complete value. Return files under the staged repository or worker temporary directory. Reject links and special files in returned directories.

Use `disk` (`disk let ...` or `tune ... { persist = "disk" }`) to pin expensive reusable inputs in the worker local disk cache from the 1st read, `auto` or `store` for demand-based caching (admits on 2nd access), and `temp` to disable both durable storage and worker disk caching. Treat worker caches as private data. Use `tl pin` separately to protect history.

## Use R2 for payloads

Choose a dedicated bucket and a fresh [store](cli.md#configuration). Changing settings cannot migrate data. Supply these values to the owner through a secret manager before startup.

- Set `TL_R2_ACCOUNT_ID` and `TL_R2_BUCKET` to the account and existing bucket.
- Scope `TL_R2_ACCESS_KEY_ID` and `TL_R2_SECRET_ACCESS_KEY` to that bucket. Include `TL_R2_SESSION_TOKEN` only for temporary credentials.
- Keep credentials out of source, arguments, logs and worker environments. Nodes need only scoped grants. Use disposable credentials for emulation.

An R2 bucket alone cannot restore [catalog and history](storage.md#recovery-and-migration).

## Check a store

Check the selected location before running `tl doctor`. It may initialize a store. A successful listing confirms connectivity and list access only. Test a write and a repeat run with the [walkthrough](cli.md#walkthrough). Keep a verified backup before removing any store directory.
