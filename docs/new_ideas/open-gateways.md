# Proposal: Open protocol gateways (`tl-gateway` — SQL wire & telemetry export)

> **Status:** Proposed design (not implemented). Independent of [apps and views](apps-and-views.md), [real-time streaming](realtime-streaming.md), and [online actors](online-actors.md).

## Design principle

Users want to observe clusters, plot live training/business metrics, and query or join Tensorlane tables from external observability, BI, notebook, and analytical tools (dashboards, time-series stores, OLAP engines, SQL IDEs).

Rather than building vendor-specific integrations or reinventing dashboards inside Tensorlane, expose **two standard, tool-agnostic wire interfaces** in an optional, feature-gated **`tl-gateway`** crate:

1. **Read-only SQL wire server** (Arrow Flight SQL and/or PostgreSQL wire protocol) over Tensorlane's existing DataFusion query engine (`tl-sql`).
2. **Standard telemetry export** (Prometheus `/metrics` scrape + asynchronous OTLP metrics push) for runtime and pipeline/loop metrics.

Any external tool that speaks standard SQL, Arrow Flight, Prometheus, or OpenTelemetry works out of the box with zero custom plugins and zero changes to Tensorlane's core storage model.

## Interface 1: Read-only SQL wire (`pgwire` / Arrow Flight SQL)

- **Query execution**: Translates authenticated read-only SQL sessions directly into existing `Project::sql` / `Project::assign_query` calls over Arrow streams (reusing DataFusion, pushdown, pruning, historical reads, and all 13 system tables: `jobs`, `calls`, `errors`, `logs`, `workers`, `tables`, etc.).
- **Version & branch addressing**:
  - Default branch bound per session/database parameter (e.g., `database = "<project>"` or `"<project>@<branch>"`).
  - Cross-branch and historical queries work via existing SQL syntax (`"main"."file.tlane:table"`, `FOR VERSION AS OF 'exp/v2'`).
- **Strict read-only enforcement**: Rejects DDL/DML (`INSERT`, `UPDATE`, `DELETE`, `CREATE`, `DROP`) at parse/bind time before touching the owner.
- **Auth & isolation**:
  - Authenticates via existing Tensorlane Bearer/role/share tokens (mapped to password/auth header in `pgwire` / Flight SQL metadata).
  - Enforces per-token table scope (e.g., table shares see only their pinned commit/table) and query budgets (timeout, row/memory cap, max concurrent queries).
  - Hosted deployments dispatch gateway queries to designated query nodes so heavy external BI queries cannot starve compute/training workers.

## Interface 2: Standard telemetry export (Prometheus + OTLP)

### 1. Runtime & cluster metrics

Expose a `/metrics` endpoint (Prometheus text format) on `tl server` and `tl node`, plus optional push via `TL_OTLP_ENDPOINT`:

- **Coordinator / store**: active runs, queued stages, commit rate/latency, last-commit age, stall detector state, cache hit/miss ratios, GC reclaimed bytes, pending uploads.
- **Workers / nodes**: per-node CPU/throttling, RAM, GPU utilization, peak VRAM, warm worker count, active leases, upload queue depth, network transfer bytes, call error rates by op.
- **Zero compute-path cost**: Counters and gauges read existing atomic metrics and heartbeat snapshots — zero allocations or locks on the worker execution loop.

### 2. Streaming pipeline and training-loop metrics

For long-running `loop` jobs (e.g., ML training emitting loss/grad_norm/lr per step) or continuous pipelines emitting business counters:

- Workers/nodes emit batched per-iteration or per-batch numeric summaries (never per-row coordinator RPCs) into an in-process bounded ring buffer.
- `tl-gateway` flushes metric batches asynchronously to the configured OTLP collector on a background timer (e.g., every 1–5s), tagging series with `(project, branch, run_id, op, iteration)` — enabling live dashboards during active runs without waiting for final publication.
- **Drop-oldest backpressure**: If an external OTLP collector is slow or unreachable, oldest unsent telemetry batches are dropped with a warning counter; computation and publication are never blocked.

## Workbench (`tl ui`) integration

- **SQL Console activity view (`Connect` button / popover)**:
  - Displays ready-to-copy read-only **SQL wire connection strings** (PostgreSQL wire / Arrow Flight SQL) pre-bound to the current project and branch, plus a **Copy scoped read-only token** action for external BI/SQL tools.
- **Fleet & Workers activity view (`Telemetry` status strip)**:
  - Shows the active Prometheus `/metrics` endpoint URL, configured OTLP target health (connected, last flush age, dropped batch count), and active streaming `loop` metric exporters.

## Proposed crate and component changes

- **New crate `tl-gateway`** (feature-gated in workspace; direct workspace imports: `core`, `api`, `run`, `coord`, `server`):
  - Isolates heavy external dependencies (`arrow-flight`/`tonic`, `pgwire`, `opentelemetry-otlp`, Prometheus formatter) so default local builds and `tl-server` remain lean.
  - Consumes only typed read-only query and telemetry snapshot traits from `tl-coord` / `tl-server` (zero direct access to `tl-store` or `tl-storage`).
- **`tl-coord` & `tl-node`**: expose lightweight atomic/snapshot telemetry readouts and batched in-flight `loop`/call metric summaries.
- **`tl`**: wire optional `--sql-wire-listen` / `--metrics-listen` / `TL_OTLP_ENDPOINT` configuration into `tl server` and `tl node`.
- **`scripts/dag.py`** & **`docs/crates/README.md`**: register `tl-gateway` with its exact allowed dependency edges.
- **Untouched**: `tl-core`, `tl-source`, `tl-graph`, `tl-lang`, `tl-plan`, `tl-gc`, `tl-exec`, `tl-sql` core, `tl-store`, `tl-repo`, `tl-storage`, `tl-net`, `tl-python`, `rs-worker`, `rs-worker-derive`.

## Hot-path invariants and verification criteria

- **Zero compute-path overhead**: Benchmarks (`benches/speed/`) with telemetry enabled vs. disabled show zero measurable slowdown.
- **Collector outage resilience**: Pointing `TL_OTLP_ENDPOINT` at a blackhole/refused port never slows or fails runs, commits, or shutdown.
- **SQL wire security**: Unauthenticated connections rejected; DDL/DML rejected; scoped share tokens cannot read outside their pinned table/commit; runaway queries terminate cleanly at timeout/memory budget.
- **Interoperability smoke tests**:
  - Standard PostgreSQL / Arrow Flight SQL client executes `SELECT` across branches, `FOR VERSION AS OF`, and system tables (`jobs`, `calls`) and receives exact Arrow/typed rows.
  - Standard Prometheus scrape parses `/metrics` cleanly; mock OTLP receiver receives both runtime gauges and live `loop` iteration metrics before run completion.
