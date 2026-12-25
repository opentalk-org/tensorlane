# Proposed outer-boundary extensions

These four design proposals extend Tensorlane's outer boundary — browser views, interactive apps, continuous near-real-time flows, low-latency online serving, and open protocol gateways — without changing Tensorlane's core language semantics, storage model, or incremental cache engine.

Every proposal below is **unimplemented** and explicitly separated from current behavior documented in the parent [docs](../architecture.md).

## Proposals

Each document is self-contained and shippable independently. Optional integration points between them are noted explicitly.

| Document | Problem solved | New crate | Workbench (`tl ui`) additions |
| --- | --- | --- | --- |
| [Apps and views](apps-and-views.md) | Ad-hoc LLM experiment viewers, interactive data-collection apps (MOS, recording studio, adaptive A/B calibration, external-API studios), external backends/frontends, persistent SDK, and direct blob uploads | `tl-app` | `Views` tab (Run workspace), `Apps` activity view, `Copy schema JSON` |
| [Real-time streaming](realtime-streaming.md) | Continuous business data in & out (100ms–5s), high-frequency `external` writes, cursor-based table changefeeds, and event-driven continuous incremental runs | None | `Run Continuous` control, Data `Follow live` toggle, compaction status |
| [Online actors](online-actors.md) | Interactive <50ms serving (voice agents, live scoring, instant recording QC) over warm actors with asynchronous dataset capture into `external` tables | None | Fleet `Online Services` section (QPS/p99/queue/shadow-log/Scale/Drain), actor `Test call` |
| [Open gateways](open-gateways.md) | Tool-agnostic ecosystem interop via read-only SQL wire (Arrow Flight SQL / PostgreSQL wire) and standard telemetry export (Prometheus `/metrics` + OTLP push) | `tl-gateway` | SQL Console `Connect` popover (wire URI/token), Fleet `Telemetry` status strip |

## How they compose

```text
  External Systems / Users / Browsers
   │  ▲            │  ▲              │  ▲
   │  │ Arrow/     │  │ HTTP/WS/     │  │ Flight SQL / pgwire
   │  │ Changefeed │  │ WebRTC       │  │ & OTLP / Prometheus
   ▼  │            ▼  │              ▼  │
 ┌──────────────┐ ┌──────────────┐ ┌──────────────┐
 │  Real-time   │ │  Views &     │ │  Open        │
 │  Streaming   │ │  Scoped Apps │ │  Gateways    │
 │  & Actors    │ │  (tl-app)    │ │ (tl-gateway) │
 └──────┬───────┘ └──────┬───────┘ └──────┬───────┘
        └────────────────┼────────────────┘
                         ▼
 ┌────────────────────────────────────────────────┐
 │  Existing Tensorlane Core (Unchanged Model)    │
 │  Declarative .tlane DAG • Incremental Cache    │
 │  Immutable Catalog & Blobs • DataFusion SQL    │
 └────────────────────────────────────────────────┘
```

## Shared non-negotiables

1. **One storage and execution model**: No vendor-specific storage engines, connectors, or web frameworks inside `.tlane` or `tl-store`. All mutations land in immutable commits on declared `external` roots; all payloads live in the single content-addressed blob/table store.
2. **Zero hot-path regression**: `tl-core`, `tl-source`, `tl-graph`, `tl-work`, `tl-catalog`, `tl-job`, `tl-plan`, `tl-gc`, `tl-exec`, `tl-sql` core, `tl-repo`, `tl-storage`, `tl-net`, `tl-python`, `rs-worker`, and `rs-worker-derive` remain untouched. Batch execution, worker IPC, and zero-R2 full cache hits pay zero overhead.
3. **Local = hosted parity**: Every view, app, changefeed, actor bridge, and gateway works identically against a local store and a hosted `tl server`.
4. **Strict boundary authorization**: Least-privilege tokens, explicit CORS allowlists, Bearer-only APIs, bounded queues, and server-side quotas enforce safety whether a client runs inside `tl server` or completely outside it.
5. **Crate boundaries**: New crates must satisfy [dependency rules](../crates/README.md) and `scripts/dag.py`, and keep `py/tensorlane` pure Python with no PyO3 requirement.

## Suggested rollout order

1. **[Apps and views](apps-and-views.md)** — unlocks the persistent client SDK, direct blob/media APIs, LLM-generated experiment views, and interactive/external apps immediately.
2. **[Real-time streaming](realtime-streaming.md)** — adds coalesced data-only `external` commits, table changefeeds, and continuous reactive runs (automatically making Views/Apps live via SSE).
3. **[Online actors](online-actors.md)** — adds <50ms serving isolation and async shadow-logging (unlocking voice agents and live recording QC with automatic dataset capture).
4. **[Open gateways](open-gateways.md)** — adds feature-gated SQL wire and Prometheus/OTLP export for any external observability, BI, or analytical tool.
