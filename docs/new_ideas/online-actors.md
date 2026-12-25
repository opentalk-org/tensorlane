# Proposal: Online actor bridge and async shadow-logging

> **Status:** Proposed design (not implemented). Independent of [apps and views](apps-and-views.md), [real-time streaming](realtime-streaming.md), and [open gateways](open-gateways.md).

## Problem and use cases

Some real-time business and experimentation workloads require **sub-50ms request-response or bidirectional streaming** latency:

- **Voice agent testing**: Live audio turn-taking (VAD -> ASR -> LLM -> TTS -> playback with barge-in).
- **Instant recording QC**: Running ASR/SNR checks on a user's microphone take before letting them advance to the next prompt.
- **Online model serving**: Scoring a live user request or transaction on a warm GPU model.

Putting a catalog commit or DAG plan on the critical path of every 20ms request is fundamentally the wrong design. However, running an isolated serving stack *outside* Tensorlane loses one of Tensorlane's biggest advantages: automatically capturing every live interaction into immutable, versioned tables for inspection, evaluation, drift detection, and retraining.

Tensorlane already has long-lived, stateful **`actor` RPC services** ([_rpc.py](../../py/tensorlane/_rpc.py)) with bounded queues (64 unanswered calls / 64 MiB retained args) and warm `op` workers. This proposal bridges those warm services cleanly to online callers while capturing live traffic asynchronously.

## Design

### 1. Low-latency online actor/op bridge

- Allow authorized callers (CLI, SDK, [scoped apps](apps-and-views.md), or external backends holding a scoped App Token) to invoke declared `actor` methods (and stateless warm `op` instances) directly with minimal framing overhead:
  - **Direct peer/socket RPC** for Python/Rust callers (reusing the existing `_rpc.py` session model without per-call CLI launch).
  - **Optional HTTP/WebSocket bridge** (in `tl-app` / `tl-server`) forwarding typed JSON/binary frames and bidirectional streams (e.g., audio frames for voice agents) to the assigned warm actor.
- **Stateless `op` replicas**: Support routing concurrent online requests across `replicas = N` warm instances of a configured `op` (e.g., an ASR or scoring model) using existing node heartbeat capacity and dynamic physical batching (`@batch<=N`) where latency budgets allow.
- **Zero catalog I/O on the hot path**: Once an actor session or op pool is bound, individual requests flow directly between caller/gateway and worker without coordinator commits or catalog lookups.

### 2. Asynchronous shadow-logging to `external` tables

Attach an optional shadow-log sink to an online actor/op binding (configured per service/app rather than mutating `.tlane` semantics):

- Every completed online call enqueues a lightweight record `(request_id, timestamp, actor_rev, inputs, outputs, latency_ms, error)` into an **in-memory bounded ring buffer** completely off the RPC thread.
- Large binary payloads (e.g., voice-agent user/agent audio turns) upload via the direct blob path and record their 52-byte `BlobRef`.
- A background flusher batches buffered records (e.g., every ~1s or N records) and appends them to a designated `external` table (benefiting automatically from coalesced data-only commits when [real-time streaming](realtime-streaming.md) is enabled).
- **Non-blocking overload policy**: If the ring buffer fills (e.g., store temporarily slow or unreachable), drop-oldest / sample according to explicit config and increment a dropped-log counter — **never stall or fail online user RPCs**.

Result: Online callers get <50ms latency, while every live call automatically lands in an immutable `external` table where downstream `.tlane` pipelines run evaluation, LLM-as-a-judge scoring, latency analytics, and finetuning incrementally.

### 3. Resource isolation and guardrails

| Risk | Required guardrail |
| --- | --- |
| **Public traffic starving GPU training** | Explicit node pool isolation: schedule online serving actors on nodes with `labels = ["serving"]` separate from `["training"]` / batch pools using Tensorlane's existing placement labels. |
| **Queue / memory blowup under traffic spikes** | Preserve existing per-session caps (64 unanswered calls / 64 MiB retained args in [_rpc.py](../../py/tensorlane/_rpc.py)) and add per-app QPS/concurrency limits at the server boundary, failing fast with `429` / backpressure rather than queueing indefinitely. |
| **Unauthorized invocation** | Online actor access requires explicit actor-level grant on the caller's token; actors retain their existing secret isolation and cannot access ungranted tables. |
| **Reproducibility / caching soundness** | Shadow-logged rows enter downstream pipelines strictly through normal versioned `external` table commits — preserving 100% deterministic downstream caching and historical replay. |

## Workbench (`tl ui`) integration

- **Fleet & Workers activity view**:
  - Dedicated **Online Services** section listing active `serving`-pool actors and warm `op` replicas with QPS, p50/p99 latency, bounded queue usage (`in_flight / 64`, `retained / 64 MiB`), shadow-log target table + flush lag + drop counter, and **Scale / Drain** controls.
- **Run workspace (Graph / Code inspector)**:
  - Selecting an `actor` node shows its online endpoint status, a link to its shadow-logged `external` table in the Data tab, and a lightweight **Test call** action for authorized users.

## Proposed crate and component changes

No new crate is required.

- **`tl-api`**: add online op/actor invocation routing options, per-service QPS/concurrency limit descriptors, and shadow-log target configuration.
- **`tl-coord`**: manage long-lived serving actor/op pool leases (separate from finite run leases), pool label enforcement, and async shadow-log batch ingestion into target `external` tables.
- **`tl-node`**: support persistent serving worker pools (staying warm across requests with graceful drain) and background ring-buffer shadow-log flushing with direct blob offload.
- **`tl-server`** (and optionally `tl-app` for HTTP/WS): enforce per-actor scoped token grants and QPS/concurrency limits on online endpoints.
- **`py/tensorlane`**: reuse persistent sessions for `client.actor(...)` / `client.op(...)` with `asyncio` support for WebSocket/WebRTC apps.
- **Untouched**: `tl-core`, `tl-source`, `tl-graph`, `tl-lang`, `tl-plan`, `tl-gc`, `tl-exec`, `tl-sql`, `tl-store`, `tl-repo`, `tl-storage`, `tl-python`, `rs-worker`, `rs-worker-derive`.

## Verification criteria

- **Latency invariance**: p50/p99 RPC latency with shadow-logging enabled matches shadow-logging disabled within noise (<1ms added overhead).
- **Overload resilience**: deliberately blocking the target `external` store while flooding online RPCs preserves low RPC latency, drops logs cleanly according to policy, and reports exact drop counts.
- **Pool isolation**: saturating a `serving`-labeled actor pool does not delay or preempt batch jobs on `training`-labeled nodes (and vice versa).
- **Queue & QPS bounds**: exceeding configured concurrency/QPS returns deterministic rejection without OOMing worker or server processes.
- **End-to-end capture loop**: online voice/scoring calls shadow-log rows + audio `BlobRef`s into an `external` table, and a downstream `.tlane` pipeline computes metrics over them incrementally.
