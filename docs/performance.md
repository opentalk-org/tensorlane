# Request counts and latency

This is the design and acceptance contract for both store modes. The measurements below show where the implementation still misses it.

## Dispatch and completion

The coordinator dispatches ready jobs and reacts to completion events. It must remain able to admit work, process cancellations and serve status while any worker, client or store request is slow. Never hold a scheduling lock across I/O or wait for an entire group of independent jobs to finish.

For example, suppose A and B are ready, C needs A and D needs B. With spare capacity, dispatch A and B together. If B finishes first, start D as soon as its input is valid. A slow upload for A can delay C. It must leave B and D free to proceed.

| Action | What it means | What depends on it |
| --- | --- | --- |
| Probe | Check which outputs already exist and are still valid. Use the owner's current index when possible. | Finalizing the plan for that snapshot |
| Dispatch | Grant a worker a job with its inputs, lease and output destinations. The node runs batches and transfers data directly. | That job's execution |
| Observe | Receive a completion or an event such as a committed chunk, lease loss or failure. | Only consumers of that event |
| Publish | Make a run's result durable and conditionally advance its branch. | Reporting success and exposing the new head |

For ordinary jobs, let nodes finish their assigned work and return output handles and metrics. Avoid a coordinator request per row or batch. Streaming jobs emit progress when it unlocks downstream work, protects recovery or enforces backpressure. A client waiting for completion holds a subscription. It consumes no scheduler slot.

Run storage and network I/O in bounded background tasks. Feed results back to the owner, which checks the run, current lease and relevant ref or eviction version before accepting them. A late response cannot revive a cancelled lease. Bound queues and apply backpressure to the affected producer. Preserve ordering only where data dependencies, resource limits or correctness require it.

## Service boundaries

Count operations at each process boundary. For one authorized store operation, trace one client submission and one invocation of the selected coordinator handler. An authorization failure must never reach the coordinator. Record authentication, Git sync, node traffic, storage requests and retries separately.

Inside the host or server, require **zero internal RPCs and zero serialization passes** between the request handler and `tl-coord`, in either direction. Count codec calls as well as sockets so an in-memory encode/decode round trip also fails. For subscriptions, apply the same check to every event. Keep these counters in test instrumentation.

Run the [same scenarios locally and remotely](project.md#deployment-parity-tests). On a cold run trace the lease to its actual node and the completion back to its owner. On a fully cached run require zero compute leases in both deployments. Verify the test detects a deliberately inserted internal serialization pass.

## Ownership

| Owner | Decision | Evidence to collect |
| --- | --- | --- |
| CLI, SDK, Workbench | Submit one logical operation and render its result or event stream | Submissions per command and client round trips |
| `tl-server` | Authorize and select the in-process store owner | Handler invocations, internal RPCs and serialization passes |
| `tl-repo`, `tl-lang` | Capture the exact source snapshot and compile it through the pure compiler | Snapshot and compilation time, reused inputs |
| `tl-plan` | Derive the required keys and decide what to recompute from supplied facts | Identical plans for identical logical inputs, zero I/O |
| `tl-coord` | Minimize synchronization between clients, store and workers. Schedule ready work and choose required durability boundaries | Probe batches, lease grants, checkpoints, publications and sequential waits |
| `tl-store`, `tl-storage` | Choose physical reads, combine writes, implement atomic publication and reuse provider connections | Requests by method, transferred bytes, retries and serial store round trips |
| `tl-net` | Reuse connections and multiplex control and data streams | Handshakes, messages and round trips per peer |
| `tl-exec`, `tl-node` | Pure state machines decide legal batches and retries. Nodes reuse workers and dispatch compatible work together | Batch sizes, worker starts and queue time |

A logical probe can require many physical reads. Parallel reads can take one round trip while still costing many requests. Measure both. A different packing layout, index, transport or backend must work with the same logical operations and correctness tests.

## Command lifecycle

1. **Submit once.** The detached Mode A host or Mode B server keeps one coordinator per store across commands. Clients supply intent, source identity and preconditions. A foreground run can receive its terminal result in the reply or continue on the same logical subscription. No mandatory client-side `Plan` before `Run`. Git synchronization, scoped upload authorization, bulk transfer and `PlanPush` → upload → `CommitPush` retain their protocol steps. Count each actual round trip.
2. **Reuse verified state.** The owner keeps live heads, availability, leases, subscribers and progress in memory. Scope reuse to the authorized project and exact snapshot. Invalidate affected facts on ref changes, eviction, failed progress or loss of ownership. Recover from durable state before trusting cached facts after restart. Reuse compilation only when the full repository view, dependencies, locks and effective configuration agree. Apply current `tune` settings without changing semantic keys. Each run still gets a unique `git_sha`.
3. **Probe once per planning snapshot.** Call `derive_keys`, then one batched probe for availability, eviction and failed progress, then `finalize_plan`. A valid in-memory answer can avoid all provider requests. Check `expected_plan_hash` before dispatch. Execute the returned stages directly. Batch newly available `WorkVolume::Dynamic` keys as chunks commit and revalidate invalidated facts before use. Never wait on a separate probe for each unit in a known batch.
4. **Schedule ready work together.** Respect dependencies, backpressure, resources and lease ownership. Keep `select_node` pure. Route bulk transfers directly between peers or between nodes and storage using scoped access, with the documented relay fallback. No worker lease for a fully cached plan.
5. **Observe live state.** Bind the initial snapshot and subscription to the same run without a gap. On reconnect, get a current snapshot for that run, including any terminal result. Extra watchers and display ticks add zero store requests. A historical lookup or restart can require a durable read. Count it separately.
6. **Persist at required boundaries.** The coordinator requests logical commits, checkpoints and publication. The store can combine independent writes within a boundary. Preserve recoverable progress, `pending_uploads`, `skipped_units`, eviction fencing and the required run journal. Publish the immutable manifest durably before conditionally advancing the branch. Preserve failed refs on partial results, failures and head drift. Report success only after durable publication.

## Reference limits and measured gaps

Use the full `fieldgraph` speed suite at `a4964b94474f97b9400ed37a7e6354f3b6b4225f` through the [Tensorlane adapter](../benches/speed/reference.py). The original tests and `crates/fg-testkit/requests.txt` at that revision govern acceptance. Use them as tests only. Preserve every workload, assertion, comparison and limit.

These five local cases are a diagnostic sample from the `restored` run against an emulated S3 endpoint. HTTP counts are from the fastest 150 ms trial. The suite measures added round trips as `(best_150_ms - best_0_ms) / 150 ms`. The maxima include the original 0.5 RTT tolerance. Request limits apply to **every** trial, with zero allowed for omitted methods.

| Local case | Observed HTTP | Observed RTT | Maximum HTTP by method | Maximum RTT |
| --- | ---: | ---: | --- | ---: |
| `run.warm` | 34 | 25.14 | 0 | 0.5 |
| `table.same` | 14 | 14.17 | 1 GET | 0.5 |
| `edit.append` | 11 | 11.13 | 2 PUT | 1.5 |
| `sql.small` | 5 | 5.01 | 2 GET | 1.5 |
| `run.cold` | 50 | 33.85 | 3 GET, 3 PUT | 3.5 |

**Open durability conflict.** The fastest delayed cached run took 4,055.65 ms with 18 GET, 5 HEAD, 5 LIST and 6 PUT requests. Eliminating artifact traffic alone still leaves a new manifest and a conditional ref update. With two dependent remote writes, publication takes at least two store RTTs. That protocol cannot meet the original zero-request and 0.5 RTT limits. Both limits and the durability rules remain binding. Skipping the run, reusing a previous SHA, acknowledging early or moving required writes outside the measured operation would invalidate the result.

## Verification and rollback

1. Collect the baseline and identify every repeated wait and provider request before editing. Include client, owner and worker activity. Count retries, HEAD, LIST, range reads and direct uploads. Keep Git, transport and object-store counts separate.
2. Test one coherent change against the affected original cases and correctness checks. Vary unit count, worker count and watcher count independently. Verify that a larger known batch adds no probe round trips and that concurrent subscriptions add no store traffic.
3. Hold A's upload open behind a test barrier with spare capacity. Require B and D to finish and a status request to return before releasing A. Verify C stays blocked until its input is valid. Repeat with a slow subscriber and check that cancellation still works.
4. Exercise completion during subscription, reconnect, branch drift, GC eviction, crash between manifest and ref, dynamic output and failed checkpoint recovery. Revert each guard in isolation to show its test fails.
5. Roll back any change that still misses an applicable original limit, including writes. Refine the design from the measured cause before trying again. A relative improvement alone fails the gate.
6. Before handoff, run **all** original speed cases, including cluster cases, alongside the [project checks](project.md). Report unsupported, skipped and failed cases explicitly. Only a complete pass qualifies.

Run from the workspace root with a built `tl` and the reference commit available locally. Use a fresh output name per run to retain timings, HTTP traces, RTT results and case outcomes.

```sh
TL_SPEED_OUT=target/speed/candidate.jsonl uv run --python 3.13 --script benches/speed/reference.py -q
```
