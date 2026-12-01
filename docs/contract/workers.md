# Workers, batching, and secrets

## Project.worker

`worker(name, ops=..., env=None, cpu=1, gpu=0, memory="4GB", count=1, hosts="*")` saves a local worker definition and returns `None`. It does not start a worker at this call. A later definition with the same worker name replaces the local entry.

`ops` accepts `Op` objects, graph wrappers, and strings naming ops. Other objects fail with `TypeError`. `count >= 1`, `cpu >= 0`, and `gpu >= 0` are checked in Python; resource parsing and placement add native checks. `hosts` becomes a list, with a string treated as one pattern. `count` is the total process count across the matching hosts.

`env=None` uses the client environment/lock context. An environment directory and a digest-pinned Docker environment are supported by the worker environment path. A `docker://` value must match `docker://<image>@sha256:<64 lowercase hex digits>` at definition time. Project source is bundled separately from dependencies.

When multiple workers cover an op, the narrowest op/graph listing wins; equally narrow choices are ordered by worker name. Equally narrow assignments with different environments raise an error during environment selection. Unassigned ops use the default worker path. Naming a nonexistent op is a planning error.

Process, Docker, and k3s execution are selected by node configuration. They are deployment mechanisms, not separate user op APIs. CPU/GPU/memory and host constraints guide placement. Streaming `count` without `by` is a semantic rank count; actor groups invoke calls on all ranks and return rank zero's reply.

## Resource sizing requirements

`profile="io" | "cpu" | "gpu"` is approved for the design but absent from the current op signature. It is placement-only and never changes op keys. A per-row op without an explicit worker assignment receives an implicit worker at the default placement:

| Profile | Required node-local sizing |
| --- | --- |
| `io` / `auto-io` | Two processes per effective CPU, at most 128, up to 2 GB per process. |
| `cpu` / `auto-cpu` | One process per effective CPU, up to 4 GB per process. |
| `gpu` / `auto-gpu` | One process per available GPU. Explicit GPU requests can be fractional. |

Sizing respects fractional CPU quotas and memory limits from cgroup v1/v2 ancestors, not host CPU count. Automatic workers share memory left by the job's other workers; admission checks include them after placement. A stream call stays one process unless explicitly configured otherwise; profiles do not change its semantics. Explicit worker environment, count, memory, pool, and resource choices take precedence. Requested per-run `resources=` overrides are design requirements, not current signatures.

RSS above 80% of budget, temporary disk above 80%, or an over-target ingest queue throttles new concurrency. Live scaling grows capacity or drains workers without killing in-flight calls. Idle processes remain reserved only on nodes where the job places them. Nodes must start without writable cgroups and still enforce memory by process-tree monitoring; see [architecture](../architecture.md#4-transport-and-memory).

## Batch

`Batch(max_items=32, max_cost=None, cost=None, max_wait_ms=50)` validates:

- `max_items` is an integer at least one.
- `max_cost`, if supplied, is positive and requires `cost`.
- `cost` is a column name string or callable when supplied.
- `max_wait_ms` is nonnegative.

These checks do not enforce every annotated type. For example Python bools satisfy some integer checks.

A batched op receives lists and must produce matching row results. Batching is allowed only without yield or stream parameters. Cost columns are validated against known schemas at planning, or against arriving data when schemas are live. The batcher groups compatible op arguments and schemas, sorts a bounded window by cost, and packs by item/cost budgets and wait time.

OOM batches and batches in which every row fails are split. Successful sibling results are retained while failed work is isolated/retried. OOM reduces concurrency, and successful batches permit later growth. Batch packing does not enter per-cell keys. User functions that make results depend on which rows happen to share a batch violate the cache assumptions; the runtime cannot make an arbitrary batch-sensitive function invariant.

## Class and async lifetime

Classes are instantiated on workers with `init` arguments and reused by the worker execution machinery. Initialization values and secrets are resolved there. Async `concurrency` controls in-flight work per process. Worker teardown has class cleanup paths, but abrupt process death cannot guarantee execution of Python `close()`.

The default worker idle interval is a runtime configuration value, not a promise that every process always survives for an exact duration. The embedded projects of one process share one cap: their `io` process count (two per effective CPU, at most 128) of live workers. A new worker first stops the oldest idle ones, pooled or held by a running stage with no call open there (the stage's next call starts another), and a worker returned while the node is past the cap exits; a worker with a call open is never stopped. Explicit worker stop refuses processes held by jobs; actor idle behavior is separate.

Each call requires a node-managed temporary directory whose lifetime does not depend on Python `close()`. Cancellation, worker kill, and job termination must reclaim it after active users stop. Cache cleanup protects active calls and removes orphaned directories. These lifecycle requirements do not imply that arbitrary user-created external files are managed.

## secret

`fg.secret(name)` requires a nonempty string and returns an internal placeholder. It neither reads a secret nor creates one. The placeholder exposes its name to encoding/key construction; resolution occurs in worker execution using configured secrets/environment. The public module exports the factory, not the placeholder class.

Required submission preflight checks secret decryption before leasing, targeting failure within one second. Cloud bootstrap transfers the required key material encrypted; plaintext credentials must not appear in diagnostics. Current placeholder creation alone does not perform this check.

Secret values are not cache inputs. Rotating a secret alone therefore does not prove cached output is refreshed. The runtime's handling of placeholders does not prevent user code from returning or printing a secret it receives.

