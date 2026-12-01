# Failures, retries, and cancellation

## Python exceptions

| Origin | Python result |
| --- | --- |
| Python argument validation/binding | `TypeError`, `ValueError`, `AttributeError`, `KeyError`, or `LookupError` as raised at that entry point. |
| Native conflicting recipes | Exported `RecipeConflict`. |
| Native removed historical version | Exported `VersionGone`. |
| Native authorization refusal | Exported `PermissionDenied`. |
| Native definition/planning error | Internal `_native.PlanningError`, a `ValueError` subclass. |
| Native not found | `KeyError`. |
| Other native runtime error | Internal `_native.FieldgraphError`. |
| Actor method failure | Reconstructed exception when possible, otherwise `RuntimeError` with recorded details. |

A message names the table, column, op or parameter it is about, and shows no internal column (`__fg_*`, `_pos`), source path or Rust error kind: every native error passes `fg_model::user_text` once, where it leaves the coordinator and where it reaches Python.

Only the three named native exceptions are exported at the top-level Python API. The runtime has additional internal exception classes. Do not treat every native failure as `ValueError`, or assume Python can always recover the exact exception class raised remotely.

## Attempts and row failures

`retries=N` means at most N attempts, including the initial attempt. The per-row retry loop retains successful results and retries failed row indices. Worker/transient errors have a retry branch; other errors can escape immediately. Backoff starts at 100 ms and is capped, with elapsed attempt time influencing delay.

Batch OOM/all-row failure invokes split/isolation logic in addition to the row retry loop. The number of internal split invocations is not simply the configured retries times the original batch count. A timeout is a failed attempt; it is distinct from timing out while observing a job or future.

After attempts are exhausted, failed rows/calls produce `fg.errors` records and are not successful cache entries. Successful siblings can commit and continue downstream. Readers requiring a failed cell cannot treat it as a successful null result; SQL null display is not the same as successful computation.

| Job outcome | Meaning |
| --- | --- |
| `succeeded` | Completed without recorded failed rows. |
| `partial` | Some work failed while other results committed. |
| `failed` | Fatal failure or an op for which all relevant rows failed. |
| `cancelled` | Cancellation reached terminal state. Already committed data is not globally rolled back. |

`Job.wait()` reports state rather than raising the user's row exception; inspect status and `fg.errors`. `Future.result()` does raise the actor method exception. `Job.wait(timeout)` returns the job after its deadline, whereas `Future.result(timeout)` raises `TimeoutError` and leaves the call running.

## Cancellation and cleanup requirements

Cancellation, terminal failure, job end, and `no lease` must promptly stop affected queued and in-flight work across coordinator, nodes, and workers. Generation fencing alone is insufficient: obsolete calls must stop consuming compute, disk, and upload capacity. Committed output remains valid; cancellation is not rollback. `Project.cancel(job)` and `fg cancel` are requested convenience entry points for this same operation, not current Python/CLI guarantees.

A node must reclaim per-call temporary directories after termination without relying on worker cleanup. Memory enforcement without writable cgroups reports `OutOfMemory` through the same batch split/retry path as a cgroup kill. Regression checks must include late replies, ongoing uploads, worker death, and cleanup of a large interrupted expansion.

## Recovery limits

Generation fencing and publication acknowledgements prevent stale lease work from being accepted through the ordinary commit path. Replay/checkpoints reconstruct streaming and actor execution. Those mechanisms do not prove exactly-once Python execution or transactional rollback of network/file side effects. A process killed abruptly cannot reliably run Python cleanup.

A store write that finds the store unavailable is retried for at most 15 s from its first attempt, the store client's own retries included, plus at most one attempt of 5 s in flight (`stage::OUTAGE`, `ATTEMPT`); then the job that needed it fails with the store's error. A write that used up that deadline marks the store lost until a write lands: meanwhile each write is tried once, so a lost store fails its jobs within the deadline plus a few seconds, and `Job.wait` reports the reason (to stderr when the store could not hold its record).

A failed multi-step metadata mutation can leave earlier storage effects even when later catalog work fails. Do not rely on whole-operation rollback across storage and catalog updates.

