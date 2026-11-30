# Fieldgraph contract

This contract describes the current Python API, execution semantics, data model, SQL, and command-line interface. Sections explicitly titled requirements describe the intended changes from the [design](../design.md), not current guarantees. Defaults, validation, side effects, failures, and limitations remain documented alongside them.

## Reading order

| Document | Scope |
| --- | --- |
| [python-api.md](python-api.md) | Every exported Python name, signature, member, and behavior link |
| [model.md](model.md) | References, identity, ordering, schemas, and Python values |
| [definitions.md](definitions.md) | Projects, ops, tables, views, graphs, and definition timing |
| [execution.md](execution.md) | Target selection, input versions, jobs, and observation |
| [cache.md](cache.md) | Code and data keys, reuse, keep, refresh, and samples |
| [streaming.md](streaming.md) | Generators, passes, checkpoints, continuation, and loops |
| [workers.md](workers.md) | Worker definitions, environments, batching, and secrets |
| [actors.md](actors.md) | Actor handles, calls, futures, replay, and stopping |
| [storage.md](storage.md) | Edits, rename, drop, GC, blobs, and materialization |
| [sql.md](sql.md) | Query timing, parameters, views, versions, and access |
| [errors.md](errors.md) | Exception mapping, attempts, partial results, and cancellation |
| [system-tables.md](system-tables.md) | SQL schemas, types, nullability, and meanings |
| [cli.md](cli.md) | Commands, flags, output, and environment selection |
| [conformance.md](conformance.md) | Examples and expected outcomes |
| [differences.md](differences.md) | Limitations and edge cases |

Read and binding changes are in [API consistency](../api-consistency.md). [Validation and benchmarks](../benchmarks.md) define the checks required before new behavior is treated as implemented.

## Scope

The Python index includes exported names, special methods, and constructors. Use the documented factories for handles whose constructors require internal objects. Transport messages and private attributes are outside the public API.

Execution commits incrementally. Job completion does not imply atomic transactions across external services or rollback of arbitrary Python side effects.
