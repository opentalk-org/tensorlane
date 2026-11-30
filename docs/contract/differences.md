# Limitations and edge cases

These are current behaviors. See [API consistency fixes](../api-consistency.md) for proposed changes to reads, graph mutation, argument binding, expansion, result reuse, and `keep=`.

## Execution and caching

Unlisted stored producers do not automatically catch up with new input rows. Select the producers that must run. `keep=` applies to every op shape; see [cache](cache.md#keep).

A job publishes results incrementally. Failure or cancellation can leave committed output. Retries and state reconstruction can execute Python functions more than once; external side effects are not exactly-once transactions.

## Memory and reads

Literal table definitions and `append()` collect their input iterable in Python. Column `get`, SQL conversion helpers, and CLI SQL output also materialize complete results. Use batch iteration for SQL reads that must avoid full client materialization.

Each consumption of a SQL `Result` starts a new query and can observe newer data. A progress `Result` instead retains the counters captured when `progress()` was called.

`Project.get(Column)` reads stored column values without the local recipe overlay sent by `Project.sql`. The two methods can therefore differ after a local definition changes.

System-table queries can collect catalog rows before applying an outer filter or limit. `LIMIT` bounds the returned rows, not necessarily the memory required to prepare them.

## Definitions and mutation

A `store=False` view rejects `index` and `disk_cache=True`. These options do not silently make the view stored.

Graphs reject newly added column names on their input tables, but do not prevent replacement of existing columns or arbitrary side effects in the wiring function.

Encoding can upload blobs before the eventual table mutation succeeds. Rename and drop can involve several storage/catalog operations; failure does not guarantee whole-operation rollback. Renaming a table does not update every previously held Python reference.

Name validation differs between table creation and rename. Some integer checks accept Python bools. Stored-view volatility checking recognizes `now()` and `current_timestamp` text rather than proving that every possible query is deterministic.

## Logs and discovery

Log following advances by timestamp; later-arriving records with the same timestamp can be skipped.

Views appear in `fg.tables`; there is no `fg.views` query table. Catalog-backed system tables have `_id` and `_pos`, but do not uniformly expose `_job`. Node leases use nested `sets` records.

Use iterable annotations or `stream=` for stream inputs, and `p.actor(name, fg.op(Class))` for actors. There is no `fg.Stream` export, `actor=` op option, or `fg ui` command.
