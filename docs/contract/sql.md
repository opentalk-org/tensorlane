# SQL and query results

## Query timing and materialization

`Project.sql(query, params=None)` creates a `Result` containing a reader factory. Python validates/converts parameters and captures the local recipe overlay at this call; the native SQL query starts when the result is iterated or converted. Native parse/read errors can therefore occur at consumption rather than at `sql()` construction.

Each `Result.__iter__`, `to_arrow`, `to_pandas`, or `to_pylist` opens a new reader. Reusing the same SQL result can execute the query again against newer committed data. It is not a cached snapshot. In contrast, `Job.progress()` wraps a table captured when `progress()` was called.

Iteration yields `pyarrow.RecordBatch` objects. `to_arrow()` calls `read_all()`; `to_pandas()` and `to_pylist()` materialize through that Arrow table. There is no implicit row limit. Use SQL `LIMIT` for previews.

`Project.get(Column)` applies the same local recipe visibility as `Project.sql`, so after redefining an op both hide incompatible stored values. Blob decoding and ordering differ: `get` decodes blobs and orders by `_pos`; SQL returns hashes and requires explicit ordering.

## Query language and parameters

The engine uses DataFusion and rejects non-query statements with a read-only error. SQL is not an execution trigger: it does not submit missing Python work. A known uncomputed/mismatched local recipe can project null cells rather than exposing old incompatible values; genuinely missing columns/tables can fail planning.

Python `params` accepts a sequence or mapping, excluding strings. Sequence parameters support positional binding; mappings support named parameters. Values are converted through JSON with `default=str`, so dates and other non-JSON values become strings before native binding. This conversion is not Arrow-typed parameter binding. View parameters are mappings copied at view construction.

`SELECT *` includes `_id` and user columns, not every internal/system field. Select `_pos`, `_parent`, `_job`, and other needed fields explicitly. SQL result ordering is only requested through `ORDER BY`; use `_pos` to request table order.

## Views and live inputs

A view is an execution node, distinct from an ad hoc `sql()` read. Python validation and definition timing are in [definitions.md](definitions.md). The SQL classifier records row-local arms, driving inputs, parent/id joins, fixed lookups, and whether a query requires complete inputs.

Filters, projections, suitable `UNION ALL`, and supported identity/parent joins can stream. Aggregates, distinct/window/order constructs and unsupported live joins can require complete input. Their legality depends on the actual input plan and follow/loop context; it cannot be decided from the SQL keyword alone. Stored external-table views require reproducible snapshots. Invalid/missing `_id` selection is rejected, and duplicate output ids can fail execution.

## Versions and names

The parser rewrites `table FOR VERSION AS OF ...` before DataFusion planning. Numeric references represent storage versions; strings beginning `job-` or `call-` select those reference kinds (a job's last written version; the version a call read: its job's input, the last committed by the call's start); other strings enter the tag path. Availability and lookup validity are resolved by the runtime. Missing retained versions can raise `VersionGone`.

Table and column names match as written (no folding to lowercase): `Users` and `users` are different names, as in `p.table` and `p.get`. Bare table names refer to the current project. `project.table` and `org.project.table` use the access-aware external lookup path. Cross-organization access requires sharing; authorization applies to queries, history, and blob access, not just discovery listings. External Iceberg, Delta, and Parquet reads go through external table access and snapshot checks.

The system-table catalog is [system-tables.md](system-tables.md). There is no registered `fg.views` table; view definitions appear through `fg.tables` and graph data.

