# Data and references

## Objects

| Object | Meaning |
| --- | --- |
| `Project` | A Python handle containing local definitions and a native local runtime or cluster client. `name` is the supplied project name. |
| `Table` | A reference to editable rows, stored output, a view, or an unnamed node output. `name` is a string or `None`; planning can assign an internal name. |
| `Column` | A table reference, column name, optional producing call, and optional struct-field path. It holds no column values. |
| `Value` | A call result reference with an optional field path; it is not the computed Python value. |
| `Op` | A wrapped callable with its binding signature, options, reached code, and name. Calling it constructs graph nodes. |
| `Job` | A submitted job id and project handle. State is fetched through the runtime, with terminal state cached on the handle. |
| `Result` | A reader factory. Iterating opens a reader; conversion helpers materialize it. See [SQL](sql.md). |
| `Actor`, `Future` | A lazy actor connection and a pending method reply. See [actors](actors.md). |

`t.x` and `t["x"]` construct column references; selection does not check that the stored schema contains the column. Brackets are necessary for names colliding with table methods or properties. `c.field` and `value.field` extend a field path. Double-underscore attribute lookup raises `AttributeError` instead of constructing a reference.

`bool(column)` and `bool(value)` raise `TypeError`; `bool(table)` returns `True`, regardless of its row count. Assigning a table attribute raises `AttributeError`; computed columns use `t["name"] = op(...)`.

## Identity and order

Editable input records require a non-null `id` field. The client converts it to a string for `_id`, while retaining the user `id` column. Duplicate ids are rejected. Generated rows use the op's `key` field when available; otherwise execution derives an identity from the parent/call and yield index. Multi-writer naming qualifies identities with the writer name.

| Column | Meaning |
| --- | --- |
| `_id` | Row identity, represented as a string. |
| `_pos` | Lexicographically ordered list of signed 64-bit positions, not a scalar row number. |
| `_job` | Job associated with the row write; editable writes outside a job have no job id. |
| `_parent` | Parent row identity for derived child/copied rows where supplied. |
| `_call` | Producing call where supplied. |
| `_cursor` | Recorded streaming input position information where supplied. |
| `_source` | Writer identity for a table with sources. |

The physical schema and SQL projection are different surfaces. Internal `__fg_*` fields carry cache and recipe state. Ordinary `SELECT *` exposes `_id` and user columns; select other system fields explicitly. SQL ordering requires `ORDER BY _pos`; Python stream readers use table order. Deleting a row does not renumber the remaining positions.

Catalog-backed system tables add `_id` and `_pos` in their own schema builder; they do not uniformly have the data-table `_job` field. See [system tables](system-tables.md).

## Records and schemas

Literal rows can be mappings or record objects accepted by the codec. The codec handles nested records, dataclasses, supported scalar/container types, paths, and typed arrays/tensors. A dict value is a record (a struct over its keys) unless an annotation declares a map (contracts §8.33). Annotation-derived schemas preserve declared columns for empty outputs and all-null fields. Unsupported values fail encoding; the type system is not unrestricted Python object serialization.

`Table.of(type_)` requires a Python type and constructs a projection of yields of exactly that type, not its subclasses. Dataclass fields and declared schemas determine its columns; `dict` selects dictionary yields. It returns a new lazy `Table`.

`Table.result` constructs a `Value` only for a source/stream call, including a named table with exactly one such writer. It rejects per-parent expansion, multiple writers, and `by=` calls, which do not have one return value.

