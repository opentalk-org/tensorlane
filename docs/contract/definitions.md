# Definitions and Python API construction

Exact signatures and defaults are indexed in [python-api.md](python-api.md).

## Opening a project

`fg.project(name, store=..., cluster=...)` validates a nonempty string without `/`. Without `cluster`, it constructs `_native.Runtime`; the default store is `~/.fieldgraph/<name>`. With `cluster`, it constructs `_native.Client` and applies `store` through `use_store` when supplied. It creates a project cache under `$XDG_CACHE_HOME/fieldgraph/<name>`, defaulting to `~/.cache/fieldgraph/<name>`.

Cluster credentials use `FG_TOKEN` before the credentials file. CA selection is `FG_CA`, then inline `ca` in `~/.fieldgraph/credentials`, then `~/.fieldgraph/ca.pem`; absence raises `FileNotFoundError`. Merely opening a project can therefore perform filesystem and runtime work. A best-effort registry write records the project unless `FG_NO_REGISTRY=1`. The handle becomes the most recently opened project used by source ops without input references.

The required connection model also uses `FG_CLUSTER` when no explicit cluster is supplied; the current Python factory does not do so. The [design](../design.md#5-local-and-cloud-execution) keeps local lifecycle and remote selection consistent.

## Wrapping and calling ops

`fg.op(fn, ...)` requires a callable. It is a direct wrapper, so use `fg.op(fn, batch=...)` for options; the function does not implement an empty `@fg.op(...)` decorator factory. Bare `@fg.op` works. Wrapping inspects signatures and type hints, validates options, and walks reached code. It does not run the user's function. The op key covers an imported module's globals by the source of their assignment and a script's (`__main__`) globals by their current value, as workers receive them: plain data by value, anything else by its pickled bytes (a logger by its name, an Enum member by class and value); rebinding one re-keys the op at the next run in the same process. A script global the op reads that cannot be pickled fails the definition, naming it.

| Parameter | Current behavior |
| --- | --- |
| `name=None` | `None` uses `__qualname__` (a partial's function's, a callable object's class's); an empty name fails (`ValueError`). Conflicting definitions are also checked during planning. |
| `init=None` | Class constructor arguments; rejected for functions. Top-level `Value` entries become initialization dependencies. |
| `batch=None` | Requires `Batch`; rejected for generators and any stream parameters. |
| `by=None` | Requires a stream parameter; routes streaming work by a column. |
| `key="id"` | Yielded-record identity field. A non-default key is rejected for a non-generator. |
| `stream=()` | Additional stream parameter names. A string is rejected; each name must exist. Iterable/iterator annotations also identify streams. |
| `concurrency=1` | Must be at least one; values above one require an async callable. |
| `retries=3` | Total attempts, including the first; must be at least one. |
| `timeout=None` | Per-attempt time limit; a supplied value must be positive. |
| `resume=None` | Names an annotated generator parameter, or a class constructor parameter for actor state. Unknown or unannotated parameters fail. |

The approved `profile=` placement hint is specified in [worker requirements](workers.md#resource-sizing-requirements); it is not yet an accepted option in this signature.

`Op.__call__` binds arguments and applies defaults. `*args` in the wrapped signature is unsupported. `**kwargs` entries bind exactly like named parameters, including `Column`, `Table` and `Value` references. Normal list/tuple/dict arguments can contain nested `Column` references, expanded through templates; nested `Table` or `Value` references are rejected. A `Table.of(T)` of a dataclass `T` bound as a row argument is the dict of `T`'s fields as its columns: each row's record arrives as a `dict`, whether or not the worker can import `T`; any other `Table` as a row argument is rejected.

Non-stream row arguments must belong to the same table object. Stream arguments accept a `Table` or `Column`; a non-reference non-`None` stream argument fails. Constants are hashed during binding. Shape depends on both callable form and bound references:

| Bound inputs | Returns normally | Yields |
| --- | --- | --- |
| Row inputs | `Column` (row) | `Table` (expand) |
| Stream inputs only | `Value` (reduce) | `Table` (stream) |
| Row and stream inputs | `Column` (row_stream) | `Table` (expand_stream) |
| Constants/values only | `Value` (value) | `Table` (source) |

## Naming tables and writers

`Project.table` accepts literal records, `None`, `Table`, or `Column`; a `Value` is rejected. Table/view/actor names must be nonempty, contain no `.`, and not start with `_` at the Python entry point. Other downstream name checks can be stricter.

| Source | Effect when called |
| --- | --- |
| Literal iterable | Collects all records in a Python list, encodes them, declares the table, and synchronizes literal rows through the runtime. This is immediate storage work. |
| `None` | Declares or reopens the named table. Native declaration reports whether it already represents stored output/view data. An existing in-memory writer table is reused. |
| `Table` or `Column` | Adds/replaces a local writer definition. A column writer writes its table's rows with that column as `value`. Computation waits for a run. |

Writer names derive from the first table/column argument, or the source op name; copying uses the source table. A writer of the same name replaces that writer. Type conflicts between declared writer schemas fail. An editable table populated with literal rows in the same script cannot simply acquire an op writer; a name-only declaration can be filled later. Direct self-copy/copy chains are rejected. A cycle a definition makes on its own (a view whose SQL reads itself, a column computed from itself) is refused at definition.

`store` accepts `None`, `True`, or a nonempty URI/path string; `False` is an error. A URI opens a store root and can cause I/O before execution. Relative local paths are rejected for per-table stores on a cluster. `disk_cache` accepts `None` or a bool. A new literal definition uses `False` when omitted; reopening preserves the stored setting unless overridden.

`index` is a sequence of distinct nonempty column names, not a string. `doc` is `None` or a nonblank string. These are carried in definitions; an empty `index` does not clear a previous in-memory index list through `table()`. Do not assume every metadata argument is persisted immediately for every source kind.

## Computed columns

`t["c"] = expression` accepts the direct `Column` returned by a row op on that same table. A field projection, ordinary input column, other table's expression, or name starting with `_` fails. One producing node cannot be named twice on the same table. Assignment updates the Python definition; it does not compute or immediately submit a recipe. SQL from the same handle receives these local recipe definitions and hides incompatible stored cells. It also plans the `Table.of` views of the handle's named tables that no run has submitted yet, under their derived `name`.

`del t["c"]` updates local definitions and, for a named table, calls native recipe deletion immediately. Native checks reject system columns and tables used by active jobs. It can also remove an editable input column. Column rename and row edits are in [storage.md](storage.md).

## Views

`Project.view` constructs a SQL node and returns a `Table`. Defaults: stored rows, no indexes, no doc, and no disk caching. SQL must be a nonempty string. The parser must not determine that `_id` is absent. Parse/column/type checks can also occur at planning or execution.

`store=False` registers the view immediately through `define_view`; a stored view is carried into the run graph. `index` with `store=False` is rejected, rather than silently making the view stored. `disk_cache=True` with `store=False` also fails. Stored SQL containing the `now()`/`current_timestamp` text check is rejected. Parameters are copied through JSON conversion. See [SQL](sql.md) for execution and version behavior.

## Graphs

`fg.graph(fn)` requires a callable and returns a wrapped function. Calling the wrapper executes the Python wiring function immediately, captures constructed nodes/tables, records a graph group, and returns the wiring function's result unchanged. It is not a delayed Python function invocation.

The wrapper rejects newly added computed-column names on passed-in tables, removes those additions, and raises `ValueError`. The check compares column-name sets; it does not prevent replacing or removing an existing column, or arbitrary other side effects inside the function. It runs only after the wiring function returns successfully, so an exception can also leave mutations in place. It does not validate that every returned Python object is a reference.

