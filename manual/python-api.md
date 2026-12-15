# Python client API

This chapter is the reference for the `fieldgraph` Python package as a client: opening a project, querying with SQL, reading values and files, writing rows to root tables, checking, planning and running `.tlane`/`.trun` files, following jobs, calling actors, managing the cache, and the exceptions all of these raise. It covers every name in the frozen stub [`docs/api/fieldgraph.pyi`](../docs/api/fieldgraph.pyi) and says where the implementation differs from it. Writing the ops themselves is in [ops.md](ops.md).

```python
import fieldgraph as fg

p = fg.project("calls", store="./store")
p.append("pipeline.tlane", "calls", [{"id": "c3", "text": "Call me  BACK"}])
job = p.run_lane("pipeline.trun", target="prep").wait()
print(job.status)  # 'succeeded'
print(p.sql("pipeline.trun", "SELECT _id, norm FROM cleaned").to_pylist())
```

The package imports its names lazily: `import fieldgraph` is cheap and loads the native extension on first use. It also sets `JE_ARROW_MALLOC_CONF=background_thread:false` and `OPENBLAS_THREAD_TIMEOUT=4` (unless already set) to keep idle threads quiet.

| Name | Kind |
| --- | --- |
| `project` | function: open a project |
| `Project` | class: a project handle |
| `Result` | class: a lazy SQL result |
| `Job` | class: a job handle |
| `Actor`, `Future` | classes: actor handle and call reply |
| `CacheManager` | class: `Project.cache` |
| `inspect_lane` | function: parse `.tlane` source |
| `VersionGone`, `PermissionDenied` | exceptions |

Code: python/fieldgraph/__init__.py, python/fieldgraph/project.py

## Opening a project

```python
fg.project(name: str, *, store: str | None = None, cluster: str | None = None) -> Project
```

| Parameter | Meaning |
| --- | --- |
| `name` | Project name: a file name, not `.` or `..`, without `/`, `\` or NUL (`ValueError` otherwise). |
| `store` | Local directory, `file://` URL or `s3://` URL. Default: `~/.fieldgraph/<name>`. |
| `cluster` | Coordinator address. `None` runs the coordinator and a node inside this process. |

Without `cluster`, `project()` opens (or creates) the store in-process: it starts the embedded runtime, registers `<name>\t<store>` in `~/.fieldgraph/projects` (unless `FG_NO_REGISTRY=1`), creates `$XDG_CACHE_HOME/fieldgraph/<name>`, and uses this process's `sys.executable` as the worker interpreter. How several processes share one local store is in [architecture.md](architecture.md).

With `cluster`, the client dials the coordinator over TLS. It needs the cluster CA at `FG_CA` or `~/.fieldgraph/ca.pem` (`ValueError: cluster '...': no CA at ...` otherwise) and sends `FG_TOKEN` when set; see [cluster.md](cluster.md). On a cluster, a store given to a write must be a URL or an absolute path. `project()` does not read `FG_STORE` or `FG_CLUSTER`; pass them explicitly.

The connection opens eagerly and closes when the `Project` is garbage-collected; an `atexit` hook closes the stores this process hosts. `Project(name, store=None, *, cluster=None)` builds a handle without connecting until first use. Attributes: `name`.

Code: python/fieldgraph/project.py (`project`, `_Conn`), crates/fg-py/src/runtime.rs, crates/fg-embed/src/config.rs

## Lanes, names and var files

Most methods take a `lane`: the path of a `.tlane` or `.trun` file (or, for `check_lane`, `plan_lane`, `run_lane`, inline source text). The file is parsed, checked and lowered on every call, and table and column names in queries resolve through it, so `cleaned` and `calls.pipeline.cleaned` both work. Root tables are written through the names the lane declares. See [sql.md](sql.md) for table naming.

- `var_file` / `var_files`: `.tvar` files whose variables override the lane's before it is resolved.
- `lane="job:<id>"`: the `.tlane`, `.trun` and `.tvar` snapshot that job ran, materialized into a temporary directory owned by the `Project`. Accepted by `sql`, `get`, `append`/`upsert`/`replace`/`delete`, `preview`, `inputs`, `trace`, `check_lane` and `plan_lane` (the last two rewrite the snapshot's `project(...)` to this project); not by `run_lane`.
- A lane that fails `fg check` raises `PlanningError`.

## Querying

### Project.sql

```python
p.sql(lane: str | None, query: str, params=None, *, var_file: str | None = None) -> Result
```

Runs a DataFusion SQL query; names resolve through `lane`. With `lane=None` the query may only read `fg.*` system tables or ref-qualified tables (`FROM "main".corpus`); anything else raises `ValueError: p.sql requires a .tlane/.trun path for non-system tables`.

`params` binds placeholders:

| `params` | Placeholders |
| --- | --- |
| sequence | `$1`, `$2`, ... |
| mapping | `:name` |
| `None` | none |

Parameters must be JSON-serializable (other objects are converted with `str`); integers must fit 64 bits and floats must be finite (`ValueError`). A `str` is not accepted as a sequence (`TypeError`).

```python
p.sql("pipeline.trun", "SELECT _id, norm FROM cleaned WHERE length(norm) > $1", [10])
p.sql(None, "SELECT op, sum(rows_in) AS rows FROM fg.calls WHERE job = :job GROUP BY op", {"job": job.id})
```

### Result

A `Result` is lazy: iterating it runs the query and streams `pyarrow.RecordBatch`es. Every iteration, and every method below, runs the query again.

| Method | Returns |
| --- | --- |
| `iter(r)` | `pyarrow.RecordBatch`es as they arrive |
| `r.to_arrow()` | `pyarrow.Table`, raw Arrow (files are `{hash, name, at}` structs) |
| `r.to_pandas()` | `pandas.DataFrame` from `to_arrow()` (pandas must be installed) |
| `r.to_pylist()` | `list[dict]`, decoded: file columns become `Blob` paths, tensors numpy arrays, offloaded `bytes` are fetched |
| `r.take(max_rows)` | `(columns, rows, seen, truncated)`: column names, up to `max_rows` rows (not decoded), the number of rows read before stopping, and whether there were more than `max_rows`; stops reading after the batch that passes the limit |

Code: python/fieldgraph/project.py (`Project.sql`, `Result`), python/fieldgraph/codec_decode.py (`sql_params`), python/fieldgraph/cache.py (`take_result`)

## Reading values and files

### Project.get

```python
p.get(lane: str | None, ref: str, *, var_file: str | None = None) -> Any
```

| `ref` | Returns |
| --- | --- |
| 64 hex digits | The blob with that hash as a `Blob` path; `lane` is ignored and may be `None` |
| `"table.col"` | The whole column as a list, decoded |
| a value name (`"total"`) | The stored value, decoded |

A generator binding's return value is found under its qualified name only (`p.get(lane, "demo.pipeline.training")`); the short name raises `KeyError`. Anything not found raises `KeyError`. `get` materializes the whole column in memory.

### Blob

File values decode to `fieldgraph.blob.Blob`, a `pathlib.Path` subclass with attributes `hash`, `size` (bytes, when known) and `blob_name`. `read_bytes()`, `read_text()` and `open()` read ranges from the store; `os.fspath()` downloads the file (or unpacks a directory) once into `$XDG_CACHE_HOME/fieldgraph/fg-blobs/<hash>/<name>`. `str(blob)` does not download. Details in [ops.md](ops.md#files-and-blobs).

```python
row = p.sql("pipeline.trun", "SELECT _id, audio FROM clips LIMIT 1").to_pylist()[0]
data = row["audio"].read_bytes()
same = p.get(None, row["audio"].hash)
```

### Project.preview

```python
p.preview(lane: str, target: str, *, limit: int = 3, ids=None, var_file=None) -> list[dict]
```

Decoded rows of a table (`"cleaned"`) or one column (`"cleaned.norm"`). It selects `*`, or `id` and the column, and filters `ids` on the `id` column, so the column form and `ids=` fail on tables without an `id` field (for example 1→N children).

### Project.inputs

```python
p.inputs(lane: str, target: str, *, id: str, var_file=None) -> dict
```

The decoded row whose `_id` is `id`, with blobs downloaded and returned as plain `Path`s, internal `__fg_*` columns removed and, for `"table.col"`, that column removed: the arguments to re-run an op by hand. Raises `KeyError` when the row does not exist.

### Project.trace

```python
p.trace(lane: str, target: str, *, id: str, var_file=None) -> dict
```

`{"table", "id", "row", "errors", "logs"}` for one row: the decoded row (or `None`), up to 20 `fg.errors` rows with that `_id`, and the 30 latest `fg.logs` lines of the job that wrote the row (or of `job:<id>` when that is the lane).

```python
p.preview("pipeline.trun", "cleaned", limit=2)
p.inputs("pipeline.trun", "cleaned.norm", id="c1")  # {'_id': 'c1', 'id': 'c1', 'text': '...'}
p.trace("pipeline.trun", "cleaned", id="c1")["errors"]
```

Code: python/fieldgraph/project.py (`get`, `_materialize`), python/fieldgraph/cache.py (`preview_rows`, `input_row`, `trace_row`), python/fieldgraph/blob.py

## Writing root tables

```python
p.append(lane, target, rows, *, var_file=None) -> None
p.upsert(lane, target, rows, *, var_file=None) -> None
p.replace(lane, target, rows, *, var_file=None) -> None
p.delete(lane, target, *, ids=None, where=None, var_file=None) -> None
```

`target` is a root table the lane declares (`let calls $= Call`), by short or qualified name. Derived tables, and root tables seeded from Parquet or JSONL in a `.tvar`, raise `ValueError: cannot mutate derived or read-only target`. A table the lane does not declare raises `ValueError: target '...' is not declared in '...'`.

| Method | Effect |
| --- | --- |
| `append` | Adds rows |
| `upsert` | Inserts rows, or replaces rows with the same `id` |
| `replace` | Replaces all rows; an empty `rows` empties the table |
| `delete` | Removes rows by `ids` (row ids, converted with `str`; an empty list is a no-op) or by a SQL `where` predicate; exactly one of the two (`ValueError` otherwise) |

`rows` is an iterable of mappings or objects (dataclass instances and other objects are read through `vars()`). Keys must be fields of the table's type, `id`, `_id` or start with `_`; others raise `ValueError: <table>: unknown column(s) [...]`. Values are encoded as in [ops.md](ops.md#types-across-the-boundary): a `Path` is hashed and uploaded as a file or directory blob, `bytes` over 64 KiB are staged to a temporary file and uploaded, and large batches are sent in frames of about 32 MiB. `append`, `upsert` and `delete` with nothing to write return without a request.

```python
@dataclasses.dataclass
class Clip:
    id: str
    audio: Path


p.append("pipeline.tlane", "clips", [Clip("a1", Path("a1.wav"))])
p.upsert("pipeline.tlane", "clips", [{"id": "a1", "audio": Path("a1_fixed.wav")}])
p.delete("pipeline.tlane", "clips", where="id LIKE 'tmp_%'")
```

Code: python/fieldgraph/project.py (`_write_rows`, `_resolve_mutable`, `delete`), python/fieldgraph/codec.py (`encode_rows`), crates/fg-py/src/lane.rs (`resolve_lane`)

## Checking, planning and running

### Project.check_lane

```python
p.check_lane(path_or_src: str, *, strict: bool = False) -> dict
```

Parses, resolves and checks a file (when the string has no newline and names an existing file) or inline source. It never raises for errors in the lane; it returns:

```python
{"ok": True, "tables": [...], "views": [...], "ops": [...], "values": [...], "actors": [...], "diagnostics": []}
{"ok": False, ..., "diagnostics": [{"start": 0, "end": 0, "message": "parse error at 1:1: ..."}]}
```

`strict=True` applies the strict rules that `fg check` applies by default ([ops.md](ops.md#types-across-the-boundary)).

### Project.plan_lane

```python
p.plan_lane(path_or_src: str, *, target: str | None = None, branch: str | None = None) -> dict
```

The static cache plan: `{"cached", "stale", "new_nodes", "entries": [{"node", "op_name", "op_key", "edge_hash", "recipe_key", "status"}]}`, compared against the store, or against the head of `branch`. See [caching.md](caching.md).

### Project.run_lane

```python
p.run_lane(path_or_src, *, target=None, limit=None, follow=False, keep=(), refresh=(), tag=None,
           description=None, branch=None, scratch=False, replace=(), var_files=None) -> Job
```

Checks (non-strict), lowers and submits the lane; returns at once with a `Job`.

| Parameter | Meaning |
| --- | --- |
| `target` | A `run` block name in the `.trun`, or a table, column (`"t.col"`) or value name |
| `limit` | Read at most this many rows of each root table; their children are all processed (a trial run) |
| `follow` | Keep the job live, processing rows appended later |
| `keep` | Op names whose cached outputs are reused for unchanged inputs despite a changed op key |
| `refresh` | Op names to recompute |
| `tag` | Tag the job (creates `refs/tags/<tag>` and pins the job) |
| `description` | Free text stored in `fg.jobs.description` |
| `branch` | Branch whose head the run advances (default `main`) |
| `scratch` | Run in a temporary store created for this call and wait for it; root tables must be seeded by the lane itself. The returned job id belongs to that temporary store (unverified beyond the code). |
| `replace` | Tables whose existing data may be overwritten by the lane's seeds; otherwise seeding an existing non-editable table raises `refusing to overwrite '<t>' (use --replace/--refresh)` |
| `var_files` | `.tvar` overrides |

`keep`, `refresh` and branches are explained in [caching.md](caching.md#keep-and-refresh); `.trun` `run` options in [trun.md](trun.md).

### fieldgraph.inspect_lane

```python
fg.inspect_lane(tlane: str, tvar: str | None = None) -> dict
```

Parses `.tlane` **source text** (not a path) and optional `.tvar` text without a project and returns `{"tables", "ops", "types", "values", "consts", "actors", "views", "dag"}`. Raises `PlanningError` on a parse error. Used by the editor tools ([tools.md](tools.md)).

```python
report = p.check_lane("pipeline.trun")
assert report["ok"], report["diagnostics"]
plan = p.plan_lane("pipeline.trun", target="prep")
job = p.run_lane("pipeline.trun", target="prep", limit=20, description="try on 20 rows")
info = fg.inspect_lane(open("pipeline.tlane").read())
```

Code: python/fieldgraph/project.py, crates/fg-py/src/lane.rs, crates/fg-embed/src/lane.rs, crates/fg-lane/src/inspect.rs

## Jobs

```python
p.job(id: str) -> Job        # KeyError when the job does not exist or the id is malformed
```

| Member | Behaviour |
| --- | --- |
| `id` | Job id, `"job-<n>"` |
| `status` | `"queued"`, `"running"`, `"succeeded"`, `"partial"` (some rows failed), `"failed"` or `"cancelled"`; cached once final |
| `wait(timeout=None)` | Blocks until the job ends or `timeout` seconds pass, then returns the `Job` (check `status`; a timeout does not raise). For a failed or partial job it prints the job error and, per op, the failed-row count and first error to stderr. Ctrl-C raises `KeyboardInterrupt` and cancels the job if this process hosts it. |
| `cancel()` | Cancels the job; committed output stays |
| `progress()` | `Result` with one row per op: `op`, `rows_in`, `done`, `cached`, `pending`, `failed`, `throughput`, `workers` (read once, when called) |
| `logs(*, op=None, follow=False)` | Iterator of `fg.logs` lines (`str`) of the job, optionally of one op; `follow=True` keeps yielding new lines |
| `pin()` / `unpin()` | Protect the job's snapshot from garbage collection, or remove that protection (also the pin a tag adds) |
| `tag(name)` | Adds `refs/tags/<name>` for the job and pins it |

```python
job = p.run_lane("pipeline.trun", target="prep")
for line in job.logs(follow=True):
    print(line)
job.wait()
print(job.progress().to_pylist())
job.tag("baseline")
```

Code: python/fieldgraph/project.py (`Job`), crates/fg-py/src/runtime.rs, crates/fg-py/src/lane.rs (`job_summary`)

## Actors

```python
p.actor(name: str, *, idle: str | None = "10m") -> Actor
```

`name` is the actor's name in the lane (no dots, no leading underscore). `idle` is how long an unused session stays open: digits followed by `s`, `m` or `h` (`"90s"`, `"10m"`, `"2h"`), or `None` for no limit; anything else raises `ValueError`. Creating the handle sends nothing; the first call opens the session.

| Member | Behaviour |
| --- | --- |
| `actor.<method>(*args, **kwargs)` | Sends the call and returns a `Future`; calls on one handle run in order. Names starting with `_` raise `AttributeError`. |
| `stop()` | Ends the session after the calls already sent and waits until the actor's log is committed; a no-op when no call was made |
| `with p.actor(...) as a:` | Calls `stop()` on exit (errors from `stop` are suppressed) |
| `Future.result(timeout=None)` | Waits for the reply and returns it decoded; raises the method's exception rebuilt in the client, builtin `TimeoutError("the actor call is still running")` when `timeout` passes (the call keeps running), `FieldgraphError` when the session failed, and `TypeError` for a non-numeric or `bool` timeout |

The worker side (argument passing, retries, state and current limitations on opening actors) is in [ops.md](ops.md#actors).

```python
with p.actor("counter", idle="30s") as c:
    futures = [c.add(i) for i in range(100)]
    print([f.result() for f in futures][-1])
```

Code: python/fieldgraph/actors.py, crates/fg-py/src/actor.rs, crates/fg-py/src/blobs.rs (`reply_to_py`)

## Cache and garbage collection

`p.cache` returns a `CacheManager` for the project; `p.gc(target)` runs the coordinator's garbage collection. The model behind both (edges, groups, pins, prices) is in [caching.md](caching.md#garbage-collection).

| Method | Returns |
| --- | --- |
| `p.cache.summary(*, pricing=None)` | `total_bytes`, `edges_bytes`, `groups_bytes`, `blobs_bytes`, `blobs_files`, `protected_bytes`, `reclaimable_bytes`, `total_storage_usd_mo`, `protected_recompute_usd`, `compute_saved_usd`, `overdue_bytes`, `overdue_usd_mo`, `pinned_count`, `pins`, `pricing`, `items` |
| `p.cache.simulate(*, mode="budget", max_gb=None, max_usd_mo=None, retention_days=None, pricing=None)` | What `gc` would free: `mode`, `freed_bytes`, `freed_usd_mo`, `evicted_count`, `kept_bytes`, `kept_usd_mo`, `warm_runs`, `cold_runs`, `evicted_items`, `pricing` |
| `p.cache.gc(...)` (same parameters) | Evicts: `ok`, `edges_dropped`, `freed_bytes`, `simulation` |
| `p.cache.pin(key, *, kind="edge", label=None)` | Pins a cache key; `kind="job"` pins a job instead |
| `p.cache.unpin(key, *, kind="edge")` | Removes a pin; `kind="job"` unpins a job |
| `p.cache.drop(target, *, dry_run=True, force=False)` | Drops cached outputs of `"op:<name>"` (or a bare op name), `"edge:<hash>"` or `"group:<hash>"`; returns `target`, `dry_run`, `force`, `bytes_freed`, `edges_dropped`, `protected_skipped`, `runs_going_cold`. Nothing is deleted unless `dry_run=False`. |
| `p.gc(target=None)` | Counts `jobs_collected`, `jobs_forgotten`, `versions_removed`, `bytes_removed`, `cache_entries_removed`, `blobs_removed`, `copies_removed`, `workers_removed`, and `columns_dropped`. `None` collects the store outside the retention window (`FG_RETENTION`); a job id forgets that job and collects the tables it wrote; `"cache:<op>"` drops that op's cache; a table name collects that table. |

`mode` is `"budget"` (evict until `max_gb` / `max_usd_mo` holds) or `"overdue"` (evict entries whose storage costs more than recomputing them); other strings behave as `"budget"`. `pricing` overrides any of `storage_usd_per_gb_month` (0.015), `cpu_usd_per_hr` (0.2), `gpu_usd_per_hr` (1.2), `gpu_tiers` and `op_cost_usd_per_1k_rows`.

```python
print(p.cache.summary()["reclaimable_bytes"])
print(p.cache.simulate(max_gb=50)["freed_bytes"])
print(p.cache.drop("op:transcribe"))  # dry run
p.cache.drop("op:transcribe", dry_run=False)
```

Code: python/fieldgraph/cache.py (`CacheManager`), crates/fg-py/src/lib.rs, crates/fg-coordinator/src/cache_admin.rs, crates/fg-coordinator/src/admin.rs (`gc`)

## Exceptions

Native errors map to Python exceptions by kind:

| Error kind | Python exception |
| --- | --- |
| Lane fails to parse or check, plan errors | `fieldgraph._native.PlanningError` (subclass of `ValueError`) |
| Invalid argument, SQL error, refused operation | `ValueError` |
| Not found (job, value, actor) | `KeyError` |
| Run or version removed by retention or GC | `fieldgraph.VersionGone` |
| Token lacks access | `fieldgraph.PermissionDenied` |
| Conflict, out of memory, transient, failed, corrupt, Arrow errors | `fieldgraph._native.FieldgraphError` |

The client also raises `TypeError` for arguments of the wrong type (`name is str, not int`), `ValueError` for invalid names and argument combinations, `TimeoutError` from `Future.result`, `KeyboardInterrupt` from a long wait, and, from actor calls, the method's own exception type. `PlanningError` and `FieldgraphError` are not exported from `fieldgraph`; import them from `fieldgraph._native`.

```python
from fieldgraph._native import FieldgraphError, PlanningError

try:
    p.run_lane("broken.trun")
except PlanningError as e:
    print("does not check:", e)
```

Code: crates/fg-py/src/errors.rs, python/fieldgraph/project.py

## Differences from the stub

Against `docs/api/fieldgraph.pyi`:

- Every name in the stub is implemented. The stub shipped inside the package, `python/fieldgraph/__init__.pyi`, is older: it lacks `Project.cache`, `CacheManager`, `inspect_lane`, `Job.unpin` and `Result.take`, so type checkers flag them.
- `Project.actor` "connects to a declared actor", but it sends no graph; the coordinator finds the actor only in the graph of a recent job ([ops.md](ops.md#actors)).
- `Project.get` reads a generator binding's return value only by its qualified name.
- `Project.sql` with `lane=None` also accepts ref-qualified tables, not only `fg.*`.
- `Future` is the native class `fieldgraph._native.Future`.

Public in the package but not in the stub:

| Name | Purpose |
| --- | --- |
| `fieldgraph.assets.asset` | Op that downloads `hf://` and `https://` assets ([ops.md](ops.md#assets)) |
| `fieldgraph.blob.Blob` | Type of file values |
| `fieldgraph.cache.sample_target`, `take_result`, `preview_rows`, `input_row`, `trace_row`, `resolve_lane_arg`, `materialize_bundle` | Helpers behind `preview`/`inputs`/`trace`/`take` and the Run IDE |
| `fieldgraph.codec.encode`, `decode`, `encode_rows`, `declared` | The Arrow codec |
| `fieldgraph.worker.main`, `serve`, `serve_stream`, `remote_error` | The worker entry point (`python -m fieldgraph.worker`) |
| `fieldgraph._native.Runtime`, `Client` | The native local and cluster runtimes behind `Project` |
| `fieldgraph._native.PlanningError`, `FieldgraphError` | Exceptions (above) |
| `fieldgraph._native.lsp_query`, `inspect_lane`, `cache_summary`, `cache_simulate`, `cache_dollar_gc`, `cache_drop`, `pin_edge`, `unpin_edge`, `unpin_job`, `value_keys`, `link_seed`, `requests`, `copied_bytes`, `close_all` | Native helpers used by the wrappers above, the language server, tests and benchmarks |

`fieldgraph/_native.pyi` declares a `NativeFuture` class that does not exist (the class is `Future`) and omits several of the functions above.

Code: docs/api/fieldgraph.pyi, python/fieldgraph/__init__.pyi, python/fieldgraph/_native.pyi, crates/fg-py/src/lib.rs
