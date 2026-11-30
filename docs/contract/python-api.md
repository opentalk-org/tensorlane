# Python API

Signatures describe current callable parameters, defaults, and return annotations. Each entry links to behavior, validation, and errors. Required additions such as `profile=`, `Project.cancel(job)`, and resource overrides are specified in the [design](../design.md); they are not callable merely because they appear in requirements.

Use `fg.project`, `fg.op`, and `p.actor` as entry points. Handle constructors are included because the exported Python classes expose them, but many require internal objects and are not independent user factories. Repr/hash hooks are identified separately from data operations. Private single-underscore methods are excluded.

`Project.name`, `Op.name`, and `Job.id` are instance attributes. `Table.name` and `Job.status` are properties below. Native exception classes inherit normal Exception construction and are mapped in [errors.md](errors.md).

<!-- api: Actor -->
## Actor

Behavior: [actors](actors.md).

<!-- api: Actor.__init__ -->
### Actor.__init__

```python
def __init__(self, project: Project, name: str, op: Op, idle: float | None): ...
```

Construct this object using the arguments shown. Applications obtain it from the owning factory, op call, or method; these arguments include internal objects.

Semantics and errors: [actors](actors.md).

<!-- api: Actor.__getattr__ -->
### Actor.__getattr__

```python
def __getattr__(self, method: str) -> Callable[..., Future]: ...
```

Bind a public class method into a callable that submits a call and returns Future.

Semantics and errors: [actors](actors.md).

<!-- api: Actor.stop -->
### Actor.stop

```python
def stop(self) -> None: ...
```

Stop an opened link after preceding calls; do nothing if never opened.

Semantics and errors: [actors](actors.md).

<!-- api: Actor.__enter__ -->
### Actor.__enter__

```python
def __enter__(self) -> Actor: ...
```

Return this actor handle.

Semantics and errors: [actors](actors.md).

<!-- api: Actor.__exit__ -->
### Actor.__exit__

```python
def __exit__(self, *exc: Any) -> None: ...
```

Call stop; do not suppress an exception from the context body.

Semantics and errors: [actors](actors.md).

<!-- api: Actor.__repr__ -->
### Actor.__repr__

```python
def __repr__(self) -> str: ...
```

Return a descriptive string without materializing table data.

Semantics and errors: [actors](actors.md).

<!-- api: Batch -->
## Batch

Behavior: [workers](workers.md).

<!-- api: Batch.__init__ -->
### Batch.__init__

```python
def __init__(self, *, max_items: int=32, max_cost: float | None=None, cost: str | Callable[..., float] | None=None, max_wait_ms: int=50) -> None: ...
```

Construct this object using the arguments shown. This is the user-facing batching-options constructor; validation is described in workers.

Semantics and errors: [workers](workers.md).

<!-- api: Batch.__repr__ -->
### Batch.__repr__

```python
def __repr__(self) -> str: ...
```

Return a descriptive string without materializing table data.

Semantics and errors: [workers](workers.md).

<!-- api: Column -->
## Column

Behavior: [model](model.md).

<!-- api: Column.__init__ -->
### Column.__init__

```python
def __init__(self, table: Table, name: str, node: CallNode | None=None, fields: tuple[str, ...]=()): ...
```

Construct this object using the arguments shown. Applications obtain it from the owning factory, op call, or method; these arguments include internal objects.

Semantics and errors: [model](model.md).

<!-- api: Column.__getattr__ -->
### Column.__getattr__

```python
def __getattr__(self, field: str) -> Column: ...
```

Extend a lazy struct-field path; double-underscore attributes fail.

Semantics and errors: [model](model.md).

<!-- api: Column.__repr__ -->
### Column.__repr__

```python
def __repr__(self) -> str: ...
```

Return a descriptive string without materializing table data.

Semantics and errors: [model](model.md).

<!-- api: Column.__bool__ -->
### Column.__bool__

```python
def __bool__(self) -> bool: ...
```

Raise TypeError rather than reading data or testing emptiness.

Semantics and errors: [model](model.md).

<!-- api: Future -->
## Future

Behavior: [actors](actors.md).

<!-- api: Future.__init__ -->
### Future.__init__

```python
def __init__(self, actor: Actor, reply: Any): ...
```

Construct this object using the arguments shown. Applications obtain it from the owning factory, op call, or method; these arguments include internal objects.

Semantics and errors: [actors](actors.md).

<!-- api: Future.result -->
### Future.result

```python
def result(self, timeout: float | None=None) -> Any: ...
```

Wait and decode a reply, cache successful values, raise remote exceptions or observer TimeoutError.

Semantics and errors: [actors](actors.md).

<!-- api: Future.__repr__ -->
### Future.__repr__

```python
def __repr__(self) -> str: ...
```

Return a descriptive string without materializing table data.

Semantics and errors: [actors](actors.md).

<!-- api: Job -->
## Job

Behavior: [execution](execution.md).

<!-- api: Job.__init__ -->
### Job.__init__

```python
def __init__(self, project: Project, job_id: str): ...
```

Construct this object using the arguments shown. Applications obtain it from the owning factory, op call, or method; these arguments include internal objects.

Semantics and errors: [execution](execution.md).

<!-- api: Job.status -->
### Job.status (property)

```python
def status(self) -> str: ...
```

Property fetching native state, caching terminal state on this handle.

Semantics and errors: [execution](execution.md).

<!-- api: Job.wait -->
### Job.wait

```python
def wait(self, timeout: float | None=None) -> Job: ...
```

Return this Job at terminal state or timeout; print failed-row summaries once per handle.

Semantics and errors: [execution](execution.md).

<!-- api: Job.cancel -->
### Job.cancel

```python
def cancel(self) -> None: ...
```

Request cancellation; does not globally roll back committed data.

Semantics and errors: [execution](execution.md).

<!-- api: Job.progress -->
### Job.progress

```python
def progress(self) -> Result: ...
```

Fetch counters now and return a Result over that captured Arrow table.

Semantics and errors: [execution](execution.md).

<!-- api: Job.logs -->
### Job.logs

```python
def logs(self, *, op: Op | str | None=None, follow: bool=False) -> Iterator[str]: ...
```

Yield stored lines; follow polls using a timestamp cursor until termination.

Semantics and errors: [execution](execution.md).

<!-- api: Job.pin -->
### Job.pin

```python
def pin(self) -> None: ...
```

Set the catalog retention pin for this job.

Semantics and errors: [execution](execution.md).

<!-- api: Job.__repr__ -->
### Job.__repr__

```python
def __repr__(self) -> str: ...
```

Return a descriptive string. Job repr also reads status through its property.

Semantics and errors: [execution](execution.md).

<!-- api: Op -->
## Op

Behavior: [definitions](definitions.md).

<!-- api: Op.__init__ -->
### Op.__init__

```python
def __init__(self, fn: Callable[..., Any], *, name: str | None, init: Mapping[str, Any] | None, batch: Batch | None, by: str | None, key: str | None, stream: Sequence[str], concurrency: int, retries: int, timeout: float | None, resume: str | None): ...
```

Construct this object using the arguments shown. Requires all wrapper options explicitly; prefer fg.op, which supplies defaults.

Semantics and errors: [definitions](definitions.md).

<!-- api: Op.__repr__ -->
### Op.__repr__

```python
def __repr__(self) -> str: ...
```

Return a descriptive string without materializing table data.

Semantics and errors: [definitions](definitions.md).

<!-- api: Op.__call__ -->
### Op.__call__

```python
def __call__(self, *args: Any, **kwargs: Any) -> Column | Table | Value: ...
```

Bind defaults and references, determine row/stream/source/value shape, and return a lazy Column/Table/Value.

Semantics and errors: [definitions](definitions.md).

<!-- api: PermissionDenied -->
## PermissionDenied

Behavior: [errors](errors.md).

Raised when access is refused.

<!-- api: Project -->
## Project

Behavior: [definitions](definitions.md).

<!-- api: Project.__init__ -->
### Project.__init__

```python
def __init__(self, name: str, store: str | None, *, cluster: str | None=None): ...
```

Construct this object using the arguments shown. The factory supplies store/cluster selection; direct construction bypasses factory name validation and project registration.

Semantics and errors: [definitions](definitions.md).

<!-- api: Project.__repr__ -->
### Project.__repr__

```python
def __repr__(self) -> str: ...
```

Return a descriptive string without materializing table data.

Semantics and errors: [definitions](definitions.md).

<!-- api: Project.table -->
### Project.table

```python
def table(self, name: str, source: Iterable[Mapping | Any] | Table | Column | None=None, *, store: bool | str | None=None, index: Sequence[str]=(), doc: str | None=None, disk_cache: bool | None=None) -> Table: ...
```

Literal input synchronizes rows now; None declares/reopens; Table/Column input adds a writer definition.

Semantics and errors: [definitions](definitions.md).

<!-- api: Project.view -->
### Project.view

```python
def view(self, name: str, sql: str, *, params: Mapping[str, Any] | None=None, store: bool | str=True, index: Sequence[str]=(), doc: str | None=None, disk_cache: bool=False) -> Table: ...
```

Construct a view; store=False also defines it in the runtime immediately.

Semantics and errors: [definitions](definitions.md).

<!-- api: Project.worker -->
### Project.worker

```python
def worker(self, name: str, *, ops: Sequence[Op | Callable | str], env: str | None=None, cpu: float=1, gpu: float=0, memory: str='4GB', count: int=1, hosts: str | Sequence[str]='*') -> None: ...
```

Save a worker definition for future submission. Does not start processes here.

Semantics and errors: [workers](workers.md).

<!-- api: Project.run -->
### Project.run

```python
def run(self, *targets: Column | Table | Value, follow: bool=False, refresh: Sequence[Op] | Mapping[Op, Table]=(), keep: Sequence[Op]=(), limit: int | None=None, name: str | None=None) -> Job: ...
```

Build, package, and submit selected work; return a Job after obtaining its id.

Semantics and errors: [execution](execution.md).

<!-- api: Project.diagram -->
### Project.diagram

```python
def diagram(self, *targets: Column | Table | Value) -> dict: ...
```

Build and draw selected graph metadata/previews without submitting a job.

Semantics and errors: [execution](execution.md).

<!-- api: Project.job -->
### Project.job

```python
def job(self, id: str) -> Job: ...
```

Check the id through runtime status, then return a Job handle.

Semantics and errors: [execution](execution.md).

<!-- api: Project.drop -->
### Project.drop

```python
def drop(self, name: str) -> None: ...
```

Perform native drop eligibility and mutation, then clear affected local caches.

Semantics and errors: [storage](storage.md).

<!-- api: Project.rename -->
### Project.rename

```python
def rename(self, old: str, new: str) -> Table: ...
```

Perform native rename, invalidate local entries, and reopen the new name. Old Python references are not rewritten.

Semantics and errors: [storage](storage.md).

<!-- api: Project.gc -->
### Project.gc

```python
def gc(self, target: str | None=None) -> dict: ...
```

Collect eligible data/history and return the native report dictionary.

Semantics and errors: [storage](storage.md).

<!-- api: Project.sql -->
### Project.sql

```python
def sql(self, query: str, params: Sequence[Any] | Mapping[str, Any] | None=None) -> Result: ...
```

Capture parameters/local recipes and return a reader factory. Native query execution starts at consumption.

Semantics and errors: [sql](sql.md).

<!-- api: Project.get -->
### Project.get

```python
def get(self, ref: Value | Column | str) -> Any: ...
```

Materialize a committed value, whole column, or blob path. Does not run its producer.

Semantics and errors: [storage](storage.md).

<!-- api: Project.actor -->
### Project.actor

```python
def actor(self, name: str, op: Op, *, idle: str | None='10m') -> Actor: ...
```

Validate a class op/name/idle setting and return a lazy actor handle.

Semantics and errors: [actors](actors.md).

<!-- api: RecipeConflict -->
## RecipeConflict

Behavior: [errors](errors.md).

Raised for incompatible concurrent recipes.

<!-- api: Result -->
## Result

Behavior: [sql](sql.md).

<!-- api: Result.__init__ -->
### Result.__init__

```python
def __init__(self, open_reader: Callable[[], pa.RecordBatchReader]): ...
```

Construct this object using the arguments shown. Applications obtain it from the owning factory, op call, or method; these arguments include internal objects.

Semantics and errors: [sql](sql.md).

<!-- api: Result.__iter__ -->
### Result.__iter__

```python
def __iter__(self) -> Iterator[pyarrow.RecordBatch]: ...
```

Open a new reader and yield RecordBatch objects.

Semantics and errors: [sql](sql.md).

<!-- api: Result.to_arrow -->
### Result.to_arrow

```python
def to_arrow(self) -> pyarrow.Table: ...
```

Open a new reader and read all batches into a pyarrow.Table.

Semantics and errors: [sql](sql.md).

<!-- api: Result.to_pandas -->
### Result.to_pandas

```python
def to_pandas(self) -> pandas.DataFrame: ...
```

Materialize through to_arrow, then convert to a pandas.DataFrame.

Semantics and errors: [sql](sql.md).

<!-- api: Result.to_pylist -->
### Result.to_pylist

```python
def to_pylist(self) -> list[dict]: ...
```

Materialize through to_arrow, then convert to a list of row dictionaries.

Semantics and errors: [sql](sql.md).

<!-- api: Table -->
## Table

Behavior: [model](model.md).

<!-- api: Table.__init__ -->
### Table.__init__

```python
def __init__(self, project: Project, *, name: str | None=None, node: Node | None=None, editable: bool=False, existing: bool=False): ...
```

Construct this object using the arguments shown. Applications obtain it from the owning factory, op call, or method; these arguments include internal objects.

Semantics and errors: [model](model.md).

<!-- api: Table.name -->
### Table.name (property)

```python
def name(self) -> str | None: ...
```

Property returning the current name or None.

Semantics and errors: [model](model.md).

<!-- api: Table.__getattr__ -->
### Table.__getattr__

```python
def __getattr__(self, column: str) -> Column: ...
```

Construct a column reference unless the attribute begins with double underscores.

Semantics and errors: [model](model.md).

<!-- api: Table.__getitem__ -->
### Table.__getitem__

```python
def __getitem__(self, column: str) -> Column: ...
```

Require a string and construct a column reference; redirects to the named destination for a writer output.

Semantics and errors: [model](model.md).

<!-- api: Table.__setattr__ -->
### Table.__setattr__

```python
def __setattr__(self, name: str, value: Any) -> None: ...
```

Reject assignment; computed columns use bracket assignment.

Semantics and errors: [model](model.md).

<!-- api: Table.__setitem__ -->
### Table.__setitem__

```python
def __setitem__(self, column: str, value: Column) -> None: ...
```

Name an unprojected row-op Column on this same table; reserved names and duplicate naming fail.

Semantics and errors: [definitions](definitions.md).

<!-- api: Table.__delitem__ -->
### Table.__delitem__

```python
def __delitem__(self, column: str) -> None: ...
```

Remove a local computed definition and immediately request native deletion for named tables.

Semantics and errors: [storage](storage.md).

<!-- api: Table.rename -->
### Table.rename

```python
def rename(self, old: str, new: str) -> None: ...
```

Rename a stored column and update this handle’s recipe map.

Semantics and errors: [storage](storage.md).

<!-- api: Table.of -->
### Table.of

```python
def of(self, type_: type) -> Table: ...
```

Construct an exact-type yield projection; type_ must be a Python type.

Semantics and errors: [model](model.md).

<!-- api: Table.append -->
### Table.append

```python
def append(self, rows: Iterable[Mapping | Any]) -> None: ...
```

Collect and encode rows, then append through the runtime; editable named tables only.

Semantics and errors: [storage](storage.md).

<!-- api: Table.update -->
### Table.update

```python
def update(self, row_id: str, **values: Any) -> None: ...
```

Update one id with at least one supplied value; editable named tables only.

Semantics and errors: [storage](storage.md).

<!-- api: Table.delete -->
### Table.delete

```python
def delete(self, row_id: str) -> None: ...
```

Delete one id through the runtime; editable named tables only.

Semantics and errors: [storage](storage.md).

<!-- api: Table.result -->
### Table.result (property)

```python
def result(self) -> Value: ...
```

Property returning a lazy result reference for one eligible source/stream generator call.

Semantics and errors: [model](model.md).

<!-- api: Table.__repr__ -->
### Table.__repr__

```python
def __repr__(self) -> str: ...
```

Return a descriptive string without materializing table data.

Semantics and errors: [model](model.md).

<!-- api: Table.__bool__ -->
### Table.__bool__

```python
def __bool__(self) -> bool: ...
```

Return True, independent of row count.

Semantics and errors: [model](model.md).

<!-- api: Value -->
## Value

Behavior: [model](model.md).

<!-- api: Value.__init__ -->
### Value.__init__

```python
def __init__(self, node: Node, fields: tuple[str, ...]=(), table: Table | None=None): ...
```

Construct this object using the arguments shown. Applications obtain it from the owning factory, op call, or method; these arguments include internal objects.

Semantics and errors: [model](model.md).

<!-- api: Value.__getattr__ -->
### Value.__getattr__

```python
def __getattr__(self, field: str) -> Value: ...
```

Extend the result-field path; double-underscore attributes fail.

Semantics and errors: [model](model.md).

<!-- api: Value.__fg_identity__ -->
### Value.__fg_identity__

```python
def __fg_identity__(self) -> str: ...
```

Internal hashing hook returning a reference identity string; not a data read.

Semantics and errors: [model](model.md).

<!-- api: Value.__repr__ -->
### Value.__repr__

```python
def __repr__(self) -> str: ...
```

Return a descriptive string without materializing table data.

Semantics and errors: [model](model.md).

<!-- api: Value.__bool__ -->
### Value.__bool__

```python
def __bool__(self) -> bool: ...
```

Raise TypeError; use Project.get for the computed value.

Semantics and errors: [model](model.md).

<!-- api: VersionGone -->
## VersionGone

Behavior: [errors](errors.md).

Raised when a requested historical version is no longer available.

<!-- api: graph -->
## graph

Behavior: [definitions](definitions.md).

```python
def graph(fn: Callable[..., Any]) -> Callable[..., Any]: ...
```

Wrap a Python wiring function. Calling the wrapper executes wiring immediately and captures a graph group.

<!-- api: op -->
## op

Behavior: [definitions](definitions.md).

```python
def op(fn: Callable[..., Any], *, name: str | None=None, init: Mapping[str, Any] | None=None, batch: Batch | None=None, by: str | None=None, key: str | None='id', stream: Sequence[str]=(), concurrency: int=1, retries: int=3, timeout: float | None=None, resume: str | None=None) -> Op: ...
```

Inspect and wrap a callable. Calling the returned Op constructs references; it does not execute the function.

<!-- api: project -->
## project

Behavior: [definitions](definitions.md).

```python
def project(name: str, *, store: str | None=None, cluster: str | None=None) -> Project: ...
```

Open a native local runtime or cluster client and register the project handle; opening is not a pure definition operation.

<!-- api: secret -->
## secret

Behavior: [workers](workers.md).

```python
def secret(name: str) -> Any: ...
```

Construct a named placeholder; resolution occurs on a worker.
