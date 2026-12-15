# Writing Python ops

This chapter is the contract between your Python code and Fieldgraph: what an op is, how its signature decides its shape (1→1, batched, 1→N, source, N→1, N→M), how stateful classes and actors work, which types cross between Python and Arrow, how files and blobs behave, how streaming state is checkpointed and resumed, what happens on errors, how output is logged, how each file's dependencies become a worker environment, and what enters an op's cache key. The `.tlane` side of each construct is in [language.md](language.md); keys and reuse are in [caching.md](caching.md).

## What an op is

An op is a plain Python function or class, imported into a `.tlane` file and called from it. Fieldgraph runs it in worker processes (`python -m fieldgraph.worker`), one call stream per call, with arguments and results crossing as Arrow record batches. Your module never imports Fieldgraph.

```python
# ops.py
def clean(text: str) -> str:
    return " ".join(text.lower().split())
```

```tlane
from python("./ops.py") import (clean)

type Doc {
  id: str
  text: str
}

let docs $~= Doc {
  norm $= clean(docs.text)
}
```

```text
 client (fg CLI / Python)          node (Rust)                          worker (Python)
 ────────────────────────          ───────────                          ───────────────
 .tlane + ops.py ── fg check ──►   op key, plan                         python -m fieldgraph.worker
                   run ───────►    packs rows into calls ─ Arrow IPC ─► load ops.py by path
                                   retries, OOM splits    ◄─ Batch ──── call clean(text=...) per row
                                   stores cells, fg.logs  ◄─ stdout ───  print(...)
```

The worker loads the file by its absolute path under a private module name (`_fg_lane_<stem>_<hash>`), so the file does not need to be on `sys.path`. Local modules the op imports are found when the op-key walker can follow them (same directory, the op's root, or the project root with `fg.toml`); those files travel in the job bundle, which the worker puts first on `sys.path`. Data files an op opens by path are not bundled.

Code: python/fieldgraph/worker.py, python/fieldgraph/calls.py, crates/fg-lane/src/pyast.rs, crates/fg-embed/src/lane_bundle.rs

## Shapes

The shape of an op is decided by two things together: where the `.tlane` file calls it, and its Python signature.

| Shape | `.tlane` call | Python signature |
| --- | --- | --- |
| 1→1 | `col $= f(t.x)` inside a table block | `def f(x: T) -> U`, not a generator |
| Batched 1→1 | as 1→1, plus `tune f(batch = Batch(...))` in `.trun` | `def f(xs: list[T]) -> list[U]` |
| 1→N | `from f(t.x)` inside a table block | generator: `def f(x: T) -> Iterator[R]` with `yield` |
| Source | `from f(n = 5)` with only constant arguments | generator with no column arguments |
| N→1 | `let v $= f(stream(t.x))` | `def f(xs: Iterable[T]) -> U`, not a generator |
| N→M | `let g $= f(stream(t.x))` and `g[R]`, or `from f(stream(...))` | generator over an `Iterable[T]` parameter; may `return` a value |
| Value | `let v $= f(k = "x")` with constants only | any non-generator function |
| Actor | `actor a = C(...)` | class; methods are called from Python |

`async def` functions and `async def` generators work wherever their sync forms do; the worker awaits them. Rows of one call are still processed one after another (see [Performance](#performance)).

### 1→1

The worker calls the function once per row with one keyword argument per bound parameter (positionally when the parameter names match the bound columns in order). A row call that returns normally produces that row's cell; see [Errors](#errors-retries-oom-and-timeouts) for one that raises. A 1→1 column must not call a generator: `fg check` reports `1->1 column on 't' cannot call generator 'f'`.

The node decides how many rows go into one call and adapts it: rows per call grow while calls finish within 25 ms and shrink when they take longer, up to 65,536 rows or about 64 MiB of arguments. A row that runs longer than 0.2 s hands the remaining rows of its call back to the node, which calls them elsewhere. None of this is visible to the op and none of it changes keys.

### Batched ops

A batched op takes one list per column and returns one list with exactly one value per input row:

```python
def lengths(words: list[str]) -> list[int]:
    return [len(w) for w in words]
```

```trun
tune lengths(batch = Batch(max_items = 32))
```

Batching is switched on only by `tune f(batch = Batch(...))` in the `.trun`. Without it the op is called once per row with a single value, so `lengths("hello")` iterates the characters of the string and stores a list per row. `fg check` does not catch this, and it types the column as `int` from the `list[int]` return annotation.

| `Batch(...)` argument | Meaning | Default |
| --- | --- | --- |
| `max_items` | Rows per call | 32 |
| `max_cost` | Upper bound on the summed cost of one call | none |
| `cost` | Name of a numeric column of the same table; rows are sorted by it and packed until `max_items` or `max_cost` is reached | none |
| `wait` | Duration to wait for a batch to fill (`100ms`) | 0 |

In a batched call, column arguments arrive as lists and constant arguments (literals in the `.tlane` call) arrive once as plain values. Returning a generator raises `TypeError: batch op f returned a generator ...`; returning the wrong number of values raises `ValueError: batch op f returned 3 values for 4 rows ...`. After an out-of-memory failure the node halves the batch (see [Errors](#errors-retries-oom-and-timeouts)), so an op must give each row the same result whatever its neighbours are.

### 1→N and sources

A generator called in `from` yields child rows for each parent row. Each yielded value becomes one row; a dataclass or dict yields named columns, anything else one column named `value`.

```python
@dataclasses.dataclass
class Word:
    pos: int
    word: str


def split_words(text: str) -> Iterator[Word]:
    for pos, w in enumerate(text.split()):
        yield Word(pos, w)
```

```tlane
let words $= {
  from[key = none] split_words(docs.text)
  loud $= shout(words.word)
}
```

The child `_id` comes from the `key` option (default: the yielded `id` field, else `<parent _id>/<index>`); `_parent` holds the parent's `_id`. Yields are sent to the node in batches as the generator runs, flushed when the yielded type changes, every 4 MiB or after 50 ms, so a long expansion streams instead of buffering. A call with no column arguments is a source: `from[key = none] make_items(count = 5)` runs once.

`fg check` also accepts a non-generator function whose return annotation is `list[...]`, `Iterator[...]` or `Iterable[...]` in `from`. In this version a `from` call to a function that returns a list fails the job with a `struct array` panic; use a generator.

### N→1 and N→M over streams

A parameter annotated `Iterable[T]`, `Iterator[T]` or `Generator[...]` must receive `stream(...)` in the `.tlane` call; the op then reads the rows of the whole table (or one column of it) in table order.

```python
def letters(words: Iterable[str]) -> int:
    return sum(len(w) for w in words)


def summarize(words: Iterable[str]) -> Generator[Stats, None, int]:
    n = total = 0
    for w in words:
        n, total = n + 1, total + len(w)
        if n % 100 == 0:
            yield Stats(n, total)
    return total
```

```tlane
let total $= letters(stream(words.word))
let summary $= summarize(stream(words.word))
let stats $= summary[Stats]
```

- `stream(t.col)` yields plain values; `stream(t)` yields each row as a `dict`.
- A non-generator returns one value (N→1). Read it with `p.get(lane, "total")`.
- A generator yields rows (N→M). `g[T]` selects the rows of type `T`. The generator's `return` value is the value of the binding: `p.get(lane, "<project>.<namespace>.summary")` (the short name raises `KeyError` for a generator binding in this version).
- `stream(t, by = "col")` partitions the input by that column's value into 256 hash buckets and calls the op once per non-empty bucket.
- A per-row call may also take a `stream(...)` argument; up to 16 MiB of the stream is kept in memory and replayed for each row of the call.
- Each `iter()` over a stream parameter asks the node for a new pass from the start. In a test on this version, a second pass in an N→1 op yielded no rows; keep the rows yourself (`rows = list(xs)`) if you need more than one epoch.

Typed yields whose type is the op's `resume=` type are state, not rows; see [Streaming and resume](#streaming-and-resume).

Code: python/fieldgraph/worker_call.py, python/fieldgraph/link.py, crates/fg-lane/src/check_table.rs, crates/fg-lane/src/check_reads.rs, crates/fg-node/src/batcher.rs, crates/fg-py/src/rows.rs

## Stateful classes

A class with `__init__` and `__call__` is an op whose state (a model, a tokenizer, a connection) is built once per worker process and reused across calls:

```python
class Scorer:
    def __init__(self, weight: float = 1.0) -> None:
        self.weight = weight

    def __call__(self, texts: list[str]) -> list[float]:
        return [self.weight * len(t.split()) for t in texts]
```

```tlane
from python("./ops.py") import (Scorer)

op score = Scorer(weight = 0.5)

let sents $= {
  from docs
  s $= score(sents.text)
}
```

- `op name = Class(args)` binds the `__init__` arguments; the call site `score(sents.text)` binds `__call__`'s parameters. `op x = f()` on a function is an error.
- Each worker process constructs one instance per distinct set of init arguments (the instance key is the op key plus the hashes of the constant init arguments) and keeps it until the process exits. Pooled workers are reused across jobs.
- Before construction the worker seeds the RNGs from the op key and materializes every `Path` init argument (`os.fspath`), so `__init__` sees real files.
- `__call__` follows the same shape rules as a function: `list` parameters with `tune batch` for batching, a generator `__call__` for 1→N or N→M.
- Init arguments may be literals, `.tvar` variables, `env(...)`, `secret(...)` and values computed by other ops (for example a model directory from [`asset`](#assets)); see [language.md](language.md#op-and-actor).
- Init arguments do not enter the op key or cell keys in this version. Changing `Scorer(weight = 0.5)` to `Scorer(weight = 2.0)` reuses the cached outputs computed with `0.5`. Change the class source, or `refresh` the op, when an init argument changes results.
- `fg check` warns when an op or a helper it reaches uses `@cache`/`@lru_cache` (use a class instead) or mutates `sys.path`/`sys.modules` (use a PEP 723 header instead).

Code: python/fieldgraph/worker_call.py (`_construct`, `_call`), crates/fg-node/src/stamp.rs (`instance_key`), crates/fg-lane/src/check.rs (`register_op_decl`), crates/fg-lane/src/check_imports.rs

## Actors

An actor is one long-lived instance of a class whose methods you call from Python, in order, with state kept between calls.

```python
@dataclasses.dataclass
class Snapshot:
    total: int
    calls: int


class Counter:
    def __init__(self, start: int = 0, state: Snapshot | None = None) -> None:
        self.total = state.total if state else start
        self.calls = state.calls if state else 0

    def add(self, n: int) -> int:
        self.total += n
        self.calls += 1
        return self.total

    def save(self) -> Snapshot:
        return Snapshot(self.total, self.calls)
```

```tlane
actor counter = Counter(start = 10)
```

```python
with p.actor("counter", idle="10m") as c:
    a, b = c.add(5), c.add(7)  # Futures, sent in order
    print(a.result(), b.result())  # 15 22
    print(c.save().result())  # {'total': 22, 'calls': 2}
```

How calls behave:

- `c.method(*args)` sends the call and returns a `Future`; `Future.result(timeout=None)` waits for the reply. Calls on one handle are delivered in order.
- At most 64 calls may be unanswered and 64 MiB of arguments retained per handle; a further call blocks until replies arrive (an oversized call waits until it is alone). Single-`int` calls to the same method are coalesced, up to 2,048 per message.
- Arguments that are all `None`, `bool`, `int`, `float` or `str` cross without pyarrow; anything else is encoded with the [type rules](#types-across-the-boundary). Keyword arguments are sent in call order and applied positionally by the worker, so keyword-only parameters raise `TypeError`; pass arguments positionally.
- A reply of a plain type comes back as that type; a dataclass comes back as a `dict` unless its module is importable in the client.
- An exception in the method is re-raised in the client: the same exception type when it can be built from a message (`KeyError`, `ValueError`, ...), otherwise `RuntimeError("<type>: <message>\n<traceback>")`. A failing method is run up to 3 times in the worker before the error is returned, so a method with side effects can apply them three times.
- `stop()` (or leaving the `with` block) ends the session after the calls already sent and waits until the actor's log is committed. The next handle starts a new instance.
- `idle` is how long the coordinator keeps an unused session alive: `"90s"`, `"10m"`, `"2h"`, or `None` for no limit.
- With `resume` on the declaration (`actor counter = Counter(start = 10, resume = "state")`), a method that returns a value of that `__init__` parameter's type (`Snapshot`) also checkpoints it, and a restarted actor is constructed with the last one (unverified end to end).

Opening an actor: `p.actor(name)` sends no graph, so the coordinator looks the actor up in the graph of a recent job. Jobs only contain the actor when a `run` target names it, and such a job drives the actor itself and does not finish on its own; a handle opened in the same process then fails with `actor counter is driven by another handle` until the coordinator restarts. Treat actors as experimental in this version.

Code: python/fieldgraph/actors.py, python/fieldgraph/worker.py (`_actor`, `_actor_rows`), crates/fg-py/src/actor.rs, crates/fg-coordinator/src/chains.rs (`open_actor`)

## Types across the boundary

Values are encoded per column. The worker infers the Arrow type from the values, guided by the function's return annotation when it has one (an all-`None` column of a `str | None` function becomes a string column, not a null column).

| Python value | Arrow type | Decoded in the next op as |
| --- | --- | --- |
| `bool`, `int`, `float`, `str` | `bool`, `int64`, `float64`, `utf8` | the same |
| `bytes` up to 64 KiB | `binary` | `bytes` |
| `bytes` over 64 KiB (any value in the column) | struct `{hash, name, inline, at}` tagged `bytes_blob`; large values go to blob storage | `bytes` |
| `None` | null, or a null in a typed column | `None` |
| mixed `int` and `float` | `float64` | `float` |
| `list` / `tuple` of one type | `list<T>` | `list` |
| `list` of equal-length mixed-type lists | struct of positional fields | `list` |
| `dict` with string keys (`TypedDict`) | struct, one field per key seen | `dict` |
| `dict` annotated `dict[K, V]` or with non-string keys | `map<K, V>` | `dict` |
| dataclass | struct tagged `record:<module>:<qualname>` | the dataclass if its module can be imported in the worker, else `dict` |
| `pathlib.Path` (file or directory), a received blob | struct `{hash, name, at}` tagged `blob` | lazy `Path` ([Files and blobs](#files-and-blobs)) |
| 1-D `numpy.ndarray` / `torch.Tensor` | `list<T>` tagged `tensor:numpy` / `tensor:torch` | `numpy.ndarray` / `torch.Tensor` |
| n-D arrays | struct `{data, shape}` | arrays of the original shape |
| CUDA `torch.Tensor` | `uint64` device reference (CUDA IPC handle) | CUDA tensor (unverified beyond the codec) |
| `datetime`, `date`, `time`, `timedelta`, `Decimal`, numpy scalars | pyarrow's inferred type | pyarrow's Python value |

A column that mixes incompatible types (`str` then `int`) raises `TypeError: cannot encode int in value: str came first`. A `NamedTuple` is encoded as a tuple, not a record.

Signature rules enforced by `fg check`:

- A record class used in a parameter or return annotation (dataclass, `TypedDict`, `NamedTuple`) must be declared as a `.tlane` `type` of the same name; otherwise `undeclared custom type 'X' — declare 'type X { ... }' in .tlane and run 'fg codegen'`. Builtins (`str`, `Path`, `bytes`, `ndarray`, `Tensor`, `Iterable`, `Optional`, `Literal`, ...) need nothing.
- A `.tlane` record type with one field, or with both `status` and `error`/`reason` fields, is an error.
- Passing a whole table (`f(docs)`) to a per-row op is an error; pass columns. Column arguments without `stream(...)` must come from one root table.
- In strict mode (the default for `fg check`; `--no-strict` and `p.check_lane(strict=False)` turn it off) every op parameter needs an annotation and every op a return annotation, and `dict`, `Any`, `object`, `dict[str, Any]` (also inside `list[...]`, `Iterator[...]`, `Optional[...]`) and `TypedDict(total=False)` are rejected. An actor class without `__call__` has no return annotation and fails strict mode.
- Warnings: unused op parameters (prefix with `_` to silence), record classes with `status` and `error` fields, `@cache`, `sys.path` mutation.

`fg codegen --out types.py pipeline.tlane` (or `[[codegen]]` in `fg.toml`) writes the `.tlane` types as dataclasses (`--style typeddict` for `TypedDict`s) carrying a schema hash; `fg check` reports `stale generated type 'X'` when the `.tlane` type changes. The mapping is `str`/`int`/`float`/`bool` as is, `path` → `Path`, `blob` and `bytes` → `bytes`, `tensor`/`json`/`any` → `Any`, `T?` → `T | None = None`. A `timestamp` field is emitted as the undefined name `timestamp`; replace it with `datetime` in the generated file or avoid `typing.get_type_hints` on that class.

Code: python/fieldgraph/codec.py, python/fieldgraph/codec_decode.py, python/fieldgraph/tensor.py, crates/fg-lane/src/check_imports.rs, crates/fg-lane/src/types.rs, crates/fg-lane/src/codegen.rs

## Files and blobs

Return a `pathlib.Path` to store a file or a directory; take a `Path` parameter to read one.

```python
def render(n: int) -> Path:
    out = Path(tempfile.mkdtemp()) / f"frame_{n}.png"
    draw(n, out)
    return out


def size(image: Path) -> int:
    with image.open("rb") as f:
        f.seek(16)
        return int.from_bytes(f.read(4), "big")
```

Writing:

- A returned file is hashed with BLAKE3 and uploaded when the call replies; the cell stores `{hash, name}`. Identical content is stored once.
- A returned directory becomes a directory blob: a manifest of its files, each a blob of its own. Only regular files and directories are allowed.
- Returning a `Path` you received unchanged keeps its hash and storage location: nothing is read, hashed or uploaded again.
- `tempfile` inside a call returns a per-call temporary directory that the node deletes when the call ends. Write outputs there; do not keep paths to it in instance state.

Reading: a received file is a `fieldgraph.blob.Blob`, a `pathlib.Path` subclass that has not been downloaded yet.

| Operation | What happens |
| --- | --- |
| `p.open("rb")`, `p.read_bytes()`, `p.read_text()` | Ranged reads: 256 KiB read-ahead, doubling to 2 MiB on sequential reads. Files of a local store are read in place from their pack files. |
| `os.fspath(p)`, `open(p)`, `p.exists()`, `p.stat()`, passing `p` to a library | Materializes the whole file once (a directory blob is unpacked, its files hard-linked) under the call's temporary directory, then works on the local copy |
| `p / "a.txt"` on a directory blob | Materializes the directory, then returns the member path |
| `str(p)`, `p.name`, `p.suffix` | Pure path operations: `str(p)` does **not** materialize, so `open(str(p))` before any of the above raises `FileNotFoundError`. Pass the `Path` itself or `os.fspath(p)`. |

`bytes` values over 64 KiB are offloaded to blob storage automatically and come back as `bytes`; use `bytes` for per-row media you process in memory and `Path` for files a library must open or memory-map. In SQL a file column is the struct `{hash, name, at}`; the Python client decodes it to a `Blob` cached under `$XDG_CACHE_HOME/fieldgraph/fg-blobs/<hash>/<name>`.

Code: python/fieldgraph/blob.py, python/fieldgraph/codec.py, crates/fg-node/src/tmpdir.rs

## Streaming and resume

A long-running stream op (training, a stateful reducer) can save state and resume from it. Name the state parameter with the `resume` call option:

```python
@dataclasses.dataclass
class State:
    step: int
    weight: float


def fit(targets: Iterable[float], start: State = State(0, 0.0)) -> Generator[Metric | State, None, float]:
    w, step = start.weight, start.step
    for y in targets:
        step += 1
        w += 0.1 * (y - w)
        yield Metric(step, (y - w) ** 2)
        if step % 4 == 0:
            yield State(step, w)
    return w
```

```tlane
let training $= fit(stream(examples.y), resume = "start")
let metrics $= training[Metric]
```

- `resume = "start"` names the parameter (for a class or actor, the `__init__` parameter) whose annotated type is the state type. Unions and `Optional` are unwrapped. `resume` must be set on the call in `.tlane`; `tune fit(resume = ...)` is ignored.
- A yielded (or, for an actor, returned) value of the state type is never a row. The worker flushes the rows yielded before it, then sends it as a checkpoint together with how many stream rows it had consumed. The checkpoint is encoded like any value, so a `Path` inside the state is uploaded as a blob.
- When the job fails, is cancelled or new rows are appended, the next run resumes the chain from the last checkpoint: the op is called again with `start` set to the saved state, and the stream starts after the rows that state had consumed. Rows before the checkpoint are not re-read. Changed (not just appended) input rewinds to the affected checkpoint; see [caching.md](caching.md#streams-chains-and-resume).
- After each checkpoint the worker reseeds `random`, NumPy and torch from the call key and the state bytes, so a resumed run draws the same random numbers as an uninterrupted one.
- The generator's `return` value becomes the binding's value; it is computed when the stream ends.

Code: python/fieldgraph/calls.py (`Yields`, `checkpoint`), python/fieldgraph/worker_call.py (`_resume_type`), python/fieldgraph/link.py, crates/fg-node/src/chain.rs

## Errors, retries, OOM and timeouts

Raise exceptions; do not return error values. A returned value is cached as a valid result; a raised one is recorded and recomputed by the next run.

| Situation | What happens |
| --- | --- |
| A row raises in a call of several rows | That row gets no value and an error (`type_name`, `message`, `traceback`); the other rows of the call are kept |
| A call of one row raises, or a batched call raises | The whole call fails |
| Retry | A failed row or call is retried until `retries` attempts in total (default 3, `tune f(retries = N)`), waiting 100 ms before the second attempt and doubling up to 10 s |
| Still failing | The row is left out of the cache, written to `fg.errors` (`job`, `op`, `call`, `attempts`, `error_type`, `message`, `traceback`, `_id`, `column`), and the job ends `partial`; the next run computes it again |
| `MemoryError`, a message containing `CUDA out of memory`, or the worker killed for exceeding its `ram` | Out of memory: a call of several rows is split in half and each half retried (without using an attempt); the op's rows per call and calls in flight are halved and grow back with later successes. A single row that runs out of memory fails without retry |
| `tune f(timeout = 30s)` exceeded | The call is abandoned with `TimeoutError: the call ran over its timeout of ...`; a timed-out call of several rows is retried one row at a time |
| Worker process dies | The call is lost and retried; the worker's last 20 stderr lines are part of the error |
| Exception in `__init__` | Fails every call that needed the instance (unverified) |

Inside a call of several rows, any `MemoryError` aborts the whole call (so the node can split it). `BaseException`s that are not `Exception`s (`KeyboardInterrupt`, `SystemExit`) end the call. `Job.wait()` prints a summary of `fg.errors` to stderr for a failed or partial job.

Code: python/fieldgraph/worker_call.py, crates/fg-py/src/rows.rs, crates/fg-node/src/batcher.rs, crates/fg-node/src/flight.rs, crates/fg-model/src/config.rs

## Logging

Write to stdout and stderr; `print()` and the `logging` module both work. The node captures each line (up to 64 KiB) of the worker's stdout and stderr into `fg.logs` with `job`, `op`, `worker`, `process`, `time`, `stream` (`stdout`/`stderr`) and `line`. The worker writes start and end markers around every call, flushing `sys.stdout` and `sys.stderr` first, so each line is attributed to the call that printed it; output from background threads that outlives the call is attributed to whatever call is open.

```sql
SELECT time, stream, line FROM fg.logs WHERE job = 'job-3' AND op = 'clean' ORDER BY time
```

From Python: `job.logs(op="clean")`, or `follow=True` to stream. Timings and memory belong in `fg.calls` (`worker_s`, `gpu_seconds`, `peak_ram_bytes`, `peak_vram_bytes`, `blob_s`), which the worker reports after every call; do not put timings in returned values. Worker stdin is `/dev/null`.

Code: python/fieldgraph/worker_call.py (`_mark`), crates/fg-node/src/tmpdir.rs (`capture`)

## Determinism

The worker seeds Python's `random`, NumPy's global generator and `torch.manual_seed` before every row from that row's cell key (a batched call is seeded once from its call key; a stream from its call key and then at each checkpoint). NumPy and torch are seeded when they are imported if they were not loaded yet. Given the same code and inputs, an op therefore draws the same numbers on every run and on every machine, which keeps cached and recomputed results consistent. For results that must not depend on how rows are batched, use per-row generators (`numpy.random.default_rng(seed)` from an input column) rather than global state.

Code: python/fieldgraph/link.py (`seed_all`), crates/fg-logic/src/keys.rs (`seed`)

## Dependencies and worker environments

Declare each op file's third-party dependencies in a PEP 723 header. Fieldgraph builds a `uv` environment for them; files without a header run in the default interpreter.

```python
# /// script
# requires-python = ">=3.11"
# dependencies = ["numpy>=2", "soundfile"]
#
# [tool.uv]
# exclude-dependencies = ["onnxruntime"]
# ///
import numpy as np
```

How it works, per job:

1. **Extraction.** For every op in the job whose file has a `# /// script` ... `# ///` block, the client reads `requires-python`, `dependencies` and any `[tool.uv]` tables. Only the op's own file counts; an enclosing `pyproject.toml` is never used.
2. **Merging.** Ops are grouped by identical `requires-python` and `[tool.uv]` text. Within a group, each op joins the first environment whose combined dependency list still locks; otherwise it starts a new one. The result is the fewest environments that resolve.
3. **Locking.** Each candidate environment is written as a synthesized `pyproject.toml` (project `fg-auto-env`, `package = false`) and locked with `uv lock --no-config --no-python-downloads` (`--offline` when every dependency is a `file://` URL). Results are cached by the hash of that `pyproject.toml` under `$XDG_CACHE_HOME/fieldgraph/uv-locks/` (`~/.cache/...`): a `uv.lock` on success, a `conflict` file with the error on failure. A cached failure is permanent, including a transient network error; delete the directory to retry.
4. **Placement.** Each environment's `pyproject.toml` and `uv.lock` go into the job bundle under `_fg_envs/<key>/`, where `<key>` is the first 16 hex digits of the lock's hash. Its ops move to a worker definition named `<worker>_<key>` that copies the resources of the `.trun` worker that listed them (or of the catch-all worker), or `auto_<key>` with 1 CPU.
5. **Building.** On first use a node builds the environment once per lock under its working directory (`envs/<digest>`) with `uv sync --no-config --frozen --no-install-project --no-python-downloads`. The build is pinned to the launcher's interpreter (`--python`) unless the project has a `.python-version`, or a `requires-python` that contains none of the strings `>=3.11`, `>=3.12`, `>=3.13`.
6. **Injecting `fieldgraph`.** The environment does not install Fieldgraph. The node writes `_fieldgraph.pth` into its `site-packages`, pointing at a directory of symlinks to the launcher's `fieldgraph` package (and, when it is installed as a distribution, the packages it requires). When the environment's Python minor version differs from the launcher's, only `fieldgraph` is linked and `blake3`, `pyarrow` and `numpy` are installed into the environment with `uv pip install`.

`fg check --envs pipeline.trun` resolves and prints each environment and its ops. `uv` must be on `PATH` for any of this; without it the job fails with `spawn uv lock: No such file or directory`. Steps 3 to 6 are described from the code; a build was not run for this manual (unverified). `worker ... (env = ...)` in a `.trun` is rejected by `fg check`; headers are the only way to declare dependencies.

The default interpreter (for ops without a header, and as the launcher):

| Client | Interpreter |
| --- | --- |
| Python API (`fg.project(...)` without `cluster`) | `sys.executable` of the client process |
| `fg` CLI and its embedded node | `FG_PYTHON`, else `$VIRTUAL_ENV/bin/python3`, else the nearest `.venv/bin/python3` or `python/.venv/bin/python3` walking up from the current directory and then from the `fg` binary's directory, else `python3` on `PATH` |

That interpreter must be able to `import fieldgraph`. Worker processes inherit the node's environment variables; nodes started with `fg node` remove credential variables (`AWS_*`, `AZURE_*`, `GOOGLE_*`, `FG_STORE`, `FG_TOKEN`, `FG_SEAL_KEY`) and may restrict the rest by policy (see [cluster.md](cluster.md)). Per worker the node sets `OMP_NUM_THREADS`, `MKL_NUM_THREADS`, `OPENBLAS_NUM_THREADS`, `NUMEXPR_NUM_THREADS` and `RAYON_NUM_THREADS` for CPU-sized workers, `FG_VRAM_BYTES` for workers with `vram`, and `FG_PACK_DIR` for a local store. A rank of a multi-rank stream op gets `RANK`, `WORLD_SIZE`, `LOCAL_RANK`, `PEERS`, `MASTER_ADDR` and `MASTER_PORT` for its calls.

Code: crates/fg-embed/src/py_deps.rs, crates/fg-embed/src/config.rs (`default_python`), crates/fg-node/src/env.rs, crates/fg-node/src/env_uv.rs, crates/fg-node/src/host.rs (`launch`), crates/fg-node/src/procs.rs

## Assets

`fieldgraph.assets.asset(uri, files=None)` is a ready-made op that downloads a remote model or file and returns it as a `Path` (a file or a directory blob), so weights enter the graph instead of a hidden download inside `__init__`.

| URI | Behaviour |
| --- | --- |
| `hf://[datasets/\|models/\|spaces/]<org>/<repo>[@<rev>][/<path>]` | Hugging Face Hub. A single file path without `files` downloads that file; otherwise a snapshot of the repo filtered by `files` (glob patterns) or by the subpath. Without filters, `*.h5`, `*.msgpack`, `*.ot` and `*.mlpackage/*` are skipped. Uses `HF_TOKEN` and sets `HF_HUB_ENABLE_HF_TRANSFER=1` by default. |
| `https://...`, `http://...` | Streams the URL to a file named after its last path segment. `HF_TOKEN` is sent only to `huggingface.co` hosts. |
| anything else | `ValueError: unsupported asset URI ...: only remote URIs ...` |

Pin `@<commit>` for reproducibility: the URI is the op's only input, so the cached result is reused for the same URI string. `python("...")` takes file paths, not module names, so import the op through a named source that points at the installed `fieldgraph` package directory:

```toml
# fg.toml
[sources]
fieldgraph = "/path/to/site-packages/fieldgraph"   # python/fieldgraph in a checkout
```

```tlane
from python("fieldgraph:assets.py") import (asset)
from python("ops:embed.py") import (Embedder)

let model_dir ~= asset(uri = "hf://org/model@<commit>", files = ["*.json", "*.safetensors"])

op embed = Embedder(model_dir = model_dir)
```

`assets.py` carries its own PEP 723 header (`huggingface-hub`, `hf-xet`, `hf-transfer`, `numpy`), so it runs in a `uv` environment of its own. This setup passes `fg check`; a run was not tested here (unverified).

Code: python/fieldgraph/assets.py, crates/fg-lane/src/manifest.rs (`resolve_source_path`)

## What enters the op key

The op key is computed from source on the client; [caching.md](caching.md#op-keys) has the full rules. For op authors:

| Enters the key | Does not |
| --- | --- |
| The op's source as a token stream (docstrings, names and string literals included) | Comments, blank lines, indentation width, the file's path |
| Same-file functions, classes and module globals the source mentions by name, transitively; local modules it imports | Helpers it never mentions |
| Whether it is a function or class, async, a generator | `retries`, `timeout`, `concurrency`, `batch`, `profile`, workers, store |
| The PEP 723 header lines of every reached file, or, when no reached file has one, the versions of imported third-party packages from the nearest `uv.lock` | Packages installed in the client but not imported; the resolved versions of a PEP 723 environment |
| Call-site constants (they enter the cell key) | `__init__` arguments of `op x = C(...)` (not today; see [Stateful classes](#stateful-classes)) |

Mentions are matched by identifier text, so a local variable that shares a name with a top-level function pulls that function into the key, and a class op's key covers every method of the class. Unpinned PEP 723 dependencies (`"numpy"`) keep the same key when the resolved version changes.

Code: crates/fg-lane/src/pyast_deps.rs, crates/fg-lane/src/pyast.rs, crates/fg-logic/src/value_edge.rs

## Performance

What the runtime does and what it leaves to you:

- **Batch real work.** For model inference, expose `list[T] -> list[U]` and set `tune f(batch = Batch(max_items = N))`; sort variable-length inputs by a `cost` column so padding is minimal. Per-row ops are already packed into calls of up to 65,536 rows, so cheap Python per-row functions need no batching.
- **Parallelism is processes.** The node runs several worker processes per op (by default one per CPU for CPU work) and sends each several calls. Within a worker, an op runs one call at a time, and the rows of a call run one after another, including `async def` ops: `tune f(concurrency = N)` raises the calls queued per worker but does not overlap them inside the process in this version.
- **Load once.** Put model loading in `__init__` of a class op; it runs once per worker process. Pooled workers stay alive between jobs (60 s idle by default, 15 s for GPU workers; `FG_WORKER_IDLE_MS`, `FG_GPU_WORKER_IDLE_MS`).
- **GPU.** Put GPU ops on a worker with `vram` (`worker gpu(ops = [embed], vram = 16GB)`) or `tune embed(profile = "gpu")`. `fg.calls.gpu_seconds` and `peak_vram_bytes` are measured per call when torch has initialized CUDA. Raise `torch.cuda.OutOfMemoryError` rather than catching it, and reset per-batch state in `finally:`, so a halved retry starts clean.
- **Memory.** `worker w(ram = 8GB)` sets a per-worker budget; the node kills a worker over it and splits the call. A node limits new concurrency while RSS is above 80% of its memory budget.
- **Threads.** Do not set `OMP_NUM_THREADS` or `torch.set_num_threads` inside ops; the node sizes thread variables per worker.
- **Bytes vs files.** Small per-row media as `bytes` or arrays cross in Arrow buffers without temporary files; large static assets as `Path` are read in place or by range.
- **Co-located loops.** Members of a `loop` that are plain sync generator functions with only internal streams run in one worker process, passing rows through in-memory pipes instead of the node.
- **Deterministic outputs.** Do not return timestamps, random IDs or temporary paths; they change downstream keys on every run.

Code: crates/fg-node/src/batcher.rs, crates/fg-node/src/budget.rs, crates/fg-node/src/gpu.rs, python/fieldgraph/calls.py (`turn`), python/fieldgraph/loop_run.py

## Complete example

A text pipeline (1→1 function, 1→N generator, batched class op) and a training generator that resumes when examples are appended. It runs as written on this version.

```python
# ops.py
import dataclasses
from collections.abc import Generator, Iterable, Iterator


@dataclasses.dataclass
class Sentence:
    pos: int
    text: str


@dataclasses.dataclass
class Metric:
    step: int
    loss: float


@dataclasses.dataclass
class State:
    step: int
    weight: float


def clean(text: str) -> str:
    return " ".join(text.lower().split())


def sentences(text: str) -> Iterator[Sentence]:
    for pos, s in enumerate(p.strip() for p in text.split(".")):
        if s:
            yield Sentence(pos, s)


class Scorer:
    def __init__(self, weight: float = 1.0) -> None:
        self.weight = weight

    def __call__(self, texts: list[str]) -> list[float]:
        return [self.weight * len(t.split()) for t in texts]


def fit(
    targets: Iterable[float],
    start: State = State(0, 0.0),
) -> Generator[Metric | State, None, float]:
    w, step = start.weight, start.step
    for y in targets:
        step += 1
        w += 0.1 * (y - w)
        yield Metric(step, (y - w) ** 2)
        if step % 4 == 0:
            yield State(step, w)
    return w
```

```tlane
// pipeline.tlane
from python("./ops.py") import (
  clean,
  sentences,
  Scorer,
  fit,
)

type Doc {
  id: str
  text: str
}

type Sentence {
  pos: int
  text: str
}

type Example {
  id: str
  y: float
}

type Metric {
  step: int
  loss: float
}

type State {
  step: int
  weight: float
}

op score = Scorer(weight = 0.5)

let docs $~= Doc {
  norm $= clean(docs.text)
}

let sents $= {
  from[key = none] sentences(docs.norm)
  score $= score(sents.text)
}

let examples $~= Example

let training $= fit(stream(examples.y), resume = "start")
let metrics $= training[Metric]
```

```trun
// pipeline.trun
import ./pipeline.tlane

project("demo")

tune clean(retries = 2, timeout = 30s)
tune score(batch = Batch(max_items = 32))

run text(docs, sents)
run train(training, metrics)
```

```python
# run.py
import fieldgraph as fg

p = fg.project("demo", store="./store")
p.replace(
    "pipeline.tlane",
    "docs",
    [
        {"id": "d1", "text": "The cat sat.  The DOG barked loudly. Birds sang"},
        {"id": "d2", "text": "One. Two words. Three more words here"},
    ],
)
p.replace("pipeline.tlane", "examples", [{"id": str(i), "y": 1.0} for i in range(8)])

p.run_lane("pipeline.trun", target="text").wait()
print(p.sql("pipeline.trun", "SELECT _parent, pos, text, score FROM sents ORDER BY _pos").to_pylist())
# [{'_parent': 'd1', 'pos': 0, 'text': 'the cat sat', 'score': 1.5}, ...]

p.run_lane("pipeline.trun", target="train").wait()
print(p.sql("pipeline.trun", "SELECT step, loss FROM metrics ORDER BY step").to_pylist())  # steps 1..8
print(p.get("pipeline.trun", "demo.pipeline.training"))  # 0.5695...

p.append("pipeline.tlane", "examples", [{"id": str(i), "y": 1.0} for i in range(8, 12)])
p.run_lane("pipeline.trun", target="train").wait()
print(p.sql("pipeline.trun", "SELECT max(step) AS last FROM metrics").to_pylist())  # [{'last': 12}]
```

The second training run resumes from the `State` saved at step 8 and reads only the four appended examples. The stream consumer reads a root table with no computed columns: in this version, a generator that streams a table can hide that table's computed columns from SQL (see [known-issues.md](known-issues.md)).

Code: examples/basics/shapes.py, examples/basics/train.py
