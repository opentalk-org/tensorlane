# Build a pipeline

A team wants every document split into words, each word in capitals, and the long ones
listed. The agent writes ordinary functions; their signatures decide their shapes. Named
tables, columns and views are stored and cached, and the whole chain streams: a word is
shouted while later documents are still being split.

```python
import dataclasses
from collections.abc import Iterator

import fieldgraph as fg


@dataclasses.dataclass
class Word:
    word: str


def words(text: str) -> Iterator[Word]:
    """One row per word of a document."""
    for w in text.split():
        yield Word(w)


def shout(word: str) -> str:
    """The word in capitals."""
    return word.upper()


p = fg.project("<name>", store="<store>")
docs = p.table("docs", [{"id": "d1", "text": "hello big world"}], doc="Documents to split.")
ws = p.table("words", fg.op(words, key=None)(docs.text), doc="Each document's words.")
ws["loud"] = fg.op(shout)(ws.word)
long = p.view("long_words", "SELECT _id, loud FROM words WHERE length(loud) > 3", doc="Words over 3 letters.")
job = p.run(ws, long).wait()  # the table with its column `loud`, and the view
print(job.status)
```

- Shapes come from signatures: `x -> y` is 1→1 (a column), `x -> Iterator[y]` is 1→N (a
  table whose rows get `_parent`), `Iterable[x] -> Iterator[y]` is N→M and
  `Iterable[x] -> y` is N→1 (a `Value`).
- `p.run` computes only what it lists. A listed table is the whole dataset: its rows and
  every column on it. A listed column runs without the table's other columns. An unlisted
  table is read as last committed, so `p.run(ws.loud)` alone reads no words if `words`
  never ran. A run fails before it starts when a step it reads unlisted has other code in
  the script than the rows it holds; the error names the `p.run(...)` that fixes it.
- A yielded `id` field becomes the row's `_id`. With `key=None`, `_id` is the parent's
  `_id` plus an index.
- Give every table and view `doc=` and every op a docstring. `fg.tables` and `fg.ops` show
  them to the next agent.
- What is named is stored and cached; an unnamed op output is computed inside whoever
  reads it, in every job. Ops take no storage option. To keep a slow per-row result
  without adding a column to a table you must not change, name it as its own table:
  `asr = p.table("asr", fg.op(transcribe)(rec.audio))` holds the rows of `rec` with the
  result as `value`; each row's `_parent` is its `rec` row's `_id`. `p.run(asr)` computes it.
- Prefer a view (`p.view`, SQL) to an op for filters, joins and aggregates. Pass runtime
  parameters with `params={"k": v}` and `:k` placeholders in `p.view` and `p.sql`. Keep
  table and view names lowercase (unquoted SQL identifiers are lowercased by DataFusion).
- Stateful ops are classes with `__init__`, `__call__`, and optional `close()`. Bind
  init arguments (constants or upstream `Value`s) with `fg.op(Cls, init={"k": v})`.
- Pass credentials with `fg.secret("NAME")` (set via `fg secret set`): resolved on the
  worker and never hashed into cache keys. Use `fg.secret` **only** for credentials (API
  keys, auth tokens, passwords) — never serialize tables, proxy lists, or datasets into a
  secret or sync a table into a secret with a script. Keep data (including proxy pools) as
  ordinary Fieldgraph tables so SQL, lineage, and the pipeline graph stay visible and
  honest.
- Partition a streaming op per key with `fg.op(f, by="col")`. Store a specific table in
  another bucket/root with `p.table("t", ..., store="<uri>")`. For a long-lived
  bidirectional service (e.g. a live evaluator or agent), attach with `p.actor(...)` and
  collect pipelined calls via `future.result()`.
- An op that calls a service (a model server, an API) lets connection errors raise:
  Fieldgraph retries them (`retries=`, `timeout=`) and keeps them out of the cache.
  Return a value only for an input the op has really judged.
- GPUs and environments are placement: `p.worker("gpu", ops=[transcribe], gpu=1,
  env="envs/asr")`. They never change a result or a cache key.
- `fg.op(f, batch=fg.Batch(max_items=32))` gives a 1→1 op lists of inputs.

Rows from several ops go into one table: each `p.table("spoken", X)` adds a writer. Here
one request table feeds two models through filters nothing else reads, so only
`requests`, `spoken` and the ops' caches are stored:

```python
import fieldgraph as fg


def synth_fast(text: str) -> str:
    """A quick clip of the text."""
    return f"fast:{text}"


def synth_slow(text: str) -> str:
    """A careful clip of the text."""
    return f"slow:{text}"


p = fg.project("<name>", store="<store>")
p.table("requests", [{"id": "r1", "text": "hi", "model": "fast"}, {"id": "r2", "text": "bye", "model": "slow"}],
        doc="What to synthesize, and with which model.")
for model, synth in (("fast", synth_fast), ("slow", synth_slow)):
    asked = p.view(f"{model}_requests", f"SELECT _id, text FROM requests WHERE model = '{model}'", store=False)
    spoken = p.table("spoken", fg.op(synth)(asked.text), doc="One clip per request.")
job = p.run(spoken).wait()
print(job.status, p.sql("SELECT _source, text, value FROM spoken ORDER BY _pos").to_pylist())
```

- A writer is named by the table it reads (`fast_requests`); its rows have that `_source`
  and `_id` `"<writer>:<id>"`. The result is the column `value`.
- Running the script again with a changed writer replaces that writer's rows only.
  `p.drop("fast_requests")` removes the view and its rows from `spoken`.

A table nothing reads any more is dropped by name:

```python
import fieldgraph as fg

p = fg.project("<name>", store="<store>")
p.drop("long_words")
```

## Writing reusable, fast ops (without table sprawl)

### 1. Narrow inputs and isolated code (cache reuse)
- **Pass only the columns and fields the op actually uses** (`t.audio`, `t.meta.lang`, not
  the whole row `t` or a global `CONFIG` object). Every argument and `init` entry enters
  the cell key and is projected from Lance: passing extra fields both wastes I/O (including
  blob fetches) and invalidates the cache whenever unrelated config or columns change.
- **Keep op code small, pure and isolated.** Fieldgraph hashes every function an op reaches
  and the package versions it imports (`fg.ops.reaches`). Do not dump many ops into one
  shared `utils.py` that imports heavy libraries at top level — editing an unrelated helper
  or bumping an unrelated package will invalidate every op that reaches it. Give distinct
  heavy stacks separate `p.worker(..., env=...)` lockfiles.
- **Split expensive work from frequently-tweaked rules.** Put slow/GPU/network work in a
  reusable op (`transcribe`, `embed`, `rate`, `fetch`), and put thresholds, regexes,
  filtering and subset selection in `store=False` SQL views on top. Tweaking a filter or
  weight then costs milliseconds and recomputes zero cached cells.
- **Return typed dataclasses or flat primitives, never opaque JSON strings.** Typed outputs
  become columnar Arrow structs so SQL can filter/project individual fields without reading
  the rest, and downstream ops can depend on just one field (`t.asr.language`).

### 2. One canonical schema across sources (no 30-table sprawl)
- **Fan every source into one canonical table with one shared schema** (e.g. `recordings`,
  `clips`, `documents`) using multi-writer `p.table("recordings", adapter)` — never create
  separate per-source tables with incompatible schemas (`hf_music`, `hf_speech`,
  `yt_speech`, `r2_podcasts`). Convert each source with a thin `store=False` view or
  adapter op into the common columns (`audio`, `language`, `domain`, `text`, plus optional
  source-specific columns or a `meta` struct; missing columns across writers become `NULL`
  automatically). Fieldgraph records `_source` per writer, isolates each writer's rows on
  re-runs, and lets one downstream pipeline and SQL query work across every dataset.
- **Slice by domain, source or language with `store=False` views** (`WHERE domain = 'speech'`,
  `WHERE _source = 'hf_music'`) instead of duplicating tables or pipelines per subset.
- **Enrich in place with computed columns (`t["col"] = op(...)`)** instead of creating a
  new table for every 1→1 step. Lance merges only the new column onto `t`'s fragments with
  zero data duplication.
- **Default to `store=False` for views** that filter, rename, project, reshape queues, or
  join cheaply. Creating a stored view (`store=True`) makes a new Lance dataset on object
  storage, adds commit/listing overhead, and clutters `fg.tables`.
- **Store a view (`store=True`) only when** it materializes an expensive set-based query
  (`GROUP BY`, `DISTINCT`, `ORDER BY`) reused by multiple jobs, needs computed op columns
  attached to it (`v["col"] = ...`), or is a durable project output.
- **Fuse cheap sequential transforms.** Leave intermediate op calls unnamed (they fuse in
  memory with zero storage) or fold small cleanups into one op / one SQL expression. Never
  create a stored table just to tweak one column or filter.

### 2b. Design pipelined stages, not "python xyz.py" in one op
Avoid schema sprawl (30 per-source tables), **not** real execution boundaries. Putting an
entire bulk ingestion script (`list → download → unpack → ffmpeg → ThreadPoolExecutor`) inside
one coarse 1→N op (1 row = 1 whole dataset) defeats Fieldgraph: RX and TX never overlap, one
worker gets pinned to a 50 GB corpus, a failure near the end discards everything, RAM and
`/tmp` explode, and `keep=`/`refresh=` cannot be used.

Split bulk ingestion + compute into 3 pipelined stages so Fieldgraph owns fan-out, pipelining,
retries, and caching:

```text
┌─────────┐   1→N metadata    ┌────────┐   1→N bounded     ┌───────────┐   1→1 enriched   ┌───────────────┐
│ sources │ ────────────────▶ │ shards │ ────────────────▶ │ raw items │ ───────────────▶ │ canonical col │
└─────────┘  discover_shards  └────────┘    fetch_shard    └───────────┘   process_clip   └───────────────┘
             (~1 s, 0 blobs)              (~50–500 MB)                    (fg.Batch / keep=)
```

1. **`discover_shards` (1→N, metadata only, zero blobs, ~1 s/source):** `sources → shards`
   with 1 row per Parquet shard, archive file, URL, or fixed-size batch of ~50–500 items.
2. **`fetch_shard` (1→N, bounded unit ~50–500 MB / 100–1,000 rows, or 1→1 per file):**
   downloads/unpacks one shard into raw items/files. Small enough that `list(...)` stays
   low-RAM, `/tmp` stays `< 1 GB`, failures retry a single shard, and network RX overlaps with
   downstream CPU/TX.
3. **`process_clip` (1→1, `t["audio"] = op(...)` or canonical table writer):**
   transcodes/probes/embeds one clip (or `fg.Batch`), running across `p.worker(..., count=N)`
   while upstream workers keep fetching new shards. Supports `keep=[op]` and
   `refresh={op: slice}`.

**Anti-patterns to avoid:**
- ❌ **1 row = 1 whole 50 GB dataset** inside a single 1→N op.
- ❌ **Internal `ThreadPoolExecutor` / `ProcessPoolExecutor`** inside ops to compensate for
  coarse rows — let Fieldgraph schedule across shards + `p.worker(count=N)` or
  `async def` + `concurrency=`, so `fg.edges`, per-item retries, caching, and worker
  `memory=` limits stay accurate.
- ❌ **Mixing network download + heavy CPU/GPU transcode** in the same op — it prevents
  overlapping RX, CPU, and object-store TX across separate worker pools.

### 3. Throughput and execution efficiency
- **I/O-bound ops (HTTP, scraping, downloads):** write `async def` with `concurrency=32..128`
  and non-blocking I/O (`httpx`/`aiohttp`, `asyncio.create_subprocess_exec`). Never block
  an `async def` op with synchronous `requests` or `time.sleep`.
- **GPU and vectorized CPU ops:** make the op a class that loads the model once in
  `__init__`, and add `batch=fg.Batch(max_items=..., max_cost=..., cost=...)` so Python
  runs per batch, sorts variable-length items by cost (e.g. audio duration) to avoid
  padding waste, and auto-splits on OOM.
- **CPU-bound Python ops:** scale with `p.worker(..., count=N)` (set
  `OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1` on `fg node`) plus `batch=fg.Batch(...)` to
  amortize IPC/Python overhead.
- **Know 1→N buffering vs N→M streaming, and give stable `id`s.** Only N→M / source
  generator ops stream mid-call; a 1→N op collects every yield for a parent row into a
  `list` before encoding records, hashing blobs, or emitting anything downstream. Bound each
  1→N parent row's fan-out (tens–hundreds of MB / hundreds–a few thousand rows — never 50k
  files or 50 GB in one parent call), and give yielded rows deterministic `id`s so reruns
  preserve downstream caches.
- **Manage `Path` / `fg.File` temp-file lifecycles explicitly.** Returned `Path`s are read
  and hashed only *after* the call returns (after a 1→N op finishes yielding all rows for the
  parent). Never unlink returned paths inside the same call's `finally:`. For long-lived
  class ops, write each call's outputs into a per-call subdir and clean the *previous* call's
  output subdir at the start of the next `__call__` (and in `close()`), or return `bytes`
  for small payloads to avoid unbounded `/tmp` growth.
- **Never fetch blobs you don't read**, and set `disk_cache=True` only on tables/views whose
  blobs are actually re-read on the same machine (not blindly on write-once ingest tables on
  disk-constrained hosts).
- **Iterate cheaply (1→1 ops):** validate edits with `limit=20` (those 20 cells stay cached
  for the full run), use `keep=[op]` when speeding up an op without changing outputs, and use
  `refresh={op: slice_view}` with `keep=[op]` to recompute only an affected subset.
  `keep=[op]` and `refresh={op: slice}` apply to **1→1 ops only**.
