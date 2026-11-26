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
  worker and never hashed into cache keys.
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
