# Fieldgraph

A streaming dataflow and ML pipeline framework: ordered, versioned tables; Python and SQL
nodes that turn tables into tables; a per-cell cache; SQL over everything.

Status: partly implemented. Test mode and a local cluster run most of the design; scale-out
is measured on up to 4 simulated machines on one host, never at 10–100 machines. What works
and what does not is in [docs/design.md](docs/design.md), the Status paragraph at its top.

## Try it

```sh
uv sync --project python    # the first build compiles the Rust core (about 15 min)
```

```python
import tempfile
from typing import Iterator

import fieldgraph as fg


def word_count(text: str) -> int:  # return: 1→1, a column
    return len(text.split())


def words(text: str) -> Iterator[dict]:  # yield: 1→N, new rows (_id = parent _id + index)
    for w in text.split():
        yield {"word": w}


p = fg.project("try", store=tempfile.mkdtemp())  # test mode: one process, a local store
docs = p.table("docs", [{"id": "a", "text": "ala ma kota"}, {"id": "b", "text": "kot ma ale"}])
docs["n"] = fg.op(word_count)(docs.text)
w = p.table("words", fg.op(words)(docs.text))
print(p.run(docs.n, w).wait().status)  # a second run is all cache hits
print(p.sql("SELECT word, count(*) AS c FROM words GROUP BY word ORDER BY c DESC, word").to_pylist())
print(p.sql("SELECT * FROM fg.errors").to_pylist())  # why a failed job failed
```

Run it with `uv run --project python python try.py`. The tour checks every feature that runs
on one machine: `uv run --project python python examples/tour/tour.py test`.

- [docs/](docs/README.md): design, architecture, API.
- [examples/minimal.py](examples/minimal.py): a minimal program.
- [examples/tour/](examples/tour/tour.py): a shop's graph with no heavy compute (editable tables, every op shape, views, a stage, Values, a trainer, errors, edits, time travel), then a section per feature: blobs, arrays, external Parquet/Delta/Iceberg, streaming, loops, system tables, the CLI, `fg graph`, and on a cluster uv envs, host policies and a client-owned store. It asserts each result: `python examples/tour/tour.py test` or `... cluster`.
- [examples/speech/](examples/speech/README.md): the full speech pipeline, async RL, and the speech library.
- [AGENTS.md](AGENTS.md): repository layout and rules for working in it.

## `fg graph`

`fg graph` prints a project's graph as JSON ([docs/features/graph.md](docs/features/graph.md)):
a box per table, view and call, an edge per dependency, and each op's latest run, or
`null` for one that never ran. The metrics viewer draws it, with live counters for
running jobs.
