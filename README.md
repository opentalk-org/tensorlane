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
- [examples/tour/](examples/tour/tour.py): a shop's graph with no heavy compute (editable tables, every op shape, views, a stage, Values, a trainer, errors, edits, time travel), then a section per feature: blobs, arrays, external Parquet/Delta/Iceberg, streaming, loops, system tables, the CLI, `fg diagram`, and on a cluster uv envs, host policies and a client-owned store. It asserts each result: `python examples/tour/tour.py test` or `... cluster`.
- [examples/speech/](examples/speech/README.md): the full speech pipeline, async RL, and the speech library.
- [AGENTS.md](AGENTS.md): repository layout and rules for working in it.

## `fg diagram`

`fg diagram` prints a project's pipeline as a box drawing
([docs/features/graph.md](docs/features/graph.md)):
- one square box per table and view, with its columns and first rows;
- one round box per call, with its op, its arguments, its shape and worker, and the
  column or table it writes;
- one arrow per dependency, from the box computing what a call or view reads.

The tour prints it after its first section, one fence per connected part. These are the
first 25 rows of the first part:

```text
┌──────────────────────────────────────────────┐         ┌─────────────────────────────────────────────────────┐
│ editable table `products`                    │         │ editable table `reviews`                            │
│ id │ title  │ category │ price │ _id         │         │ id  │ product │ customer │ text       │ stars │ _id │
│ p1 │ item 1 │ games    │ 7.5   │ p1          │         │ r00 │ p1      │ c0       │ Great boo… │ 5     │ r00 │
└───────────────────────┬──────────────────────┘         └──────────────────────────┬──────────────────────────┘
                        │                                                           │
                        │              ┌────────────────────────────────────────┐   │
                        │              │ editable table `customers`             │   │
                        │              │ id │ name       │ country │ _id        │   │
                        │              │ c0 │ customer 0 │ PL      │ c0         │   │
                        │              └────────────────────┬───────────────────┘   │
                        │                                   │    ┌──────────────────┴──────────────────┐
        ┌───────────────┼───────────────────────────────────┘    │                                     │
        │               v                                        v                                     v
        │ ╭───────────────────────────╮            ╭───────────────────────────╮         ╭───────────────────────────╮
        │ │ op `price_band`           │            │ value `vocabulary`        │         │ op `clean`                │
        │ │ price_band(price)         │            │ store=False               │         │ store=False               │
        │ │ 1→1 (return) · on default │            │ vocabulary(reviews.text)  │         │ clean(text)               │
        │ │ → products.band           │            │ N→1 (return) · on default │         │ 1→1 (return) · on default │
        │ │ band   │ _id              │            │ → value                   │         │ → reviews.~clean          │
        │ │ budget │ p1               │            ╰─────────────┬─────────────╯         ╰─────────────┬─────────────╯
        │ ╰─────────────┬─────────────╯                          │                                     │
        │               │                         ┌──────────────┼─────┬─────────────────────────┬─────┘
        │               │                         │              └─────┼┐                        │
        │               └─────────┐               │                    ││                        │
```
