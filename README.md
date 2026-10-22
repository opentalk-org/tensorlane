# Fieldgraph

A streaming dataflow and ML pipeline framework: ordered, versioned tables; Python and SQL
nodes that turn tables into tables; a per-cell cache; SQL over everything.

Status: partly implemented; test mode runs in one process. What works and what does not is in
[AGENTS.md](AGENTS.md) ("Status").

- [docs/](docs/README.md): design, architecture, API.
- [examples/minimal.py](examples/minimal.py): a minimal program.
- [examples/tour/](examples/tour/tour.py): a shop's graph with no heavy compute (editable tables, every op shape, views, a stage, Values, a trainer, errors, edits, time travel), then a section per feature: blobs, arrays, streaming, loops, system tables, the CLI and `fg diagram`. It asserts each result: `python examples/tour/tour.py test` or `... cluster`.
- [examples/speech/](examples/speech/README.md): the full speech pipeline, async RL, and the speech library.
- [AGENTS.md](AGENTS.md): repository layout and rules for working in it.
