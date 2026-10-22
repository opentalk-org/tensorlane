# Fieldgraph

A streaming dataflow and ML pipeline framework: ordered, versioned tables; Python and SQL
nodes that turn tables into tables; a per-cell cache; SQL over everything.

Status: partly implemented; test mode runs in one process. What works and what does not is in
[AGENTS.md](AGENTS.md) ("Status").

- [docs/](docs/README.md): design, architecture, API.
- [examples/minimal.py](examples/minimal.py): a minimal program.
- [examples/shop.py](examples/shop.py): a larger graph with no heavy compute: editable tables, every op shape, views, a stage, Values, a trainer, errors, edits and time travel.
- [examples/speech/](examples/speech/README.md): the full speech pipeline, async RL, and the speech library.
- [AGENTS.md](AGENTS.md): repository layout and rules for working in it.
