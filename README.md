# Fieldgraph

A streaming dataflow and ML pipeline framework: ordered, versioned tables; Python and SQL
nodes that turn tables into tables; a per-cell cache; SQL over everything.

Status: partly implemented; test mode runs in one process. What works and what does not is in
[AGENTS.md](AGENTS.md) ("Status").

- [docs/](docs/README.md): design, architecture, API.
- [examples/minimal.py](examples/minimal.py): a minimal program.
- [examples/tour/](examples/tour/tour.py): a shop's graph with no heavy compute (editable tables, every op shape, views, a stage, Values, a trainer, errors, edits, time travel), then a section per feature: blobs, arrays, external Parquet/Delta/Iceberg, streaming, loops, system tables, the CLI, `fg diagram`, and on a cluster uv envs, host policies and a client-owned store. It asserts each result: `python examples/tour/tour.py test` or `... cluster`.
- [examples/speech/](examples/speech/README.md): the full speech pipeline, async RL, and the speech library.
- [AGENTS.md](AGENTS.md): repository layout and rules for working in it.

## `fg diagram`

`fg diagram` prints a project's pipeline as a box drawing: one box per table, view and
Value with its columns and first rows, and one edge per input labelled with its shape,
call and placement ([docs/features/graph.md](docs/features/graph.md)). The tour prints it after its first section;
these are the first 25 of its rows:

```text
┌────────────────────────────────┐         ┌────────────────────────────────┐         ┌────────────────────────────────┐
│ editable table `products`      │         │ editable table `orders`        │         │ editable table `reviews`       │
│ band = price_band(price)       │         │ discount = coupon(code)        │         │ words = word_count(~clean)     │
│   1→1 (return) · on default    │         │   1→1 (return) · on default    │         │   1→1 (return) · on default    │
│ id │ title  │ category │ +3    │         │ id   │ customer │ product │ +4 │         │ ~clean = clean(text)           │
│ p1 │ item 1 │ games    │       │         │ o000 │ c0       │ p1      │    │         │   1→1 (return) · on default    │
└────────────────┬───────────────┘         └────────────────┬───────────────┘         │ language = language(~clean, k… │
                 │                                          │                         │   1→1 (return) · on default    │
                 │                                          │                         │ id  │ product │ customer │ +5  │
                 │                                          │                         │ r00 │ p1      │ c0       │     │
                 │                                          │                         └───────┬────────┬───────┬───────┘
                 │                                          │                       ┌─────────┬────────┘       │
                 │                                          │                       │ 1→N (y… │                │
                 │                                          │                       │ senten… │                │
                 │                                          │                       │ on def… │                │
                 │                                          │                       │         │        ┌───────┘
                 │                                          │                       │         │        │ N→1 (return)
                 │                                          │                       │         │        │ vocabulary(re…
                 │                                          │                       │         │        │ on default
                 │                                          │                    ┌──┼─────────┘        │
                 │                                          │                    │  │                  │
                 │                                          │ N→M (yield)        │  │                  │
                 │                                          │ streaks(orders)    │  │                  │
                 │                                          │ on default         │  │                  │
                 │                                          └─────────────────┐  │  │                  │
```
