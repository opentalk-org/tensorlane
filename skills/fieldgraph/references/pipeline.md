# Build a pipeline

Declare types, ops, root tables, derived columns, 1→N expansions, and SQL views in `.tlane`
(with runtime/worker placement in `.trun` and data sources in `.tvar`).

```tlane
from python("./ops.py") import words, shout

let docs $= {
    id: str
    text: str
}

let word_rows $= from words(docs.text) {
    loud $= shout(word_rows.word)
}

let long_words $= sql`SELECT _id, loud FROM word_rows WHERE length(loud) > 3`
```

Run and query from Python using the `.tlane`-scoped Thin Client SDK:

```python
import fieldgraph as fg

p = fg.project("<name>", store="<store>")
p.replace("pipeline.tlane", "docs", [{"id": "d1", "text": "hello big world"}])
job = p.run_lane("pipeline.tlane", target="long_words").wait()
print(job.status, p.sql("pipeline.tlane", "SELECT _id, loud FROM long_words ORDER BY _pos").to_pylist())
```

- Shapes come from Python signatures: `x -> y` is 1→1, `x -> Iterator[y]` is 1→N,
  `Iterable[x] -> Iterator[y]` is N→M, and `Iterable[x] -> y` is N→1 (`Value`).
- Prefer SQL views (`sql\`...\``) for filters, joins, and aggregates.
- Multi-writer unions use `from [...a, ...b]` in `.tlane`.
- Renaming any table or column in `.tlane` is instant (0 recomputation, 0 data copy).
- To reclaim unreferenced containers, run `fg store gc` or `p.gc()`.
