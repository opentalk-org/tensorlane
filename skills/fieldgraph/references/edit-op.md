# Change what an op computes

Edit the Python op function in place and re-run the `.tlane`/`.trun` pipeline. Fieldgraph
computes a new `fn_hash` from the normalized AST of reached functions + package versions,
recomputes only affected edges, and keeps previous edges so reverting the edit is an O(1)
cache hit.

1. Find the op's code: `SELECT name, reaches[1] AS defined_by FROM fg.ops WHERE current`.
2. Edit the function in its `.py` file and run the `.tlane`/`.trun` pipeline:

```python
import fieldgraph as fg

p = fg.project("<name>", store="<store>")
job = p.run_lane("pipeline.trun", target="clips").wait()
print(job.status)
```

3. Compare with an earlier run using `FOR VERSION AS OF`:

```sql
SELECT cur._id, cur.text, old.text AS before
FROM clips cur
JOIN (SELECT _id, text FROM clips FOR VERSION AS OF '<earlier_job>') old
  ON cur._id = old._id
LIMIT 20
```

- `p.sql(lane, query)` and `p.get(lane, ref)` resolve names strictly from `.tlane`/`.trun`.
- Renaming any table or column in `.tlane` causes 0 recomputation and 0 data copy.
- Try an edit on a few rows first: `p.run_lane("pipeline.trun", target="clips", limit=20)`.
- Use `keep=["transcribe"]` to keep cached outputs for existing groups via `fn_keep` (`canon_fn`),
  and `refresh=["transcribe"]` or `p.gc("cache:transcribe")` to force recomputation.
