# Run a pipeline on new data

Mutable root sources are declared in `.tlane` and bound via `from_store("name")` in `.tvar`.
Append, upsert, or delete rows through the `.tlane`-scoped SDK or CLI, then re-run:

```python
from pathlib import Path

import fieldgraph as fg

p = fg.project("<name>", store="<store>")
p.append("pipeline.trun", "clips", [{"id": "main", "audio": Path("<file>")}])
job = p.run_lane("pipeline.trun", target="clips").wait()
print(job.status, p.sql("pipeline.trun", "SELECT text FROM clips WHERE _id = 'main'").to_pylist())
```

- `p.append`, `p.upsert`, `p.delete`, and `p.replace` validate the target and schema strictly
  against `.tlane` and refuse derived or read-only (`from_parquet`/`from_jsonl`) sources.
- Existing unchanged groups skip in O(1) via `supergroup_done`; only newly appended or updated
  rows compute.
- Multi-source unions are declared in `.tlane` with `from [...clips, ...more_clips]`.
- To remove unused containers after editing `.tlane`, run `fg store gc` (2-phase fenced GC).
