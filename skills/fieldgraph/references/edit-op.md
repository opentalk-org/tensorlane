# Change what an op computes

A transcript column counts characters and should count words. The agent edits the
function under the same name and defines the column again. Fieldgraph gives the op a new
key, recomputes that column and the steps downstream listed with it, and keeps the old
results: reverting the edit later is a cache hit. A run that reads the column unlisted fails
before it starts while the column holds the old code's cells, and names the run to make.

1. Find the op's code: `SELECT name, reaches[1] AS defined_by FROM fg.ops WHERE current`.
   `defined_by` is `module.qualname=hash`. Edit that function in its file.
2. Define the column with the edited function and run it:

```python
from pathlib import Path

import fieldgraph as fg


def describe_text(path: Path) -> str:
    """The number of words in a file."""
    return f"{len(path.read_text().split())} words"


p = fg.project("<name>", store="<store>")
clips = p.table("clips")
clips["text"] = fg.op(describe_text)(clips.audio)  # the same op name: its next version
job = p.run(clips.text).wait()
print(job.status)
```

3. Compare with the result before the edit, read at the job that wrote it (`fg.jobs`):

```sql
SELECT cur._id, cur.text, old.text AS before FROM clips cur JOIN (SELECT _id, text FROM clips FOR VERSION AS OF '<earlier_job>') old ON cur._id = old._id LIMIT 20
```

- `p.sql` reads each column under the recipe its own script defines. A session that still
  holds the old definition reads NULL for the edited column; open the project again.
- Keep the op's name. A new name makes a second op, and both look current to the next
  agent.
- Try an edit on a few rows first: `p.run(clips.text, limit=20)`. The full
  `p.run(clips.text)` after it takes those 20 cells from the cache.
- Changes that cannot change results keep the cache: batch size, workers, placement,
  unrelated code and packages.
- An edit that keeps results but changes the op's code (a faster `transcribe`) recomputes
  every row unless the run says so: `p.run(clips.text, keep=[transcribe])`, with
  `transcribe = fg.op(...)` the op of the edited function. Its rows stay cached, in this
  run and later ones, until the next edit; `fg.ops.keeps` records it. It is a claim, not a
  check: compare a `limit=20` run on new rows with the stored output first. Per-row ops only.
- An edit that changes only some rows' results (a fix for Polish rows): recompute just
  those, with the cells that read them, and keep the rest:
  `pl = p.view("pl", "SELECT _id FROM clips WHERE lang = 'pl'", store=False)`, then
  `p.run(clips, keep=[transcribe], refresh={transcribe: pl})`. Without `keep=` the other
  rows recompute under the new code as usual. Per-row ops only; others refresh whole.
- Remove what is abandoned: `del clips["text"]` removes a column's recipe and
  `p.drop("name")` a table or view. Old versions stay readable until retention.
