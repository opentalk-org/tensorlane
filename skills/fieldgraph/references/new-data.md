# Run a stored column on new data

A user says "transcribe main.mp3". The project has a `clips` table whose `text` column an
op computes. The agent appends the file and runs `clips.text`. It never opens the
pipeline's code: the client loads the op from the job that defined the column.

1. Find the table and column with the orient query in `SKILL.md`. `fg.tables.columns`
   gives each column's op, and the table's other columns are the fields a new row needs.
2. Run this script, with the table, column, row fields and file filled in:

```python
from pathlib import Path

import fieldgraph as fg

p = fg.project("<name>", store="<store>")
clips = p.table("clips")  # reopens the table as the project defines it
clips.append([{"id": "main", "audio": Path("<file>")}])  # a Path uploads the file
job = p.run(clips.text).wait()
print(job.status, p.sql("SELECT text FROM clips WHERE _id = 'main'").to_pylist())
```

- `id` becomes the row's `_id`. Appending an existing `id` again is an error; use
  `clips.update("main", audio=...)` to replace a row's fields.
- Rows computed before are cache hits. `fg.calls.rows_cached` counts them. Appending new
  rows processes only the new fragments across 1→1 columns, 1→N tables, and stored
  row-local filter/projection views (`SELECT ... FROM t WHERE ...`), without recomputing
  or replaying already-committed rows.
- `p.get(blob_hash)` fetches an uploaded `Path` blob (its hash column value) to a local
  file path on the client.
- `p.run(clips)` runs every column of the table, each by its stored recipe.
- To run a whole chain, list every step of it: `p.run(clips, scores)`. Steps upstream
  that are not listed are read as stored; new rows stop there.
- `changed since job … computed it` means the function was edited since the column
  was computed. Define the column in the script as in [edit-op.md](edit-op.md).

## Add a dataset to a table with writers

A table whose rows have `_source` takes rows from writers. A new dataset becomes one more
writer; the table's columns then compute for its rows too, by their stored recipes:

```python
from pathlib import Path

import fieldgraph as fg

p = fg.project("<name>", store="<store>")
more = p.table("more_clips", [{"id": "main", "audio": Path("<file>")}])
samples = p.table("samples", more)  # adds a writer; the others and the columns stay
job = p.run(samples).wait()
print(job.status, p.sql("SELECT _id, _source, text FROM samples ORDER BY _pos").to_pylist())
```

- A writer is named by the table it reads: here `more_clips`, so its rows have
  `_source = 'more_clips'` and `_id` `"more_clips:<its id>"`.
- An op over the dataset writes too, without a table of its own:
  `p.table("samples", fg.op(convert)(raw.audio))` names the writer `raw`.
- The new writer's rows come after the rows already there; existing rows keep their place.
- `p.table("samples", X)` again with an X that reads the same table replaces that writer.
  Writers other scripts added keep their rows as committed; to take rows appended to one
  of them since, add it again here: `p.table("samples", p.table("clips"))`.
- `p.drop("more_clips")` removes the table and its rows from `samples`.
- `SELECT _source, count(*) FROM samples GROUP BY _source` counts the rows of each writer.
