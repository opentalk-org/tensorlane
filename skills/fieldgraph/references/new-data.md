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
- Rows computed before are cache hits. `fg.calls.rows_cached` counts them.
- `p.run(clips)` runs every column of the table, each by its stored recipe.
- To run a whole chain, list its last output: `p.run(p.table("scores").mos)` computes
  every listed column's inputs that are missing.
- `the code of op '…' changed since job` means the function was edited since the column
  was defined. Define the column in the script as in [edit-op.md](edit-op.md).
