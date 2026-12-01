# Let people correct outputs

Annotators fix wrong transcripts. Their corrections go in an editable table keyed by the
clip's `_id`, and a view puts a correction before the op's output. Downstream ops read the
view, so the next run uses the fixes, and every version stays readable: the run's
`fg.jobs.inputs` say which corrections it trained on.

```python
import fieldgraph as fg

p = fg.project("<name>", store="<store>")
fixes = p.table("fixes", doc="Transcripts a person corrected; _id is the clip's.")
fixes.append([{"id": "main", "text": "nine words", "by": "annotator-1"}])
fixes.update("main", text="two words")
final = p.view(
    "final_text",
    "SELECT c._id, coalesce(f.text, c.text) AS text FROM clips c LEFT JOIN fixes f ON c._id = f._id",
    doc="Each clip's text, a person's correction first.",
)
job = p.run(final).wait()
print(job.status)
```

- `append`, `update` and `delete` work on tables `p.table` made from rows or `None`.
- While people correct, `p.run(final, follow=True)` keeps `final_text` up to date: each
  fix commits a new version of the view, and nodes reading it in the same job get only
  the rows that changed. `job.cancel()` stops it.
- A review UI writes to `fixes` with the same calls. Fieldgraph has no annotation UI.
- Which clips need review is a view too, e.g. `WHERE confidence < 0.5`.
- Read what a job saw:

```sql
SELECT _id, text FROM final_text FOR VERSION AS OF '<job>' LIMIT 20
```
