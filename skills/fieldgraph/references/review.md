# Let people correct outputs

Annotators fix wrong transcripts. Their corrections live in a typed seed/editable table
keyed by the clip's `_id`, and a SQL view puts each human correction ahead of the model's
output. Downstream ops read the view, so the next run uses the fixes while every previous
version stays readable and recorded in `fg.jobs.inputs`.

## 1. Typed corrections table + SQL overlay (`review.tlane`)

```tlane
import ./transcribe.tlane

type Fix {
    _id: str,
    text: str,
    by: str,
}

let final_text $= sql`
    SELECT
        c._id,
        coalesce(f.text, c.text) AS text
    FROM ${clips} c
    LEFT JOIN ${fixes} f ON c._id = f._id
`

let needs_review $= sql`
    SELECT _id, text, confidence
    FROM ${clips}
    WHERE confidence < 0.5
`
```

Seed or update corrections via a `.tvar` file (e.g., `fixes = from_jsonl("./annotations/fixes.jsonl")`)
or an external Parquet/table updated by your review UI, then run:

```sh
fg check pipeline.trun
fg run pipeline.trun::final_text
```

## Notes

- Because downstream ops read `final_text.text` instead of `clips.text`, editing a row in
  `fixes` invalidates and recomputes **only** the downstream cells for that `_id`.
- Which clips need human review is an ordinary SQL view (`needs_review` above).
- Fieldgraph does not bundle an annotation UI — any review tool writes rows keyed by `_id`
  into the `fixes` source.
- Read the exact text a historical job saw:

```sql
SELECT _id, text FROM final_text FOR VERSION AS OF '<job>' LIMIT 20
```
