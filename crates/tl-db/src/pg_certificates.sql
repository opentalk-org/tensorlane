-- The certificates that name a table as an output or as the base of an undo,
-- or name another execution as such a base. Reads every certificate once.
WITH parsed(id, doc) AS (
    SELECT id, convert_from(body,'UTF8')::json FROM completions
), said(name, id) AS (
    SELECT doc->>'original', id FROM parsed
    UNION ALL
    SELECT doc#>>'{original,content}', id FROM parsed
    UNION ALL
    SELECT p.value->>'content', c.id FROM parsed c, json_each(c.doc#>'{proof,ports}') p
)
SELECT DISTINCT name, id FROM said WHERE name = ANY($1::text[]) LIMIT $2
