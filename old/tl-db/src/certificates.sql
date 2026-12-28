-- The certificates that name a table as an output or as the base of an undo,
-- or name another execution as such a base. Reads every certificate once.
WITH said(name, id) AS (
    SELECT json_extract(CAST(body AS TEXT),'$.original'), id FROM completions
    UNION ALL
    SELECT json_extract(CAST(body AS TEXT),'$.original.content'), id FROM completions
    UNION ALL
    SELECT json_extract(p.value,'$.content'), c.id
    FROM completions c, json_each(CAST(c.body AS TEXT),'$.proof.ports') p
)
SELECT DISTINCT name, id FROM said WHERE name IN (SELECT value FROM json_each(?1)) LIMIT ?2
