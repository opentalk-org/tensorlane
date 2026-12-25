-- Every reason automatic collection keeps one cached output, as (kind, name)
-- rows: the closure and rules of pg_protected.sql with an empty branch, under
-- the policy passed as $2. An unfinished walk reports one uncertain row.
WITH RECURSIVE walk(key) AS (
    SELECT $1::text COLLATE "C"
    UNION
    SELECT substr(edge.id, length(a.key) + 2)
    FROM walk a CROSS JOIN links edge
    WHERE edge.id >= (a.key || ':') AND edge.id < (a.key || ';')
), ancestors AS MATERIALIZED (SELECT * FROM walk LIMIT 8193
), policy(doc) AS (
    SELECT $2::text::json
)
SELECT 'uncertain'::text, ''::text WHERE (SELECT count(*) FROM ancestors)>8192
UNION ALL
SELECT CASE WHEN id LIKE 'tag/%' THEN 'tag' ELSE 'pin' END, id::text FROM ancestors JOIN pins ON id=key
UNION ALL
SELECT DISTINCT CASE
        WHEN b.id LIKE 'failed/%' THEN 'failed'
        WHEN b.id IN (SELECT json_array_elements_text(p.doc->'protect_branches')) THEN 'protected'
        WHEN b.id='main' OR b.id LIKE 'v%' OR (p.doc->>'keep_branch_tips')::numeric IS NULL THEN 'branch'
        ELSE 'recent_tip' END, b.id::text
FROM branches b CROSS JOIN policy p
JOIN commits c ON c.id=convert_from(b.body,'UTF8')::json->>'commit'
JOIN ancestors a ON a.key=convert_from(c.body,'UTF8')::json->>'nodes'
WHERE b.id LIKE 'failed/%'
    OR b.id IN (SELECT json_array_elements_text(p.doc->'protect_branches'))
    OR b.id='main' OR b.id LIKE 'v%' OR (p.doc->>'keep_branch_tips')::numeric IS NULL
    OR (convert_from(b.body,'UTF8')::json->>'updated_at')::numeric > floor(extract(epoch FROM now()))-(p.doc->>'keep_branch_tips')::numeric
UNION ALL
SELECT 'history', c.id::text FROM policy p CROSS JOIN commits c
JOIN ancestors a ON a.key=convert_from(c.body,'UTF8')::json->>'nodes'
WHERE (p.doc->>'keep_history')::numeric>0
    AND (convert_from(c.body,'UTF8')::json#>>'{header,created_at}')::numeric > floor(extract(epoch FROM now()))-(p.doc->>'keep_history')::numeric
LIMIT 256
