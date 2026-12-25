-- Prefix seeks follow immutable child:parent edges through missing trees.
-- Refuse uncertain closures when the reverse walk reaches its bound.
WITH RECURSIVE walk(key) AS (
    SELECT $1::text COLLATE "C" WHERE $2::text IS NOT NULL OR EXISTS (SELECT 1 FROM pins)
    UNION
    SELECT substr(edge.id, length(a.key) + 2)
    FROM walk a CROSS JOIN links edge
    WHERE edge.id >= (a.key || ':') AND edge.id < (a.key || ';')
), ancestors AS MATERIALIZED (SELECT * FROM walk LIMIT 8193
), policy(doc) AS (
    SELECT COALESCE((SELECT convert_from(body,'UTF8')::json FROM authority WHERE id='gc-policy'),'{}')
)
SELECT (SELECT count(*) FROM ancestors)>8192 OR EXISTS (SELECT 1 FROM ancestors JOIN pins ON id=key)
OR ($2::text IS NOT NULL AND EXISTS (
    SELECT 1 FROM branches b CROSS JOIN policy p
    JOIN commits c ON c.id=convert_from(b.body,'UTF8')::json->>'commit'
    JOIN ancestors a ON a.key=convert_from(c.body,'UTF8')::json->>'nodes'
    WHERE b.id LIKE 'failed/%'
        OR b.id IN (SELECT json_array_elements_text(p.doc->'protect_branches'))
        OR (b.id<>$2::text AND (b.id='main' OR b.id LIKE 'v%' OR (p.doc->>'keep_branch_tips')::numeric IS NULL))
        OR (convert_from(b.body,'UTF8')::json->>'updated_at')::numeric > floor(extract(epoch FROM now()))-(p.doc->>'keep_branch_tips')::numeric
))
OR ($2::text IS NOT NULL AND EXISTS (
    SELECT 1 FROM policy p CROSS JOIN commits c
    JOIN ancestors a ON a.key=convert_from(c.body,'UTF8')::json->>'nodes'
    WHERE (p.doc->>'keep_history')::numeric>0
        AND (convert_from(c.body,'UTF8')::json#>>'{header,created_at}')::numeric > floor(extract(epoch FROM now()))-(p.doc->>'keep_history')::numeric
))
