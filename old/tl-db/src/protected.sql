-- Prefix seeks follow immutable child:parent edges through missing trees.
-- Refuse uncertain closures when the reverse walk reaches its bound.
WITH RECURSIVE ancestors(key) AS (
    SELECT ?1 WHERE ?2 IS NOT NULL OR EXISTS (SELECT 1 FROM pins)
    UNION
    SELECT substr(edge.id, length(a.key) + 2)
    FROM ancestors a CROSS JOIN links edge
    WHERE edge.id >= (a.key || ':') AND edge.id < (a.key || ';')
    LIMIT 8193
), policy(doc) AS (
    SELECT COALESCE((SELECT CAST(body AS TEXT) FROM authority WHERE id='gc-policy'),'{}')
)
SELECT (SELECT count(*) FROM ancestors)>8192 OR EXISTS (SELECT 1 FROM ancestors JOIN pins ON id=key)
OR (?2 IS NOT NULL AND EXISTS (
    SELECT 1 FROM branches b CROSS JOIN policy p
    JOIN commits c ON c.id=json_extract(CAST(b.body AS TEXT),'$.commit')
    JOIN ancestors a ON a.key=json_extract(CAST(c.body AS TEXT),'$.nodes')
    WHERE b.id GLOB 'failed/*'
        OR b.id IN (SELECT value FROM json_each(p.doc,'$.protect_branches'))
        OR (b.id<>?2 AND (b.id='main' OR b.id GLOB 'v*' OR json_extract(p.doc,'$.keep_branch_tips') IS NULL))
        OR json_extract(CAST(b.body AS TEXT),'$.updated_at') > unixepoch()-json_extract(p.doc,'$.keep_branch_tips')
))
OR (?2 IS NOT NULL AND EXISTS (
    SELECT 1 FROM policy p CROSS JOIN commits c
    JOIN ancestors a ON a.key=json_extract(CAST(c.body AS TEXT),'$.nodes')
    WHERE json_extract(p.doc,'$.keep_history')>0
        AND json_extract(CAST(c.body AS TEXT),'$.header.created_at') > unixepoch()-json_extract(p.doc,'$.keep_history')
))
