-- Every reason automatic collection keeps one cached output, as (kind, name)
-- rows: the closure and rules of protected.sql with an empty branch, under
-- the policy passed as ?2. An unfinished walk reports one uncertain row.
WITH RECURSIVE ancestors(key) AS (
    SELECT ?1
    UNION
    SELECT substr(edge.id, length(a.key) + 2)
    FROM ancestors a CROSS JOIN links edge
    WHERE edge.id >= (a.key || ':') AND edge.id < (a.key || ';')
    LIMIT 8193
), policy(doc) AS (
    SELECT ?2
)
SELECT 'uncertain', '' WHERE (SELECT count(*) FROM ancestors)>8192
UNION ALL
SELECT CASE WHEN id GLOB 'tag/*' THEN 'tag' ELSE 'pin' END, id FROM ancestors JOIN pins ON id=key
UNION ALL
SELECT DISTINCT CASE
        WHEN b.id GLOB 'failed/*' THEN 'failed'
        WHEN b.id IN (SELECT value FROM json_each(p.doc,'$.protect_branches')) THEN 'protected'
        WHEN b.id='main' OR b.id GLOB 'v*' OR json_extract(p.doc,'$.keep_branch_tips') IS NULL THEN 'branch'
        ELSE 'recent_tip' END, b.id
FROM branches b CROSS JOIN policy p
JOIN commits c ON c.id=json_extract(CAST(b.body AS TEXT),'$.commit')
JOIN ancestors a ON a.key=json_extract(CAST(c.body AS TEXT),'$.nodes')
WHERE b.id GLOB 'failed/*'
    OR b.id IN (SELECT value FROM json_each(p.doc,'$.protect_branches'))
    OR b.id='main' OR b.id GLOB 'v*' OR json_extract(p.doc,'$.keep_branch_tips') IS NULL
    OR json_extract(CAST(b.body AS TEXT),'$.updated_at') > unixepoch()-json_extract(p.doc,'$.keep_branch_tips')
UNION ALL
SELECT 'history', c.id FROM policy p CROSS JOIN commits c
JOIN ancestors a ON a.key=json_extract(CAST(c.body AS TEXT),'$.nodes')
WHERE json_extract(p.doc,'$.keep_history')>0
    AND json_extract(CAST(c.body AS TEXT),'$.header.created_at') > unixepoch()-json_extract(p.doc,'$.keep_history')
LIMIT 256
