-- Only reclaim a bounded, closed component of withdrawn outputs: the tables
-- in `roots`, which the caller proved unused. A dangling edge, any other table,
-- or an unfinished traversal keeps it.
WITH RECURSIVE requested(id) AS (
    SELECT id COLLATE "C" FROM unnest($1::text[]) AS src(id)
), roots(id) AS (
    SELECT id COLLATE "C" FROM unnest($2::text[]) AS src(id)
), descriptors(blob) AS MATERIALIZED (
    SELECT DISTINCT substr(id,1,64) FROM links
    WHERE $3::text IS NOT NULL AND length(id)=129 AND substr(id,1,64)>$3::text
        AND substr(id,66) IN (SELECT id FROM requested)
    ORDER BY 1 LIMIT 2048
), parents(id) AS (
    -- Sharing a blob across blocks of this output is safe only when
    -- every parent column independently closes on the selected tables.
    SELECT DISTINCT substr(edge.id,66)
    FROM descriptors d CROSS JOIN links edge
    WHERE edge.id >= (d.blob || ':') AND edge.id < (d.blob || ';')
    LIMIT 512
), candidates(id) AS (
    SELECT id FROM requested UNION SELECT id FROM parents
), walk(artifact, key) AS (
    SELECT id, id FROM candidates
    UNION
    SELECT a.artifact, substr(edge.id, length(a.key)+2)
    FROM walk a CROSS JOIN links edge
    WHERE a.key NOT IN (SELECT id FROM roots) AND NOT EXISTS (SELECT 1 FROM tables WHERE id=a.key)
        AND edge.id >= (a.key || ':') AND edge.id < (a.key || ';')
), reach AS MATERIALIZED (SELECT * FROM walk LIMIT 8193
), eligible AS MATERIALIZED (
SELECT DISTINCT artifact FROM reach WHERE key IN (SELECT id FROM roots)
AND (SELECT count(*) FROM reach)<=8192
AND artifact NOT IN (
    SELECT artifact FROM reach WHERE key NOT IN (SELECT id FROM roots) AND (
        EXISTS (SELECT 1 FROM tables WHERE id=key)
        OR (NOT EXISTS (SELECT 1 FROM links WHERE id>=(key || ':') AND id<(key || ';'))
            AND NOT (EXISTS (SELECT 1 FROM authority WHERE id='prefix/'||key)
                AND EXISTS (SELECT 1 FROM pages WHERE id=key)
                AND NOT EXISTS (SELECT 1 FROM tables WHERE id NOT IN (SELECT id FROM roots) AND convert_from(body,'UTF8')::json->>'blocks'=key)))
    )
)
-- Only fenced owners or abandoned relocation receipts leave uncertain reservations.
-- None can publish an artifact or acquire its dependencies.
AND NOT EXISTS (SELECT 1 FROM uploads WHERE id NOT LIKE 'uncertain/%')
)
SELECT artifact, 0 FROM eligible WHERE artifact IN (SELECT id FROM requested)
UNION ALL
SELECT blob, 0 FROM descriptors WHERE
    NOT EXISTS (
        SELECT 1 FROM links WHERE id>=(blob || ':') AND id<(blob || ';')
            AND substr(id,66) NOT IN (SELECT artifact FROM eligible)
    )
UNION ALL
-- Resume after the last inspected descriptor, even if none was eligible.
SELECT max(blob), 1 FROM descriptors HAVING count(*)=2048
UNION ALL
-- The other tables that share these columns. The bound of the walk limits them.
SELECT DISTINCT key, 2 FROM reach
    WHERE key NOT IN (SELECT id FROM roots) AND EXISTS (SELECT 1 FROM tables WHERE id=key)
