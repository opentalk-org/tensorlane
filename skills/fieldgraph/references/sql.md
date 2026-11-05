# Queries over the project

These queries read the system tables (`fg.<name>`; the columns are listed at the end of
`fieldgraph/__init__.pyi`). Earlier versions stay in the catalog: ask for them as counts,
never as rows.

The current ops, with their docs, arguments and the code defining them:

```sql
SELECT name, doc, args, reaches[1] AS defined_by, defined_in_job FROM fg.ops WHERE current ORDER BY name LIMIT 50
```

Versions per op name:

```sql
SELECT name, count(*) AS versions, bool_or(current) AS current FROM fg.ops GROUP BY name ORDER BY versions DESC LIMIT 20
```

One table's columns, with their types, ops and the ops' docstrings:

```sql
SELECT c.name AS name, c.type AS type, c.op AS op, c.doc AS doc FROM (SELECT unnest(columns) AS c FROM fg.tables WHERE name = '<table>')
```

Recent jobs:

```sql
SELECT id, status, submitted, git_commit, targets FROM fg.jobs ORDER BY submitted DESC LIMIT 10
```

The source a job ran, uncommitted edits included (`p.get(bundle)` returns its tar path):

```sql
SELECT bundle, git_commit, git_dirty_hash, client_host FROM fg.jobs WHERE id = '<job>'
```

- `reaches[1]` is `module.qualname=hash` of the op's function or class; the rest of
  `reaches` lists every project function it calls.
- `t FOR VERSION AS OF '<job>'` reads table `t` as that job left it.
- `fg diagram` draws the current tables, views and ops as boxes; `fg diagram --json`
  prints the same as JSON.
