# Queries over the project

These queries read the system tables (`fg.<name>`) via `fg sql`. Earlier versions stay in
the catalog: ask for them as counts, never as rows.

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

Recent jobs (including context-free `name` and `description`):

```sql
SELECT id, name, description, status, submitted, git_commit, targets FROM fg.jobs ORDER BY submitted DESC LIMIT 10
```

The source a job ran, uncommitted edits included (`p.get(None, bundle)` returns its tar path), and its pruned `.tlane`/`.trun`/`.tvar` snapshot:

```sql
SELECT name, description, bundle, git_commit, git_dirty_hash, client_host, tlane, trun, tvar FROM fg.jobs WHERE id = '<job>'
```

- `reaches[1]` is `module.qualname=hash` of the op's function or class; the rest of
  `reaches` lists every project function it calls.
- `t FOR VERSION AS OF '<job>'` reads table `t` as that job left it.
  `SELECT version, job, committed, rows FROM fg.versions WHERE table_name = 't' ORDER BY
  version DESC LIMIT 20` lists its versions and the jobs that wrote them.
- Retention (hourly, or `FG_RETENTION=0 fg store gc` now) removes old versions and the history
  of the jobs nothing kept needs (`fg.jobs`, `fg.calls`, `fg.logs`, `fg.errors`).
  `p.job(id).pin()` keeps a job and its history.
- To remove one thing now:
  - `p.gc("cache:<op>")`: invalidate the op's `supergroup_done` cache; its next run computes again.
  - `fg store gc NAME`: sweep unreferenced containers older than retention (respecting pinned runs and active leases).
  - `fg secret rm NAME`, `fg project rm P` (refused while a job of P runs).
  - On a cluster, the owner runs `fg token revoke ID` and `fg store unset ORG`.
- A query without `ORDER BY` returns rows in any order; `ORDER BY _pos` gives table order.
- `fg explain <manifest>.trun::<target>` shows what a target depends on and why it will
  recompute, without running it; `fg job graph [JOB]` prints what a job ran as JSON (`fg.edges`).

On a cluster, SQL also reads the other projects of your organization as `project.table`,
and a table another organization shared with yours as `org.project.table`. Both are
read-only:

```text
SELECT _id, x FROM raw.clips
SELECT _id, x FROM acme.speech.clips
```

- To keep a copy, declare a stored SQL view in your `.tlane` file:
  ``let clips $= sql`SELECT _id, x FROM acme.speech.clips` ``. Its job records the version
  it read in `fg.jobs.inputs`.
- `fg.tables` shows each table's `project`, `org` and `shared` (the organizations it is
  shared with; `public` is every one).
- `fg share speech.clips --to lab` (with `FG_CLUSTER`, `FG_CA` and your organization's
  `FG_TOKEN`) lets organization `lab` read `clips` of your project `speech`; `--revoke`
  takes it back.
- `is not shared with organization` means no share, or no such project or table: the
  answer is the same for all three.
- Test mode holds one project: `project.table` fails there.
