# Graph: `fg graph`

This page covers how `fg graph` and `p.diagram` describe a project's pipeline as JSON:
where the definitions come from, what each box and edge holds, and how runs are shown.
The metrics viewer draws it (its graph view calls the coordinator's `graph` call and
`progress` for live counters), as does `fg ui`; nothing prints a text drawing. The
definitions are in [design.md](../design.md) §2, §3.1 and §3.6; the code is in
`crates/graph` (`diagram.rs`) and `crates/coordinator` (`diagram.rs`).

## Usage

```sh
fg graph [--store DIR | --cluster URL] [--project NAME] [JOB_ID] [--rows N]
```

- `--store`, `--cluster` and `--project` default to `FG_STORE`, `FG_CLUSTER` and
  `FG_PROJECT`, the variables `fg sql` reads. With `--cluster`, the coordinator's `graph`
  call gives it (`FG_CA` and `FG_TOKEN` as for `fg sql`).
- Without `JOB_ID`: everything the project defines: the definitions of every job, and the
  editable tables and `store=False` views defined with no job since (a view with an edge
  from each table it names). A later job's definition of a table replaces an earlier one,
  with the edges into it. An op a later job replaced keeps its box, noted `replaced`. A
  column whose recipe was removed (`del t["c"]`) and a dropped table are left out. An
  empty project gives empty lists.
- Each box with `counters` then has `run`: the latest job whose counters name its op or
  view, as `{job, status, progress}` (`progress`: `rows_in`, `done`, `cached`, `failed`
  in that job), or `null` when no job ran it, e.g. an op defined in a job that read its
  column as stored. A running job's `progress` is as of its last commit; the `progress`
  call gives live counters.
- With `JOB_ID`: the definitions that job was submitted with, its `status`, `error` and
  per-op counters (`ops`).
- `--rows N` (default 2): the first N rows of each stored table, read as committed.
- `p.diagram(*targets)` returns, as a dict, the graph of the nodes `p.run(*targets)` would
  run, without a job: the client builds the same `GraphSpec` and the node runtime of test
  mode, or the coordinator's `draw` call, describes it with the same code. Nothing runs:
  no job, worker or model load. It has no `run`, `status`, `error` or `ops`.
- The JSON:
  - `boxes`: `key`, `kind` (`table` or `op`), `title`, `notes`, `columns`, the sample
    `rows`, `counters` (the op or view whose counters the box shows) and, without
    `JOB_ID`, `run`;
  - `edges`: `from`, `to`, `label`;
  - `groups`: one per `@fg.graph` call: `id` (the call's node, so two calls of one graph
    differ), its qualified `name`, the `parent` call's `id`, and the `members`' box keys.
    Without `JOB_ID`, each `id` is prefixed with the job that defined it.

## Where the definitions come from

- Defining nodes sends nothing (§3.9). `p.diagram` sends its `GraphSpec` to be described
  and nothing records it. `p.run` sends the `GraphSpec` of everything its
  targets reach, and the coordinator stores it in the catalog table `job_graphs` next to
  the job. A stored node no job has reached is not in the graph; an editable table and a
  `store=False` view reach the catalog when defined, so they are.
- While a job runs, the coordinator stores its per-op counters in the same row at each
  commit that changed them, and the final ones when the job ends.
- Boxes are keyed by table and op names, never by node ids: node ids differ between
  client processes. The same definitions give the same JSON.

## What a box holds

**Box titles** are `<kind> `name``:

| Kind | Node |
| --- | --- |
| `editable table` | `p.table` with rows or `None` |
| `table` | a 1→N op's output, `t.of(T)`, a table the project did not define, a system table |
| `streaming call` | an N→M or source call's yields |
| `view` | a view; its markers say `row-local` (it streams) or `set-based` (it waits for complete inputs), and `not stored` when it is computed when read (`store=False`) |
| `op` | a call: a computed column, or the call writing a yields table |
| `value` | an N→1 or value call |
| `external parquet`, `external delta`, `external iceberg` | an external snapshot a view reads |

- **Markers** are the first note, when there are any. A view's are `row-local` or
  `set-based` and `not stored`. An op's are `not stored` (no output of it is named),
  `by=<key>`, `count=<n>` (the worker's processes, or DDP ranks), and
  `@graph <name>` (`@graph <outer> › <inner>` for nested graphs; a graph defined inside
  a function shows its own name, not `f.<locals>.g`).
- **Op boxes.** One box per call, even when two calls of the same op write different
  tables. Its notes after the markers are:
  - the call with all its arguments, as in `score_asr(task, generated)`;
  - the shape and the worker: `1→1 (return) · on <worker>`;
  - where the output goes: `→ samples.asr` (a column), `→ parts` (a yields table) or
    `→ value`;
  - with `--rows`, the first rows of the column it computes (in `rows`), when it has any.

  Shapes use the API's terms: `1→1 (return)`, `1→N (yield)`, `N→M (yield)`,
  `N→1 (return)`, `0→N (yield)` (a source) and `0→1 (return)` (a value call). `+ stream in`
  marks a per-row op reading a stream, and `+ .result` a call whose return value is read.
- **Table.** A table box has its own columns (`columns`) and first rows (`rows`). The
  columns its ops compute are in the op boxes. The order is: the first two user columns;
  the arrays, tensors and blobs among the others; the remaining user columns, in
  definition order; `_id`. `_pos`, `_parent`, `_job`, `_call`, `_cursor` and the `type`
  column of a yields table are left out.
- **Cells** are text: arrays and tensors show their dtype and shape (`f32[2×4]`), blobs
  `blob:<first 8 hex>`, structs as Arrow prints them (`{total: 12.0, items: 2}`).
- **Edges** are dependencies:
  - A call reading a computed column has an edge from the op box that computes it.
  - A call reading only the table's own columns, or its rows or a stream of them, has an
    edge from the table. A call that reads a computed column of a table has no edge
    from that table: the row comes with the column.
  - A call writing a yields table has an edge into that table.
  - A view has an edge from each op box whose column its SQL names (`*` names every
    column). An input table none of whose computed columns the SQL names has its edge
    from the table box.
  - An edge closing a feedback loop (§3.10) is labelled `loop`.
- **Edge labels.** Only these edges carry labels: `t.of(T)` (`.of(T)`), a Value argument
  (`value in (param=)`), an `init=` Value (`value in (init param=)`), and a loop.
- **`fg.edges`** has one row per input of each table and value box: the inputs as
  `p.run` wires them, not the graph's edges. A computed column's row has the table as
  both `upstream` and `downstream`, and `label` holds the op box's shape, call and
  worker.
