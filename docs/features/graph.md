# Graph: `fg diagram`

This page covers how `fg diagram` draws a project's pipeline: where the definitions come
from, what each box and edge shows, and how the layout is computed. The definitions
themselves are in [design.md](../design.md) §2, §3.1 and §3.6; the code is in
`features/graph` (`diagram.rs`, `layout.rs`) and `features/jobs` (`diagram.rs`).

## Usage

```sh
fg diagram [--store DIR | --cluster URL] [--project NAME] [JOB_ID] [--rows N]
```

- `--store`, `--cluster` and `--project` default to `FG_STORE`, `FG_CLUSTER` and
  `FG_PROJECT`, the variables `fg sql` reads. With `--cluster`, the coordinator draws the
  diagram (`FG_CA` and `FG_TOKEN` as for `fg sql`).
- Without `JOB_ID`: the definitions of every job of the project. A later job's definition
  of a table replaces an earlier one, with the edges into it. A column whose recipe was
  removed (`del t["c"]`) is not drawn.
- With `JOB_ID`: the definitions that job was submitted with, and the rows each op and
  view computed (`done`) and took from the cache (`cached`). A running job shows its
  counters only on a cluster; in test mode they are stored when the job ends.
- `--rows N` (default 2): the first N rows of each stored table, read as committed.
  Columns are always shown: `_id`, `_parent` when a sampled row has one, and the
  user columns; `_pos`, `_job`, `_call` and `_cursor` are left out.
- The output is a box drawing in a markdown ```` ```text ```` fence.

## Where the definitions come from

- Defining nodes sends nothing (§3.9). `p.run` sends the `GraphSpec` of everything its
  targets reach, and the coordinator stores it in the catalog table `job_graphs` next to
  the job. A node no job has reached is not in any diagram.
- At the end of a job, the coordinator stores its per-op counters in the same row.
- Boxes are keyed by table and op names, never by node ids: node ids differ between
  client processes. The same definitions give the same bytes.

## What is drawn

| Box | Title |
| --- | --- |
| Editable table (`p.table` with rows or `None`) | `editable table `t`` |
| Table named from an op output or `of` | `table `t`` |
| Unnamed op output | `streaming call `op``, `source `op``, `output of `op`` |
| View | `view `v``, with `SQL, row-local (streams)` or `SQL, set-based (waits)` |
| N→1 or value call | `value `op``, `value call `op`` |
| Input not defined by the project | `system table `fg.jobs``, `external `parquet.…`` |

- `store=False` is in the title of views and op outputs.
- A 1→1 column is a line in its table's box: `words = word_count(text)`, with its shape
  and placement when no edge carries them.
- Each edge into a node has its label: the shape (`1→N (yield)`, `N→M (Iterable in,
  yield)`, ...), the call with its arguments, and the placement: `on <worker> ×<count>`,
  `by=`, `store=False`, and with a job, `done N cached M`.
- Values reach their readers as edges labelled `param= (value)` or `init param=`.
- Nodes inside a `@fg.graph` carry the note `in @graph `name``.
- An edge that closes a feedback loop (§3.10) points up and is labelled `loop`.

## Layout

```
┌──────────────────────┐     ┌──────────────────────┐
│ layers               │────>│ order                │
│ longest path, ≤ 3    │     │ barycenter sweeps,   │
│ boxes and ≤ 120 cols │     │ fewest crossings     │
└──────────────────────┘     └──────────┬───────────┘
                                        v
┌──────────────────────┐     ┌──────────────────────┐
│ route                │<────│ place                │
│ one row per turning  │     │ centered on          │
│ edge, labels beside  │     │ neighbors, ≤ 120 cols│
└──────────────────────┘     └──────────────────────┘
```

- **Loops.** A depth-first search in box order finds the edges that close cycles; they
  are laid out reversed and drawn with the arrowhead at the top.
- **Layers.** A box goes one layer below its lowest predecessor, or further down when that
  layer already holds 3 boxes or the box would not fit in 120 columns. An edge spanning
  several layers passes each one as a 1-column dummy node.
- **Order.** Eight barycenter sweeps, alternating down and up; the order with the fewest
  crossings between adjacent layers is kept.
- **Placement.** Each node is centered under its predecessors, then over its successors,
  then under its predecessors again, never overlapping the node to its left. A layer
  wider than 120 columns moves back left as far as its own width allows.
- **Routing.** Every edge leaves its box from its own port on the bottom border and
  enters its own port on the top border. Between two layers, edges are taken rightmost
  first: each gets its label rows beside its vertical line, then one row to turn. An
  edge turning at a column waits until any edge arriving at that column has left it, so
  no two vertical lines overlap. Crossings show as `┼`.
- **Width.** A box is at most 40 columns wide. Cells, titles and labels are cut with `…`;
  columns that do not fit become one `…` column. Labels stop one column before the next
  line or box.
