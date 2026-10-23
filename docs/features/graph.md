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
- The output is a box drawing in a markdown ```` ```text ```` fence.

## Where the definitions come from

- Defining nodes sends nothing (§3.9). `p.run` sends the `GraphSpec` of everything its
  targets reach, and the coordinator stores it in the catalog table `job_graphs` next to
  the job. A node no job has reached is not in any diagram.
- At the end of a job, the coordinator stores its per-op counters in the same row.
- Boxes are keyed by table and op names, never by node ids: node ids differ between
  client processes. The same definitions give the same bytes.

## What is drawn

One set of rules applies to every box and edge.

**Box titles** are `<kind> `name``:

| Kind | Node |
| --- | --- |
| `editable table` | `p.table` with rows or `None` |
| `table` | a 1→N op's output, `t.of(T)`, a table the project did not define, a system table |
| `streaming call` | an N→M or source call's yields |
| `view` | a stored view that streams (row-local SQL) |
| `stored view` | a stored view that waits for complete inputs (set-based SQL) |
| `view (store=False)` | a view computed when read |
| `value` | an N→1 or value call |
| `external parquet`, `external delta`, `external iceberg` | an external snapshot a view reads |

- **Markers** are the second line, when there are any: `store=False`, `by=<key>`,
  `count=<n>` (the worker's processes, or DDP ranks), `@graph <name>`.
- **Computed columns** and calls with no input edge are two lines in the box:
  `words = word_count(text)`, then `  1→1 (return) · on <worker>`.
- **Table.** User columns in definition order, then `_id`. `_pos`, `_parent`, `_job`,
  `_call`, `_cursor` and the `type` column of a yields table are left out. A box shows as
  many columns as fit at 6 characters each; a last `+k` cell counts the others. Headers
  are never cut below 6 characters.
- **Cells** are left-aligned and cut with `…` at the column width. Arrays and tensors
  show their dtype and shape (`f32[2×4]`), blobs `blob:<first 8 hex>`, structs as Arrow
  prints them (`{total: 12.0, items: 2}`).
- **Edge labels** are three lines, each left out only when empty: the shape, the call
  with its arguments, the worker (`on <worker>`). Shapes use the API's terms:
  `1→1 (return)`, `1→N (yield)`, `N→M (yield)`, `N→1 (return)`, `0→N (yield)` (a source),
  `0→1 (return)` (a value call), with `+ stream in` for a per-row op reading a stream
  and `+ .result` when something reads the call's return value. A view's inputs are
  labelled `SQL`, `t.of(T)` `.of(T)`, a Value argument `value in (param=)`.
- **Counts.** With `JOB_ID`, `done N · cached M` follows the worker line of each edge and
  computed column, and the title block of each view.
- An edge that closes a feedback loop (§3.10) points up and is labelled `loop`.

## Layout

```
┌──────────────────────┐     ┌──────────────────────┐
│ layers               │────>│ order                │
│ longest path         │     │ barycenter sweeps,   │
│                      │     │ fewest crossings     │
└──────────────────────┘     └──────────┬───────────┘
                                        v
┌──────────────────────┐     ┌──────────────────────┐
│ route                │<────│ rows and slots       │
│ lanes for long edges,│     │ 3 boxes of 34 cols,  │
│ one row per turn     │     │ gutters of 9         │
└──────────────────────┘     └──────────────────────┘
```

- **Width.** Every box is 34 columns wide; a row holds 3 boxes with gutters of 9, so no
  line passes 120 columns. Titles, notes, cells and labels are cut with `…` to fit.
- **Loops.** A depth-first search in box order finds the edges that close cycles; they
  are laid out reversed and drawn with the arrowhead at the top.
- **Layers and rows.** A box goes one layer below its lowest predecessor. A layer with
  more than 3 boxes continues on the next row.
- **Order.** Eight barycenter sweeps, alternating down and up; the order with the fewest
  crossings between adjacent layers is kept.
- **Slots.** Each row takes the slots nearest the centers of its boxes' predecessors; a
  row with no predecessors is centered.
- **Lanes.** An edge spanning rows runs down one column, a lane, clear of the boxes of
  the rows it passes (with a blank column beside them when there is room) and of the
  other lanes in those rows and channels. When no column is free, it shares a lane, so
  the width holds.
- **Routing.** Every edge leaves its box from its own port on the bottom border and
  enters its own port on the top border. Between two rows, labelled edges go first,
  rightmost first. An edge turning right has its label rows beside its line, then one
  row to turn; an edge turning left turns first, with its label beside the line into its
  target. An edge turning at a column waits until any edge arriving at that column has
  left it, so no two vertical lines overlap. Crossings show as `┼`. Labels stop one
  column before the next line.
