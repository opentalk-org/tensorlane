# Graph: `fg diagram`

This page covers how `fg diagram` and `p.diagram` draw a project's pipeline: where the definitions come
from, what each box and edge shows, and how the layout is computed. The definitions
themselves are in [design.md](../design.md) §2, §3.1 and §3.6; the code is in
`crates/graph` (`diagram.rs`, `layout.rs`) and `crates/coordinator` (`diagram.rs`).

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
  view computed (`done`) and took from the cache (`cached`). A running job's counters are
  live on a cluster; on a local store they are as of the job's last commit.
- `--rows N` (default 2): the first N rows of each stored table, read as committed.
- `p.diagram(*targets)` draws, without a job, the nodes `p.run(*targets)` would run: the
  client builds the same `GraphSpec` and the node runtime of test mode, or the coordinator,
  draws it with the same code, without counters. Nothing runs: no job, worker or model
  load. It returns the markdown, ready to write to a `diagram.md`. With `json=True` it
  returns, as a dict, the JSON `fg diagram --json` prints, without `status`, `error` and
  `ops`; a page or tool draws the plan from it before anything runs.
- `--json` and `p.diagram(json=True)` give the same boxes as JSON:
  - `boxes`: `key`, `kind` (`table` or `op`), `title`, `notes`, `columns`, the sample
    `rows`, and `counters`, the op or view whose counters the box shows;
  - `edges`: `from`, `to`, `label`;
  - `groups`: one per `@fg.graph` call: `id` (the call's node, so two calls of one graph
    differ), its qualified `name`, the `parent` call's `id`, and the `members`' box keys.
    Without `JOB_ID`, each `id` is prefixed with the job that defined it.
- The output is one markdown ```` ```text ```` fence per connected part of the pipeline,
  in the order the parts' first boxes were defined, each under a line `From <roots>:`
  naming the boxes nothing feeds.

## Where the definitions come from

- Defining nodes sends nothing (§3.9). `p.diagram` sends its `GraphSpec` to be drawn
  and nothing records it. `p.run` sends the `GraphSpec` of everything its
  targets reach, and the coordinator stores it in the catalog table `job_graphs` next to
  the job. A node no job has reached is not in any diagram.
- While a job runs, the coordinator stores its per-op counters in the same row at each
  commit that changed them, and the final ones when the job ends.
- Boxes are keyed by table and op names, never by node ids: node ids differ between
  client processes. The same definitions give the same bytes.

## What is drawn

One set of rules applies to every box and edge. Tables and ops are separate boxes:
square corners (`┌┐└┘`) for tables, round ones (`╭╮╰╯`) for ops.

**Box titles** are `<kind> `name``:

| Kind | Node |
| --- | --- |
| `editable table` | `p.table` with rows or `None` |
| `table` | a 1→N op's output, `t.of(T)`, a table the project did not define, a system table |
| `streaming call` | an N→M or source call's yields |
| `view` | a view; its markers say `row-local` (it streams) or `set-based` (it waits for complete inputs), and `not stored` when it is computed when read (`store=False`) |
| `op` | a call: a computed column, or the call writing a yields table (round corners) |
| `value` | an N→1 or value call (round corners) |
| `external parquet`, `external delta`, `external iceberg` | an external snapshot a view reads |

- **Markers** are the second line, when there are any. A view's are `row-local` or
  `set-based` and `not stored`. An op's are `not stored` (no output of it is named),
  `by=<key>`, `count=<n>` (the worker's processes, or DDP ranks), and
  `@graph <name>` (`@graph <outer> › <inner>` for nested graphs; a graph defined inside
  a function shows its own name, not `f.<locals>.g`).
- **Op boxes.** One box per call, even when two calls of the same op write different
  tables. The lines under the markers are:
  - the call with all its arguments, as in `score_asr(task, generated)`;
  - the shape and the worker: `1→1 (return) · on <worker>`;
  - where the output goes: `→ samples.asr` (a column), `→ parts` (a yields table) or
    `→ value`;
  - with `JOB_ID`, `done N · cached M`;
  - with `--rows`, the first rows of the column it computes, when it has any.

  Shapes use the API's terms: `1→1 (return)`, `1→N (yield)`, `N→M (yield)`,
  `N→1 (return)`, `0→N (yield)` (a source) and `0→1 (return)` (a value call). `+ stream in`
  marks a per-row op reading a stream, and `+ .result` a call whose return value is read.
- **Table.** A table box shows its own columns. The columns its ops compute are in the
  op boxes. The order is:
  - the first two user columns;
  - the arrays, tensors and blobs among the others;
  - the remaining user columns, in definition order;
  - `_id`.

  `_pos`, `_parent`, `_job`, `_call`, `_cursor` and the `type` column of a yields table
  are left out. A box shows as many columns as fit at 6 characters each, and a last `+k`
  cell counts the others. Headers are never cut below 6 characters.
- **Cells** are left-aligned and cut with `…` at the column width. Arrays and tensors
  show their dtype and shape (`f32[2×4]`), blobs `blob:<first 8 hex>`, structs as Arrow
  prints them (`{total: 12.0, items: 2}`).
- **Edges** are dependencies:
  - A call reading a computed column has an arrow from the op box that computes it.
  - A call reading only the table's own columns, or its rows or a stream of them, has an
    arrow from the table. A call that reads a computed column of a table has no arrow
    from that table: the row comes with the column.
  - A call writing a yields table has an arrow into that table.
  - A view has an arrow from each op box whose column its SQL names (`*` names every
    column). An input table none of whose computed columns the SQL names has its arrow
    from the table box.
  - An edge closing a feedback loop (§3.10) points up and is labelled `loop`.
  - An edge spanning more than 2 layers is written, not drawn: its source box gets a line
    `→ also read by `b``, its target `← also reads t.c` (the column an op writes, else the
    box's name). `fg.edges` and `fg ui` keep it as an edge.
- **Edge labels.** Only these edges carry labels: `t.of(T)` (`.of(T)`), a Value argument
  (`value in (param=)`), an `init=` Value (`value in (init param=)`), and a loop. A label
  is never cut: it wraps after a space, `(`, `,`, `.` or `=` to the room left of the
  next line. A label that does not fit in 6 lines, or has a piece wider than the room,
  gets a number `[k]` on the edge and its full text in the legend under the drawing:
  `[k] from `a` to `b`: <label lines>`.
- **Counts.** With `JOB_ID`, each op box and each view shows `done N · cached M`. Without
  `JOB_ID`, no box has counters.
- **`fg.edges`** has one row per input of each table and value box: the inputs as
  `p.run` wires them, not the drawn arrows. A computed column's row has the table as
  both `upstream` and `downstream`, and `label` holds the op box's shape, call and
  worker.

## Layout

```
┌──────────────────────┐     ┌──────────────────────┐
│ parts and layers     │────>│ order                │
│ one drawing per      │     │ barycenter sweeps    │
│ part, longest path   │     │ until stable         │
└──────────────────────┘     └──────────┬───────────┘
                                        v
┌──────────────────────┐     ┌──────────────────────┐
│ route                │<────│ rows and places      │
│ trunks, lanes,       │     │ boxes sized to text, │
│ one row per turn     │     │ gutters of 9         │
└──────────────────────┘     └──────────────────────┘
```

- **Width.** A box is as wide as its longest line, from 16 to 34 columns. Box text that
  is longer wraps like a label. Only table cells are cut with `…`. A row holds the boxes
  of a layer that fit in 120 columns with gutters of 9, so no line passes 120 columns.
- **Parts.** The boxes and edges of each weakly connected part are drawn on their own.
- **Loops.** A depth-first search in box order finds the edges that close cycles; they
  are laid out reversed and drawn with the arrowhead at the top.
- **Layers and rows.** A box goes one layer below its lowest predecessor. A layer with
  more boxes than a row holds continues on the next row.
- **Order.** Barycenter sweeps, down then up, until the order no longer changes (at most
  64); the order with the fewest crossings between adjacent layers is kept.
- **Places.** Each box sits with its center as near the centers of its predecessors as
  the row allows, so edges run straight down where they can. Neighbors that would overlap
  move as one block, centered on what they want. A row with no predecessors is centered.
- **Trunks.** A box's edges to several boxes of the next row leave by one port and split
  (`┬`); edges from several boxes into one merge before its port. A box's edges to rows
  further down share one lane, which each leaves above its target.
- **Lanes.** A lane is a column clear of the boxes of the rows it passes (with a blank
  column beside them when there is room) and of every other lane in those rows and
  channels. When no column is free, the layer the lane passes holds one box fewer per
  row and the part is drawn again, down to one box per row; only with one box in every row and still
  no free column would two lanes share one. No edge passes through a box.
- **Routing.** Between two rows, labelled edges go first, rightmost first. Each takes
  one row to turn, and its label rows beside its line: before the turn beside the line
  from its source, or after the turn beside the lines into its targets for a trunk or an
  edge turning left. An edge turning at a column waits until any edge arriving at that
  column has left it, so no two vertical lines overlap. Crossings show as `┼`.
