# One system

> **Status:** proposal. Nothing on this page is built unless it says so. File references and problems were checked against the working tree on 2026-12-23. *Reproduced* means the problem was run on both setups. *Reported* means it was found by reading and still needs a test. Type and function names in code blocks are sketches.

Tensorlane is one system: a coordinator, nodes and storage. "Local" and "hosted" are not two kinds of it. They only say which machine each part is on. This page describes how to make the code match that, step by step, without a rewrite.

Today most of the engine is shared: compiling, planning, scheduling and running functions. Saving results and editing tables are not. They exist twice, and the two versions behave differently.

## Contents

- [The system](#the-system) and [its rules](#rules)
- [What is wrong today](#what-is-wrong-today)
- [Interfaces](#interfaces)
- [One way to save](#one-way-to-save)
- [Recompute only what changed](#recompute-only-what-changed)
- [One way to edit](#one-way-to-edit)
- [Settings instead of "am I hosted?"](#settings-instead-of-am-i-hosted)
- [Order of work](#order-of-work)
- [Acceptance](#acceptance), [risks](#risks), [decisions](#decisions-needed) and [what is left out](#not-part-of-this-plan)

## The system

```text
                   tl, SDKs, Workbench
                           │
                           ▼
                     COORDINATOR
        plans, gives out jobs, records results, owns the catalog
              │            │            │
        direct call     network      network
              │            │            │
          ┌───┴──┐     ┌───┴──┐     ┌───┴──┐
          │ NODE │     │ NODE │     │ NODE │   the same code in each
          └───┬──┘     └───┬──┘     └───┬──┘
              └────────────┼────────────┘
                           ▼
                        STORAGE
                      disk or R2
```

| Word | Meaning |
| --- | --- |
| Coordinator | One per store. Decides what must run, hands out jobs, assigns row IDs and commits. It handles metadata, never a table's values. |
| Node | One per machine. Rust code that takes jobs, moves data, merges and saves. |
| Worker | A process of a node that runs the user's Python or Rust functions. A node has several. |
| Storage | Where blocks and files are kept: a disk or an R2 bucket. |
| Block | Up to 2,048 rows of a table, stored one object range per column. |
| Merge | Combining the old saved result with newly computed rows, so that unchanged rows are not computed again. |

Two common arrangements of the same parts:

```text
  everything on one machine            spread over machines

  ┌─ one program ───────┐              ┌─ tl server ─┐
  │ COORDINATOR         │              │ COORDINATOR │
  │   │ direct call     │              └──┬───────┬──┘
  │ NODE (built in)     │          network │       │ network
  │  ├ python           │          ┌─ tl node ─┐ ┌─ tl node ─┐
  │  └ python           │          │  ├ python │ │  ├ python │
  │   │                 │          │  └ python │ │  └ python │
  │ disk or R2          │          └─────┬─────┘ └─────┬─────┘
  └─────────────────────┘                └───── R2 ────┘
```

## Rules

1. **A node is a node.** The built-in node and a `tl node` on another machine run the same code for functions, merging and saving.
2. **The engine never asks where it runs.** It calls an interface. If engine code needs to know which version is behind the interface, the interface is wrong and is changed.
3. **The versions are chosen once,** when the program starts, in `tl-server` and `tl`.
4. **An interface exists only where there are two real versions.** Everything else stays plain code.
5. **Parts in one program call each other directly.** No internal messages and no encoding, as [service boundaries](requirements.md#service-boundaries) require.
6. **Physical details never change results.** Values, order, row IDs, what is recomputed and which errors appear are equal everywhere. The same project with the same edits gives the same row IDs, because the key for them comes from `tl.lock`, not from the store.
7. **Limits bound memory, not table size.** Large input is read in pages. It is not refused.
8. **Each step deletes what it replaces.** A case moves to the shared code in one change. No old and new version of the same case stays in the tree.

These follow from existing requirements: shared handlers and state machines in [service boundaries](requirements.md#service-boundaries), the [optimization firewall](architecture.md#optimization-firewall) and [deployment parity](requirements.md#deployment-parity-tests).

## What is wrong today

### Problems a user can meet

| Problem | Evidence | Fixed in |
| --- | --- | --- |
| In `[...a, ...b]` with different column types, rows get new `_id` values after a row of `a` is added (all of `b`) or deleted (`b` and the rest of `a`). No error is shown. The built-in node keeps them | Reproduced | Step 1 |
| `sql` with `WHERE` fails after an edit when more than 65,536 result rows follow the edited block: `joined incremental filter exceeds signed suffix budget`. Each later run fails too | Reproduced with 70,000 rows | Step 2 |
| A function that returns several rows per input fails after an edit when its input has more than 65,536 rows: `joined selection exceeds parent budget` | Reproduced with 66,000 rows | Step 2 |
| The same functions fail when the old result to keep has more than 512 column blocks, about 1 million rows of one column | Reported | Step 2 |
| Undoing part of a refresh fails above 512 affected blocks | Reported | Step 2 |
| After an edit, a remote node downloads and saves the whole kept result again. The built-in node keeps unchanged blocks | Reported | Step 2 |
| A remote refresh of one block saves every column. The built-in node saves only changed ones | Reported | Step 2 |
| After one input row is deleted, a remote node calls every function that takes that table's rows again, for all rows. The built-in node goes over all rows too, but finds most values again | Reproduced, [measured](#recompute-only-what-changed) | Step 3 |
| A function fed by one that returns several rows runs again for all rows after an append, on a remote node | Reproduced, measured | Step 3 |
| `coalesce_ms` has no effect on a server. This is [documented](sdk.md#data) | Known | Step 4 |
| A server ends at Ctrl-C but does not handle the normal stop signal, SIGTERM | Confirmed by reading | [Separate fix](#small-fixes-outside-the-plan) |

### Where the code splits

| Work | Built-in node | Remote node |
| --- | --- | --- |
| Run a job | `tl-node/src/assigned.rs`, `Bound` | `tl-node/src/assigned/hosted.rs`, `Remote` |
| Merge several rows per input | `tl-table/src/writer/bundle/{splice,replay}.rs` | `tl-assign/.../refresh/expansion.rs`, `tl-node/.../hosted/ports.rs` |
| Refresh rows of a block | `tl-table/src/changes.rs` | `tl-assign/.../refresh/joined.rs`, `tl-stream/src/edit/merge.rs` |
| Refresh a `WHERE` | `tl-table/src/filter/selected.rs` | `tl-assign/.../refresh/filtered.rs`, `tl-stream/src/inputs/selected.rs` |
| Undo part of a refresh | `tl-assign/src/assignment/refresh.rs` | `tl-assign/.../refresh/joined.rs` |
| Build and save blocks | `tl-table/src/writer.rs`, `writer/buffer.rs`, `packs.rs` | `tl-stream/src/block.rs`, `tl-assign/src/assignment/block.rs` |
| Edit a table | `tl-assign/src/edits/{files,stage}.rs` | `tl-assign/src/edits/remote.rs`, `edits/remote/` |
| Reach files and media | `Transfer::Local` in `tl-pack/src/blobs.rs` | `Transfer::Joined`, same file |

The deeper cause is where the work happens. For the built-in node, the coordinator's own store code merges and writes the blocks. For a remote node, the coordinator lists every old range in one message, the node copies them, and the coordinator then walks the old result again to assign row IDs. That one message has to stay small, which is where the limits come from.

## Interfaces

Four parts have two real versions. Code above an interface never sees which one it has.

| Interface | Engine asks for | Versions |
| --- | --- | --- |
| [Storage](#storage) | Read, write, list, delete, and a ticket to read or write one object | Disk, R2 |
| [Node](#node) | Run this job, report progress, stop | Built in, over the network |
| [Caller](#caller) | Who is this, and may they do that? | The owner of the machine, a token |
| [Source](#source) | The files of a version, and whether there is a working copy | A folder, a Git repository without one |

How long the program runs is not an interface. It is a value: exit after N idle seconds, or never.

### Storage

`ObjectStore` in `tl-storage` already covers disk and R2 through `Provider`. It leaks in one place: `ObjectStore::r2()` returns the bucket itself and fails on disk with `remote execution requires R2 payloads`. Code in `tl-pack`, `tl-assign` and `tl-collect` calls it for signed links, multipart uploads and their cleanup.

Replace it with operations that both can do:

```rust
trait ObjectStore: ObjectReader + ObjectWriter {
    /// Permission to read one range of one object.
    fn read_ticket(&self, key: &str, etag: &str, range: Range<u64>) -> Result<ReadTicket>;
    /// Permission to create one object of this length. It never replaces one.
    fn write_ticket(&self, key: &str, len: u64) -> Result<WriteTicket>;
    /// A large upload in parts, each with its own ticket.
    fn begin(&self, key: &str, condition: Condition) -> impl Future<Output = Result<Self::Upload>> + Send;
    /// End an upload that a crash left open.
    fn abort(&self, key: &str, upload: &str) -> impl Future<Output = Result<()>> + Send;
}
```

- Purging a removed store also takes the bucket out of `r2()` (`tl-collect/src/retire.rs`). That moves to the owner-only deletion interface, `ObjectDeleter`, which opens a purge of one prefix. Ordinary writers still get no way to delete.

- A ticket for R2 holds a signed link with a short life. A ticket for disk holds a key below the store's own directory. The holder calls `ticket.get()` or `ticket.put(bytes)` and does not look inside.
- `ReadGrant` and `WriteGrant` in `tl-pack` become these tickets. Read grants already have a disk form, written as `local:<key>`. Write grants do not.
- A disk ticket works only for a node that can open that directory. The key is resolved below the store root, and links that leave it are refused. A node on another machine cannot use one, which is a [later question](#not-part-of-this-plan).
- Whether an upload succeeded is checked by the coordinator in the same way for both: length, digest and version of the object.

### Node

The coordinator already starts jobs through one type, `ComputeSlot` in `tl-coord/src/project/run.rs`. The split comes after it: the built-in node is given the store's own writer, the remote one a list of messages.

`AssignedStreams` in `tl-pack/src/access.rs` stays the only thing a job sees. Its `persist_outputs`, which takes the values themselves, is replaced by one group of calls that both use:

```rust
/// What a node may ask while it saves one job's result. Reuse of equal values adds `known`, below.
trait Saving {
    /// The next page of the old result: which blocks it has and which rows belong to which input.
    fn prior(&self, port: &PortId, page: u64) -> impl Future<Output = Result<Option<PriorPage>>> + Send;
    /// Report how many rows each input produced, in order. `PortSpan` exists today: input, group, row count and keys.
    fn rows(&self, spans: Vec<PortSpan>) -> impl Future<Output = Result<()>> + Send;
    /// Report finished blocks. Returns a ticket for each one that holds data not stored yet.
    fn place(&self, port: &PortId, blocks: Vec<BlockInfo>) -> impl Future<Output = Result<Vec<Option<WriteTicket>>>> + Send;
    /// The tickets were used. The coordinator checks the objects and records the blocks.
    fn stored(&self, port: &PortId, receipts: Vec<Stored>) -> impl Future<Output = Result<()>> + Send;
    /// Everything was reported. The coordinator checks the totals and commits the result.
    fn close(&self, scopes: u64) -> impl Future<Output = Result<Map<PortId, PortReceipt>>> + Send;
}
```

- The built-in node gets an implementation that calls `JobAccess` directly with Rust values.
- A remote node gets one that sends the same calls over its existing connection. The server's side of that connection calls the same `JobAccess`.
- `tl-node/src/assigned.rs` keeps one driver. `Remote` in `assigned/hosted.rs` stops being a second driver and becomes the network version of these calls.
- The same applies to inputs, checkpoints, kept rows of a failed attempt, actor state and files. Their calls exist in `AssignedStreams`. Only their second drivers go.

### Caller

`tl_api::Access` already says what a token allows, and every operation is checked against it. What remains are two front doors, `Local` and `Hosted` in `tl-server/src/session/http/door.rs`, with their own project lookup and removal. One door takes a list of projects and one setting: whether a request without a token is the owner of the machine. See [without a token](sdk.md#without-a-token).

### Source

`tl_source::Vfs` already hides where files come from. The question "is there a working copy?" is asked through `GitRepository::bare()`, which has come to mean four things. They become separate:

| Meaning today | Becomes |
| --- | --- |
| There is no folder to read uncommitted changes from | `Source::checkout() -> Option<Path>` |
| Protected branches are enforced | A policy of the store, with today's behavior as the default for each setup |
| Git history is archived in the catalog | A setting of the store |
| Code must not use paths of one machine | A check on the submitted code |

## One way to save

This is the largest part of the plan.

### Who does what

| Coordinator | Node |
| --- | --- |
| Picks the inputs that must run | Runs the functions |
| Hands out the old result in pages | Merges old and new rows |
| Checks every reported block | Reads old blocks only when their rows move or change |
| Assigns row IDs and checks unique keys | Encodes and saves new blocks |
| Commits | |

The node has to do the merge. For a function that returns several rows, only the node knows how many rows came out, and that decides which old blocks can stay. Asking the coordinator for each decision would add a network round trip each time.

### The merge

Every kind of save is the same operation: build a table from an ordered list of pieces.

| Piece | Meaning |
| --- | --- |
| `Keep` | A range of rows of an earlier table |
| `New` | The next N rows that the function or query produced |

| Case | List of pieces |
| --- | --- |
| First run | All new |
| Append | The whole old table, then new rows |
| Some rows run again | Old, new, old, new … |
| Several rows per input | The same, where an input contributes zero or more rows |
| Rows deleted | Old ranges with gaps |
| `WHERE` | Old rows without those that stopped matching, with those that now match |
| Undo | Ranges of the current result and of an earlier one |

One function turns the list into output blocks. It is pure: no I/O and no knowledge of where it runs.

```rust
/// Decides the blocks of one port. Called with pieces in order.
fn merge(cuts: Cuts, pieces: impl Iterator<Item = Piece>) -> impl Iterator<Item = Output>;

enum Output {
    /// The old block stays as it is. Nothing is read or written.
    Reuse { source: u64, blocks: Range<u64> },
    /// A block to build from these parts, each a range of an old block or of the new rows.
    Build { parts: Vec<Part> },
}
```

An old block is reused when all of these hold:

1. It belongs to the result being updated.
2. All its rows are kept, in order.
3. The output has exactly as many rows before it as the old table had.
4. Its cut is one the output must have. A table aligned to another one takes that table's cuts.

This is the rule `Source::copy` in `writer/bundle/replay.rs` applies today. Inside a block that is built, a column is reused when none of its values changed.

Example with blocks of 4 rows. The input of `c` runs again and now gives 2 rows, and the input of `l` gives none:

```text
old   │ a b c d │ e f g h │ i j k l │ m n o p │
new   │ a b X Y │ d e f g │ h i j k │ m n o p │      c → X Y,  l → nothing
        build     build     build     reuse
```

The last block returns to its old place and is kept. If the count did not balance, every later block would be built again. That is also true for the built-in node today, and this plan does not change it.

### What a block says about itself

`BlockInfo` in `tl-stream/src/block.rs` must list every column with its size and digest, and `ReceivedBlock::validate` refuses anything else. It has to be able to say "nothing new here":

```rust
enum BlockInfo {
    /// Blocks `range` of the old result stay.
    Reuse { range: Range<u64> },
    Stored { rows: u64, columns: Vec<Column>, /* bounds, keys, links as today */ },
}
enum Column {
    /// The column of this old block, unchanged.
    Same { block: u64 },
    Written { id: ArtifactId, len: u64, digest: [u8; 32] },
}
```

### What the coordinator checks

A node is not trusted to describe the old result. For each report the coordinator checks against its own catalog that:

- the old block exists in the version pinned for this job, and has the schema and row count claimed
- the blocks are the ones the merge gives. The coordinator knows the old offsets and the reported row counts, so it runs the same pure function and compares. That shows that every input that did not run keeps its rows, once and in order
- a `Same` column belongs to an old block with the same rows, by ID, order and count. A row that ran again is still the same row
- new data has the approved length and digest

It cannot check that a function's values are right, or that a column called unchanged really is. It trusts a node for that, as it trusts it for every computed value.

Row IDs do not come from the node. The coordinator walks the old row offsets and IDs as it does today in `copy_ids`, skipping whole pages that did not move, and allocates IDs for new rows. The allocation rule has one implementation, so where a node runs cannot change them. Unique keys are checked from the key digests the node sends, also as today.

### Paging and round trips

- The job message carries the first page of the old result. A small table therefore needs no extra round trip.
- Later pages are sent ahead of use, a fixed number at a time, so a 200 ms link does not stall the merge. The node returns credit as it consumes them.
- A page lists offsets and blocks, not values. Memory depends on the page size and the number of pages in flight, not on the table.
- Old blocks are read only when they are part of a `Build`, several at once and in order.
- Reports and tickets travel in batches. Building, uploading and reporting overlap.
- There is no message per row.

The limits of 65,536 inputs, 65,536 following rows and 512 column blocks then have no purpose and are removed.

### Packing

The two versions pack blocks into objects differently, and both ways have a use:

| Today | Rule |
| --- | --- |
| Built-in, `packs.rs` | Up to 64 blocks or 64 MiB in one object |
| Remote, one table | Neighbouring blocks up to 256 or 4 MiB in one object |
| Remote, several outputs | One object per block and output |

The shared code has one packer that groups blocks within a byte and count limit and never holds back data that a waiting consumer needs. The limits are chosen by measurement on both storages. The current [request limits](requirements.md#reference-limits) are the ceiling: `run.cold` may make 3 GET and 3 PUT, `edit.append` 2 PUT.

The built-in version also skips a column whose exact content is already stored (`persist_columns` in `tl-table/src/columns.rs`). The shared version does this in `place`, column by column: the answer names the columns that are already there, and the ticket covers the rest.

### Cases that need care

| Case | Rule |
| --- | --- |
| **Results read while they are written** | A consumer may start before its input is complete. The final cut of blocks is then settled at the end. Where it differs, the node re-cuts, not the coordinator |
| **Blocks with small patches on top** | Undo can leave a block as a base plus changes. The node must be able to read these. Today the remote version refuses them or does not merge them |
| **Files and media** | Large values are stored once and referred to by ID. Keeping a row keeps the reference. The coordinator checks that a node only refers to files it was given or wrote |
| **Temporary results** | They are merged in the same way, and `place` returns no ticket |
| **Completion order** | A function may finish rows out of order. The node restores the order over a bounded window and reports the actual order, paged. The remote version allows one page today |
| **A failed attempt** | Finished rows are kept for the retry. Both use one memory rule. Today the built-in one uses a quarter of the disk space, clamped, and the remote one 128 MiB |
| **A lost node** | Blocks already recorded stay valid. A new node continues from the last recorded position, or starts the job again where that is not possible, as today |
| **A crash of the coordinator** | Nothing changes: a result exists only after the final transaction |

### Where the code goes

`tl-node` may not import `tl-table` (`scripts/dag.py`), and that stays. The shared code goes to `tl-stream`, which both already use.

| Crate | After |
| --- | --- |
| `tl-stream` | The merge, block building and packing. Used by every node |
| `tl-node` | Runs jobs and drives the merge. One driver |
| `tl-table` | Table metadata, offsets, row IDs, keys and checks. No longer builds blocks of a job's result |
| `tl-assign` | `Saving` for the coordinator's side: pages of the old result, tickets, records |
| `tl-server` | Carries `Saving` over a node's connection |
| `tl-storage` | Tickets |
| `tl-plan`, `tl-catalog` | The list of changes and what follows from it. Still without I/O |

No new crate and no new import is needed.

## Recompute only what changed

A change to one row should cost one row of work, whatever kind of change it is. [Requirements](requirements.md#scale-verification) ask for this, including for deletes. It does not hold today.

A table of 3,000 rows, functions that take 2 ms per call, seconds for each run:

| Change | Function | Built-in node | Remote node |
| --- | --- | ---: | ---: |
| First run | One row per input | 6.4 | 6.4 |
| | Several rows per input | 6.9 | 6.7 |
| | One row per input, fed by the function above | 9.5 | 9.5 |
| Append 1 row | One row per input | 0.1 | 0.2 |
| | Several rows per input | 0.1 | 0.2 |
| | Fed by the function above | 0.2 | **9.5** |
| Delete 1 row | One row per input | 0.2 | **6.4** |
| | Several rows per input | 0.7 | **6.7** |
| | Fed by the function above | 0.1 | **9.5** |

There are three causes:

1. **A delete is not recorded in a way the planner can use.** The planner knows two kinds of change: the same rows with other values, or old rows plus new ones at the end (`check` and `growth` in `tl-plan/src/planning/sparse.rs`). A delete is neither, so all rows are selected.
2. **A function that returns several rows does not say which of them are new.** `outputs` in the same file skips such functions, so everything after them is selected in full.
3. **Only the built-in node looks up equal values.** It finds the results of the same arguments in an index and skips the call. This hides the first two causes for slow functions on a laptop. It does not remove them: all rows are still read, hashed and looked up, and a fast function, below 50 µs per row, is called again.

### One list of changes

Every edit and every saved result comes with the same kind of list, relative to the version before:

```rust
struct Changes {
    previous: Hash,
    current: Hash,
    /// Rows that are new or have new values, by position in `current`.
    selection: WorkIndex,
    /// Rows of `previous` that are gone, by row ID.
    removed: WorkIndex,
    /// Narrower lists per changed column, as today.
    columns: Map<Vec<usize>, WorkIndex>,
}
```

- **Edits** know the deleted rows when they happen. `Affected::deleted` in `tl-table/src/changes.rs` already collects them, but only for tables with groups.
- **Results** get their list from the [merge](#the-merge). It knows which old rows it kept and which ones are new, so a function that returns several rows can report its changes like any other.
- **Row IDs, not positions,** name removed rows. Positions shift with every delete, IDs never do. Several edits before the next run therefore combine without translating anything: a removed row stays removed, and a row that was added and removed again disappears from both lists.
- The list is paged and has a size limit like the lists of today. Beyond it, the two versions are compared page by page. Pages that both share are skipped, so the cost follows the change.

### What runs again

The planner checks, as today, that the old result was computed from exactly the version the list starts from. Then:

| Function | After a delete |
| --- | --- |
| One or several rows per input | No call. The output rows of the deleted inputs are left out |
| `WHERE` and columns picked in SQL | No evaluation. The deleted rows are left out |
| Groups | The groups that lost a row. A group without rows disappears |
| A whole-table function or total | Runs again, because its input changed |
| Windows, position or order in the arguments (`_pos`, neighbours) | From the first position that moved |
| Functions with state | From the first state after the deleted row |
| Joins | Rows that matched the deleted one, as [joins](runtime.md) do today |

A delete that needs no call starts no Python process. A block that lost a row still has to be saved without it, so a node runs the merge alone. A block that lost nothing is kept.

A result aligned to its input has the input's cuts. The input rewrites only the block that lost a row, so the result does too. For several rows per input, the rule for [keeping blocks](#the-merge) applies: rows after the gap move, and their blocks are built again until counts balance. That costs reading and writing, never a call.

### Equal values on every node

The index of equal values becomes a call of the same interface, for both kinds of node:

```rust
/// Results that already exist for these arguments. Called with a batch of hashes.
fn known(&self, arguments: Vec<Hash>) -> impl Future<Output = Result<Vec<Option<Known>>>> + Send;
```

- The built-in node is answered directly, a remote one over its connection. `known` returns where the value is stored, with a ticket to read it.
- Lookups overlap with computing. The next batch is asked for while the current one runs, so a slow link does not stall.
- Whether to look up at all follows the measured cost of a lookup against the cost of a call, as the [cost model](runtime.md#cache-and-cost) describes. The fixed 50 and 500 µs go.
- A node still cannot claim a reuse by itself. The coordinator hands out only values that this project may read.

## One way to edit

`append`, `upsert` and `delete` also exist twice. The built-in version reads rows in the coordinator. The remote one gives the client a ticket, and a node turns the uploaded rows into blocks.

The shared version:

1. The client asks to edit. The answer says how to send rows: inline, or into storage with a ticket. This depends on the storage and the size, not on the front door. Today it is fixed per door by `Door::UPLOAD`.
2. A node decodes the rows, checks types and builds blocks with the code from [saving](#one-way-to-save).
3. The coordinator finds existing keys, checks for conflicts, assigns IDs and commits.

- **Small edits stay fast.** With a built-in node, all of this is direct calls in one program and the rows never leave memory before they are written. The `edit.append` limit of 2 PUT and 1.5 round trips stays.
- **`coalesce_ms` works everywhere.** The coordinator already groups edits. It does so before the commit, for either way of sending.
- **Limits become pages.** A keyed page holds at most 8,192 rows today, and a client that sends more must commit more than once. Several pages in one edit remove that limit. The commit stays atomic.
- **Large edits keep their list of changed rows.** *Reported:* above 65,536 changed rows, the remote version drops the list and everything that depends on the table is recomputed.
- An edit still runs where a node exists. A server without any node refuses it with the same error as a run.

## Settings instead of "am I hosted?"

These are the places that ask today, and what each one actually needs to know.

| Today | What it needs | Becomes |
| --- | --- | --- |
| `local_limits.is_none()` in `tl-coord/.../health.rs`, `inputs.rs` and `run/admit.rs` | What the nodes can do | Each node reports its capacity and abilities: file access, parallel jobs. The coordinator reads the list |
| The same check in `tl-coord/.../source.rs` | Whether to archive a dependency's Git history | A setting of the store |
| `repo.bare()` in `tl-coord` and `tl-repo` | [Four different things](#source) | Four answers |
| `Option<Hosted>` through `tl-server/src/session/` | Nodes, secrets and transfers | The project's own nodes and keys, always present |
| `Door::UPLOAD` | Whether storage gives out usable tickets | Asked of the storage per edit |
| `Session.hosted` in `tl-cli/src/session/`, 13 checks | Whether the owner has the checkout, how to upload, whether a worker is reachable directly | Fields of the owner's greeting and answers |
| `embedded` in `tl-node/src/assigned/files.rs` | Whether the node may read files of the project's folder | The list of folders this node may read |
| The value reuse threshold, 50 or 500 µs per row | How long a lookup takes | [One rule from measured cost](#equal-values-on-every-node) |

Then the duplicates above the engine go:

- **One front door** instead of `Local` and `Hosted`, and one listener with idle exit and TLS as options.
- **One project removal** instead of `hosted/removal.rs` and `local/remove.rs`: purge in the background, check dependent projects and count the bytes in storage. It works on R2 from `tl ui --scan` too.
- **One project overview,** with the same fields everywhere.
- **Names.** `tl-server/src/{local,hosted}/` is sorted by task: serving, nodes, removal, projects. `tl-table/src/remote/` hands out read tickets and is named for that. "Joined" keeps only its SQL meaning.

No Workbench feature is lost. What only one setup offers today, such as search over scanned projects or the status of a removal, is kept and offered wherever its data exists.

A check in `scripts/dag.py` keeps this from coming back. It fails when an engine crate (`tl-table`, `tl-assign`, `tl-stream`, `tl-store`, `tl-exec`, `tl-node`, `tl-coord`) names a deployment in its code (`hosted`, `embedded`, `is_local`, `local_limits`), a storage provider or `r2()`. Programs that start the system, `tl-server` and `tl`, still name disk and R2, because they choose.

## Order of work

Each step ends with all tests passing and can be used on its own. Line counts come from the review and leave out tests. "Moves" is code that changes place.

| Step | Result | Lines |
| --- | --- | --- |
| [1. Union row IDs](#step-1-union-row-ids) | The silent bug is gone | Small fix |
| [2. One way to save](#step-2-one-way-to-save) | Large tables work everywhere | About 355 deleted, 380 moved, 300–700 more possible (guess) |
| [3. Recompute only what changed](#step-3-recompute-only-what-changed) | One changed row costs one row of work, also for deletes | Mostly new code |
| [4. One way to edit](#step-4-one-way-to-edit) | Same edits everywhere | About 210 deleted |
| [5. Settings](#step-5-settings) | Nothing asks "am I hosted?" | About 150 deleted (guess) |
| [6. Mixed nodes](#step-6-mixed-nodes) | A laptop and a GPU in one run | New feature, own approval |

New code for paging, checks and tickets is needed too, so the total falls less than the table suggests. The gain is one behavior instead of two.

### Step 1: union row IDs

`JobAccess::open_block` in `tl-assign/src/assignment/block.rs` treats a union (`Layout::Spread`) as a table without alignment, so rows are numbered by position. The built-in path calls `spread_alignment` and `bind_spread` in `tl-table/src/writer/spread.rs`, which derive an ID from the source table, its occurrence and the source row.

1. When all source tables are complete, open the alignment in `open_block`, as other aligned tables do. The node already receives block widths and follows them.
2. When a source is still being written, bind the union to its rows once that source closes, with the existing `bind_spread`.
3. Leave stored unions alone. They keep their present IDs until they are next recomputed and change once more then. Nothing is recomputed only for this.

**Tests.** Append to and delete from the first table on both setups, with `int` beside `int?` and `int` beside `float`, a repeated table, and a source that is still running. All other rows keep their IDs, and the same project with the same edits has the same IDs on both setups.

### Step 2: one way to save

| Part | Change | Deletes |
| --- | --- | --- |
| 2.1 Measure | Record time, requests and bytes of first runs, appends, one-row edits and refreshes, on disk and R2, at 0 and 200 ms delay. This is the baseline for every later part | |
| 2.2 Tickets | `read_ticket` and `write_ticket` for disk and R2. All callers of `r2()` move | `ObjectStore::r2()` |
| 2.3 Reports | `Reuse` and `Same` in the block report, with the coordinator's checks | |
| 2.4 Merge | The pure merge in `tl-stream`, tested against building the whole table again | |
| 2.5 Several rows per input | Both nodes use the merge | `refresh/expansion.rs`, `RetainedCopies`, value copying in `replay.rs` |
| 2.6 Refreshed rows | The same for one row per input | `edit/merge.rs` for results, block building in `changes.rs` |
| 2.7 `WHERE` | The same for filters | `refresh/filtered.rs`, `FilteredInput`, block building in `filter/selected.rs` |
| 2.8 Undo | Nodes read blocks with patches on top. Undo becomes one more source of kept rows | Undo in `refresh/joined.rs` and `refresh.rs` |
| 2.9 First runs | Ordinary results, unions, live results and completion order use the same block builder and packer | The use of the block writer in `tl-table/src/writer/` for results, `Frame::Local` |
| 2.10 Kept state | Rows kept after a failure, the call log and the state of actors each get one reader and writer | The second versions in `assignment/recovery.rs`, `service.rs` or `service/joined.rs`, `checkpoint.rs` or `checkpoint/joined.rs` |
| 2.11 One driver | `Remote` becomes the network version of `AssignedStreams` | The second driver and retry code in `assigned/hosted.rs`, `hosted/replay.rs` |

Edits by the built-in node and the compaction of old blocks also write through `tl-table`. What they use stays until step 4, and compaction, which only the coordinator does, keeps a small writer after that.

2.5 comes first among the cases because it is the hardest one and has failing tests today. If it cannot meet the speed limits, the plan stops there and the design is changed before anything else moves.

**Done when**

- the three failing cases from [above](#problems-a-user-can-meet) pass on both setups, also at 1 million input rows
- an append rewrites at most the last partial block of the old result, and an edit that keeps the row count rewrites only its own block. Tests count the blocks written
- each case has one implementation, and the removed limits have no replacement that depends on table size

### Step 3: recompute only what changed

| Part | Change |
| --- | --- |
| 3.1 Results report changes | The merge writes the list of changes. Functions after one that returns several rows select only what is new |
| 3.2 Deletes are recorded | `removed` in the list for edits, and combining several edits before a run |
| 3.3 The planner uses them | One rule for changed, added and removed rows replaces `check` and `growth`. Each kind of function follows the [table](#what-runs-again) |
| 3.4 Jobs without calls | A job that only merges starts no Python process |
| 3.5 Equal values | `known` for both kinds of node, and one rule for when to ask |

It comes after step 2 because the merge produces the list and applies it. 3.5 does not depend on the other parts.

**Tests.** For every kind of function: delete the first, a middle and the last row, a whole block, all rows, and rows from several blocks. Delete and append in one run. Several edits before one run, including a row added and removed again. Delete, run, then undo. Then the same with another function behind it. The values and IDs must equal those of computing everything again, and calls are counted.

**Done when**

- deleting one of 1 million inputs makes no call to a function that takes one row at a time, on both setups, also with the index of equal values switched off
- a function behind one that returns several rows is called only for new rows
- the bold numbers in the [table](#recompute-only-what-changed) are close to those of the built-in node

### Step 4: one way to edit

1. Let the answer to an edit choose inline or storage, from the storage and the size.
2. Let every node decode rows and build blocks with the code of step 2.
3. Accept several pages in one atomic edit, and keep the list of changed rows for large edits.
4. Move `coalesce_ms` before the commit, for both ways of sending.
5. Delete `edits/stage.rs` and `edits/files.rs` where `edits/remote.rs` has taken over, and rename it. The rest of the old block writer goes with them.
6. Let copies between projects (`edits/stage.rs`, `transfer/slice.rs`) use the same code. The version for servers refuses tables with files today. *Reported.*

**Done when** the edit cases of the [SDK suite](sdk.md#acceptance) give equal results on both setups, including `coalesce_ms`, more than 8,192 keyed rows, files, conflicts and lost answers, within the `edit.append` limits.

### Step 5: settings

1. Nodes report what they can do. Remove `local_limits` as a hidden check.
2. Split the meanings of `bare()`.
3. Give every project its nodes and keys. Remove `Option<Hosted>` and `Session.hosted`.
4. Merge the doors, the listeners, removal and the overview.
5. Rename folders and types, and add the check to `scripts/dag.py`.

**Done when** the check passes, and the Workbench, SDK and CLI suites pass unchanged on both setups.

### Step 6: mixed nodes

Today `Project::with_node` and `Project::with_placement` replace each other, so a project has either the built-in node or remote ones. After step 5 the coordinator has a list and does not need to know.

- `tl node` can then join the program that owns a project on a laptop. That program needs a listener with TLS and a join token, which `tl server` already has.
- A server has no built-in node unless its configuration asks for one. User code must never run on a server by surprise, as [deployment parity](requirements.md#deployment-parity-tests) requires.
- With R2, a remote node reads and writes the bucket directly.
- With data on a disk, a remote node cannot open the coordinator's tickets. The node beside the disk would have to pass the bytes on, over the existing connections between nodes. This is not designed yet.

This step adds a feature. It gets its own page and approval before any code.

## Acceptance

- **One suite.** Every case of [deployment parity](requirements.md#deployment-parity-tests) runs with a built-in and a remote node. Values, order, row IDs, recomputed rows and errors are compared with each other, not only with an expected value. Both use the same `tl.lock`.
- **One suite per interface.** Disk and R2 pass the same storage tests. The built-in and the network node pass the same node tests, including late answers, lost connections and stopping.
- **The merge is tested on its own.** Random sequences of appends, edits, deletes and undo, with zero to many rows per input, are compared with building the table again from nothing. Block limits are tested at 2,047, 2,048 and 2,049 rows.
- **False reports are refused.** A node that claims a block of another table, a wrong count, a missing row or a file it was not given gets an error, and nothing is committed.
- **Every fixed problem has a test** that fails without its fix.
- **Speed.** No case is slower or makes more requests than the baseline of 2.1, and all [limits](requirements.md#reference-limits) hold. A cached run makes no storage request. Codec counters show no encoding between the coordinator and the built-in node. A part that misses this is taken back, as the [rollback rules](requirements.md#verification-and-rollback) say.
- **Memory.** Merging 1 million rows and 10 million rows peaks at the same level.
- **Size.** Lines are counted before and after each step and reported, tests separately.

## Risks

| Risk | What is done about it |
| --- | --- |
| Wrong row IDs or a wrongly kept row would damage results silently | The coordinator checks every report. Random tests against full rebuilds. One case moves at a time |
| The built-in node becomes slower, because its path now has reports and checks | They are direct calls on values already in memory. Measured in 2.1 and after each part. 2.5 decides whether the design holds |
| More requests to R2, because the two versions pack differently | One packer, tuned on both. Request limits are tests |
| Extra round trips for large old results | Pages are sent ahead. Tested at 200 ms |
| A new coordinator with an old node, or the reverse, during an update | The connection already starts with a protocol version, and another version is refused (`tl-net/src/wire.rs`). Every change this plan makes to the messages has to raise it |
| Cached results become invalid | The stored format of tables does not change. The list of changes gets a new part, and a list without it is read as "unknown". Nothing is recomputed because of this plan |
| A wrong list of changes would leave old values in a result | The list counts only if its two versions are exactly the ones used. Otherwise everything runs again, as today. Random edits are compared with computing everything |
| The plan stops halfway | Every step is complete on its own and removes what it replaced |

## Decisions needed

| Question | Suggestion |
| --- | --- |
| `force` when removing a project means "ignore dependent projects" on a laptop and "drop backup claims" on a server. | Two options with their own names |
| Secrets on a laptop are shared by all of an account's projects. On a server each project has its own. | Keep both, as an explicit setting |
| Protected branches are enforced only without a working copy. | Keep today's behavior, as a named policy |
| SQL that joins tables of two stores works only from a laptop. | Leave it out here |

## Small fixes outside the plan

These need no redesign and can be done at any time:

- Handle SIGTERM in `tl server` and let running work finish, as the local owner does.
- Let the three SDKs download data of another project before a run that needs it, as `tl run` does. A run through an SDK gets an answer it does not understand today. *Reported.*
- Delete the code in `tl-cli` and `tl-repo` that nothing calls, about 180 lines.
- `tl-node/src/{serving,warm}` holds 1,372 lines that only tests use. Services run through `tl-coord/src/project/online/`. Deleting it deletes its tests too, so it needs approval.

## Not part of this plan

- [Mixed nodes](#step-6-mixed-nodes), until they have their own page.
- Remote nodes for data on a disk.
- Keeping blocks after the row count changed in front of them. It would need a table format in which a block may start at any row.
- Removing the hidden commands `tl edit` and `tl __actor`. Speed tests use the first, and actors rely on the direct connection behind the second.

## Other pages this changes

Each change is proposed when its step is done:

| Page | Change |
| --- | --- |
| [Architecture](architecture.md#assembly) | The "Local" and "Hosted" drawing becomes the one above |
| [Runtime](runtime.md) | Value reuse threshold, merging in nodes, what a delete runs again |
| [SDK](sdk.md#data) | `coalesce_ms` and the 8,192 row limit |
| [Commands](cli.md) | Removal on R2, and later joining a node to a laptop |
| [Requirements](requirements.md#deployment-parity-tests) | The setups compared are built-in and remote nodes |
| [Crate boundaries](crates/README.md) | What `tl-stream` and `tl-table` own |
