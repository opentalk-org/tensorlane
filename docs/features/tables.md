# Tables

How `features/tables` lays out and writes a table's Lance dataset ([design.md](../design.md)
sections 3.3 and 8). The reading contract itself is in design section 8.

**Rows and cells.**
- New rows are appended: each commit adds fragments holding only those rows.
- A computed column's cells are written per fragment: the row's read address, else the
  `_id` index, gives each row's address. Each fragment touched gets one new data file for
  the column, written in row order from the new cells, the values it held for the other
  rows (read only when some rows have no new cell), and NULL for deleted rows; one Lance
  `DataReplacement` swaps the files in, or, for a column's first cells, one `Merge` adds the
  column with its files. Nothing is joined. Rows keep their order, so a table
  read with its columns is a sequential scan, and recomputing a column writes new files for
  the column and its cell keys (`__fg_key_c`) in each fragment it touches.
- A fragment holds at most 65 536 rows, so a commit of a few cells rewrites one small file.
- An edit of an editable table's row (`t.update`) writes its columns the same way. A
  `t.delete` marks the row deleted in its fragment.

**Table order.** Lance keeps a manifest's fragments in id order. Readers of a committed
version get table order (`_pos`) from the fragments sorted by their first live row's `_pos`
(`order.rs`):
- Every write stores its rows sorted by `_pos`. A source's rows of one commit are a
  fragment of their own (`Tables::sync_rows`), so a source that grows after a later one
  adds a fragment that sorts between theirs.
- The first `_pos` of a fragment is read once per process (one row of `_pos`, a
  `list<int64>` with no zone map) and kept while the fragment's files and deletions stay
  the same. A version whose id order is table order is scanned as Lance orders it.
- The unfiltered scans of `Tables` (`scan`, `scan_stream`, `scan_addressed`) read in table
  order: the table stage, its partition leases, its rereads. Filtered scans keep Lance's
  order, since they read through the indexes. SQL orders only by `ORDER BY`; the streaming
  readers sort by `_pos`.
- Fragments whose `_pos` ranges overlap read out of table order: rows an upsert replaces
  (deleted, then appended with their `_pos`) and every commit of a `by=` output, which
  spans its buckets. A split job's merge fails on them
  ([partitions.md](partitions.md)); see design section 10.

**Upserts by `_id`.** A commit sink writes rows idempotently by `_id`:
- Rows whose `_id` the table lacks are appended. Rows it holds are deleted and appended
  again, keeping their `_pos`.
- Which is which comes from one probe of the `_id` index per commit (`__fg_id_idx`, a BTREE),
  through each of its segments. Fragments it does not cover yet (at most 7) are scanned.
- The same `_id` at the same `_pos` is a retry: the later row wins. The same `_id` written by
  the same job at another `_pos` is a duplicate `_id`, an error, whether the two rows are
  in one commit or in two. A source or streaming call that yields one fails its job with
  a `DuplicateId` row in `fg.errors`.

**Compaction** (`Tables::appended`, `Tables::compact`). Each commit of rows adds fragments,
and every commit reads and writes a manifest listing them all. The process that commits a
table's rows compacts the table in the background after every 64 such commits, one
compaction per table at a time: the coordinator for commit logs and edits, the node runtime
for a job in test mode.
- Lance plans which fragments to rewrite: small ones into fragments of up to 65 536 rows,
  and the indexes follow the rows. Fragments the `_id` index covers and fragments it does
  not are compacted apart.
- Each planned rewrite is cut where its fragments stop following each other in table
  order, so a rewritten fragment holds a run of rows in table order and sorts where they
  were. A run of one fragment is rewritten only to drop its deleted rows. Lance gives the
  new fragment an id above every other; table order does not depend on it.
- The files are rewritten while commits go on. The compaction commits between this
  process's commits, under the table's write lock. When a commit since then rewrote one of
  its fragments or an index (another process's index fold), it plans again, up to 3 times.
- A cell write prepared on a rewritten fragment is refused as stale and prepared again
  ([partitions.md](partitions.md)). A cell's read address in a rewritten fragment no longer
  holds its row, so the cell finds its row by `_id`.
- Old versions keep the old files until retention removes the versions (hourly, once
  they are older than the window; [cache.md](cache.md)). A job yielding 1M rows in test mode (200
  ms commits, 1 455 versions) ends with 48 fragments instead of 1 299 and 12 MB of manifests
  instead of 111 MB, growing linearly with the commits. It stores 147 MB of data files
  instead of 53 MB and 156 MB of index files instead of 74 MB, because each fragment of
  65 536 rows is rewritten about 3 times while it fills (`benches/README.md`, "Compaction
  during a job").

**Indexes** (`indexes.rs`). The process that commits to a table maintains its Lance scalar
indexes right after the commit: on a cluster, the coordinator for what commit logs carry,
and the node runtime that wrote an edit for the edit.
- `__fg_id_idx` is a BTREE on `_id`, built at 50 000 rows or 8 fragments. `__fg_btree_<c>`
  is a BTREE on a column `Tables::set_index` names (`index=`, and `job` of the system tables
  in `docs/design.md` §8), built at the table's first rows.
- Every 8 fragments a BTREE does not cover get a delta segment of their own, so a commit's
  `_id` probe scans a bounded number of files however many commits came before. All
  segments are merged into one once the rows outside the largest reach 50 000 and a
  quarter of its rows, since a merge rewrites the whole BTREE; past 16 deltas, the deltas
  are merged into one.
- `__fg_zone_<c>` is a ZONEMAP (minimum, maximum and null count of each 8 192 rows) on every
  other column of type number, string, boolean, date or timestamp, system columns
  included. Lists, structs, binary and file columns get none. A table gets them at 65 536
  rows, and every 65 536 appended rows get a delta segment holding their zones. Segments
  merge as a BTREE's do, so each zone is written a bounded number of times, not once per
  fold.
- A column has one index: Lance answers a filter with the first index it finds on the
  column, and a zone map in front of a BTREE would turn an exact lookup into a scan of
  zones.
- Each pass commits once for the indexes it builds or drops and once per kind of fold
  (delta, merge of the deltas, merge of all). Another process maintaining them first is a commit conflict, taken as done.
- Rewriting a column's cells withdraws its indexes from the fragments rewritten (Lance
  does), so those rows are scanned until the next fold. Cells trickling into one fragment
  withdraw it again at each commit, so a zone map folds rewritten fragments only once they
  hold a quarter of its indexed rows, as a BTREE does; folding each one at once took the
  coordinator from 4.9% to 12% of a core (`benches/README.md`, "Zone maps and `index=`").
  A fold appends zones for the rewritten fragments and keeps the old ones: they can only add
  fragments to read, and the filter is checked on every row read.
- Compaction drops zone maps from the fragments it rewrites (Lance cannot remap them); the
  next folds read those fragments again.
- The `index=` list of a table (`Tables::set_index`) is held by the process that planned
  the job; a process that never saw it keeps the BTREEs the table has.
- Op caches (`cache:<op>`) and views kept as references get none.

**Python values** (`python/fieldgraph/tables/codec.py`). These types are stored natively and
decode as the same type:

| Python | Stored as | Field metadata |
|---|---|---|
| `None`, `bool`, `int`, `float`, `str`, `bytes` | NULL, Boolean, Int64, Float64, Utf8, Binary | |
| `datetime` (aware ones in UTC), `date` | Timestamp(us), Date32 | |
| `timedelta`, naive `time` | Duration(us), Time64(us) | |
| `uuid.UUID`, `decimal.Decimal` | Utf8 of `str(v)` | `fg.uuid`, `fg.decimal` |
| `Enum` member (also `IntEnum`) | Utf8 of its name | `fg.enum`: the class |
| dataclass | Struct | `fg.class`: the class |
| `dict` with str keys | Struct over the union of the keys | |
| other `dict` (int, UUID, enum keys; `{}`), a field annotated `dict[K, V]` | `list<struct<key, value>>` | `fg.map` |
| `list`; `tuple`, `set`, `frozenset` | List (a set sorted) | `fg.seq`: the type, for the last three |
| `Path` | Utf8 blob hash | `fg.blob` |
| arrays, tensors, NumPy scalars | below | |

Anything else pickles into a Binary column marked `fg.pickle`: other objects (`complex`,
`range`, an aware `time`, a class of a library), and a column whose values do not merge
into one type (an int and a str, a list and a tuple, members of two enums). SQL reads a
duration as an interval, a uuid as its text and a decimal as text to `CAST`.

**Arrays and tensors** (`python/fieldgraph/tables/tensors.py`):
- A NumPy array or a strided torch tensor is a struct `{data: list<T>, shape: list<int64>,
  dtype: utf8}` (field metadata `fg.tensor`): C-order elements, so other tools read the
  numbers. `dtype` names the value's own type (`float32`, `torch.bfloat16`); a torch
  `bfloat16` is stored as its `uint16` bits. A column holds one element type; mixing
  element types in one column pickles it.
- `pyarrow` arrays are Arrow lists (`fg.array`); NumPy scalars keep their type
  (`fg.npscalar`); mixed with Python numbers they are numbers.
- Decoding gives read-only NumPy views of the column's buffer; torch tensors are views in
  a worker process (its inputs are read-only mappings) and copies elsewhere.
- Cell keys hash a list of numbers as one digest of its elements widened to 8 bytes, so
  layout, device and integer or float width do not change a key, and a tensor costs one
  streaming pass over its bytes.

**Types across commits.** A column's type is the unification of every value it has stored:
- NULL adopts any type; integers widen to Int64; an integer meets a float as Float64.
- An integer outside Int64, or beyond 2**53 next to floats (Float64 would round it), is an
  error naming the column: at `p.table` for literal rows, in `fg.errors` for the row of an
  op's output, and a failed commit when the floats came in another commit.
- Struct fields are the union of both sides, and a field one side lacks is NULL there; list
  elements unify the same way.
- When a commit brings a wider type, the stored column is rewritten at it (in place, in its
  fragments). A type that does not unify (a string meeting an int) fails the commit,
  naming the column, unless one side holds only NULLs where the types differ.
- Lance stores no Null type. A column None in every row so far is stored as a NULL Utf8
  column marked `fg.none` (readers find it), struct fields None in every row are left
  out, and an empty list is a list of Utf8. Values in a later commit take over those
  NULL-only parts: the stored column is rewritten at their type, and a marked column also
  takes their metadata (a blob, a dataclass, a pickle).
