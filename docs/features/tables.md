# Tables

How `features/tables` lays out and writes a table's Lance dataset ([design.md](../design.md)
sections 3.3 and 8). The reading contract itself is in design section 8.

**Rows and cells.**
- New rows are appended: each commit adds fragments holding only those rows.
- A computed column's cells are written per fragment: the `_id` index gives each row's
  address, and Lance's `update_columns` writes the column as a new data file inside the
  fragment holding the row. Rows never move, so a table read with its columns is a
  sequential scan, and recomputing a column writes one new copy of it in each fragment it
  touches.
- A fragment holds at most 65 536 rows, so a commit of a few cells rewrites one small file.
- An edit of an editable table's row (`t.update`) writes its columns the same way. A
  `t.delete` marks the row deleted in its fragment.

**Upserts by `_id`.** A commit sink writes rows idempotently by `_id`:
- Rows whose `_id` the table lacks are appended. Rows it holds are deleted and appended
  again, keeping their `_pos`.
- Which is which comes from one probe of the `_id` index per commit (`__fg_id_idx`, a BTREE). A table
  gets it at 50 000 rows. Rows appended later are folded into it once the unindexed rows
  reach 50 000 and a quarter of the indexed ones. Smaller tables are scanned.
- The same `_id` at the same `_pos` is a retry: the later row wins. The same `_id` written by
  the same job at another `_pos` is a duplicate `_id`, an error, whether the two rows are
  in one commit or in two.

**Types across commits.** A column's type is the unification of every value it has stored:
- NULL adopts any type; integers widen to Int64; an integer meets a float as Float64.
- Struct fields are the union of both sides, and a field one side lacks is NULL there; list
  elements unify the same way.
- When a commit brings a wider type, the stored column is rewritten at it (in place, in its
  fragments). A type that does not unify (a string meeting an int) fails the commit,
  naming the column.
