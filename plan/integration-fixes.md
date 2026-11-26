# Integration fixes to apply once all crates are written (2026-11-25)

Collected while crates are being written in parallel; applied in one pass after the last crate
checks, so no two agents edit the same files.

1. **Extra request at `fg.project` connect (owner rule: requests only go down).** `_native`
   `Cluster::open` asks `store_uri` in a separate request. Put the store uri in the join/Hello
   reply instead (fg-protocol message field + coordinator fills it) and delete the request.
2. **`client.rs` over its cap (519 vs 452).** Move the upload helper into
   `fg-protocol::transport::data` as spec §3.8 places it (`upload(peer, id, bytes, files)`), then
   `Cluster::put_blobs` into link.rs; have the coordinator build `WorkerRow` from `{spec}` as the
   plan says (−7). Re-count; cut what remains to the cap.
3. **`keep=` columns in `p.sql` read under the new code's key.** `RecipeRow` lacks `op` and
   `rest`. Give the `sql` path the recipes dict (or `RecipeRow.op`, `.rest`) and apply the
   coordinator's `kept_keys` mapping there (`(op, key)` → kept key → `Key::call_base(kept, rest)`),
   as today's `crates/store/src/sql/engine.rs:252-286` does.
4. **`"<t>": {schema, op}` recipe entries are dropped.** Add a schema input to
   `SqlEngine::sql_with` and the coordinator's `sql` arm so a declared table type reaches SQL
   before its first rows.
5. **Blob gc missing** (`Blobs::prune` no-op; gc does not sweep `blobs/`), and
   `Maintenance::Move` does not copy blobs. Feature gaps from the store writer.
6. **Store below spec:** `probe_index` ignores `IdPages`; coverage digest re-checks whole
   fragments after one delete; `changed_ids` one pass; `input_head` always sends the manifest;
   `write_contract` local roots only.

## Features dropped to fit the line budget (must be restored; features win over budget)

The coordinator trim dropped planned behaviour and packed lines past 100 characters to meet the
count. Both break owner rules ("not allowed to reduce features"; no gaming a constraint). Restore
every item, run `cargo fmt`, then count honestly:
- commit path: column widening (`Maintenance::Widen`), `fg.codes`, `_cursor` on inline parts,
  failed counts;
- restart rebuild: id tails, empty-catalog extras;
- `fg.edges` on a cluster (needs a builder in fg-store);
- diagram: per-op output boxes, `replaced` marks, tensor cells, last run per box;
- placement: per-root visibility, separate GPU / memory / host refusals;
- planning: `by=` hits and resume points for every bucket, `JobPlan.slices`, `CacheHead.tail`;
- node-control: the 64 MiB hold rule; live system-table leases get full `Committed` notices;
- `readable` (cross-organisation SQL), `not_shared`, `streaming::code_key` wired in.
Same check for store, node, protocol, graph, apps, python: grep every `plan gap:` that says
dropped / not built / simplified / always empty / never called, and restore it.
- apps/ui (from the ui/apps writer): `fg graph --rows` ignored (`Backend::graph` takes no row
  count); `fg gc` cannot print dropped column names (`Collected.columns_dropped` is a count); the
  `fg node …` ready line prints the host id where the node id was; `Params` has no None / JSON
  constructor for `params: null`; `Blobs::path` looks only in the disk cache.
- protocol helpers the plan assumes: public `random_u64`, a shared `Upload` helper,
  `Pipe<ActorCall>` keeping push order, an SQL replies → batch stream helper; coordinator
  `register_worker` taking `{spec}`. With these, `apps/py/src/client.rs` (519 vs cap 452) shrinks.
