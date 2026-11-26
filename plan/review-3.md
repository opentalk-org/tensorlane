VERDICT: REJECT

# Review 3 of the rewrite plan (2026-11-25)

Read: `plan/README.md`, `plan/interfaces.md` (in full except parts of §6-§7), the R8/"Version model"/R19/"Still unsettled" parts of `plan/risks-lance.md`, R4 of `plan/risks-fieldgraph.md`, LJ020 of `plan/latency-jobs.md`, UC021 of `plan/usecases-cluster.md`, `redesign.md` §4, `redesign-step4.md` §6-§7, `redesign-requests.md` §6f, `~/fieldgraph-handoff/correctness-backlog.md`, and the cited code and library sources listed under "Checked and correct". I did not read review-1 or review-2. Nothing was run.

Four blocking issues remain. Each is a rule or a data item the code needs and the plan does not give. Two of them can silently lose or resurrect rows (criteria 1 and 6), one drops a documented feature (criterion 2), and one makes a stated check impossible as specified (criteria 1 and 4).

---

## Blocking issues

### B1. Nothing orders messages across connections, yet every link now spans several of them

**What is wrong.** The plan spreads one peer's traffic over many TCP connections:
- path messages go over m = 18 path connections, as `Chunk` frames;
- bulk traffic goes over k (or k_open) connections;
- path and bulk links never share a connection.

Only the chunks of one message are reassembled ("by (message seq, chunk index)"). No rule says in which order whole messages from one sender are processed at the receiver.

req §6f asks for "Ordered delivery" (`redesign-requests.md:583`). The `Pipe` of interfaces §2.1 orders only the sender's results ("The next result in push order"). The plan defines no receiving half and no reorder rule.

**Where.**
- interfaces §2.1, `PipeOpts.stripe` (`interfaces.md:392-396`);
- the links table, `EdgePush` "yes for `Stored`" (`:441`) and `PublishLink` "over 263 KB on the bulk connections" (`:443`);
- §3.1, "Path messages after idle" (`:1435`);
- §3.2, `LeaseMore` "right behind `Lease`" (`:1459`) and `Chunk` (`:1460`);
- §11.2, "Fieldgraph messages after idle" (`:2321`).

**Evidence that it breaks things.**
1. **Edges lose rows.** `Inbox`'s generation and position checks are kept ("Generation check, last position passed per producer (E/split.rs:59-140)", `interfaces.md:1220-1224`). Today's `Inbox::deliver` does two things that assume in-order arrival:
   - it marks a range `ended` on the end message;
   - from then on it returns `Ok(())` for any batch of that generation (`crates/node/src/execution/split.rs:68-70`, `:82-86`).

   `Stream.sent` also drops "a resent row at or before" the last one passed (`:131-135`). On a striped `Stored` edge, the end message or a later batch can overtake an earlier batch on another connection. That batch is then dropped silently.

   The cumulative `Ack{seq: s}` "all requests ≤ seq" (`interfaces.md:345`, `:1457`) is undefined while seqs below s are missing. Acking it frees the sender's spill references (LT023) for batches that never arrived.
2. **A withdrawal can land before the rows it withdraws.** `drop_after` withdraws published rows "by a `DeleteRows::CallAfter` part that the coordinator orders after their Append" (`:1296-1299`), naming the fragment by `FragmentRef::Base(path)` of "an Append not yet acked" (`:547-549`, `:552-555`). Consider:
   - publish n carries that Append and is over 263 KB, so it goes on the bulk connections;
   - publish n+1 is small, carries the Delete, and goes on the path connections.

   Publish n+1 can arrive first. §5.2 handles each publish on receipt and commits per part. Its only ordering rule is that a waiting lower seq is not dropped (`:1717`). `DependsOn` has no "earlier seq of this node" variant (`:557-570`).

   The coordinator then either cannot resolve `Base(path)` or commits the Delete in an earlier cycle than the Append. The withdrawn yields become visible, which breaks FRI 14, the rule §11.7 claims the one-`Update` cycle guarantees (`:2364`).
3. **Followers can see versions out of order. This is a known bug coming back.**
   - `Committed` notices carry rows ≤ 256 KB. They are chunked when over 14 KB and pushed when an edit's commit *starts* (`:589-603`, `:2322`).
   - A large notice for v(n) can therefore arrive after a small one for v(n+1).
   - correctness-backlog item 2(b) is this class of bug: "concurrent edits of one table were recorded ... out of commit order, and a journal ignores an edit older than its latest, so the edit's rows never got cells" (`~/fieldgraph-handoff/correctness-backlog.md:289`; `docs/features/workers.md:64-66`, "edits must reach it in commit order").
   - The plan's only follower rule is "on every later `Committed` diffs" (`:2375`).
4. **Control messages can overtake the lease.**
   - `LeaseMore`, `Peers`, `Cancel`, `SecretRevoked` and `JobDone` are separate messages on the same 18 sockets.
   - A one-frame `Cancel` or `Peers` can arrive before a chunked `Lease` is reassembled. Which one wins is not specified.
   - The cancel of an unknown job may be ignored, so the job then runs.

**Fix.**
- Specify the receiving half of `Pipe`. Each (sender, pipe) gets one sequence number. The receiver releases messages in that order, using the reused `ReorderBuffer` (`execution/reorder.rs`) with a memory and spill bound. A cumulative `Ack` covers only the contiguous prefix.
- Say which message kinds share one ordered stream per peer: at least `Lease`/`LeaseMore`/`Peers`/`Cancel`/`JobDone`/`Committed`, and one node's publishes per (job, generation).
- For publishes, keep §11.7's out-of-order commit of plain parts and narrow the rule: a part that names `FragmentRef::Base`, or a `CallAfter` withdrawal, waits for the seq that holds the referenced Append, for example through a new `DependsOn::Seq{seq}`.
- For followers, `Committed` gains `prev_version`: the last version notified to this receiver for this table. Notified versions are not consecutive (only cycle-final versions are sent, and maintenance versions are not), so "wait for v−1" would hang. The receiver buffers a notice until its `prev_version` has been seen.
- Add tests:
  - a striped edge whose end arrives first;
  - a withdrawal publish that overtakes its Append;
  - two edits whose notices arrive reversed.

### B2. Nodes cannot write op files: no field ids, and `AddColumns` commits too late

**What is wrong.** Nodes PUT base and cell files during the job, and each names Lance field ids (`WireDataFile.fields: Vec<i32>`, "field for field" of lance-table `DataFile`, `interfaces.md:525-538`). For a new op column, those ids exist only once `add_columns(AllNulls)` has committed. The plan commits it "before the job's first wave" (§5.3 step 0, `:1740`; §11.9 `:2423`). That is after the lease went out and while nodes are already writing.

The plan gives no output schema to the node:
- `LeaseSpec` has `inputs: InputHead` for *input* tables only (`:626-627`, `:654-662`);
- `Tables` heads are "coordinator only" (`:721`);
- `write_cells(store, table, fragment, op, cells)` has no schema argument (`:742-743`);
- tables a job only writes (1→N outputs, yields tables, `fg.*`, caches) have no head on the node at all.

risks-lance R6 leaves the timing open itself: "when the op is defined or planned (before the job's first wave, or as the first commit of the table at job start)" (`risks-lance.md:417-419`).

**Why it blocks.** The coder must invent who assigns the field ids and how the node learns them. Some choices cost steps the plan does not count:
- **Commit `AddColumns` before the lease.** This adds 2 CS steps plus a manifest-sized Merge transaction to the boot of every first run of a new column. It is not in §11.1.
- **Pre-assign the ids in memory and send them in the lease.** The plan must say so. It must also say what happens when a foreign writer's conflict (§5.3 step 5) or a second job's `AddColumns` moves `max_field_id` first.

**Fix.**
- Cheapest option, if it holds: let the coordinator set `WireDataFile.fields` when it takes a part. This works only if the Lance v2 reader maps a file's columns through `DataFile.fields` and `column_indices` rather than through ids stored in the file. That is unverified; it can be settled by reading the v2 open path in `lance-13.0.0/src/dataset/fragment.rs`. B2 then shrinks to a one-line rule, with no extra steps on the path.
- Otherwise, add the table schema with field ids for every table the lease writes, for example `LeaseSpec.outputs: BTreeMap<String, OutputHead{schema bytes, version}>`. State who assigns new ids and when, and count `AddColumns` on the paths where it runs.

### B3. "Types across commits" has no mechanism in the new commit path

**What is wrong.** The feature is documented and kept:
- "A column's type is the unification of every value it has stored: ... integers widen to Int64; an integer meets a float as Float64 ... Struct fields are the union of both sides" (`docs/features/tables.md:174-180`);
- "rows adding a column, a column's first cells, cells widening a column's type" (`docs/features/partitions.md:118`);
- "Rows that add or widen columns travel with the commit and the coordinator writes them" (`docs/features/workers.md:68-69`);
- case UD006, a retyped sibling struct field (`usecases-storage.md:233-244`).

In the rewrite:
- nodes write files with the types they hold;
- the coordinator commits one `Update` per cycle;
- `Maintenance` has `AddColumns`, `Rewrite`, `CreateIndex`, `DropIndex`, `DropColumns`, `Overwrite` and `Restore` (`interfaces.md:806-814`, `:2411`), but no retype or column rewrite;
- §6.6 maps the feature only to "S `tables/*`" (`:1999`);
- `tables/schema.rs` is listed as "type unify, retype" (`:133`) with no function, caller or commit kind.

The plan does not say:
- what happens when a node-PUT cell file has Float64 for a column stored as Int64;
- what happens when a new struct field appears mid-job while other nodes write files with the old schema;
- who rewrites the existing fragments;
- how that rewrite is ordered against the job's in-flight parts on the per-table queue.

**Fix.**
- Define the widening flow: where it is detected (node, or coordinator at `take`), the `Maintenance` kind that rewrites the column, and how parts written under the old type are cast or refused.
- Give its request counts and tests: an int column meeting a float mid-job on two nodes; a new struct field in a later commit.

### B4. The duplicate `_id` check has no ids to check for node-written parts

**What is wrong.** §5.2 step 2b and §11.7 check "editable appends, source/writer rows whose `_id` the user gives, and 1→N yields with `key="id"`". The coordinator compares them against "ids of parts received and not yet committed" and `__fg_id_idx` (`interfaces.md:1721`, `:2367`; risks-fieldgraph R4 "The coordinator's commit checks across parts", `risks-fieldgraph.md:366-369`).

But `Part` carries no ids (`:481-497`): only `table`, `kind`, `files`, `inline`, `pack`, `deletes` and `depends_on`. Every part over 256 KB is a node PUT (§3.1 `:1434`). A source or 1→N output of any size therefore reaches the coordinator as file names only. The coordinator has two options, and the plan specifies neither:
- **GET the `_id` column of each file.** This is not counted in §11.10 and is a coordinator read of table bytes, which K-COORDREAD excludes.
- **Have the ids ride the publish.** No field or byte budget is given. For a 1B-row source this is ≈ 32 GB of ids through the coordinator's link, against the 20% inline budget of §5.2 step 4.

Two more gaps:
- The unindexed-tail id set (≤ 65,536 per table) is not rebuilt in §5.6 after a coordinator restart.
- The 1B-row cost (the coordinator probes 1B ids against ≈ 45 GB of pinned pages) is in no throughput case.

UD079 (`usecases-storage.md:1417-1425`) also says only that the coordinator "checks each publish's `_id`s", with no carrier.

**Fix.**
- Pick the carrier. For example:
  - `Part.ids: Option<u32>`, a body index of the sorted id column or its 16-byte hashes, with a bound;
  - or ownership by id hash: yields with given ids are routed by `hash(_id)` to one checking node per partition, so the coordinator checks only edits.
- Count it in §11.10, add the restart rebuild to §5.6, and add a 1B-row throughput line.

---

## Non-blocking issues

1. **Stale code-facing doc comments in §2.3.** They still describe one Lance version per entry, which §5.3 step 2 and §11.7 supersede:
   - `CommitBatch` "at most one transaction per entry below, ... each its own Lance version" (`interfaces.md:791-792`);
   - `Committer::commit` "One Lance transaction per non-empty entry ... Returns the version after each transaction" (`:818-823`);
   - `transactions()` "several DataReplacement field sets count one each" (`:824-827`);
   - `PartKind` "One transaction kind per part" (`:499`);
   - §5.3 step 2.4 and the `k_t` paragraph "A cycle with 3 ops ... makes 3 DataReplacement versions in sequence" (`:1746`, `:1750`);
   - §4.2 "one transaction per op's field set" (`:1588`).

   Coders write from these signatures. Rewrite them to the one-`Update` model (`transactions()` = 1 + `AddColumns` + maintenance), and delete the superseded paragraphs rather than annotating them.
2. **What happens to a node's `PublishLink` during a coordinator outage over 70 s is unspecified.** `PublishLink` has the edge deadline `DEAD_PEER + EDGE_GRACE` = 70 s (`:432`, `:443`). After it "the edge is cut and the coordinator moves the reader or fails the job", which has no meaning when the coordinator is the peer that is down. §5.6 and UC021 expect the node to keep its spill and resend on rejoin (`:1837`; `usecases-cluster.md:431-436`). Say that a `PublishLink` deadline only pauses writers ("publish buffer full") and keeps the spill.
3. **Pacing never applies.** §5.3 commits at once while "someone waits (a client `wait` ...)" (`:1738`). Almost every `p.run` has a client in `wait` for the whole job, so the `commit_interval` pacing that LJ020 relies on (`latency-jobs.md:678-682`, "at most once per `commit_interval` per table while nobody waits") never applies during a job. Count a client `wait` as waiting only after `lease_done`, or say why back-to-back cycles are fine at D (50 per second per table, each rewriting a manifest of ≤ 219 KB).
4. **`k_open` is described both ways.** It is "open to each peer it streams to" and also "per node over all peers (shared through `PipeBudget`)" (`:2319`). `PipeOpts` stripes requests over k but keeps k_open open (`:392-393`). The ramp formula (4 round trips) holds only if one transfer to one peer uses all k_open connections. Say which. I checked the numbers and they are right: 803 and 2,911 connections, ≈ 116 MB; LJ022 2.28 s; LJ058 675 ms.
5. **LJ016 at D.** The plan says 620 ms, and I could not reproduce that number. My recompute, step by step:

   | Step | Link | ms |
   |---|---|---|
   | submit ½ | client↔coordinator | 75 |
   | lease ½ | NC | 75 |
   | input read 1 | NS | 170 |
   | 2 hops ½ each | node↔node | 150 |
   | publish ½ | NC | 75 |
   | data ∥ txn 1 | CS | 20 |
   | manifest 1 | CS | 20 |
   | reply ½ | coordinator↔client | 75 |
   | **Total** | | **660** |

   With the rows in the lease (no input read) it is 490. Both pass against 1,220. Fix the number or show the derivation.
6. **New CLI options are used but never specified.** `fg node --bandwidth` (§2.1 `PipeBudget` `:399-400`; §11.2 `:2326`) and `fg server --check` (§11.3 `:2337`) exist in neither §6.5 nor today's clap (`apps/fg/src/lib.rs:40-64`). Add them with their types and defaults, or derive the values without flags.
7. **Criterion 5 is only partly met for R13.** risks-lance "Still unsettled" leaves R13 "partly settled; root queue not traced ... readable in `LIO/scheduler.rs` (no run needed); not read". The plan's counts use only merging within one `submit_request`, so no verdict depends on it. Read it anyway, or state that nothing relies on merging across requests.
8. **Index deltas.** `OptimizeOptions::append()` is `num_indices_to_merge: Some(0)` (`lance-index-13.0.0/src/optimize.rs:78-84`), which indexes every unindexed fragment. A delta therefore takes all entries unindexed at that time, and the cadence batches itself when the queue is behind. Say this in §4.3: "whenever 65,536 entries are unindexed" reads like fixed-size deltas, and fixed-size deltas would cap a cache at ≈ 218k entries/s at C (65,536 entries per 300 ms commit).

---

## Checked and correct (read in source)

- **DataReplacement** requires one field set per transaction. A field the fragment lacks is appended as a file: `lance-table-13.0.0/src/transaction/manifest_build.rs:1250-1350`.
- **Fragment ids:**
  - New fragments with id 0 get `max_fragment_id + 1` and up, and non-zero ids are kept (`manifest_build.rs:126-140`, `:695-698`).
  - `max_fragment_id()` falls back to the fragment list (`format/manifest.rs:456-463`).
  - So coordinator-assigned ids are safe, including id 0 on an empty table.
- **Plan constants match today's code:**
  - `DEAD_PEER` = 10 s (`crates/protocol/src/transport/liveness.rs:14`);
  - `FG_REJOIN_GRACE_MS` default 10,000 (`crates/coordinator/src/server.rs:321-329`);
  - `check_generation` accepts an unknown job (`_ => Ok(())`, `crates/coordinator/src/server/leases.rs:790-809`), which the plan fixes.
- **object_store 0.14.2 behaves as claimed:**
  - `PutMultipartOptions` has no `mode` (`object_store-0.14.2/src/lib.rs:2016`);
  - `pool_idle_timeout: None` by default (`client/mod.rs:397`).
- **Lance commit behaviour is as claimed:**
  - `with_transaction_file_disabled` is `#[cfg(test)]` (`lance-13.0.0/src/dataset.rs:4150-4155`);
  - `MAX_INLINE_TRANSACTION_BYTES` = 20 MiB (`src/io/commit.rs:403`).
- **Lance upload and retry settings:**
  - `LANCE_UPLOAD_CONCURRENCY` and `LANCE_INITIAL_UPLOAD_SIZE` are read from the environment (`lance-io-13.0.0/src/object_writer.rs:33`, `:55-69`);
  - the reader's `do_with_retry` exists (`object_reader.rs:119`).
- **Recomputed gate cells match the plan:**
  - A allowances, e.g. boot 0.8 × 1.2 = 0.96 → 1.0 ms;
  - C rerun 450 against 600;
  - D boot done 340-510 against 980;
  - D rerun 190 against 280;
  - edits at D 190;
  - LJ040 C 600 / D 340;
  - k_open and ramp arithmetic (non-blocking item 4);
  - the D allowances under §11.1's rule (round to the shortest link on each case's path): 900 and 1,050 for the boot and case 3 first-row paths, whose links are all 150 ms or more, and 150 per hop; 980, 280, 560 and 1,240 for paths with a CS commit. No verdict flips.
