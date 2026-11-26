VERDICT: REJECT

# Review 6 of the rewrite plan (2026-11-25)

**What this review covers.**
- **Read:**
  - plan/README.md;
  - interfaces.md §1, §2.1-§2.2, §2.3 up to about line 1000, :1425-1460 of §2.6, §3, §4, §5, §6, §8 and §9;
  - redesign-requests.md §1-§6g, redesign-step4.md §7, redesign.md §4;
  - risks-lance.md (the R5, R8 and R19 "settled" sections), risks-network.md;
  - the correctness backlog, `benches/cluster_sim.py`;
  - the Lance 13 and object_store 0.14.2 sources named below.
- **Not read:**
  - the rest of interfaces §2.3 and §2.4-§2.7 (about :1000-1658), §7 and §10;
  - coverage.md, the usecases-* and latency-* files, risks-fieldgraph.md, notes-digest.md.

  Issues may remain in those parts.
- Numbers were recomputed where cited. No other review file was read.

Prefixes: `LT/` = `~/.cargo/registry/src/*/lance-table-13.0.0/src/`, `L/` = `lance-13.0.0/src/`.

## Blocking issues

### B1. Widening a column through a Lance `Merge` is refused by Lance at commit (criteria 1, 5, 6)

- **What is wrong.**
  - The plan's widening rule gives a widened column new field ids for its whole subtree.
  - It tombstones the old ids, and writes a cast file only for "every committed file that holds them".
  - This is in interfaces §4.2 "Types" rule 2, §5.3 step 2.2/2.4 and `CommitBatch.widen` ("every committed file of it cast").
  - A struct that gains a child is handled the same way, by re-id of its whole subtree.
- **Evidence.**
  - `merge_schema_valid` (`LT/transaction/validate.rs:257-357`) checks every field whose id is new but whose path existed before. It requires `fragments.iter().all(|fragment| fragment.files.iter().any(|file| file.fields.contains(&field.id)))` (`:340-353`). Otherwise it fails with "Merge operation remaps existing field ... Every proposed fragment must materialize the new field id".
  - The other route, the same id with a changed type, needs `is_field_binding_fully_rewritten` (`:359-385`). That has the same every-fragment rule.
  - The check runs on the plan's commit path. `CommitBuilder`, whose `with_skip_auto_cleanup` the plan relies on (`L/dataset/write/commit.rs:230`), calls `validate_operation` before every commit (`:420-425`). `validate_operation` routes `Operation::Merge` to `merge_schema_valid` (`LT/transaction/validate.rs:51-56`).
  - So widening fails whenever a fragment of the table holds no file of that column. That is the common case:
    - an op computed incrementally;
    - a `limit=` run;
    - rows appended since the column was last computed;
    - the cycle's own new fragments whose op has not run.
  - No plan file mentions this validation: grep for `materializ` and `merge_schema_valid` finds nothing in the risk files.
- **Fix.**
  - Specify that a widening `Merge` writes a one-column file of the new id for every fragment that lacks one: cast values where they exist, all-null where they do not.
  - Alternatively, choose a widening scheme that does not re-id fields.
  - Restate the request terms in req §6c "widening a column" and interfaces §9.6. The cost is +1 PUT per fragment without the column, plus the cast GET/PUT per committed file, not "+2 per committed file".
  - Add a use case for widening on a table where only some fragments have the column.

### B2. The edit notice at commit start has no complete specification and breaks the "committed only" rules (criteria 1, 6)

interfaces §5.3 step 6, "Edits notify at commit start", sends `Committed` for an edit before its commit lands. Several of the things this needs are missing or contradict other rules.

1. **`DependsOn::Version` is used but not defined.**
   - It appears at interfaces.md:2088.
   - The `DependsOn` enum (§2.2, :619-631) has only `BlobPack`, `Rows`, `Call` and `Cells`.
   - §5.4 gives a "met" rule for those four only.
   - The LJ044 verdict in §9.4 (warm C 675 / D 265) rests on this overlap.
2. **The "rewind notice" has no carrier.**
   - It is used at :2071 (voided parts at take) and :2088 (failed edit).
   - No message in the §3.2 table carries it.
   - No node-side rule (§2.6) says which parts, stages or edge rows to redo, or from which head.
   - A coder cannot write it without inventing a protocol.
3. **`Committed` cannot express what this rule sends.**
   - It needs "announced, not yet committed", and "the version it took, **or none**".
   - But `Committed.version` is a plain `u64` with no state field (§2.2, :652-670).
   - A receiver cannot tell an announcement from a commit. Nor can it tell whether a second notice follows on success.
4. **It contradicts other rules.**
   - §5.4 "Across tables": "Committed notices, `ControlPlane::head`, node SQL heads ... resolve ... to the versions `table_versions` marks `cycle_end`; the coordinator moves heads only to those."
   - §5.4: "Committed-only readers hold pushed rows until the `Committed` notice that covers them (LJ063)."
   - A node that both follows a table and serves SQL on it (P16), or a committed-only reader on it, would release or serve an edit that may never commit.
5. **The follower may read a data file that does not exist yet.**
   - The notice leaves when the data file PUT starts (step 4.1: data ∥ txn).
   - An edit over the 256 KB `Committed.rows` cap makes the follower read a data file that may not have been PUT yet.
   - That read gets a 404, and its handling is unspecified.

- **Fix.** Either:
  - drop the early notice. req §6d P prices the after-commit route at C 825 / D 305 against the allowed 1,350 / 500, so the warm case passes without it. Only the after-idle case with a 256 KB edit needs recomputing;
  - or specify all of the following:
    - the `DependsOn::Version` variant and its "met" rule;
    - a `Committed` state field (announced / committed / aborted);
    - a `Rewind` message with its fields and the node-side redo rule;
    - which receivers get announcements (followers only; never SQL heads or committed-only readers);
    - that the notice waits for the data PUT, or carries the rows, whenever the rows exceed 256 KB.

### B3. The 0.2 ms (A) verdicts are not demonstrated (criterion 3)

- **What is wrong.**
  - Every A row of interfaces §9.5 says "pass". The A paths count round trips and the framework CPU budget only.
  - The store's own service time per request is never counted.
- **Evidence.**
  - The gates are measured on the simulated cluster (redesign.md §4: "the simulated cluster"). Its store is a moto S3 server, a Python WSGI app (`benches/cluster_sim.py:5`, `:426-470`).
  - The plan keeps that bench: interfaces §6.6 says `benches/cluster_sim.py` is an "unchanged bench; runs the new binaries".
  - No plan file mentions moto except one env-var note (usecases-cluster.md:1156).
  - The bench's store log rounds the time in the store to whole ms (`:.0f`), so it cannot show a margin of a few µs.
  - **Rerun, nothing new** has an allowed time of 0.8 ms. Its path is ½ + 1 + 1 + ½ = 0.6 ms, plus a CPU budget of 0.19 ms = 0.79 ms. That leaves a 10 µs margin, with two sequential store requests on the path (data ∥ txn ∥ tags, then the manifest).
  - Any store service time above about 5 µs per request breaks the gate.
  - **Boot, done** has 2.2 ms allowed against 1.6-1.8 ms of path plus CPU, with two sequential store steps. The same applies to it.
  - The CPU budgets themselves are unmeasured: §9.5 says "checked by step 8.7", and risks-lance "R5 settled" says "its time is the one part that needs a run".
  - The budgets include one Lance file write, a txn and a manifest encode in 70 µs, and the client's `p.run` in 60 µs including a stat of every bundle file. Neither figure is derived from source.
- **Fix.** Either:
  - price the store's per-request service time into the A paths and show the margin per case;
  - or name a bench store fast enough and amend the §6.6 row.

  Without one of these, "every gate met at 0.2 ms" is asserted, not shown.

### B4. Cross-node `Bounded` edges are not striped: bulk bytes on the path connections, throughput capped (criteria 1, 4)

- **What is wrong.** The `EdgePush` row of interfaces §2.1 (:478) says "Stripe: yes for `Stored`, no for `Bounded`".
- **What "not striped" means.** `PipeOpts.stripe = false` is defined as "the peer's m = 18 path connections" (§2.1, :382-386). The same field says "Path and bulk links never share a connection". A `Bounded` edge therefore puts bulk edge bytes on the path connections, against that rule. Stored-edge acks, `Chunk` frames and other node↔node path messages then queue behind those bytes.
- **Evidence for the cap.**
  - With the plan's 3 MiB usable payload per connection, 18 connections carry about 54 MiB per RTT, about 380 MB/s at 150 ms. That is about 30% of 10 Gbit/s, against the 62.5% the throughput gate allows (req §6g).
  - The plan keeps `EdgeKind` from today's `edge.rs` and gives no other rule for choosing it.
  - Today an edge is `Bounded` when its consumer's output is not stored (`crates/node/src/execution/runtime.rs:719-727`). Cross-node `store=False` chains therefore get this cap. Examples: the S3 trainer feed, and small blobs riding the edge (P12).
- **It contradicts:**
  - req §6e ("push stream ... striped over k connections");
  - req §6f ("Bulk transfers (edges, ...) stripe");
  - interfaces §9.5 row 4 ("a batch over 14.6 KB is striped over the edge's open connections").
- **Fix.** Put `Bounded` edges on the bulk connections and stripe them like `Stored` ones. `PipeRecv` already restores order, and the window stays capped by the receiver's memory share. If there is a reason not to, state it and give the throughput bound per case.

### B5. Contradiction in the wave rule for blob-dependent parts (criterion 1; cheap, but must be resolved before coding)

- **What is wrong.** §5.4 says two contradictory things:
  - "two tables with a `DependsOn` between them are never in one wave (the dependent one waits for the other's commit)";
  - the `BlobPack` rule in the same section: "The dependent part may be taken and its txn file written in the same wave; only its manifest waits".
- **Why it matters.** The coder cannot tell which to build. Step counts of req §6d H, J and X differ by one step between the two readings. No gate verdict flips.
- **Fix.** State one rule.

## Non-blocking issues

- **Counter block arithmetic (interfaces §4.7 rule 2).**
  - ¾ × 2^40 / 10^9 per hour = 825 h, about 34 days, not "94 years".
  - It has no effect on design, since the next block is reserved in the background.
- **Stale numbers inside redesign-requests.md.** README precedence resolves these, but req §6 (trace checks) and §6c (caps) are what the implementation will be tested against, so the stale values will report false failures. Fix them in place:
  - §4 row "4. One row, 3 ops" says 27 store requests, 10 steps and 1.50 s. §6c and §6g say 23, 9 steps and 900 ms.
  - §6d A says 3 steps and 0.30 s. §6c, §6g and interfaces §5.5 say 450 ms with the `calls_recent` Append. §6c names the table `fg.calls`; interfaces says `calls_recent`.
  - §6d F's body still derives 13 steps.
  - P7's text still describes `add_columns` at job start.
- **`LANCE_USE_VERSION_HINT=0` in test mode.**
  - It is set only by `fg node` and `fg server` (§2.1 "Lance's own writers", §6.7).
  - Test mode commits on the local filesystem, where `uses_version_hint` is true (`LT/io/commit.rs:345-347`). Each commit then writes a hint file.
  - Fix: set it in `_native` before the first Lance call too.
- **LJ057 at D, cold, is left unsettled.**
  - interfaces routes job refs through `ControlPlane::head` over `Pipe<Control>` (§2.2, §3.3 `head`). That is the +1 NC route.
  - req §6g's row prices that route at 640 ms against 600 allowed: "with +1 NC for the version D cold is 640: miss".
  - interfaces §9.4 never decides LJ057. By the plan's own arithmetic it is a miss at D cold.
  - It is a derived gate, not in redesign.md §4 or s4 §7, so it is non-blocking. Settle the version source or record the miss.
- **`Committed.blobs` fan-out (§4.4, §9.6).**
  - Every `blobs.lance` cycle sends up to 256 KB to every node holding a lease of the project. Cycles run back to back, since trigger (a) fires on any `BlobPack` dependency.
  - At 100 nodes that is up to 25.6 MB per cycle of coordinator egress.
  - It is outside the 20% inline budget and is not bounded per second (memory note `plan-ahead-for-scale`).
  - Fix: give it a rate or budget.
- **16 blob prefixes.** S3 splits partitions by sustained load, not by `/` delimiters, so 16 prefixes do not give 16 × 5,500 GET/s at once. The plan already marks R2/GCS unverified; S3 belongs there too.

## Checked and found sound

The following claims were checked against source and hold. None is blocking.
- R8: one `Update` carries deletes, op files and new fragments (`LT/transaction/manifest_build.rs:810-858`; first entry per id kept; files with no live field dropped).
- `with_serialized_manifest`, `data_file_columns(version, schema)`, `with_skip_auto_cleanup`, the `LANCE_USE_VERSION_HINT` switch, `with_transaction_file_disabled` being `pub(crate)`, `MAX_INLINE_TRANSACTION_BYTES` = 20 MiB.
- The txn PUT before the manifest PUT in `commit_transaction` (`L/io/commit.rs:1643-1700`).
- `do_with_retry` with 3 retries (`lance-io object_reader.rs:118-133`).
- object_store 0.14.2 `pool_idle_timeout` None and `with_pool_idle_timeout`, and no `mode` on `PutMultipartOptions`.
- Recomputed and found to match: k = 60 / 48 / 217; k_open = 803 / 2,911; LJ022 2.28 s; LJ058 675 ms; LJ016 C 900 / D 660; boot done C 600-750 / D 340-510; speech C U + 600 / D U + 340.
- `table_version` and `table_uri` are not in `__init__.pyi` or the docs, so deleting them keeps the API.
