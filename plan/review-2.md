VERDICT: REJECT

# Review 2 of the rewrite plan (2026-11-25)

Read: plan/README.md, interfaces.md (sections 1, 2.1, 2.2, 6, 8, 9, 10 in full; the rest in part),
risks-network.md, risks-lance.md R2, R3, R5, R12, R16 and "Still unsettled", latency-jobs.md
LJ021, LJ026-LJ029, latency-throughput.md LT053, usecases-api.md UA002, redesign.md §4,
redesign-step4.md §7, redesign-requests.md §6g, the owner's memory notes and
~/fieldgraph-handoff/correctness-backlog.md. Nothing was run. Sources checked: lance-13.0.0,
lance-table-13.0.0, lance-io-13.0.0, object_store-0.13.2, /proc/sys/net, today's code.

What holds up (checked, not taken from the plan): object_store 0.13.2 `PutMultipartOptions`
has no `mode` (`object_store-0.13.2/src/lib.rs:1813-1830`); Lance awaits the txn PUT before
the manifest PUT (`lance-13.0.0/src/io/commit.rs:1686-1690`, `:1761`) and writes the index
section first in the manifest file (`lance-table-13.0.0/src/io/manifest.rs:183-208`);
`skip_auto_cleanup` guards the cleanup hook (`commit.rs:1568-1578`);
`LANCE_UPLOAD_CONCURRENCY` defaults to 10 (`lance-io-13.0.0/src/object_writer.rs:30-38`);
`with_serialized_manifest` exists (`lance-13.0.0/src/dataset/builder.rs:295`);
the kernel values in risks-network.md match /proc (tcp_wmem max 4194304, rmem max 33554432,
slow start after idle 1, reno/cubic). Recomputed and correct: slow-start extra round trips
(14.6 KB × (2^n − 1) ≥ S: 179 KB → 3, 256 KB and 300 KB → 4, 5 MB → 8), 1e9 / 2^21 = 476.8
fragments, 541 × 330 B = 179 KB, k = 36 at 1 GB/s × 150 ms and 45 at 10 Gbit/s, the §6g
"allowed" values (807 × 1.2 = 968.4 → 980, 307 × 1.2 = 368.4 → 380, 800 × 1.2 = 960 → 1,050,
1,033 × 1.2 = 1,239.6 → 1,240), LJ020's 5 / 4.77 = +4.8%. The feature map of
interfaces §6 covers every name in `__init__.pyi` and every `fg` subcommand of
`apps/fg/src/lib.rs:26-235`.

## Blocking issues

### B1. Speed gates the plan itself records as missed or open (criterion 3)

- What: the plan ships with gate misses and unknowns, and leaves them to the owner.
- Where: interfaces.md §8 Q15, Q18, §9.4; redesign-requests.md §6g.
  - LJ040 (cancel on 100 nodes after idle): 1,200 ms against an allowed 1,050 ms ("open: miss
    by 150 ms").
  - LJ015 D (cells over 256 KB after idle): 1,530 ms against 1,240 ms ("recorded limit").
  - Every case at 0.2 ms (A): "framework CPU on the path … unmeasured (step 8.7)", allowed
    1.2 ms, today ≈ 0.5 s. LJ028 says the speech job at A "misses". step4 §7 says 20 ms boot
    passes only if path CPU ≤ 25 ms; no CPU budget per step exists anywhere in the plan.
  - LJ052 C after idle passes "exactly at the allowed time" only if the manifest is ≤ 219 KB,
    which depends on the unverified 330 B per entry and ≈ 40 KB for schema, index section and
    the inline transaction (interfaces §9.3 rule 2: "else LJ052 C is 1,350", a miss).
- Evidence: the plan's own tables. Criterion 3 requires every gate to be met at 0.2, 20, 150 ms
  and 150/170/20.
- Fix: decide a design that meets each gate, not a recorded limit. For LJ040, send pending
  inline parts in ≤ 14 KB publishes only while a cancel or job end is waiting (Q18 (b)
  restricted to the end of a job costs no steady-state publishes), or PUT them earlier on the
  warm store link. For LJ015 D, the plan must show a design within the rules or state the
  owner rule that forbids it; "none possible" is not a decision. For A and B, give a CPU
  budget per path step (planning from memory, lease encode, publish decode, manifest build,
  catalog transaction) with the data structure that bounds it, and size LJ052's manifest from
  the real op-file schema (it is fixed by this plan, so the 330 B is derivable now).

### B2. Open questions handed to the owner (criteria 1 and 3; memory note `owner-wants-features-not-internals`)

- What: Q14, Q15, Q16, Q17, Q18 are marked "(open)" with "the owner may pick" /
  "until the owner picks". The owner said "ask the owner no questions at all … research,
  then decide".
- Where: interfaces.md:2154-2193, §9.4 last paragraph.
- Fix: decide each one and update every file that depends on it (req §6c caps, the use
  cases, the tests named).

### B3. Hit-only rerun loses its `fg.calls` row (criteria 2 and 6)

- What: the plan keeps req §6d A (no Lance commit) for a rerun with nothing new, so no
  `rows_cached` row reaches `fg.calls`.
- Where: interfaces.md §8 Q16; usecases-api.md:134-151 (UA002 expects "one `fg.calls` row for
  the op with `rows_cached` 1").
- Evidence: the existing test
  `tests/test_jobs.py::test_an_unchanged_rerun_adds_one_call_per_op_of_every_shape`
  (`tests/test_jobs.py:967`), cited by UA002, then fails. `docs/design.md:489-490`: "all of a
  job's batches of one op whose cells all hit, as one row with their counts summed. So an
  unchanged rerun adds one row per listed op".
- Fix: choose Q16 (b) (catalog rows unioned into `fg.calls` until the next `fg.calls`
  commit carries them) and specify the catalog table, the union in `system.rs`, and the rule
  that moves the rows into Lance; or price option (a) inside the gate (it fits: 450 / 190
  against 600 / 280) and raise the A cap in req §6c.

### B4. `del t[col]` contradicts itself and loses today's behaviour (criteria 1 and 2)

- What: two incompatible rules in one file.
  - interfaces.md:1893: "`Table.__delitem__` | py → C `delete_recipe`".
  - interfaces.md:2221: "`Table.__delitem__` sends nothing: the next run records the removed
    recipe (UA083; `delete_recipe` stays only for `fg` CLI use)".
- Evidence: there is no `fg` CLI command that deletes a recipe (`apps/fg/src/lib.rs:26-235`;
  interfaces §6.5 lists none). Today `del t[c]` on a named table calls
  `_runtime.delete_recipe` at once (`python/fieldgraph/graph/refs.py:273-279`), and
  `docs/features/cache.md:19` (gc drops removed recipes' data) and `docs/features/graph.md:23`
  (`fg graph` leaves the column out) depend on it. "Sends nothing until the next run" breaks
  `del t["c"]; p.gc()` and `fg graph` right after the delete.
- Fix: keep the immediate `delete_recipe` request (one control round trip, off any job path)
  and delete the §9.1 sentence and the K-SMALL resolution in coverage.md:973 that produced it.

### B5. Striping capped below the owner's bandwidth target (criterion 4)

- What: `PipeOpts.stripe` caps k ≤ 64 (interfaces.md:375-380). With the 4 MiB send buffer
  per connection (risks-network.md, /proc `tcp_wmem` max 4194304), 64 connections carry at
  most 64 × 4 MiB / 0.17 s ≈ 1.58 GB/s at 170 ms (≈ 1.79 GB/s at 150 ms), less in practice
  because the send buffer also holds skb overhead (N4).
- Evidence: the owner's target (memory note `performance-target-80pct`): "a 5 GB/s network
  must carry 4 GB/s whatever the data is … at 170 ms RTT and 4 GB/s that is about 680 MB" in
  flight, i.e. k ≈ 680 MB / 4 MiB ≈ 163 connections per bulk link. The plan's own k formula
  gives that number; only the cap stops it. No case in latency-throughput.md is priced above
  10 Gbit/s, so the miss is not visible in the plan's tables.
- Fix: derive the cap from the link (k ≤ ⌈BW × L / usable send buffer⌉ with BW from
  `fg node --bandwidth` or measured), or state the per-peer connection limit that forces 64
  and price the owner's 4 GB/s case against it.

### B6. 2^21-row fragments break the documented crash bound for slow ops (criteria 2, 4, 6)

- What: to fit the after-idle manifest, fragments grow to 2^21 rows (§9.3 rule 2), and cell
  files of big fragments are "written once per fragment". The plan states the consequences
  itself:
  - a lost node redoes up to one fragment's op work (≈ 1,830 s of LJ020) instead of one
    `FG_COMMIT_INTERVAL_MS`;
  - a one-row delete or update makes each consumer re-probe 2^21 keys, 32× more.
- Evidence: `docs/design.md:1341-1342`: "Ops whose calls compute longer than the commit
  interval (paid APIs, LLM calls …) commit each row as it finishes …, so a crash repeats at
  most the rows in flight"; `docs/features/execution.md:62-64` says the same for slow ops.
  The cache does not save this: op-cache entries "are Append parts of the publish that
  carries their cells, in the same wave" (interfaces.md §4.3), so they too wait for the
  fragment's end, and a re-lease repays every paid call of an unfinished 2^21-row fragment.
  interfaces.md §4.2 also leaves undefined what `Trigger::ReaderWaits` publishes for a big
  fragment whose cell file is an open multipart upload: Lance's `DataReplacement` needs a
  field file covering the whole fragment, so a partial file cannot be committed as written.
  The 32× re-probe after a one-row edit is bounded by fragment size, not table size, so it is
  a cost, not by itself a rule break.
- Fix: decouple the durable unit from the manifest entry. For example, keep the 2^21-row
  manifest fragment but make each node's 65,536-row cell segments durable files named in its
  publishes (recorded in the catalog, adopted by a re-lease and combined into the fragment's
  field file at fragment end), and make the coverage digest per segment so an edit re-probes
  only the segment it touched. Then state the lost-work and visibility bound per feature doc.

### B7. Known bugs with no rule in the plan (criterion 6)

- What: coverage.md §1.8 (:656-726) lists the notes' open bugs and marks many "missing" or
  "partly". interfaces.md §9.1 closes coverage §2-§4 only; §1.8 has no closing index, and a
  grep of interfaces.md finds no rule for these:
  - W1, an op inside a graph ran twice per row (paid API and GPU work twice; notes-digest:446);
  - W2, an unstored view evaluated twice (notes-digest:447);
  - a view over a column computed in the same job, or over a live input, is not checked at
    planning (CB:25, notes-digest:455);
  - 4c.2, columns of a `store=False` view cannot be read by another view;
  - 4c.4, under follow a row appended right after start is read while `fg.jobs.inputs`
    records the start version (wrong recorded input);
  - 4c.6, `Any` / `ndarray` / `Tensor` fields get a column only once rows exist;
  - 4c.17, identifier case still changes a view's key;
  - 4c.18-19 and CB:177, CB:233-272, reads out of `_pos` order for upserted rows, `by=`
    outputs and writer unions ("partly"), which caused silent row loss before. The rewrite
    adds a new way to break order: per-producer `_pos` ranges committed in any order, while
    the tailing rule of backlog #17 ("every unread row is past the last position read")
    assumed appends in table order. interfaces.md names `_pos` order only as a file
    (`tables/read.rs`).
- Evidence: coverage.md:664-726; `grep` of interfaces.md for W1, W2, `jobs.inputs`,
  "one call per row", `store=False` views, identifier case: no rule.
- Fix: add a §9.1-style index for coverage §1.8 and give each bug the rule that makes it
  impossible (for order: readers read up to the lowest uncommitted range start across
  producers, from `Committed.ranges`, and merge by `_pos`; for W1: one call per (row, op) in
  a fused graph; for 4c.4: record the version the first read used).

### B8. Library risks left to runs instead of source reading (criterion 5)

- What: risks-lance.md "Still unsettled" (:890-900) defers to step 8.1/8.7 runs items that
  source reading settles, and some feed gates:
  - R14 cold `__fg_id_idx` page GET count ("lance-file footer reads not traced, inferred 4-5
    GETs") feeds LJ013, LJ014, LJ055 and Q17;
  - R17 index remap request count (`commit_compaction` remap path not read);
  - R16 partial manifest and index segments in a scan (the lease design depends on it);
  - R8 `Update` carrying delete + append + op files (`check_update_txn` not read);
  - R12 AIMD retry of give-ups is marked "helper agent only". I read it:
    `lance-io-13.0.0/src/object_store/throttle.rs:72-90` does match
    `"retries, max_retries"`, so the claim is right but was settleable in one read.
- Also unverified with a gate depending on it: manifest bytes per entry (R5) for LJ052.
- Fix: read and cite the code paths for R14, R16, R17, R8 and R5's real op-file schema, and
  remove each "step 8.x settles it" that a source read can settle.

## Non-blocking issues

- N1. **Delete steps disagree.** §9.2 says the existing deletion file sits in the
  coordinator's disk cache and the `_id` page is pinned (3 round trips); §9.4 LJ052 counts a
  `_id` page read and a deletion-file read (5 round trips warm). Pick one; at 1B rows the
  ≈ 24 GB index cannot be pinned, so §9.2's wording is wrong for that case.
- N2. **Point lookups through the coordinator** (§9.3 rule 3) send user rows through the
  coordinator, against redesign.md §4 ("no user rows on the data path", rows never through
  the coordinator). The plan says so and bounds it; state the owner rule it relies on, or
  serve D from a data node near the store.
- N3. **`SO_RCVBUF` set explicitly** (interfaces §2.1 "Sockets") turns off receive autotuning,
  which here goes to 32 MiB (`tcp_rmem`), and caps the receive side at about 2 × 4 MiB.
  risks-network.md says the receive side is not the limit; this rule makes it one. Leave
  `SO_RCVBUF` unset, and set `SO_SNDBUF` only if it is measured to help (the kernel doubles
  the value and turns off send autotuning too).
- N4. **Usable send buffer.** k = ⌈rate × rtt / 4 MiB⌉ assumes all 4 MiB carry payload; skb
  overhead counts against `sk_sndbuf`. k is re-measured from acks, so this self-corrects, but
  the fixed numbers in LJ021, LJ022, LJ058 are optimistic. LJ021 (latency-jobs.md:656-668)
  counts 23 parts of 16 MiB in flight at 150 ms as 1.25 GB/s; 23 connections at 4 MiB per
  round trip carry ≈ 643 MB/s, which would put the path at ≈ 10.7 s against the allowed
  9.75 s. The Bytes window (2 × rate × request time) grows past 23 parts and k = 45 is under
  the cap, so the design reaches the link rate; only the case's arithmetic is wrong. Redo it.
- N4b. **`LANCE_UPLOAD_CONCURRENCY` = 8** (interfaces.md:417, :1992) is below Lance's default of
  10 (`lance-io-13.0.0/src/object_writer.rs:30-38`) and below LT053's ⌈2 × BW × L / 16 MiB⌉ = 26
  (latency-throughput.md:1080). Big cell files go through `Pipe<StorePut>` (interfaces.md
  :1244-1246), so this binds only what Lance still writes itself (compaction rewrites, index
  files, packs if `put_pack` uses Lance's writer, which §2.3 does not say). Use LT053's value
  or state which files Lance writes.
- N5. **Shared `target/` (Q2).** unverified from source (Cargo's documented config
  merging, not read in its code): Cargo merges `.cargo/config.toml` from `next/.cargo` and the
  parent `.cargo`, concatenating arrays, so a copied config gives
  `rustflags = [mold, mold]`. Different RUSTFLAGS from the root build then rebuild the shared
  dependencies on every switch between the two workspaces. Put only what differs in
  `next/.cargo/config.toml` (or nothing: `next/` already inherits the root config).
- N6. **Lease ≤ 14 KB** counts fragments only. `plan: Box<JobPlan>` (refresh slice SQL,
  limits), `credentials`, `secrets`, `placement` and `values` are unbounded; `LeaseMore`
  "right behind the lease" on the same idle connection pays slow start on the sum. Give each
  field a bound or move it into the cached graph.
- N7. **Stale content in the case files.** latency-jobs.md LJ026 still prices a `Merge` wave
  (W2b), usecases-cluster.md has a `cancelling` status, and other files cite commit logs;
  interfaces §9 supersedes them. State in README.md that interfaces.md wins where they
  differ, so the one-pass implementation has a single source.
- N8. **Q17 / req §6c cap O = 3** is broken by updates (4) and cold pages (+1). The plan
  accounts for each request; update req §6c so the cap and the plan agree.
