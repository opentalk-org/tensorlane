# Redesign step 2: views (design, 2026-11-24, revised after review)

Implements `redesign.md` rule 5 on top of step 1 (coverage per (column, fragment), `drop_gone`
limited to reread fragments). No API change. Lines are on `main` at dcd2dfa9. Step 2 starts
after step 1 is merged: both touch `view.rs` (`drop_gone`, source arms).

## 1. What today's code does

- **Set-based views already recompute in full and diff their output.** `compute` runs the
  query once (`view.rs:758–789`), `commit` diffs the view's old and new versions by `_id`
  (`:901–909`), and downstream gets deletes and changes (`emit_changes`, `:931–981`). There is
  no set-based diff algebra to delete.
- **The diff algebra is on row-local views.** `maintain` (`:1305–1381`) reruns the query twice
  per changed input (new and old versions) and needs `monotone` (`classify.rs:34–36`, set at
  `:219`, `:237`, `:265`, `:290–302`, `:435`). `reconcile` (`:1800–1866`), after every stored
  streaming run, runs the whole view query twice more (a count, and a duplicate-`_id` GROUP BY,
  `:1818`), plus a `NOT IN` query when rows are stale: the rest of W2, since a `store=False`
  input is inlined in each query (`engine.rs:450–473`).
- **Two copies of one loop:** `run_sources` (`:1385–1520`) and `run_streaming`
  (`:1559–1706`) share the same merge, delete and split code (`:1427–1502` vs `:1618–1698`).
- **Confirmed bug.** A live right side of a `LEFT JOIN` becomes the `stream`
  (`classify.rs:306–308`): each of its batches re-emits every left row, and one delete on it
  (`deleted_ids`, `view.rs:1711–1737`) returns every left `_id`, so every view row goes. This
  is story 8 when `fixes` is live and `samples` is not. Test 3 covers it.
- **Settling.** Settle channels exist only for the inputs of stored set-based followed views
  (`runtime.rs:583–592`, from `view::followed`), and tables settle only in follow jobs
  (`table.rs:1113`). An update reaches readers as a delete, then the new rows
  (`table.rs:1069–1110`).

## 2. The rule

Each arm has one **driving input D** (a table, a view, or a derived table over fixed inputs):
the preserved side of a `LEFT`, `RIGHT`, anti or `NOT IN` join; with only inner or semi joins,
the input produced in the job (the downstream one of two, as `classify.rs:318–326`), else the
first `FROM` relation. `FULL` joins are set-based. No view in tests/, examples/ or
tts-benchmark uses `RIGHT JOIN`.

Every other relation R in the arm is one of three kinds:
- **keyed:** joined by `R._id = D._id`, `D._parent = R._id` or `R._parent = D._id`, with any
  join kind, including `D._id [NOT] IN (SELECT _id FROM R …)` and the same on `D._parent`. A
  keyed R appears once in the arm; a table read twice, as in a self-join, is a lookup
  (`classify.rs:296–302`);
- **lookup:** any other join or subquery over an input read at a fixed version: an unlisted
  table, `FOR VERSION AS OF`, an external snapshot, a derived table over fixed inputs. In a
  finite job, a listed editable table is also a lookup, read after `wait_done`;
- **live** (in the job): it must be keyed. A live editable table (follow jobs only) allows any
  join kind; an input produced in the job only today's two cases, inner `D._parent = R._id` and
  inner `_id` with R upstream of D, at most one per arm.

**A view is row-local when every arm fits these rules; otherwise it is set-based.** Set-based
are: `GROUP BY`, `DISTINCT`, aggregates, windows, `ORDER BY`, `LIMIT`, `WITH` over a live
input, `UNION`, a derived table over a live input, and outer or anti joins between two inputs
produced in the job. That last case needs step 4's in-job index and stream ends; until then, a
`LEFT JOIN` to live children would show childless parents before their children arrive.

The view's `_id` is free, as today (`x AS _id`, unprefixed `UNION ALL` arms stay row-local), so
follow jobs (`streaming.rs:385–395`) and streaming `UNION ALL` (design.md:654, pyi:145) keep working.

**Lineage.** Every stored row-local view row carries a hidden `__fg_from` =
`<arm>:<D._id>`, carried through the query beside `__fg_pos` (`POS_CARRY`,
`engine.rs:930–973`) and hidden by `is_internal` (`columns.rs:61`). A derived-table D carries
only `<arm>:` (any change recomputes the arm). Deletes go by `__fg_from`, never by `_id`;
writers keep `_source` and `name:` ids (`view.rs:18–20`).

`classify` (`classify.rs:383`) takes one more argument, `editable: &dyn Fn(&str) -> bool`.
It returns `Arm { sql, driving, live, keyed: Vec<(table, Id | Parent | Child)>, lookups }` in
`RowLocal { arms, union }`; `monotone`, `stream` and `parents` go (`classify.rs:17–40`). The
references check `arms[0].parents.is_empty()` (`view.rs:281`) becomes "no keyed, no lookup".

### 2.1 Today's classes, mapped

| Today (`classify.rs`) | Example | Step 2 |
|---|---|---|
| Filter or projection of one live input | `SELECT * FROM videos WHERE rating > 0.5` | row-local; D streams |
| `UNION ALL` of arms, any `_id`s | `SELECT _id FROM t UNION ALL SELECT _id FROM u` | row-local, as today (lineage per arm) |
| One live input + fixed lookups, any join (`:306–308`) | `segs s JOIN speakers k ON s.spk = k.name` | row-local; `_id`/`_parent` joins keyed, others lookups |
| Live input on the non-preserved side | `samples s LEFT JOIN fixes f`, only `fixes` live | row-local, D = `samples` (fixes §1's bug) |
| Two live, inner `_parent = _id` (`:314–317`) | `segs c JOIN videos v ON c._parent = v._id` | row-local, as today |
| Two live, inner `_id`, one upstream (`:318–326`) | `t JOIN f ON f._id = t._id` | row-local, as today |
| Live editable sides on `_id`, outer or `NOT IN` (set-based today) | story 8: `LEFT JOIN fixes`, `NOT IN (SELECT _id FROM reviews)` | **row-local** in follow jobs (new); lookups in finite jobs |
| Two inputs produced in the job: outer, anti or another key (`:327–336`) | `docs d LEFT JOIN parts c ON c._parent = d._id` | set-based, as today (step 4) |
| More than two live (`:338–341`) | | row-local if every other live input is editable and keyed |
| Arms over fixed inputs only (`stream: None`) | t not listed | row-local, caught up from version diffs (today: a full query each streaming run, `view.rs:1595–1616`) |
| Not monotone: outer join or `NOT IN` with a fixed table, self-join, subquery in SELECT | `t s JOIN t n ON s.nxt = n._id` | row-local by key; a changed lookup recomputes the arm |
| `WITH` or derived D over fixed inputs (`:280–291`, `:426–436`) | `FROM (SELECT …) d` | row-local, arm-level lineage (recomputed on change) |
| SetBased: ORDER BY, LIMIT, DISTINCT, GROUP BY, HAVING, window, aggregate, WITH or derived table over live, `UNION`, subquery over live not on `_id`/`_parent` | | set-based, unchanged |

Callers that change meaning: `streaming.rs:384` (follow planning error), `diagram.rs:20`.

## 3. How each class is computed

### 3.1 Row-local: maintenance by key

For a set A of affected D `_id`s, one query runs the arm with `snap.only[D] = A`
(`engine.rs:421`, `:445`), the same on `_id`-keyed sides, and `Snapshot.driving` = D, so `_pos`
is D's even when a keyed side triggered it (today `driving` is the message's input,
`view.rs:1664`, `:1725`). A `store=False` row-local D is restricted on its root, since the
nested query copies `only` (`engine.rs:452–456`). `Write::Sync` rewrites only rows whose hash
changed, and rows with `__fg_from` = `<arm>:a` for an `a` in A without a row are deleted.

**Duplicate `_id`s.** `finish_rows` keeps one `seen` set across all batches of a query
(`view.rs:470–492`), replacing reconcile's GROUP BY guard (`:1818`). Since a streaming run makes
one query per batch, the merged loop also keeps a run-wide set of 16-byte `_id` hashes for arms
whose `_id` is not `D._id` (D's own ids are unique, so those arms need none).

| Change | Affected D rows A |
|---|---|
| D rows inserted, updated or deleted (message or version diff) | their `_id`s |
| `_id`-keyed R changed | the same `_id`s |
| `D._parent = R._id`, R changed | `SELECT _id FROM D WHERE _parent IN (…)`, one query |
| `R._parent = D._id`, R changed | the `_parent` of the changed R rows (full deleted rows, `table.rs:1089`); an `_id`-only delete (`:1177`) recomputes the arm |
| a lookup changed, D a derived table, or a self-join lookup whose table is D and D changed | the whole arm, then the full `drop_gone` by `__fg_from` prefix `<arm>:` |
| the view reads an `fg.` system table (`reads_system`, `view.rs:1320–1324`) | always the whole arm |

**At stage start, `catch_up`** replaces `maintain` and `maintain_source`. From the view's
`Record` (`view.rs:72–77`, each input's last version) it diffs, per arm, D (when not streamed)
and each keyed R with `diff_versions`, as `maintain_source` does (`:1155–1178`), and applies A.
`Diff::TooLarge`, a new definition, `refresh=` or a cap recomputes the arm, as today. Writers
keep `ArmRecord` (`:82–89`), `check_types` (`:1242`) and the `_source` delete for writers read
whole (`:1411–1425`).

**Streaming, D produced in the job.** A D batch runs through the arm in memory (`:1663–1671`)
and a keyed side produced in the job is read committed after a flush (`:1658–1669`), as today.
A delete message is applied at once as A. After a finished run, `drop_gone` (`:1523`) runs for
every stored arm within step 1's limit: it deletes by `__fg_from` the D ids read in a reread
fragment that gave no row (the full form after a lost fragment or a new deletion file). This
replaces the stale-row part of `reconcile`.

**Follow jobs: a restricted query at settle** (story 8). For a row-local view with a live
editable D or keyed R, nothing is queried from memory: messages from those inputs only add their ids to A (an update, a delete plus rows,
`table.rs:1069–1110`, folds into the same ids). At each new settled set, one query restricted
to A reads every live editable input at its settled version (`ctx.settled`, `runtime.rs:206`),
writes changed rows, deletes the ids in A that gave no row, and clears A. So no row shows a
cell not yet computed, and unchanged rows keep `_pos` and `_job` (`Sync` skips equal hashes).
`view::followed` (`view.rs:159–171`), which fills the settle channels at `runtime.rs:583–592`,
also returns these views' live editable inputs, and `streams()` (`view.rs:174`) gives them edges.

### 3.2 Set-based: full recompute, output diff

Unchanged: `run_whole` → `compute` → stage, duplicate check, `commit`, diff by `_id`
(`view.rs:637–643`, `:758–806`, `:875–926`); `earlier` (`:811`), references (`:985`) and
`run_followed` (`:649–684`, one run per settled set, `Emit::Changes`) stay.

### 3.3 `store=False` inputs (rest of W2)

With `reconcile` gone, its two extra evaluations go too. A **set-based** `store=False` input
of a row-local reader is evaluated once per job: written into a `Stager` (`view.rs:1872`) with
the base snapshot, so no per-batch `only` or `memory` leaks in (`engine.rs:452–456` copies
both), and registered through a new `Snapshot.staged` before the inlining branch. A row-local
`store=False` input stays inlined, restricted through its root (§3.1).

**Left to step 4** (counted in its §9): the parent flush (`view.rs:1658–1669`),
`against_committed` (`:1743–1796`), the `wait_done` plus latest reads (`:639`, `:654`,
`:1394`, `:1580–1581`) and the version-based view key (`:422–433`).

## 4. What is deleted and added

| Code | Lines today | After |
|---|---|---|
| `maintain` (`view.rs:1305–1381`) and its branch in `compute` (`:739–756`) | 95 | 8 |
| `reconcile` (`:1798–1866`) | 69 | 0 |
| `deleted_ids` (`:1708–1737`) | 30 | 6 (delete by `__fg_from`) |
| `run_sources` + `run_streaming` (`:1383–1520`, `:1559–1706`), merged | 286 | 180 |
| A collection and the settle-restricted query; settlers in `followed` | 0 | 60 |
| `compute_sources` + `maintain_source` (`:1052–1082`, `:1133–1238`) → `catch_up` | 137 | 120 |
| full queries of fixed arms in `run_streaming` (`:1594–1616`) | 23 | 5 |
| `drop_gone` (`:1522–1557`), for every arm by `__fg_from` | 36 | 40 |
| `finish_rows` `seen` per query; run-wide hash set | 0 | 15 |
| `__fg_from` carry (`engine.rs:925–975`) and lineage in `finish_rows` | 0 | 35 |
| `classify.rs`: `monotone`, live-input match (`:303–343`), `WITH` case (`:426–436`) | 75 | 0 |
| `classify.rs`: D, keyed and lookup analysis | 0 | 95 |
| `Snapshot.staged`, staging set-based `store=False` inputs | 0 | 35 |
| query counter for tests (`engine.rs:302`, `_native`) | 0 | 12 |
| **Total** | **751** | **611** |

About −140 lines of Rust, counted on the diff. The `classify.rs` unit tests (`:557–641`) are
rewritten at about the same size ("subquery" `:586–587` becomes row-local when `u` is editable
in a follow job; "two live" stays set-based). New Python tests add about 160 lines.

## 5. Acceptance use cases (tests)

Test mode, `timeout 120`, each new test alone plus targeted `-k` runs of `test_sql.py` and
`test_streaming.py`, never the full suite. Query counts: a process-wide counter in
`SqlEngine::query` (`engine.rs:302`), read via a private `_native._sql_queries()` (in-process).

1. **Story 8, follow, both sides live**, unchanged, on the settle-restricted path:
   `test_follow_job_keeps_a_join_with_live_fixes_up_to_date` (test_streaming.py:1377; `_pos`
   kept, `r3` never NULL) and `..._never_shows_a_row_appended_while_it_settles_without_its_cells`
   (:1431).
2. **Story 8, review queue, `follow=True`** (new): `SELECT s._id, coalesce(f.text,
   s.transcript) AS text FROM samples s LEFT JOIN fixes f ON s._id = f._id WHERE s._id NOT IN
   (SELECT _id FROM reviews)`. Live appends, updates and deletes on `fixes` and `reviews`: a
   review removes exactly its row and its delete brings it back; a downstream op makes one call
   per changed row; one restricted query per settle, never a full one.
3. **§1's bug**, `samples` a produced, unlisted table: (a) a follow job listing `train` only,
   `fixes` live, deletes one fix: every other row stays; (b) a finite `p.run(fixes, train)`
   after a fix delete gives the same, with `fixes` read as a lookup.
4. **Story 12 in S1:** `segs` from a 1→N op, view `SELECT * FROM segs WHERE _parent NOT IN
   (SELECT _id FROM blocklist)` with an op column. After 2 videos are blocked, the rerun deletes
   exactly their segments from the view and the op table, computes 0 cells, and runs 2 view
   queries (the `_parent IN` lookup and the requery).
5. **Lookup at a fixed version:** `segs s JOIN speakers k ON s.spk = k.name` over a live `segs`,
   `speakers` unlisted; a `speakers` edit recomputes the arm once with a full `drop_gone`, and
   only changed rows get a new `_job`. With `parquet."<dir>" FOR VERSION AS OF <snap>` (as
   test_sql.py:815), a new snapshot id is a new definition: one full computation.
6. **GROUP BY once per run:** a stored GROUP BY view over a live op table counts 1 per run. A
   stored streaming view over 3 batches with a `store=False` GROUP BY lookup: today 5 GROUP BY
   evaluations (3 batches + 2 in `reconcile`); after, 1.
7. **Unchanged and passing:** C1–C7 (redesign-step0.md group A),
   `test_a_row_changed_in_both_joined_inputs_stays_one_row`,
   `test_a_view_over_an_aggregate_subquery_recomputes_every_row`,
   `test_a_view_with_an_in_subquery_in_its_select_list_sees_the_whole_subquery`,
   `test_set_based_views_recompute_with_early_cutoff`, `test_view_needs_an_id` (its 3-batch
   duplicate too), `test_duplicate_ids_in_a_view_fail_and_are_recorded`,
   `test_human_labelling_review_queue`,
   `test_follow_job_deletes_reach_a_view_whose_id_is_an_expression`, and the writer tests in
   test_tables.py (:98–139).

## 6. Steps inside step 2

1. **Classify** (§2): D, keyed and lookup sides, `editable`, the references check, unit tests.
   No behaviour change yet. *Test 7.*
2. **Lineage and duplicates:** `__fg_from` carry, per-query `seen`, run-wide hash set. *Test 7.*
3. **`catch_up`** replaces `maintain` and `maintain_source`; `monotone` goes. *Tests 3b, 4, 5, 7.*
4. **Streaming and settle:** delete by `__fg_from`, `drop_gone` for every arm, settlers and the
   settle-restricted query; `reconcile` goes. *Tests 1, 2, 3a, 7.*
5. **One loop:** merge `run_sources` into `run_streaming`. *Writer tests, test 7.*
6. **Staging and counter:** set-based `store=False` inputs staged once. *Test 6.*
7. **Docs:** design.md §3.7 "Streams" and "Waits for complete inputs"; `fieldgraph.pyi:143–147`.

## 7. Expected effect on `redesign-baseline.md`

- **Cases 1–5:** no change; they have no view (`benches/redesign_baseline.py` has no `p.view`).
- **Stored streaming view, per run:** 1 query per batch + 2–3 whole queries (`reconcile`) + 1
  whole query per fixed arm, down to 1 query per batch + restricted queries for what changed.
- **Rerun after small changes:** 2 restricted queries per changed input, or a full query when
  not monotone, down to 1 restricted query (2 with a `_parent` key).
- **Set-based `store=False` lookup:** once per reader batch + 2, down to once per job.
- **S1's `good_videos`** and **S4's set-based views** stay at 1 query per batch and 1 per run.
  Test 6 shows the counts; step 4's final measurement includes them.

## 8. Riskiest assumption

`__fg_from` rides every write path as an internal column, like `__fg_hash`: `Sync`,
`Prepared`, `earlier`'s re-commit (`view.rs:839–848`) and references, hidden from `SELECT *`
and `p.sql`. Stored row-local views written before step 2 lack it, so their first run after
the upgrade recomputes each one once (the lineage version enters the def hash,
`view.rs:251–252`). If the `POS_CARRY` path cannot carry it for some plan shape, that arm
falls back to a whole recompute plus the full `drop_gone`: slower, never wrong.

## 9. Changes while building (2026-11-24)

- **Sub-step 1 built narrower** (c7340bb5): a live input on the inner side of an outer, anti
  or semi join never streams (§1's bug, reproduced: a follow job emptied the view, a finite
  run panicked on progress underflow). A finite job's listed editable table there is a lookup
  read once complete (`Arm::lookups`); anything else is set-based, so story 8 follow jobs
  still recompute in full per settle (test 2's restricted query is still to build).
- **No stored `__fg_from`.** `catch_up` (generalised `maintain`: per arm, unions allowed)
  runs at the start of every stored run, streaming or not, and diffs inputs since the view's
  record: it covers deletes of a listed editable table and changed fixed arms. A silent bug
  found on the way: a fixed `UNION ALL` arm in a streaming run was written only on a new
  definition, so rows appended to it never reached the view (test added).
- **`reconcile` deleted.** Stale rows: a new definition deletes the rows the run did not
  write (one `_id` scan); a view `catch_up` cannot maintain is computed in full once its
  inputs are complete. Duplicates: per-query `seen` as before, plus the GROUP BY check only
  for unions and arms whose `_id` is not their driving input's (`Arm::keeps_id`), and only in
  runs that wrote rows.
- **Views as covered readers** (measured): a stored row-local view that nothing in the job
  reads is a step 1 consumer of its inputs (`view::coverage_identity`), so an unchanged rerun
  sends it no rows and runs 0 view queries (was about 45 for 1,000 rows over two views).
  Views with listed readers or op columns still take every row.
- **Test 2 built** (cce4f762): in a follow job whose live inputs are all editable tables, the
  inner sides are lookups and the view runs at each settle (`run_followed`) as a `catch_up`.
  `Arm::keyed` (the driving table, read once, and tables joined on `_id` or read as `_id [NOT]
  IN (SELECT _id FROM r)`) lets an edit re-run the arm over its `_id`s for any join kind.
  Measured with a temporary log: 1 full computation, then 1 restricted catch-up per edit.
- **Not built:** test 4's `_parent NOT IN (SELECT _id FROM blocklist)` is not keyed, so a
  blocklist edit recomputes the view in full (correct, O(table)); the query counter
  (`_sql_queries`); merging `run_sources` into `run_streaming` (no behaviour change, left for
  the LOC pass in step 4, which rewrites both loops).
