# Use cases: data, storage and history (UD001–UD080)

Scope: cell cache and coverage, `keep=`, `refresh=`, planning errors, editable tables,
versions and `FOR VERSION AS OF`, job tags, `p.drop`, `p.gc` / `fg gc`, `job.pin`,
`VersionGone`, blobs, `disk_cache=`, `store=`, `index=`, compaction, large manifests,
`p.sql` / `fg sql` and the `fg.*` tables, external tables, other projects and `fg share`,
`p.get`, `partial`/`failed`, the catalog rebuild, coordinator restart, and another writer of
the same store. Nothing here was run; every count is derived below from the notation of
`redesign-requests.md` §6c–6d.

## Conventions used in every case

- **Sources.** `rr` = `redesign-requests.md`, `s4` = `redesign-step4.md`, `s1` =
  `redesign-step1.md`, `rd` = `redesign.md`, `d` = `docs/design.md`, `inv N` = item N of
  `~/fieldgraph-handoff/fast-rewrite-invariants.md` (the numbered invariant list; `invariants.md`
  in the repo is the owner's unnumbered requirement list). Code is `path:line` on the checkout
  read on 2026-11-25.
- **Topologies.** T1 = 0.2 ms everywhere, T2 = 20 ms, T3 = 150 ms everywhere, T4 = 150/170/20
  (node↔coordinator / node↔store / coordinator↔store). T4 does not name client↔coordinator
  or node↔node; I take both as 150 ms, as `rr` §3 does for submit (0.075 s in both columns).
  Unverified: the real client and node↔node links of audio8.
- **Step sizes.** ½ = one-way message, 1 = request with reply (`rr` §6d). In seconds:
  | Step | T1 | T2 | T3 | T4 |
  |---|---|---|---|---|
  | ½ client↔coord, node↔coord, node↔node | 0.0001 | 0.01 | 0.075 | 0.075 |
  | 1 coordinator↔store (cs) | 0.0002 | 0.02 | 0.15 | 0.02 |
  | 1 node↔store (ns) | 0.0002 | 0.02 | 0.15 | 0.17 |
  | 1 node↔coord or client↔coord with reply | 0.0002 | 0.02 | 0.15 | 0.15 |
- **Request time** = Σ of every request's round trip: each store request at its link's RTT,
  each message at ½ RTT if one-way, 1 RTT if it has a reply.
- **Recurring step sequences** (named once, reused below; all from `rr` §6d):
  - **A** rerun, nothing new: submit ½, tag PUTs ∥ (1 cs), job_done ½ = 2 r → T1 0.0004 s,
    T2 0.04, T3 0.30, T4 0.17.
  - **C** boot, 1 new row: submit ½, lease ½, input GET ∥ cache tail GET (1 ns), publish ½,
    wave 1 data ∥ txn (1 cs), wave 2 manifests ∥ tag (1 cs), job_done ½ = 5 r → T1 0.001,
    T2 0.10, T3 0.75, T4 0.51. +1 ns if an index page is not on disk.
  - **END** a node's last publish to job_done: publish ½, wave 1 (1 cs), wave 2 ∥ tags
    (1 cs), job_done ½ = 3 r → T3 0.45, T4 0.19.
  - **O** editable edit: request ½, data or deletion file ∥ txn (1 cs), manifest (1 cs),
    reply ½ = 3 r → T1 0.0006, T2 0.06, T3 0.45, T4 0.19.
  - Every wave of 2 requests assumes `rr` O5 (the commit handler answers Lance's
    newer-manifests listing from memory). Without it each Lance commit is 3 sequential
    requests: +1 cs per wave (T3 +0.15 s, T4 +0.02 s).
- **"Target module"** names a part of the rewrite as `rr` §7 lists them: Coordinator
  (planning, coverage, jobs), Publish and group commit, File writer and reads, Op cache,
  Blobs and disk cache, SQL and system tables, Catalog, Stage driver, Node host, Apps.

## Index

| ID | Case | Test |
|---|---|---|
| UD001 | Rerun with nothing new, one table, one op | test_cache.py::test_rerun_recomputes_nothing |
| UD002 | Rerun after 1,000 appended rows reads only the new fragment | test_cache.py::test_a_rerun_reads_only_the_rows_appended_since |
| UD003 | Rerun after 10 edited rows rereads only their fragments | test_cache.py::test_a_run_reads_only_the_fragments_edits_changed |
| UD004 | Another op's cells in the same fragments keep coverage | test_cache.py::test_another_ops_cells_in_the_same_fragments_change_no_coverage |
| UD005 | Swapped arguments recompute every row | test_cache.py::test_swapped_arguments_recompute_every_row |
| UD006 | Retyped sibling struct field rereads the fragment | test_cache.py::test_a_retyped_sibling_field_rereads_the_fragment |
| UD007 | A cell computed on a slice view hits for the full table | test_cache.py::test_a_cell_computed_on_a_slice_hits_for_the_full_table |
| UD008 | The same op over another table with the same rows hits `cache:<op>` | new |
| UD009 | Code change recomputes the op and only cells whose inputs changed | test_cache.py::test_code_change_recomputes_only_dependents |
| UD010 | Package bump in a worker env re-keys only ops importing it | test_cache.py::test_a_package_bump_in_a_worker_env_recomputes_only_the_ops_importing_it |
| UD011 | `keep=[op]` after a faster rewrite computes nothing | test_cache.py::test_keep_carries_the_cache_over_a_code_change_into_later_runs |
| UD012 | `keep=` takes the code that computed the cells, across two edits | test_cache.py::test_keep_takes_the_code_that_computed_the_cells_not_the_last_defined |
| UD013 | `refresh=[op]` recomputes all and replaces cache entries | test_cache.py::test_refresh_replaces_the_cache_entries_of_the_cells_it_computes |
| UD014 | `refresh={op: slice}` recomputes the slice and its readers only | test_cache.py::test_refresh_a_slice_recomputes_only_its_rows_and_what_reads_them |
| UD015 | A tombstoned key misses in another table that holds it | new |
| UD016 | `keep=[op]` with `refresh={op: slice}` on the same op | new |
| UD017 | `refresh=` of an op the job does not run is an error | test_jobs.py::test_refreshing_an_op_the_job_does_not_run_is_an_error |
| UD018 | Upstream code changed since the job that computed it: planning error | test_jobs.py::test_a_run_reading_a_step_whose_code_changed_fails_before_it_starts |
| UD019 | A stored column no job computed: planning error | test_jobs.py::test_a_run_reading_a_stored_column_no_job_computed_fails_before_it_starts |
| UD020 | Recipe change hides stale cells; switching back after gc | test_cache.py::test_switching_back_to_a_recipe_after_gc_never_reads_another_recipes_value |
| UD021 | Failed rows: `partial`, `fg.errors`, no cache entry, next run computes them | test_jobs.py::test_a_job_with_failed_rows_is_partial_and_says_where |
| UD022 | Every row of an op fails: `failed` | test_jobs.py::test_a_job_where_every_row_of_an_op_failed_has_failed |
| UD023 | 1→N rerun with nothing new reads no rows; refreshed parent keeps only new children | test_cache.py::test_a_1_to_n_op_and_its_children_column_rerun_reading_no_rows |
| UD024 | Compaction carries coverage | test_cache.py::test_compaction_keeps_the_coverage_of_what_it_merges |
| UD025 | Coverage of a 1B-row table (15k fragments) at planning | new |
| UD026 | `t.append(rows)` on an editable table | test_tables.py::test_literal_rows_and_edits |
| UD027 | `t.update` then rerun: only that row's cells recompute | test_cache.py::test_editing_a_row_recomputes_only_it |
| UD028 | `t.delete`: derived rows and stored view rows go | test_cache.py::test_deleted_input_rows_leave_a_stored_view_and_a_source_arm |
| UD029 | Two clients edit one table at once | new |
| UD030 | Editing a missing row fails and writes nothing | test_tables.py::test_editing_a_missing_row_fails_and_writes_nothing |
| UD031 | Literal rows redefined: unchanged writes nothing; A→B→A | test_tables.py::test_literal_rows_switched_back_are_the_table |
| UD032 | Edit while a `follow=True` job reads the table | test_streaming.py::test_follow_job_reads_a_listed_editable_table_live |
| UD033 | Edit while a batch job reads the table at job start | test_jobs.py::test_unlisted_inputs_read_at_job_start_and_recorded |
| UD034 | `FOR VERSION AS OF '<job>'`, input and output | test_sql.py::test_for_version_as_of_a_job |
| UD035 | `FOR VERSION AS OF '<call>'` gives exactly the rows read | test_streaming.py::test_version_as_of_a_call_is_what_it_read |
| UD036 | A running job's or a hit's id in `FOR VERSION AS OF` is an error | test_sql.py::test_version_of_a_running_job_is_an_error |
| UD037 | `fg.versions` and outside readers at a job tag | test_sql.py::test_fg_versions_lists_each_version_with_its_job_and_reads_back_with_version_as_of |
| UD038 | Job tags: outputs before the reply, inputs after | test_jobs.py::test_a_job_tags_the_versions_of_its_inputs_all_at_once |
| UD039 | Rows added since a job | test_sql.py::test_for_version_as_of_a_job |
| UD040 | `p.drop(table)` | test_sql.py::test_drop_removes_a_table_from_the_definitions_and_its_name_starts_clean |
| UD041 | `p.drop` of a table a writer reads; refused while a job uses it | test_tables.py::test_dropping_a_table_a_writer_reads_removes_its_rows_from_the_table |
| UD042 | `p.drop(job)` | test_cache.py::test_drop_a_job_removes_its_history_and_gc_of_it_its_versions |
| UD043 | `p.drop("cache:<op>")` | test_cache.py::test_drop_an_op_cache_makes_its_next_reader_compute |
| UD044 | Hourly retention and `p.gc()` | test_cache.py::test_gc_keeps_versions_within_the_retention_window |
| UD045 | `p.gc(table)` / `fg gc TABLE` | test_cache.py::test_gc_of_a_table_removes_its_old_versions_now |
| UD046 | `job.pin()` | test_cache.py::test_gc_keeps_latest_and_pinned_versions |
| UD047 | Reading a removed version: `VersionGone` | test_sql.py::test_p_gc_of_a_table_leaves_only_its_latest_version_readable |
| UD048 | gc beside a running job | test_cache.py::test_gc_beside_a_job_keeps_the_blobs_of_cache_entries_it_hits |
| UD049 | gc of op caches and removed columns | test_cache.py::test_gc_keeps_only_the_newest_entries_of_a_key_computed_twice |
| UD050 | Takedown: delete a row, erase its blob | test_cache.py::test_takedown_erases_a_row_and_its_blob |
| UD051 | `fg gc` without `FG_CLUSTER` on a store a cluster commits | new |
| UD052 | Small blobs inline in the publish | test_partitions.py::test_small_blobs_are_packed_one_fragment_per_commit |
| UD053 | A 320 KB blob: node PUTs the pack, rows wait for it (inv 47) | new |
| UD054 | 10 blobs of 2 GB | test_tables.py::test_a_blob_larger_than_memory_allows_goes_in_and_out_in_pieces |
| UD055 | 10,000 small files in one commit | test_partitions.py::test_small_blobs_are_packed_one_fragment_per_commit |
| UD056 | A blob already stored is not stored again | test_cache.py::test_reruns_do_not_store_copies |
| UD057 | Blob from a peer, then from the store when the peer is cut off | test_partitions.py::test_sim_blobs_come_from_the_peer_then_from_the_store_when_it_is_cut_off |
| UD058 | `disk_cache=True`: the second job reads no data from the store | test_workers.py::test_a_second_job_over_disk_cached_outputs_reads_no_data_from_the_store |
| UD059 | One disk budget per node, outputs without `disk_cache` leave | test_workers.py::test_a_node_keeps_its_caches_within_one_disk_budget |
| UD060 | `p.get` of a Value holding a checkpoint, and of a blob hash | test_cache.py::test_a_store_keyed_by_an_earlier_release_computes_nothing |
| UD061 | `store=` another root | test_tables.py::test_a_table_in_another_store_keeps_its_rows_cache_and_files_there |
| UD062 | Moving a table to another root | test_tables.py::test_moving_a_table_to_another_store_keeps_its_results_versions_and_cache |
| UD063 | A root only some nodes see, or lost during a job | test_workers.py::test_steps_over_a_store_run_only_on_nodes_that_see_it |
| UD064 | `index=` and zone maps | test_tables.py::test_changing_index_keeps_the_cache_and_the_results |
| UD065 | Op cache key index grows by delta segments in the background | test_workers.py::test_calls_over_an_op_cache_with_unindexed_entries_go_in_growing_chunks |
| UD066 | Compaction while a job writes the table | test_tables.py::test_a_job_committing_often_keeps_its_table_compacted |
| UD067 | Manifest of a 15k-fragment table | new |
| UD068 | `p.sql` over a project table; `fg sql` gives the same | test_sql.py::test_fg_sql_matches_p_sql |
| UD069 | `fg.tables`, `fg.ops`, `fg.jobs`: catalog-only queries | test_sql.py::test_fg_tables_lists_the_current_tables_with_their_docs_columns_and_ops |
| UD070 | `fg.calls`, `fg.errors`, `fg.logs` while a job runs | test_jobs.py::test_calls_errors_and_logs_show_while_nothing_commits |
| UD071 | `fg.edges`, `fg.workers`, `fg.nodes` from coordinator memory | test_jobs.py::test_fg_edges_show_the_rows_an_op_has_queued_while_it_runs |
| UD072 | External Parquet/Delta/Iceberg snapshot as input, and its rerun | test_sql.py::test_parquet_snapshots |
| UD073 | Unversioned external read in a stored view | test_sql.py::test_unversioned_external_reads_need_store_false |
| UD074 | `project.table` of another project in the organization | test_auth.py::test_sql_reads_tables_of_the_other_projects_of_its_organization |
| UD075 | `fg share` to another organization, then `--revoke` | test_auth.py::test_fg_share_lets_another_organization_read_one_table |
| UD076 | Catalog rebuild from the store | test_partitions.py::test_an_empty_catalog_is_rebuilt_from_the_commit_logs |
| UD077 | Coordinator restart during a job | test_workers.py::test_rows_failed_before_a_coordinator_restart_make_the_job_partial |
| UD078 | Another writer commits to a table the coordinator holds | new |
| UD079 | Duplicate `_id` across two publishes of one job | test_tables.py::test_a_duplicate_id_across_commits_of_one_job_fails_it_with_a_reason |
| UD080 | Two writers into one table on two nodes | test_tables.py::test_writers_from_two_scripts_keep_each_other_and_their_order |

---

## 1. Cache keys, hits and coverage

### UD001. Rerun with nothing new, one table, one op
- User does: `t = p.table("t", rows); t["y"] = f(t.x); p.run(t).wait(); p.run(t).wait()`.
- Expected: second job `succeeded`; `fg.calls` has one row for `f` with `rows_in` = n,
  `rows_cached` = n (d §3.4 "Calls"); `fg.edges.read` = 0 (s1 §2.3); no Lance commit of `t`,
  `cache:f` or `fg.calls` (s4 §4.4 "A job with nothing to compute makes no Lance commit");
  the job has tags on `t` and on the versions it read.
- Data moves: none. Coverage lives in coordinator memory (rd rule 9, s1 §2.1 "Size").
- Requests, step by step: sequence **A**: 1. submit, client → coordinator (½); coverage in
  memory finds no uncovered fragment; catalog transaction (local). 2. tag PUT on `t`,
  coordinator → store (1). 3. job_done (½). Beside: input tags (T_in = `t` and `cache:f`: 2
  PUTs).
- Counts: messages 2; store 1 + 2 = 3; request time T3 0.15 + 3 × 0.15 = 0.60 s, T4
  0.15 + 3 × 0.02 = 0.21 s; sequential steps 3; path T1 0.0004, T2 0.04, T3 0.30, T4 0.17 s.
  Gate `s4` §7 case 2: 0.53/53/400 ms: passes.
- Invariants / owner rules: inv 1, 3, 28; memory `performance-target-80pct` (work follows
  change); rd rule 9.
- Today's code: coverage is read by the table stage on the node, not at planning (s1
  "Changes while building", last item: "needs coverage read by the coordinator; not built");
  planning tags inputs and snapshots caches on the path (`coordinator.rs:476–481`, `:799–806`,
  `:908–914` per s4 §2). Measured 6.4 s at 150 ms, about 41 round trips (`redesign-baseline.md`
  case 2).
- Target module: Coordinator (coverage in memory, plan ends at planning).
- Covered by test: tests/test_cache.py::test_rerun_recomputes_nothing (results);
  new test needed for the request count: `test_a_rerun_with_nothing_new_makes_one_tag_put_per_output`
  (StoreProxy, `tests/conftest.py:118`, counts 1 PUT on the path).

### UD002. Rerun after 1,000 appended rows reads only the new fragment
- User does: 1M rows in `t`, `t["y"] = f(t.x)` computed; `t.append(1000 rows)`; `p.run(t)`.
- Expected: `fg.edges.read` = 1,000; `fg.calls` rows_in for computed rows = 1,000;
  `rows_cached` counts the covered rows without reading them (s1 §2.3).
- Data moves: store → node (the new fragment and the unindexed tail of `cache:f`), node →
  worker shm, node → coordinator publish (cells inline if ≤ 256 KB), coordinator → store.
- Requests, step by step: sequence **C** (`rr` §6d D: 1,000 rows is C while the input
  fragment is ≤ 64 KB and cells ≤ 256 KB): 1. submit ½. 2. lease with the manifest of the one
  uncovered fragment ½. 3. fragment GET ∥ cache tail GET (1 ns). 4. publish ½. 5. wave 1: `t`
  `DataReplacement` cell file ∥ txn (no per-cycle `Merge`, interfaces.md §4.2), `cache:f` file ∥ txn, `fg.calls` file ∥ txn (1 cs). 6. wave 2: 3
  manifests ∥ tag (1 cs). 7. job_done ½.
- Counts: `rr` §6c "1,000 new rows": messages 5 + ⌈D⌉; store 13–15; request time T3 ≈ 5 ×
  0.075 + 14 × 0.15 = 2.48 s; sequential steps 7 (8 with an index page miss); path T3 0.75 s,
  T4 0.51 s, T2 0.10 s. Gate s4 §7 case 3 done: 2/200/1500 ms: passes.
- Invariants: inv 2, 43; rd rule 9 ("1,000 new rows at its end cost 1,000 rows").
- Today's code: `crates/store/src/coverage.rs:90` (`uncovered`) is called by the stage after
  opening the table; the table open, probe and second index load cost about 4.5 s of node
  start at 150 ms (rd §4). Baseline 6.12 s first / 16.0 s done at 1M rows.
- Target module: Coordinator (coverage), File writer and reads (lease manifest).
- Covered by test: tests/test_cache.py::test_a_rerun_reads_only_the_rows_appended_since;
  tests/test_cache.py::test_a_rerun_after_an_append_reads_only_the_new_rows.

### UD003. Rerun after 10 edited rows rereads only their fragments
- User does: `t.update(id, x=…)` on 10 rows of 1M; `p.run(t)`.
- Expected: only the fragments holding those rows are read; their unedited rows hit by
  `__fg_key_y` (s1 "Changes while building", 1c edits); the 10 rows recompute.
- Data moves: as UD002, one GET per touched fragment (≤ 10).
- Requests, step by step: as **C**; step 3 is ≤ 10 fragment GETs in parallel (1 ns; 2 if a
  fragment is over 64 KB: tail then pages, s4 §6 "Node").
- Counts: store = 10 to 20 input GETs + 9 commit + 3 tags; sequential 7–8; path T3 0.75–0.90
  s, T4 0.51–0.68 s.
- Invariants: inv 8, 48; rd rule 9 ("fragments whose argument files changed").
- Today's code: `t.update` rewrites the edited column file in the row's fragment
  (`prepare_cells`, s1 "Changes while building"), so the digest over data-file paths changes
  (`coverage.rs:90`). Correct today on one node.
- Target module: Coordinator (coverage), Stage driver (probe by `__fg_key_y`).
- Covered by test: tests/test_cache.py::test_a_run_reads_only_the_fragments_edits_changed;
  tests/test_cache.py::test_editing_a_row_recomputes_only_it.

### UD004. Another op's cells in the same fragments keep coverage
- User does: `t["y"] = f(t.x); t["z"] = g(t.x); p.run(t.y)`, then `p.run(t.z)`, then
  `p.run(t.y)` again.
- Expected: the third run reads 0 rows: `g`'s files in the fragments do not enter `f`'s digest
  (s1 §2.1 "Another op's cell write does not count").
- Data moves: none on the third run.
- Requests, step by step: third run is **A** (3 steps).
- Counts: as UD001.
- Invariants: inv 27; rd rule 9.
- Today's code: digest covers only argument fields and own fields (s1 §2.1); one file per
  (fragment, op) in the target (s4 §5 "Layout") keeps it so.
- Target module: Coordinator (coverage), File writer (per-op files).
- Covered by test: tests/test_cache.py::test_another_ops_cells_in_the_same_fragments_change_no_coverage.

### UD005. Swapped arguments recompute every row
- User does: `t["y"] = f(t.a, t.b)`, run; then `t["y"] = f(t.b, t.a)`, run.
- Expected: every row recomputes; the digest lists entries in parameter order (s1 §2.1,
  blocker 1).
- Data moves: every fragment of `t` store → node; cells node → store.
- Requests, step by step: **G** of `rr` §6d (throughput): 1. submit ½. 2. lease ½. 3. first
  fragment tail GET (1 ns). 4. its pages, ranged in parallel (1 ns). Per closed fragment, one
  column file PUT and one cache file PUT and a publish, beside the path. 5. last fragment's
  file PUT (1 ns, or 2 over 16 MiB). 6. publish ½. 7. wave 1 (1 cs). 8. wave 2 ∥ tag (1 cs).
  9. job_done ½.
- Counts: `rr` §6c G: R = 1M ints: ≤ 179 store requests; sequential 9–11; path T3 1.05–1.35 s
  + R / rate, T4 0.075 × 4 + 0.17 × 3 + 0.04 = 0.85 s + R / rate.
- Invariants: rd rule 1 (one key, one value).
- Today's code: `coverage.rs` digest in parameter order (s1 §2.1). Correct.
- Target module: Coordinator (coverage), Stage driver.
- Covered by test: tests/test_cache.py::test_swapped_arguments_recompute_every_row.

### UD006. Retyped sibling struct field rereads the fragment
- User does: `t["y"] = f(t.rec.a)`; an append whose `rec.b` widens int → float rewrites
  `rec` (d §"Types across commits", tables.md); `p.run(t)`.
- Expected: the rewritten fragments are read again; their cells hit by key; no recompute.
- Data moves: the rewritten fragments store → node; nothing written but tags if all hit.
- Requests, step by step: 1. submit ½. 2. lease ½. 3. GETs of the rewritten fragments (1–2
  ns). The probe finds every key: no publish of cells; the node's lease-done publish ½. 4.
  `fg.calls` file ∥ txn (1 cs) 5. manifest ∥ tag (1 cs). 6. job_done ½.
- Counts: sequential 7–8 (½, ½, 1 ns, ½, 1 cs, 1 cs, ½; +1 ns for a page miss); path T3
  0.75–0.90 s, T4 0.51–0.68 s.
- Invariants: s1 §6 ("per-field file paths catch every change of an argument").
- Today's code: struct field resolves its whole subtree's field ids (s1 §2.1). Correct.
- Target module: Coordinator (coverage).
- Covered by test: tests/test_cache.py::test_a_retyped_sibling_field_rereads_the_fragment.

### UD007. A cell computed on a slice view hits for the full table
- User does: `one = p.view("one", "SELECT * FROM requests WHERE voice = 'v1'");
  one["audio"] = synth(one.text); p.run(one)`; then `takes["audio"] = synth(takes.text);
  p.run(takes)` (rd S6).
- Expected: v1's rows hit in `cache:synth`; only the others compute (d §4 "Per-row nodes").
- Data moves: the second run probes `cache:synth` for every row of `takes` once: its
  coverage is empty (another table), so every row is read, hashed and probed; hits are
  copied as cells into `takes`' files.
- Requests, step by step: as **G**; the probe adds ≤ 2 × U cache GETs (`rr` §6c), one index
  page step if not on disk.
- Counts: sequential 9–12; store: G's formula + ≤ 2 cache GETs.
- Invariants: rd rule 1, rule 8 (slices); inv 27.
- Today's code: `cache/store.rs:82–125` probe (s4 §5). Correct.
- Target module: Op cache, Stage driver.
- Covered by test: tests/test_cache.py::test_a_cell_computed_on_a_slice_hits_for_the_full_table.

### UD008. The same op over another table with the same rows hits `cache:<op>`
- User does: `a["y"] = f(a.x)`, run; then `b = p.table("b", same rows); b["y"] = f(b.x);
  p.run(b)`.
- Expected: every row of `b` is a hit from `cache:f`; `f` runs 0 times; `b`'s cells are
  written (d §4 "Op caches are per op name").
- Data moves: `b`'s fragments store → node; probe of `cache:f` index pages (disk or store);
  `b`'s cell file node → store (or inline).
- Requests, step by step: **C** with step 3 = fragment GET ∥ cache tail GET ∥ cache page GET.
- Counts: as UD002: sequential 7–8, store 13–15.
- Invariants: d §4.
- Today's code: `cache/store.rs:53` `snapshot` tags the cache at planning (on the path,
  s4 §2 last-but-one row); target moves it after the reply.
- Target module: Op cache.
- Covered by test: none: new test needed: `test_the_same_op_over_another_table_with_the_same_rows_computes_nothing`.

### UD009. Code change recomputes the op and only cells whose inputs changed
- User does: edit `f`'s body; `p.run(t)` where `t["y"] = f(t.x); t["z"] = g(t.y)`.
- Expected: `f` recomputes every row (new op key, new base); `g` hits for rows whose `y`
  value is unchanged (early cutoff, d §4 table).
- Data moves: all fragments store → node; `y` files for every fragment; `z` files only where
  values changed.
- Requests, step by step: **G** (9–11 steps).
- Counts: as UD005.
- Invariants: rd rule 1, 2.
- Today's code: `coverage.rs` base mixes `job.code(op)` (s1 §2.1). Correct.
- Target module: Coordinator (coverage base), Op cache.
- Covered by test: tests/test_cache.py::test_code_change_recomputes_only_dependents.

### UD010. Package bump in a worker env re-keys only ops importing it
- User does: `envs/w/uv.lock` bumps numpy; ops `a` (imports numpy) and `b` (none) on worker
  `w`; `p.run(t)`.
- Expected: `a` recomputes every row; `b` computes 0 (s1 §1.1).
- Data moves: as UD009 for `a`'s column only.
- Requests, step by step: as **G** for `a`; `b` covered.
- Counts: as UD005.
- Invariants: rd rule 2.
- Today's code: `keys.py` env versions (s1 §1.1). Correct after step 1.
- Target module: Python package (keys), Coordinator.
- Covered by test: tests/test_cache.py::test_a_package_bump_in_a_worker_env_recomputes_only_the_ops_importing_it;
  tests/test_cache.py::test_a_new_image_digest_rekeys_only_the_ops_reaching_packages.

### UD011. `keep=[op]` after a faster rewrite computes nothing
- User does: rewrite `score` faster; `p.run(takes, keep=[score])`; later `p.run(takes)`.
- Expected: 0 rows of `score` compute in both runs; `fg.ops.keeps` of the new version names
  the old op key (pyi `fg.ops.keeps`); cells downstream hit.
- Data moves: none.
- Requests, step by step: **A**: the coordinator maps the new base to the old one
  (`kept_keys`, `coordinator.rs:301–333` per s1 §1.4) before coverage, so every fragment is
  covered. Catalog writes `keeps` in the same local transaction.
- Counts: as UD001.
- Invariants: memory `keep-approved` (never remove; kept key from the code that computed the
  column).
- Today's code: `kept_keys` (s1 §1.4). Correct.
- Target module: Coordinator.
- Covered by test: tests/test_cache.py::test_keep_carries_the_cache_over_a_code_change_into_later_runs.

### UD012. `keep=` takes the code that computed the cells, across two edits
- User does: edit `score` (v2), run with `keep=[score]`; edit again (v3), run with
  `keep=[score]`.
- Expected: both runs compute 0; v3's `keeps` names v1's op key, not v2's (memory
  `keep-approved`).
- Data moves: none.
- Requests, step by step: **A**.
- Counts: as UD001.
- Invariants: memory `keep-approved`.
- Today's code: one place computes the kept base (`coordinator.rs:301–333`).
- Target module: Coordinator.
- Covered by test: tests/test_cache.py::test_keep_takes_the_code_that_computed_the_cells_not_the_last_defined;
  tests/test_cache.py::test_keep_survives_a_second_code_change.

### UD013. `refresh=[op]` recomputes all and replaces cache entries
- User does: `p.run(t, refresh=[f])`.
- Expected: every row of `f` computes; the new entries replace the old in `cache:f`; gc later
  keeps only the newest entries of each key (d §8 "Version cost").
- Data moves: all fragments; new column and cache files.
- Requests, step by step: **G**; `refresh=[op]` reads everything (s1 §2.4).
- Counts: as UD005.
- Invariants: rd rule 8.
- Today's code: `table.rs:701` reads everything (s1 §2.4).
- Target module: Stage driver, Op cache.
- Covered by test: tests/test_cache.py::test_refresh_ignores_the_cache;
  tests/test_cache.py::test_refresh_replaces_the_cache_entries_of_the_cells_it_computes.

### UD014. `refresh={op: slice}` recomputes the slice and its readers only
- User does: `pl = p.view("pl", "SELECT _id FROM takes WHERE lang = 'pl'", store=False);
  p.run(takes, refresh={score: pl})`.
- Expected: `score` recomputes the Polish rows and the cells that read them; other rows hit;
  replaced keys tombstoned in `cache:score` (rd rule 8; d §4 table).
- Data moves: the slice is evaluated at job start; its rows' fragments store → node.
- Requests, step by step: 1. submit ½. Coordinator evaluates `pl` (a `store=False` view over
  committed data): the SQL read needs `takes`' `lang` column: ≥ 1 cs GET wave (coordinator
  reads, or delegates to the leased node: unverified which; s1 §2.4 says only "evaluated at
  job start"). 2. lease ½. 3. fragment GETs (1 ns). 4. publish ½ with the tombstone part
  (`cache:score` `Delete` kind, s4 §4.1 "Kinds"). 5. wave 1 (1 cs). 6. wave 2 ∥ tags (1 cs).
  7. job_done ½.
- Counts: sequential 7 + 1 if the coordinator reads the slice itself; path T3 0.75–0.90 s.
  Superseded by interfaces.md §9.1 ("slices on the node", K-COORDREAD), §4.3 "Deletes",
  §5.3 step 2: the slice is evaluated on the leased node, not by the coordinator; the replaced
  `cache:score` entries are a `Delete` part by `__fg_key` (K-CACHEDEL) committed after that
  cache's `Append` of the new entries, a second transaction: + 2 cs (9 steps, T3 1.05 s,
  T4 0.55 s).
- Invariants: rd rule 8; memory `design-from-user-stories`.
- Today's code: `crates/node/src/execution/stages/table/compute.rs:298` tombstones replaced
  keys. s1 §2.4 adds a per-op tombstone counter to the base.
- Target module: Coordinator (slice evaluation), Op cache.
- Covered by test: tests/test_cache.py::test_refresh_a_slice_recomputes_only_its_rows_and_what_reads_them.

### UD015. A tombstoned key misses in another table that holds it
- User does: UD014, then `p.run(other)` where `other["s"] = score(other.audio)` shares keys
  with `takes`.
- Expected: `other`'s rows with tombstoned keys miss and recompute; the rest hit (rd rule 8).
- Data moves: every fragment of `other` once (the tombstone counter changed the base, s1
  §2.4: "one re-hash per table").
- Requests, step by step: **G** for `other`.
- Counts: as UD005; cost known: one full re-hash per table (s1 §6).
- Invariants: rd rule 1, 8.
- Today's code: counter in base (s1 §2.4).
- Target module: Coordinator, Op cache.
- Covered by test: none: new test needed: `test_a_key_a_sliced_refresh_replaced_misses_in_another_table`.

### UD016. `keep=[op]` with `refresh={op: slice}` on the same op
- User does: `p.run(takes, keep=[score], refresh={score: pl})` after editing `score`.
- Expected: non-Polish rows keep their cells under the new code (now the kept base);
  Polish rows recompute under the new code (rd S6, rule 8).
- Data moves: as UD014.
- Requests, step by step: as UD014.
- Counts: as UD014.
- Invariants: memory `keep-approved`, rd rule 8.
- Today's code: `refresh={op: slice}` is rd §6 change 1 ("(new)"); unverified whether both
  on one op are combined today: grep shows only `compute.rs:298` tombstoning.
- Target module: Coordinator.
- Covered by test: none: new test needed: `test_keep_and_a_sliced_refresh_of_one_op_recompute_only_the_slice`.

### UD017. `refresh=` of an op the job does not run is an error
- User does: `p.run(a, refresh=[g])` where `g` is not reached.
- Expected: planning error naming `g`; no job row committed.
- Data moves: none.
- Requests, step by step: 1. submit ½. 2. error reply ½.
- Counts: messages 2; store 0; sequential 2 × ½ = 1 r; T3 0.15 s.
- Invariants: inv 35 (ends loudly).
- Today's code: tested.
- Target module: Coordinator (planning).
- Covered by test: tests/test_jobs.py::test_refreshing_an_op_the_job_does_not_run_is_an_error;
  tests/test_jobs.py::test_refreshing_an_unstored_op_the_job_does_not_reach_is_an_error.

### UD018. Upstream code changed since the job that computed it: planning error
- User does: edit `rate`, which computed `videos.rating`; `p.run(good_videos_reader)`
  without listing `rate`.
- Expected: `PlanningError` naming `videos.rating`, what changed, the job that computed it,
  "up to N rows" and the fixing run `p.run(videos.rating, …)` (d §3.4).
- Data moves: none.
- Requests, step by step: 1. submit ½ (the coordinator compares against the `codes` catalog
  rows in memory; N comes from manifest row counts it holds). 2. error ½.
- Counts: 1 r; no store request. Today it reads Lance manifest row counts (backlog "Run rule
  rules 2-4"): in the target the coordinator holds them (s4 §6 "plans from memory").
- Invariants: inv 36 (codes survive a rebuild); approved run rule (memory `api-rework-approved`).
- Today's code: catalog `codes` (backlog rule 2).
- Target module: Coordinator.
- Covered by test: tests/test_jobs.py::test_a_run_reading_a_step_whose_code_changed_fails_before_it_starts;
  ::test_a_step_a_cancelled_job_with_new_code_partly_rewrote_is_code_behind;
  ::test_a_view_pinning_a_version_reads_it_whatever_changed_since (exempt).

### UD019. A stored column no job computed: planning error
- User does: write rows into a table outside a job, then read its stored column.
- Expected: planning error naming the column and the run that fixes it (pyi `p.run`
  "Planning errors").
- Data moves / requests: as UD018 (1 r, 0 store).
- Counts: as UD018.
- Invariants: d §3.4.
- Today's code: tested.
- Target module: Coordinator.
- Covered by test: tests/test_jobs.py::test_a_run_reading_a_stored_column_no_job_computed_fails_before_it_starts;
  ::test_a_run_reading_rows_no_writer_computed_fails_before_it_starts.

### UD020. Recipe change hides stale cells; switching back after gc
- User does: `t["y"] = f(t.x)`, run; `t["y"] = h(t.x)` (not run); `p.sql("SELECT y FROM t")`;
  then switch back to `f`, `fg gc`, query.
- Expected: under `h` before it runs, `y` reads NULL (d §3.3 "Recipes"); back on `f` after gc,
  never `h`'s value.
- Data moves: SQL reads only (UD068).
- Requests, step by step: SQL path of UD068.
- Counts: as UD068.
- Invariants: inv 8.
- Today's code: `__fg_recipe_<c>` check in SQL (`sql.md` "A query" step 5).
- Target module: SQL.
- Covered by test: tests/test_jobs.py::test_changing_a_recipe_hides_stale_cells;
  tests/test_cache.py::test_switching_back_to_a_recipe_after_gc_never_reads_another_recipes_value.

### UD021. Failed rows: `partial`, `fg.errors`, no cache entry, next run computes them
- User does: an op that raises for 3 of 100 rows; `p.run(t).wait()`; fix data; rerun.
- Expected: status `partial`; 3 rows in `fg.errors` with `attempts`; cells NULL; no
  `cache:` entry; no coverage row for their fragment (s1 §2.1 "no row failed"); `wait()`
  prints counts per op (d §3.3 "Status"); the rerun computes only the 3.
- Data moves: `fg.errors` rows inline in the same publish as the cells (s4 §4.5).
- Requests, step by step: **C/G**; the end wave has X = 4 tables (t, cache, `fg.calls`,
  `fg.errors`) in the same two waves; status from `rows_outcome` after the last wave
  (`host.rs:1543–1565` per s4 §4.5).
- Counts: +3 store requests vs UD002 (fg.errors file, txn, manifest), 0 extra steps.
- Invariants: inv 26, 38, 39.
- Today's code: tested; status logic `host.rs:1543–1565`.
- Target module: Publish and group commit, Catalog.
- Covered by test: tests/test_jobs.py::test_a_job_with_failed_rows_is_partial_and_says_where;
  ::test_failed_rows_are_recorded_once_and_absent_downstream.

### UD022. Every row of an op fails: `failed`
- User does: an op whose model cannot load.
- Expected: status `failed`; error names the op; `fg.errors` holds the rows (d §3.3).
- Data moves / requests: as UD021.
- Counts: as UD021.
- Invariants: inv 35, 38.
- Today's code: tested.
- Target module: Catalog.
- Covered by test: tests/test_jobs.py::test_a_job_where_every_row_of_an_op_failed_has_failed.

### UD023. 1→N rerun reads no rows; a refreshed parent keeps only its new children
- User does: `segs = p.table("segs", cut(audio.path)); segs["asr"] = asr(segs.audio)`; rerun;
  then `p.run(segs, refresh={cut: one_parent})`.
- Expected: rerun reads 0 rows; the refreshed parent ends with exactly its new children, in
  one version (inv 13); `asr` of unchanged children hit.
- Data moves: rerun none; refresh: one parent's fragment, a `Delete` of old children and an
  `Append` of new ones.
- Requests, step by step: rerun **A**; refresh **C** with 2 kinds on `segs` in one cycle (s4
  §4.2 "at most 3 Lance commits per cycle"): wave 1 delete file ∥ append file ∥ txns; wave 2
  manifests. Unverified: two kinds on one table in one cycle commit in sequence (two Lance
  versions), which adds 2 cs steps; s4 §4.2 does not say whether kinds of one table commit
  in parallel. Settle by reading `lance-table operation.rs` for a combined `Update`.
  Superseded by interfaces.md §5.3 step 2.3: a 1→N refresh is one Lance `Update` (deletion
  file and new rows in one version, inv 13), one transaction: data ∥ deletion file ∥ txn,
  then manifest.
- Counts: refresh: sequential 7; path T3 0.75 s, T4 0.51 s.
- Invariants: inv 13.
- Today's code: d §7 "A parent's children are written together, after its old children
  are deleted".
- Target module: Publish and group commit.
- Covered by test: tests/test_cache.py::test_a_1_to_n_op_and_its_children_column_rerun_reading_no_rows;
  ::test_a_refreshed_1_to_n_parent_keeps_only_its_new_children.

### UD024. Compaction carries coverage
- User does: 1,000 rows, then 64 one-row append-and-run steps (compaction runs), then rerun.
- Expected: no step reads more than 64 rows (s1 "Changes while building", 1d).
- Data moves: compaction rewrites on the coordinator beside jobs.
- Requests, step by step: each append is **O**; each run **C**; the rerun after compaction
  **A**.
- Counts: as those.
- Invariants: rd rule 9 "Compaction and gc carry coverage over".
- Today's code: carry in `Tables::compact` (`tables/handle/write.rs:434`).
- Target module: Coordinator (compaction), Coverage.
- Covered by test: tests/test_cache.py::test_compaction_keeps_the_coverage_of_what_it_merges;
  ::test_a_purged_table_reads_no_rows_on_rerun.

### UD025. Coverage of a 1B-row table (15k fragments) at planning
- User does: `p.run(t)` on 1B rows, 3 consumers, nothing new.
- Expected: path as **A**; planning CPU ≤ 1 ms at T1 (`rr` §6b "CPU at 0.2 ms").
- Data moves: none.
- Requests, step by step: **A**.
- Counts: as UD001. Memory: 15,259 fragments (s4 §5) × 3 consumers ≈ 46k rows of (base 16 B,
  digest 16 B, ids); s1 §2.1 estimates 1 MB per consumer, so ≈ 3 MB in coordinator memory.
  CPU: comparing 46k digests against the manifest's data-file paths: unverified; step 8.7
  measures.
  Superseded by interfaces.md §4.2, §9.3 rule 2 (K-FRAG): fragments hold up to 2^21 rows, so
  1B rows are ≤ 485 fragments at rest, not 15,259: ≈ 1.6k coverage rows for 3 consumers, ≈ 30× less
  memory and CPU than above.
- Invariants: memory `plan-ahead-for-scale`, `performance-target-80pct`.
- Today's code: coverage read from catalog per stage (`catalog/db.rs:354–381`), not in
  memory.
- Target module: Coordinator (coverage in memory).
- Covered by test: none: new test needed: `test_a_rerun_over_fifteen_thousand_fragments_plans_from_memory`
  (bench: `benches/redesign_baseline.py rerun` at 1M rows in 100 appends, plus a synthetic
  catalog of 15k coverage rows).

## 2. Editable tables

### UD026. `t.append(rows)` on an editable table
- User does: `labels = p.table("labels", None); labels.append([{…} × 1000])`.
- Expected: one new version, `_job` NULL, `fg.versions.job` NULL (pyi `fg.versions`); rows
  in append order with reserved `_pos`.
- Data moves: rows client → coordinator inline (≤ 16 MiB; larger: the client uploads the rows
  as a file through `Upload` and names it, interfaces.md §3.1 "Edits"), coordinator → store.
- Requests, step by step: **O** (`rr` §6d O): 1. request with rows ½. 2. data file ∥ txn
  (1 cs). 3. manifest (1 cs). 4. reply ½. The coordinator takes `_pos` from memory and checks
  `_id`s through `__fg_id_idx` pages on its disk; there is no `reserve` request (interfaces.md
  §3.3, §9.2).
- Counts: messages 1 (request with reply); store 3; request time T3 0.15 + 0.45 = 0.60 s;
  sequential 4; path T1 0.0006, T2 0.06, T3 0.45, T4 0.19 s.
- Invariants: inv 10, 30; s4 §4.5 "Edits … all run on the coordinator, so its heads stay current".
- Today's code: `host.rs:1059` `edit` → `settle_blobs` then `tables.edit`; measured 3.0–3.2 s
  at 150 ms, ≈ 21 RTT (`redesign-baseline.md` case 3 "append call alone").
- Target module: Coordinator, Publish and group commit (edit kind).
- Covered by test: tests/test_tables.py::test_literal_rows_and_edits;
  tests/test_tables.py::test_the_first_append_to_a_large_table_stores_only_its_rows; new for
  the count: `test_an_append_is_three_store_requests`.

### UD027. `t.update` then rerun: only that row's cells recompute
- User does: `reviews.update("r7", label="ok")`; `p.run(dataset)`.
- Expected: one new version; the rerun recomputes cells reading `label` for `r7` only.
- Data moves: as UD026 for the edit; the coordinator commits it as a Lance `Update`: a
  deletion file for the old row and a data file with the new row, in one version, keeping its
  `_id` and `_pos` (interfaces.md §4.2 "Editable tables", §9.2; not an in-place
  `DataReplacement`).
- Requests, step by step: edit **O** (deletion file ∥ data file ∥ txn, then manifest); the run
  **C** over that fragment.
- Counts: edit: store 4 (one more than UD026), 3 r, T3 0.45 s, T4 0.19 s (interfaces §9.2);
  run as UD003.
- Invariants: inv 32 (upserted rows keep downstream cells).
- Today's code: `prepare_cells` (s1 "Changes while building", 1c).
- Target module: Coordinator.
- Covered by test: tests/test_cache.py::test_editing_a_row_recomputes_only_it.

### UD028. `t.delete`: derived rows and stored view rows go
- User does: `t.delete("a")`; `p.run(view_over_t, t)`.
- Expected: per-row outputs of `a` disappear; a stored row-local view drops `a`; a set-based
  view recomputes (d §4 validity rule 3).
- Data moves: deletion file coordinator → store; on the run, the arm rereads the fragment
  with a new deletion file (s1 §2.3 "Deletes").
- Requests, step by step: edit **O** (deletion file ∥ txn, manifest); run **C**.
- Counts: as UD026 + UD002.
- Invariants: inv 6, 24.
- Today's code: `drop_gone` (`view.rs:1523–1556`, s1 §2.3).
- Target module: Coordinator, Stage driver.
- Covered by test: tests/test_cache.py::test_deleted_input_rows_leave_a_stored_view_and_a_source_arm;
  tests/test_tables.py::test_deleting_a_parent_removes_its_children.

### UD029. Two clients edit one table at once
- User does: client 1 `t.append(r1)`, client 2 `t.update("x", v=2)` within the same 10 ms.
- Expected: both edits commit, each its own version, in arrival order at the coordinator;
  no `CommitConflict` surfaces; `fg.versions` shows two versions with `job` NULL.
- Data moves: both client → coordinator → store.
- Requests, step by step: the table's queue (s4 §4.2) holds the second edit while the first
  is in flight: client 2's path = its ½ + wait for edit 1's 2 cs + its own 2 cs + ½ = 5 r at
  worst. Option within the design: group both into one cycle (one transaction per kind,
  interfaces.md §5.3 step 2: `Append` and `Update` are two kinds, so two Lance versions, one
  after the other). Either way: ≤ 2 kinds → 4 cs steps for the later client.
- Counts: total store 7 (append 3, update 4, interfaces §9.2); sequential for the later edit ≤ ½ + 4 + ½ = 5 r: T3 0.75 s,
  T4 0.075 + 0.08 + 0.075 = 0.23 s.
- Invariants: inv 33 (no reordering of a newer value behind an older one); s4 §4.5.
- Today's code: edits commit through `host.rs:1059`; concurrency between edit commits and
  commit-log builds of the same table goes through Lance conflict retry (`commit_log.rs:586–657`
  per s4 §2).
- Target module: Publish and group commit (per-table queue).
- Covered by test: none: new test needed: `test_two_clients_editing_one_table_both_commit_in_order`.

### UD030. Editing a missing row fails and writes nothing
- User does: `t.update("nope", x=1)`.
- Expected: error naming the id; no new version.
- Data moves: request to coordinator; `_id` lookup in memory or `__fg_id_idx` (d tables.md
  "Upserts by `_id`").
- Requests, step by step: 1. request ½. 2. `_id` index page GET if not cached (0–1 cs). 3.
  error reply ½.
- Counts: 1–2 r; store 0–1.
- Invariants: inv 7.
- Today's code: tested.
- Target module: Coordinator.
- Covered by test: tests/test_tables.py::test_editing_a_missing_row_fails_and_writes_nothing.

### UD031. Literal rows redefined: unchanged writes nothing; A → B → A
- User does: `p.table("t", rows_a)` twice; then `rows_b`; then `rows_a`.
- Expected: the second definition writes nothing; switching back makes the table A (backlog
  C6).
- Data moves: the definition's rows client → coordinator only when its hash differs.
- Requests, step by step: unchanged: 1 r (request, reply), 0 store; changed: **O** with
  update/delete/append kinds (≤ 3 kinds, s4 §4.1).
- Counts: unchanged 0 store; changed 3–9 store, 3–7 r.
- Invariants: backlog C6.
- Today's code: `editable.rs:124` `edit`; literal tag check fixed in 3d16cb4 (backlog C6).
- Target module: Coordinator.
- Covered by test: tests/test_tables.py::test_redefining_unchanged_literal_rows_writes_nothing;
  ::test_literal_rows_switched_back_are_the_table.

### UD032. Edit while a `follow=True` job reads the table
- User does: `job = p.run(review_view, follow=True)`; another client `reviews.append(row)`.
- Expected: the row reaches the readers; a stored set-based view over editable inputs runs at
  the next settled version (d §3.7 "Set-based views in a continuous job"; inv 23).
- Data moves: edit **O**; then "T is at W" coordinator → each node reading T (s4 §3.3).
- Requests, step by step: **P** (`rr` §6d): O's steps 1–3, then 4. notice ½ in parallel with
  O's reply (the rows inline when under 256 KB).
- Counts: messages 2; store 3 + the job's next cycle; path to the job's first read 3 r:
  T3 0.45 s, T4 0.19 s (`rr` §6d P).
- Invariants: inv 18, 23.
- Today's code: 200 ms poll (`table.rs:1018–1044`, `:1131–1162` per s4 §2).
- Target module: Coordinator (push), Stage driver (settled markers).
- Covered by test: tests/test_streaming.py::test_follow_job_reads_a_listed_editable_table_live;
  ::test_follow_job_never_shows_a_row_appended_while_it_settles_without_its_cells.

### UD033. Edit while a batch job reads the table at job start
- User does: `job = p.run(t2)` reading unlisted editable `t`; an append to `t` lands mid-job.
- Expected: the job reads `t` at the version of its start, recorded in `fg.jobs.inputs`; the
  appended row is not seen (d §3.4).
- Data moves: the lease carries the manifest of the start version (s4 §6).
- Requests, step by step: job as **C**; the edit as **O**, independent.
- Counts: as those.
- Invariants: inv 1.
- Today's code: backlog "C7 under follow" saw the opposite once in a follow job (not
  investigated); batch path reads the planned version.
- Target module: Coordinator (lease manifest bytes).
- Covered by test: tests/test_jobs.py::test_unlisted_inputs_read_at_job_start_and_recorded.

## 3. Versions and history

### UD034. `FOR VERSION AS OF '<job>'`, input and output
- User does: `p.sql("SELECT * FROM t FOR VERSION AS OF '<job id>'")` for a job that read
  `t`, and for one that wrote it.
- Expected: the version the job read; for outputs, the version when it finished (d §3.3).
- Data moves: SQL on a node (UD068); the job ref resolves by tag (`engine.rs:773–774` per
  s4 §4.4).
- Requests, step by step: UD068 with the version resolved by tag: target: the node asks the
  coordinator, which holds tags with heads (s4 §4.4: its commit handler answers the version
  resolve) → same steps as UD068.
  Superseded by interfaces.md §4.5 "Readers of tags" / redesign-requests.md §3b P17: SQL
  resolves job refs from the catalog `table_versions` (job, table, version) and opens by
  version number with a known manifest size; no tag is read (0–1 manifest GET, §6d T).
- Counts: as UD068, + 0–1 manifest GET (`rr` §6d T: 3–4 steps).
- Invariants: inv 3.
- Today's code: `versions.rs:285` (tag → `VersionGone` if missing).
- Target module: SQL and system tables.
- Covered by test: tests/test_sql.py::test_for_version_as_of_a_job;
  ::test_for_version_as_of_in_views_and_sql_agree.

### UD035. `FOR VERSION AS OF '<call>'` gives exactly the rows read
- User does: a trainer call read 10k rows of `emo`; `p.sql("SELECT count(*) FROM emo FOR VERSION AS OF '<call id>'")`.
- Expected: exactly the rows up to the call's final cursor (d §3.3); a cursor never names a
  version that is not committed (rd rule 4; s4 §4.3 ordered parts).
- Data moves: the cursor's (table, version, offset) from `fg.calls`; rows at that version.
- Requests, step by step: UD068, plus a read of `fg.calls.cursor` (Lance) first: +1 ns step
  (index page or zone-map read of `fg.calls` by `id`).
- Counts: UD068 + 1 step.
- Invariants: inv 4, 5; rd rule 4.
- Today's code: `t@@call-…` (`sql.md` table); first-pass cursors 0 at `feed.rs:354–355`
  (s4 §4.3) is a known gap the target removes.
- Target module: SQL; Publish (ordered parts).
- Covered by test: tests/test_streaming.py::test_version_as_of_a_call_is_what_it_read.

### UD036. A running job's or a hit's id in `FOR VERSION AS OF` is an error
- User does: query with the id of a running job; with the id of a hit row's "call".
- Expected: error (d §3.3 "a running job or call is an error"; "The row of a hit is not a
  call").
- Data moves: none beyond the catalog lookup.
- Requests, step by step: client → node ½, node → coordinator status (1), error ½.
- Counts: 2 r.
- Invariants: d §3.3.
- Today's code: tested.
- Target module: SQL.
- Covered by test: tests/test_sql.py::test_version_of_a_running_job_is_an_error.

### UD037. `fg.versions` and outside readers at a job tag
- User does: `p.sql("SELECT * FROM fg.versions WHERE table_name = 't'")`;
  `lance.dataset(path, version="<job id>")`; DuckDB over it.
- Expected: one row per version with job (NULL for edits), committed, rows (pyi); plain
  Lance opens the tag (d §8 "Reading contract").
- Data moves: catalog only for `fg.versions` (sql.md lists it catalog-backed); outside
  readers read the store directly.
- Requests, step by step: `fg.versions`: catalog-only path, client → coordinator (1).
- Counts: 1 r, 0 store.
- Invariants: inv 9.
- Today's code: `fg.versions` added in step 0 (rd §6 change 2).
- Target module: Catalog, SQL.
- Covered by test: tests/test_sql.py::test_fg_versions_lists_each_version_with_its_job_and_reads_back_with_version_as_of;
  ::test_duckdb_reads_a_table_at_a_job_tag; tests/test_tables.py::test_reading_contract.

### UD038. Job tags: outputs before the reply, inputs after
- User does: any job writing 3 tables and reading 16 (speech).
- Expected: after `wait()`, `lance.dataset(version=<job id>)` opens every output
  (s4 §4.4); input tags exist shortly after.
- Data moves: coordinator → store.
- Requests, step by step: output tags: the coordinator PUTs each tag file `_refs/tags/<job>.json`
  itself (put-if-absent, Lance's `TagContents`, no HEAD) in parallel with the last manifests
  (**END** wave 2), deleting it if that manifest fails (interfaces.md §4.5, §5.5 step 4);
  input tags (T_in) after job_done.
- Counts: speech: 3 on the path, 16 beside (`rr` §3 N9, N11).
- Invariants: inv 3, 9.
- Today's code: `versions.rs:318–328` creates first, updates on `RefConflict`, but
  `handle()` (`:333`) opens the latest version when not held: a LIST and manifest GET per
  table (unverified: whether the coordinator holds every output open); `rr` R7 counted 18
  requests, 5 sequential.
- Target module: Publish and group commit (tags in the last wave).
- Covered by test: tests/test_jobs.py::test_a_job_tags_the_versions_of_its_inputs_all_at_once;
  ::test_a_job_commits_its_rows_with_their_cache_entries_and_tags_them_once.

### UD039. Rows added since a job
- User does: `p.view("new", "SELECT * FROM rec WHERE _id NOT IN (SELECT _id FROM rec FOR VERSION AS OF :job)", params={"job": j})`.
- Expected: rows appended after the version `j` read, by a job or an `append` (d §3.3).
- Data moves: two versions of `rec` read by the view's node.
- Requests, step by step: a stored set-based view in a job: **C** plus a dependent wave pair
  (`rr` §6d L: +2 steps).
- Counts: sequential 9; T3 1.05 s.
- Invariants: inv 3.
- Today's code: tested.
- Target module: SQL, Stage driver.
- Covered by test: tests/test_sql.py::test_for_version_as_of_a_job (line 49 uses this query);
  tests/test_use_cases.py::test_8_4_finetune_on_rows_the_last_model_never_read.

## 4. Drop, gc, retention, pin

### UD040. `p.drop(table)`
- User does: `p.drop("old")`.
- Expected: leaves `fg.tables`; recipes and its ops stop being current; an empty version
  becomes its latest; earlier versions readable by `FOR VERSION AS OF` until gc (pyi
  `drop`).
- Data moves: coordinator → store (empty version).
- Requests, step by step: 1. request ½. 2. catalog transaction (local); Lance `Overwrite`
  with no fragments: txn (1 cs). 3. manifest (1 cs). 4. reply ½. Coverage rows dropped in
  memory and in the same catalog transaction.
- Counts: 3 r; store 2; T3 0.45 s, T4 0.19 s.
- Invariants: inv 41 ("No new refusals from `p.drop` or `fg gc`").
- Today's code: `host.rs:1536` `drop_table`; `catalog/db.rs:958`.
- Target module: Coordinator, Catalog.
- Covered by test: tests/test_sql.py::test_drop_removes_a_table_from_the_definitions_and_its_name_starts_clean;
  ::test_a_dropped_view_defined_again_computes_its_rows.

### UD041. `p.drop` of a table a writer reads; refused while a job uses it
- User does: `p.drop("hf_xyz")` while `common` has writer `hf_xyz`; again while a job reads
  `hf_xyz`.
- Expected: first: `hf_xyz` goes and its rows leave `common` (`_source = 'hf_xyz'` rows
  deleted, d §3.3 "Writers"); second: refused naming the job (pyi).
- Data moves: deletion files for `common`'s fragments holding that writer's rows.
- Requests, step by step: ½; wave: `hf_xyz` empty version txn ∥ `common` deletion files ∥
  txn (1 cs); manifests (1 cs); ½. Refusal: ½ + ½.
- Counts: 3 r; store 2 + (deletion files + 2).
- Invariants: inv 30, 41.
- Today's code: tested; `definitions.rs` reads per part (backlog item 22).
- Target module: Coordinator.
- Covered by test: tests/test_tables.py::test_dropping_a_table_a_writer_reads_removes_its_rows_from_the_table;
  tests/test_sql.py::test_a_table_a_redefined_view_no_longer_reads_can_be_dropped.

### UD042. `p.drop(job)`
- User does: `p.drop("<job id>")` for an ended job.
- Expected: its `fg.jobs`, `fg.calls`, `fg.logs`, `fg.errors`, `fg.edges`, graph, code go;
  its versions read `VersionGone`; refused while queued/running or while a current
  definition or a latest version comes from it (pyi).
- Data moves: catalog; tag deletes; `fg.*` row deletes (Lance `Delete` by `job`, BTREE on
  `job`, d §8 "Indexes").
- Requests, step by step: 1. request ½. 2. tag DELETEs ∥ `fg.calls`/`fg.errors`/`fg.logs`
  deletion files ∥ txns (1 cs). 3. their manifests (1 cs). 4. reply ½.
- Counts: 3 r; store = tags + 3 × 3.
- Invariants: inv 37.
- Today's code: `cache/history.rs:178` `drop_job`.
- Target module: Catalog, Coordinator.
- Covered by test: tests/test_cache.py::test_drop_a_job_removes_its_history_and_gc_of_it_its_versions.

### UD043. `p.drop("cache:<op>")`
- User does: `p.drop("cache:score")`; `p.run(takes)`.
- Expected: the entries go; its next readers compute again (pyi).
- Data moves: `cache:score` emptied; coverage of every consumer of `score` dropped (the
  cached cells in tables still hold `__fg_key_*`, so a table's own cells still hit by key:
  unverified whether "compute again" means only tables without own cells; d §4 probe order is
  "first each row's own cell key … then the op cache", so `takes`' own cells hit).
- Requests, step by step: ½, `Overwrite` txn (1 cs), manifest (1 cs), ½.
- Counts: 3 r; store 2.
- Invariants: rd §6 "Unchanged on purpose: `p.drop("cache:<op>")`".
- Today's code: tested.
- Target module: Op cache, Coordinator.
- Covered by test: tests/test_cache.py::test_drop_an_op_cache_makes_its_next_reader_compute.

### UD044. Hourly retention and `p.gc()`
- User does: nothing (hourly), or `p.gc()`.
- Expected: report with jobs_collected, versions_removed, bytes_removed, … (pyi `gc`); kept:
  latest, inside `FG_RETENTION` (default 7d), pinned, queued/running (cache.md).
- Data moves: coordinator ↔ store only; nodes not involved.
- Requests, step by step (per table, beside every job path): 1. list versions (1 cs). 2.
  delete tags of collected jobs ∥ (1 cs). 3. compaction of fragments with deletions: rewrite
  PUTs (bandwidth), then txn and manifest (2 cs). 4. Lance cleanup of old versions and
  unreferenced files: LIST data dir, DELETE in batches. Then op caches (anti-join, spills
  past 256 MB) and `blobs.lance` (`gc.rs:711` `prune_blobs`). Unverified: Lance
  `cleanup_old_versions` request count; settle by reading lance `dataset/cleanup.rs`.
  Superseded by interfaces.md §4.7 (`table_versions.files`, K-GC), §4.5 / redesign-requests.md
  §3b P20, §6d W: gc does not use Lance's cleanup; the coordinator knows the files each version
  added and removed, so gc is 1 LIST of the data directories plus batched DELETEs (W: 4 steps,
  T3 0.45 s, T4 0.19 s), and it goes through the table's commit queue (K-GCQUEUE).
- Counts: not on any path; ≥ 6 sequential requests per table, tables in parallel: T4 ≥ 0.12 s
  per round of tables.
- Invariants: inv 40; d §8 "Retention".
- Today's code: `gc.rs:227` `collect`, `GC_INTERVAL` `gc.rs:108`, `host.rs:333–338`.
- Target module: Coordinator (gc as one more writer through its heads, s4 §4.5).
- Covered by test: tests/test_cache.py::test_gc_keeps_versions_within_the_retention_window;
  ::test_gc_removes_the_history_of_jobs_nothing_kept_needs.

### UD045. `p.gc(table)` / `fg gc TABLE`
- User does: `p.gc("t")`.
- Expected: every version but the latest and those of pinned or running jobs goes now
  (pyi).
- Data moves / requests: UD044 with window 0 on one table (`gc.rs:211` `targets`).
- Counts: as UD044, one table.
- Invariants: inv 40.
- Today's code: `host.rs:319–330`.
- Target module: Coordinator.
- Covered by test: tests/test_cache.py::test_gc_of_a_table_removes_its_old_versions_now;
  tests/test_sql.py::test_p_gc_of_a_table_leaves_only_its_latest_version_readable.

### UD046. `job.pin()`
- User does: `job.pin()`; `FG_RETENTION=0 fg gc`.
- Expected: every version it read and wrote stays, with its history; the versions its calls
  read too (d §8 "Reading contract": gc tags call versions when the job keeps its versions).
- Data moves: catalog flag; gc writes call tags.
- Requests, step by step: pin: client → coordinator (1), catalog only (`catalog/db.rs:1578`).
- Counts: 1 r, 0 store.
- Invariants: inv 40.
- Today's code: `coordinator.rs:1976`, `host.rs:1371`.
- Target module: Catalog.
- Covered by test: tests/test_cache.py::test_gc_keeps_latest_and_pinned_versions;
  tests/test_streaming.py::test_gc_keeps_the_versions_the_calls_of_a_pinned_job_read;
  tests/test_jobs.py::test_pin_and_attach.

### UD047. Reading a removed version: `VersionGone`
- User does: after gc removed job `j`'s version, `p.sql("… FOR VERSION AS OF 'j'")`, and a
  view naming it at `p.run`.
- Expected: `VersionGone` naming the job, never another version (d §8 "Retention").
- Data moves: tag lookup fails.
- Requests, step by step: SQL: as UD068 up to the resolve, then error. View: planning error
  at submit (1 r).
- Counts: SQL 2 r; view 1 r.
- Invariants: d §8.
- Today's code: `versions.rs:229`, `:285`; `engine.rs:763–833`; `refs.rs:305`.
- Target module: SQL, Coordinator.
- Covered by test: tests/test_sql.py::test_p_gc_of_a_table_leaves_only_its_latest_version_readable;
  tests/test_cache.py::test_drop_a_job_removes_its_history_and_gc_of_it_its_versions.

### UD048. gc beside a running job
- User does: a long job runs; retention fires.
- Expected: the job's input versions and probed cache versions stay, with their blobs; every
  blob written since its submit stays (d §8 "Beside running jobs"); compaction does not move
  its tags.
- Data moves: none for the job; gc as UD044.
- Requests, step by step: job unaffected; gc skips leased fragments (s4 §4.2 "Compaction
  skips leased fragments").
- Counts: 0 on the job path.
- Invariants: inv 40.
- Today's code: tags held at planning (`cache/store.rs:53` `snapshot`). Known gaps listed at
  d §8 "Not covered yet" (a recomputed value equal to an erased blob; a per-row hit read from
  a replaced latest version). In the target the coordinator owns both gc and commits (s4
  §4.5), so it can check a publish's blob hashes against what gc erased in the same process:
  new test below.
- Target module: Coordinator.
- Covered by test: tests/test_cache.py::test_gc_beside_a_job_keeps_the_blobs_of_cache_entries_it_hits;
  new: `test_a_publish_naming_a_blob_gc_just_erased_puts_it_again`.

### UD049. gc of op caches and removed columns
- User does: recompute `y` twice; `del t["old"]`; `fg gc`.
- Expected: the cache holds the newest entries of each key; `old`, `__fg_key_old`,
  `__fg_recipe_old` and its coverage go (cache.md 1; s1 §2.4).
- Data moves: coordinator rewrites.
- Requests, step by step: as UD044.
- Counts: as UD044.
- Invariants: d §8 "Version cost".
- Today's code: `gc.rs:299–311` (s1 §2.4).
- Target module: Coordinator, Op cache.
- Covered by test: tests/test_cache.py::test_gc_keeps_only_the_newest_entries_of_a_key_computed_twice;
  ::test_gc_drops_removed_columns_and_their_cache; ::test_a_dropped_column_loses_its_coverage;
  ::test_gc_shrinks_a_recomputed_columns_cache_back_to_one_recipe.

### UD050. Takedown: delete a row, erase its blob
- User does: `t.delete("a")` where `a` names a 50 MB audio; `FG_RETENTION=0 fg gc`.
- Expected: the row's data files rewritten; the blob is gone from every root if nothing else
  names it (d §4 validity rule 3).
- Data moves: edit, then compaction of the fragment, then `blobs.lance` prune (pack rewrite
  if the pack holds other live blobs).
- Requests, step by step: **O**; gc as UD044 plus the pack rewrite (`gc_merges_small_packs…`,
  `blobs.rs:1329`).
- Counts: as those.
- Invariants: inv 40, 47.
- Today's code: tested.
- Target module: Coordinator, Blobs.
- Covered by test: tests/test_cache.py::test_takedown_erases_a_row_and_its_blob.

### UD051. `fg gc` without `FG_CLUSTER` on a store a cluster commits
- User does: `FG_STORE=s3://… fg gc` while a coordinator owns the store.
- Expected: refused: "a cluster coordinator commits this store: run this with
  FG_CLUSTER=…" (`layout.rs:631–635`).
- Data moves: one GET of the committer file.
- Requests, step by step: CLI → store GET (1).
- Counts: 1 store request.
- Invariants: s4 §4.5 "Another writer of the same table".
- Today's code: `apps/fg/src/lib.rs:782` calls `check_not_claimed` (`layout.rs:626`); claim
  written by `claim_commits` (`layout.rs:616`). Correct.
- Target module: Apps.
- Covered by test: none found by grep for `check_not_claimed` behaviour: new test needed:
  `test_fg_gc_on_a_store_a_coordinator_commits_is_refused`.

## 5. Blobs

### UD052. Small blobs inline in the publish
- User does: an op returns a 32 KB `Path` per row (speech blob B, C).
- Expected: one pack per publish; `blobs.lance` rows commit before the rows naming them (inv
  47); a hash already stored is skipped.
- Data moves: worker → node: a file path over shm (`put_blob`); node → coordinator inline
  in the publish; coordinator → store: pack file PUT, `blobs.lance` rows file ∥ txn, manifest.
- Requests, step by step: beside the path when produced before the end (`rr` §3 N5). When
  the last blob is in the last publish: publish ½; wave 1: pack PUT ∥ `blobs.lance` rows file
  ∥ txn ∥ data rows' files ∥ txn (1 cs); wave 2: `blobs.lance` manifest (1 cs); wave 3: rows'
  manifests ∥ tags (1 cs); job_done ½ (`rr` §6d H steps 7–10 for the inline case).
- Counts: per publish carrying blobs: 1 pack PUT + 3 `blobs.lance` (`rr` §6c); +1 sequential
  cs over **END** when at the end: T3 0.60 s, T4 0.21 s.
- Invariants: inv 47; d §8 "Version cost" (blobs never duplicated within a root).
- Today's code: `blobs.rs:293` `write` (one fragment per commit); node commits `blobs.lance`
  itself with 11 sequential requests (`rr` R6).
- Target module: Blobs, Publish and group commit (blob wave first).
- Covered by test: tests/test_partitions.py::test_small_blobs_are_packed_one_fragment_per_commit;
  tests/test_tables.py::test_paths_are_blobs.

### UD053. A 320 KB blob: node PUTs the pack, rows wait for it
- User does: `download_audio` returns a 320 KB file (speech blob A).
- Expected: the pack is PUT by the node before its publish; the rows naming it commit only
  after the `blobs.lance` manifest that holds it (inv 47).
- Data moves: node → store pack PUT (1 request, ≤ 16 MiB); publish ½ with the file name.
- Requests, step by step: beside the path if it lands ≥ 0.375 s before the end (`rr` §6d E
  condition, 50 ms margin at T3); otherwise it adds a wave as UD052.
- Counts: node 1 PUT; coordinator 3; sequential 0 beside / +1 cs at the end.
- Invariants: inv 47.
- Today's code: `rr` R6 (12 requests, 11 sequential); `rr` O2 (0.6 s gap before the PUT, cause
  unread).
- Target module: Blobs, Publish.
- Covered by test: none: new test needed: `test_rows_naming_a_blob_commit_after_its_pack`
  (StoreProxy order: pack PUT, `blobs.lance` manifest, then the table's manifest).

### UD054. 10 blobs of 2 GB
- User does: a trainer yields 10 checkpoints of 2 GB each.
- Expected: bandwidth-bound: ≥ 75% of the link (`rr` §6b "Big files"); readers on the same
  node get the path; others fetch from the peer, ranged.
- Data moves: worker writes the file; node → store multipart parts in parallel while the
  worker still writes; never read back after write.
- Requests, step by step: **H** (`rr` §6d): 1. submit ½. 2. lease ½. 3. input GET (1 ns).
  Parts PUT while the worker writes. 4. last part PUT (1 ns). 5. complete multipart (1 ns). 6.
  publish ½. 7. wave 1 (1 cs). 8. `blobs.lance` manifest (1 cs). 9. rows' manifests ∥ tags
  (1 cs). 10. job_done ½.
- Counts: per blob 2 + ⌈2 GB / 16 MiB⌉ = 2 + 128 = 130 requests (2 GB = 2048 MiB / 16 = 128
  parts), × 10 = 1,300 (`rr` §6c); sequential 10; path T3 0.075 × 4 + 0.15 × 6 = 1.20 s +
  last part / bandwidth; T4 0.30 + 0.17 × 3 + 0.06 = 0.87 s + last part.
- Invariants: memory `performance-target-80pct` (bandwidth-delay product: at 170 ms and 4 GB/s
  ≈ 680 MB in flight = 43 parts of 16 MiB).
- Today's code: `put_file_later` hard-links into the node cache, copying only when a link
  fails (`blobs.rs:163–165`); upload by `upload_part` (`blobs.rs:701`).
- Target module: Blobs (multipart on the shared `Pipe`, `rr` §6f).
- Covered by test: tests/test_tables.py::test_a_blob_larger_than_memory_allows_goes_in_and_out_in_pieces;
  ::test_a_blob_of_several_chunks_round_trips_through_an_object_store; new for throughput:
  `test_a_large_blob_uploads_at_three_quarters_of_the_link` (sim, 150 ms).

### UD055. 10,000 small files in one commit
- User does: a source yields 10,000 rows each with a 2 KB file.
- Expected: one pack: two objects (data file and one `.blob` file), not 10,000 (d §7 "Blob
  packs").
- Data moves: 20 MB total: over 256 KB, so the node PUTs the pack (1 request ≤ 16 MiB, else
  multipart: 20 MB = 19.1 MiB → 2 + 2 = 4 requests).
- Requests, step by step: as UD053.
- Counts: 4 node PUTs + 3 coordinator; per-file requests: 0.
- Invariants: memory `performance-target-80pct` ("many small rows, tiny files").
- Target module: Blobs.
- Today's code: `blobs.rs:1196` test `a_commit_packs_its_blobs_into_one_fragment`.
- Covered by test: tests/test_partitions.py::test_small_blobs_are_packed_one_fragment_per_commit;
  Rust `blobs.rs` `a_pack_data_file_holds_no_payload`.

### UD056. A blob already stored is not stored again
- User does: rerun that produces the same file content; or two tables naming one file.
- Expected: no new bytes in the store root (d §8 "Within one store root, blobs are never
  duplicated"); reruns add only per-job records (backlog item 11).
- Data moves: a hash lookup: `blobs.lance` index and data pages, at most 128 KB per job
  (d §7 line 1305).
- Requests, step by step: the lookup is beside the path when the node knows the hash
  (`known`, `blobs.rs:300`); otherwise 1–2 ns index GETs before the publish.
- Counts: 0–2 GETs.
- Invariants: inv 28.
- Today's code: `blobs.rs:293–301` filters stored hashes.
- Target module: Blobs.
- Covered by test: tests/test_cache.py::test_reruns_do_not_store_copies; Rust
  `blobs.rs` `a_hash_is_stored_once`.

### UD057. Blob from a peer, then from the store when the peer is cut off
- User does: op on m2 reads a blob m1 wrote and has not uploaded; then m1 is cut off.
- Expected: m2 fetches from m1; with m1 cut off, from the store (once committed).
- Data moves: node → node stream; else store → node ranged.
- Requests, step by step: peer: 1 request then stream: 1 + ⌈size / 1 MiB⌉ acks (`rr` §6c);
  store: hash lookup (0–2 GETs) then 1 + ⌈size / 8 MiB⌉ ranged GETs in parallel.
- Counts: 320 KB blob: peer 2; store 2–4; sequential peer 1 nn step, store 2–3 ns.
- Invariants: `rr` §1 rule "p2p where it can be".
- Today's code: `worker_link.rs:269–297` `fetch_blob`: cache, announcers, then
  `tables.blob_path`; fetched when the worker asks, one at a time (`rr` §6e). `path()`
  retries the lookup with a fresh version (`blobs.rs:533–546`).
- Target module: Blobs (fetch on the `Pipe`, prefetch for the next batch).
- Covered by test: tests/test_partitions.py::test_sim_blobs_come_from_the_peer_then_from_the_store_when_it_is_cut_off;
  tests/test_workers.py::test_a_node_fetches_a_blob_from_the_peer_that_announced_it.

### UD058. `disk_cache=True`: the second job reads no data from the store
- User does: `p.table("feats", …, disk_cache=True)`; two jobs read it on one node.
- Expected: second job reads 0 bytes of data, index or blob payload from the store (d §7);
  setting kept when reopened by name.
- Data moves: written through on the first job; read from disk on the second.
- Requests, step by step: second job: lease carries manifest bytes (s4 §6) → no LIST/HEAD,
  no GET: path is **C** without step 3's GET, or **A** if covered.
- Counts: store GETs 0.
- Invariants: inv 29; d §4 (not in a key).
- Today's code: manifests always from the store (d §7 line 1282); `crates/store/src/disk.rs`.
- Target module: Blobs and disk cache.
- Covered by test: tests/test_workers.py::test_a_second_job_over_disk_cached_outputs_reads_no_data_from_the_store;
  tests/test_tables.py::test_a_table_keeps_its_disk_cache_setting_when_reopened;
  tests/test_cache.py::test_disk_cache_stays_out_of_the_keys_and_needs_stored_rows.

### UD059. One disk budget per node; outputs without `disk_cache` leave
- User does: `FG_DISK_CACHE=3GB` (memory `local-node-disk-cache`); a job reads 17k audio blobs.
- Expected: the cache stays near 3 GB; never evicted: blobs waiting for commit, files handed
  to a reader, envs in use; `disk_cache=` tables last (d §7 "One node budget"); uploaded
  outputs leave once no job of the project runs there.
- Data moves: none extra.
- Requests, step by step: none (local).
- Counts: 0.
- Invariants: rd §5 G.
- Today's code: `crates/node/src/node/disk.rs`, `crates/node/src/budget.rs`.
- Target module: Blobs and disk cache.
- Covered by test: tests/test_workers.py::test_a_node_keeps_its_caches_within_one_disk_budget;
  ::test_outputs_without_disk_cache_leave_the_node_once_uploaded; Rust `blobs.rs`
  `the_disk_cache_evicts_the_least_recently_read_committed_blobs`.

### UD060. `p.get` of a Value holding a checkpoint, and of a blob hash
- User does: `ckpt = p.get(train.result)`; `p.get("<hash>")`; `tarfile.open(p.get(job["bundle"]))`.
- Expected: the value decoded; blobs downloaded into the local cache and returned as Paths
  (pyi `get`); the bundle tar returns the job's code (inv 53).
- Data moves: call record from the catalog; blob bytes store (or a node) → client.
- Requests, step by step: 1. `call_result` client → coordinator (1) (`project.py:785`). 2.
  blob: client → store ranged GETs (1 + ⌈size / 8 MiB⌉ parallel), after a hash lookup
  (0–2). Unverified: whether a cluster client reads the store directly or through a node
  (`client.rs:577` `blob_path`); settle by reading it.
- Counts: 2 GB checkpoint: 1 msg + 0–2 lookup GETs + 1 + ⌈2048 MiB / 8 MiB⌉ = 257 ranged GETs;
  sequential 3–4 r + bytes / bandwidth.
- Invariants: inv 53.
- Today's code: `project.py:777–792`; `catalog/db.rs:1742` `latest_call` (through
  `kept_calls`, s1 §1.4).
- Target module: Apps, Blobs.
- Covered by test: tests/test_cache.py::test_a_store_keyed_by_an_earlier_release_computes_nothing
  (`p.get(tot)`); ::test_gc_keeps_the_code_bundle_of_every_job; tests/test_examples.py
  (`p.get(run.result)`).

## 6. Store roots and indexes

### UD061. `store=` another root
- User does: `p.table("big", src, store="s3://other/root")`.
- Expected: dataset, blobs it names and its op's cache live in that root; system tables,
  catalog, bundles stay in the project store; same keys (d §8 "Other store roots").
- Data moves: as any job, to that root.
- Requests, step by step: same as **C**; one more `_fieldgraph.json` probe per node every
  2 s beside (`FG_STORE_PROBE_MS`, `node.rs:311`).
- Counts: as **C**.
- Invariants: d §4 ("Where a table is kept enters no key").
- Today's code: `layout.rs:656–680` (`owner`, `write_contract`).
- Target module: File writer and reads, Coordinator.
- Covered by test: tests/test_tables.py::test_a_table_in_another_store_keeps_its_rows_cache_and_files_there;
  ::test_a_view_and_an_op_output_keep_their_rows_in_the_store_their_names_give;
  ::test_a_store_root_holds_the_tables_of_one_project.

### UD062. Moving a table to another root
- User does: change `store=` on `big`; `p.run(big)`.
- Expected: dataset copied with every version and tag, blobs of latest and tagged versions
  copied; results, versions, cache hits stay; old copy until `fg gc` (d §8 "Moving").
- Data moves: old root → new root (via the coordinator or a node; bytes once).
- Requests, step by step: one GET + one PUT per file (manifests, data, index, tag files),
  pipelined on the `Pipe` (`rr` §6f); bandwidth-bound; then the job as **C**.
- Counts: 2 × files; path = bytes / bandwidth + C.
- Invariants: d §8; "moving while another job writes is not supported" (d §10).
- Today's code: tested; the cell-logs branch had a "gc after move" bug (memory
  `cell-storage-decision`).
- Target module: File writer and reads.
- Covered by test: tests/test_tables.py::test_moving_a_table_to_another_store_keeps_its_results_versions_and_cache;
  ::test_gc_removes_what_a_move_left_in_the_old_store.

### UD063. A root only some nodes see, or lost during a job
- User does: a root on `/data/b` seen only by node a; a worker placed on b; then the root
  disappears mid-job.
- Expected: `p.run` fails before work naming root, `store_id` and why each node does not see
  it; a lost root stops the job with `store <uri> (store_id <id>) is gone` in `fg.errors`
  (d §8 "Who sees a root", "Losing a root").
- Data moves: none.
- Requests, step by step: planning error: ½ + ½.
- Counts: 1 r.
- Invariants: d §8.
- Today's code: tested.
- Target module: Coordinator (placement).
- Covered by test: tests/test_workers.py::test_steps_over_a_store_run_only_on_nodes_that_see_it;
  tests/test_tables.py::test_a_store_that_cannot_hold_a_table_fails_at_definition;
  ::test_a_store_lost_while_a_job_runs_fails_the_job_with_the_reason.

### UD064. `index=` and zone maps
- User does: `p.table("t", rows, index=["key"])`; `p.sql("SELECT * FROM t WHERE key = 'x'")`;
  later drop `index=`.
- Expected: BTREE built, zone maps on other scalar columns; changing `index=` changes no key
  or result (pyi `table`).
- Data moves: index build reads the column, writes index files: coordinator or node? s4 §4.4
  "Index builds run after the reply".
- Requests, step by step: none on the job path; after the reply: column reads, index file
  PUTs, txn, manifest (2 cs sequential).
- Counts: 0 on the path.
- Invariants: d §8 "Indexes".
- Today's code: `tables/indexes.rs:144` `set_index`, called at planning (`coordinator.rs:476–481`
  per s4 §2): on the path today.
- Target module: Coordinator (background index).
- Covered by test: tests/test_tables.py::test_changing_index_keeps_the_cache_and_the_results;
  ::test_index_builds_a_btree_and_bad_columns_fail_before_work;
  ::test_every_scalar_column_gets_a_zone_map; ::test_gc_removes_replaced_index_files.

### UD065. Op cache key index grows by delta segments in the background
- User does: a job writes 200k new `cache:f` entries.
- Expected: a delta segment per 64k unindexed entries, built after the reply (s4 §5); probes
  scan at most 64k unindexed entries.
- Data moves: coordinator reads entries, writes index files.
- Requests, step by step: after the reply, per cache that reached 64k unindexed: lookup,
  data, txn, manifest = 4 (`rr` §6c "cache index delta").
- Counts: 4 per delta, 0 on the path.
- Invariants: rd rule 11.
- Today's code: `max(10 000, indexed/4)` (`store.rs:387`, s4 §5); index built at job end on
  the path (`runtime.rs:940–950` → `coordinator.rs:1572`, s4 §2).
- Target module: Op cache.
- Covered by test: tests/test_workers.py::test_calls_over_an_op_cache_with_unindexed_entries_go_in_growing_chunks;
  tests/test_workers.py::test_a_blob_pack_commit_does_not_wait_for_its_hash_index_but_its_job_does.

### UD066. Compaction while a job writes the table
- User does: a source writes 1M rows with commits every 10 s; reruns meanwhile.
- Expected: compaction on the coordinator once the table has 64 fragments under
  `FRAGMENT_ROWS` / 4 rows (interfaces.md §4.2 "Compaction", replacing "every 64 commits"),
  skipping leased fragments (s4 §4.2); the job ends `succeeded`; rows once; no stale retry.
- Data moves: rewrite files coordinator ↔ store.
- Requests, step by step: beside the path: plan from the held head, rewrite (GET + PUT per
  fragment), txn, manifest; one commit per table in flight, so a job's wave waits at most one
  compaction commit (2 cs). Unverified: a compaction rewrite of 2^24 rows takes seconds; the
  table's queue must not hold the job's commit behind the rewrite, only behind its commit.
- Counts: worst extra on a job's end: 2 cs (T4 0.04 s, T3 0.30 s).
- Invariants: inv 2, 52; backlog items 26 and a5672f2's wait (not measured).
- Today's code: `Tables::compact` `write.rs:434`; commits wait behind compaction
  (`handle.rs:216–218`, s4 §5); stale retries (`commit_log.rs:586–657`).
- Target module: Publish and group commit, Coordinator.
- Covered by test: tests/test_tables.py::test_a_job_committing_often_keeps_its_table_compacted;
  ::test_appends_to_an_editable_table_keep_it_compacted;
  tests/test_partitions.py::test_leases_tailing_a_source_read_each_row_once_across_compactions;
  s4 §8 step 1 use case (S2 adds a dataset while compaction runs): new test
  `test_sim_a_writer_added_while_compaction_runs_succeeds_and_reruns_compute_nothing`.

### UD067. Manifest of a 15k-fragment table
- User does: 1B rows (15,259 fragments of 65,536 rows, s4 §5), 3 ops; a job appends one
  fragment.
- Expected: one commit takes ≤ 100 ms at 20 ms to the store, or fragments grow until it does
  (s4 §5 "Manifest size").
- Data moves: the coordinator rewrites the whole manifest per commit.
- Requests, step by step: commit = txn PUT (1 cs) + manifest PUT (1 cs) = 40 ms at T4, plus
  manifest bytes / bandwidth and its encode CPU. Manifest bytes: 15,259 fragments × (1 base +
  3 op files) data-file entries: bytes per entry unverified; step 8.7 measures.
  Superseded by interfaces.md §4.2, §9.3 rule 2 (K-FRAG): new fragments hold up to 2^21 rows
  (clamped to rows / (4 × nodes), not below 65,536) and compaction merges small ones toward
  2^21, so 1B rows are ≤ 485 fragments at rest and the manifest ≤ 448,880 B (interfaces.md
  §4.2 "Manifest bound"; earlier ≈ 179 KB at 330 B per entry with 3 op
  files, risks-lance R5), not 15,259 fragments; the commit is still txn then manifest (2 cs).
- Counts: 2 requests; path 2 cs + size / bandwidth + CPU.
- Invariants: memory `plan-ahead-for-scale`; rd §4 ("one table takes about 12 commits/s at
  20 ms").
- Today's code: per-commit manifest rewrite; `test_a_commit_reads_no_more_of_a_table_the_more_commits_it_holds`
  checks reads, not manifest size.
- Target module: File writer and reads, Publish.
- Covered by test: none: new test needed: `bench_manifest_commit_at_fifteen_thousand_fragments`
  (s4 §8 step 7).

## 7. SQL and system tables

### UD068. `p.sql` over a project table; `fg sql` gives the same
- User does: `p.sql("SELECT step, loss FROM voice_train WHERE loss IS NOT NULL")`;
  `FG_CLUSTER=… fg sql "…"`.
- Expected: streamed batches; never starts computation; blobs as hashes (pyi `sql`);
  `fg sql` JSON keeps null keys (step 0 repro).
- Data moves: client → node (data connection, `client.rs:523`); node → store reads; node →
  client batches.
- Requests, step by step (not in `rr` §6d; derived here): 1. query, client → node (½). 2.
  node gets the table's head: target: manifest bytes from the coordinator, which holds them
  (s4 §4.2) (1 node↔coord), replacing Lance's LIST + manifest GET (2 ns). 3. data GETs: tail
  then pages (1–2 ns; zone maps or BTREE prune fragments). 4. batches back (½).
- Counts: target: 1 + 1 + 2–3 requests; sequential 3–4 r: T3 0.45–0.60 s; T4 0.075 + 0.15
  + 0.17–0.34 + 0.075 = 0.47–0.64 s. If manifest bytes come from the store instead: T4
  0.075 + 0.34 + 0.17–0.34 + 0.075 = 0.66–0.83 s. The coordinator route saves 0.19 s at T4
  (0.15 vs 0.34) and 0.15 s at T3 (0.15 vs 0.30): choose it.
  Superseded by redesign-requests.md §3b P16, §6d S: the coordinator pushes each commit's new
  head entries to the nodes serving SQL on the table, so a later query has no head step: 3
  steps, T3 0.30 s, T4 0.32 s (input ≤ 64 KB; + 1 ns for a tail-then-pages read).
- Invariants: d §3.7; memory `ui-scale` (no O(rows) per query of system tables).
- Today's code: `engine.rs` `SqlEngine::dataframe`; Lance latest open per query (LIST +
  manifest).
- Target module: SQL and system tables.
- Covered by test: tests/test_sql.py::test_fg_sql_matches_p_sql; ::test_sql_never_starts_computation;
  ::test_result_streams_batches; ::test_sql_is_read_only;
  tests/test_redesign_repro.py::test_fg_sql_json_keeps_null_keys.

### UD069. `fg.tables`, `fg.ops`, `fg.jobs`: catalog-only queries
- User does: `p.sql("SELECT name FROM fg.ops WHERE current")`;
  `p.sql("SELECT * FROM fg.tables")`.
- Expected: current definitions only (skill: `fg.ops WHERE current`); `fg.tables.rows`,
  `bytes` from metadata, never a scan (memory `ui-scale`).
- Data moves: catalog only.
- Requests, step by step: client → coordinator (1) (`client.rs:514` `catalog_only`).
- Counts: 1 r, 0 store; T3 0.15 s, T4 0.15 s.
- Invariants: pyi system tables (frozen columns).
- Today's code: `client.rs:514–521`; `system/catalog_tables.rs`.
- Target module: Catalog, SQL.
- Covered by test: tests/test_sql.py::test_fg_tables_lists_the_current_tables_with_their_docs_columns_and_ops;
  ::test_system_tables_have_the_frozen_columns_plus_id_and_pos;
  tests/test_jobs.py::test_ops_and_recipes_are_recorded;
  tests/test_redesign_repro.py::test_information_schema_lists_tables.

### UD070. `fg.calls`, `fg.errors`, `fg.logs` while a job runs
- User does: poll `SELECT * FROM fg.calls WHERE job = :j` during a 10-minute job.
- Expected: rows appear within one `commit_interval` (10 s) of happening; `fg.calls` may show
  `Succeeded` a moment before the data is visible (s4 §4.4 "One visible change"); BTREE on
  `job` (d §8 "Indexes").
- Data moves: rows inline in publishes; committed in the same wave as data.
- Requests, step by step: query as UD068 with a BTREE page read on `job`.
- Counts: as UD068.
- Invariants: inv 20, 39.
- Today's code: commit log path (`commit_log.rs`), 5.4 s at a 3 s interval (d §3.4).
- Target module: Publish and group commit, SQL.
- Covered by test: tests/test_jobs.py::test_calls_errors_and_logs_show_while_nothing_commits;
  ::test_logs_are_captured_per_job; tests/test_cache.py::test_each_distinct_traceback_is_stored_once.

### UD071. `fg.edges`, `fg.workers`, `fg.nodes` from coordinator memory
- User does: `SELECT op, rows_in, queued, read, starved_s FROM fg.edges WHERE job = :j`.
- Expected: live counters while the job runs; `read` counts rows read from storage (s1 §2.3).
- Data moves: node asks the coordinator (`fleet`, sql.md "Fleet tables").
- Requests, step by step: client → node ½; node → coordinator (1); node → client ½.
  Superseded by redesign-requests.md §3b P19, §6d U: fleet tables join the coordinator's
  catalog-table list, so the client queries the coordinator directly: 1 cc request.
- Counts: 2 r; 0 store; T3 0.30 s (with P19: 1 r, T3 and T4 0.15 s).
- Invariants: rd rule 12 (every wait shows a reason).
- Today's code: `system/fleet.rs`; progress per op per batch (`rr` §2.2, ~63 messages) →
  target once per second (`rr` §6c).
- Target module: Coordinator, SQL.
- Covered by test: tests/test_jobs.py::test_fg_edges_show_the_rows_an_op_has_queued_while_it_runs;
  tests/test_auth.py::test_fleet_tables_show_every_project_and_node_of_a_cluster_without_tokens;
  tests/test_redesign_repro.py::test_fg_edges_names_a_column_writer_by_its_table.

## 8. External tables and other projects

### UD072. External Parquet/Delta/Iceberg snapshot as input, and its rerun
- User does: `p.view("ev", "SELECT * FROM iceberg.db.events FOR VERSION AS OF 8812")`;
  `p.run(ev)`; rerun.
- Expected: the snapshot id enters the key and `fg.jobs.inputs`; Iceberg delete files and
  Delta deletion vectors are refused (sql.md "External tables"); coverage keys data file
  paths as fragments (rd rule 9).
- Data moves: external store → node.
- Requests, step by step: first run as **C** with step 3 = metadata read (Iceberg: metadata
  JSON, manifest list, manifest: 3 sequential ns; Delta: `_delta_log` LIST + JSON: 2;
  Parquet: LIST: 1) then data GETs. Rerun: **B** (`rr` §6d): submit ½, LIST of the external
  table (1 cs), tag PUTs (1 cs), job_done ½ = 3 r: T3 0.45 s vs the 0.40 s gate: fails (`rr`
  O7). With a pinned snapshot id, the LIST is not needed for the key: the plan can skip it
  (**A**, 0.30 s). Parquet's id is a hash of the listing, so its LIST is needed.
  Superseded by redesign-requests.md §3b P9, §6d B: the snapshot check runs in parallel with
  the tag PUTs, so an unpinned rerun is 3 steps too, T3 0.30 s, T4 0.17 s: pass (§6g LJ009); an
  unpinned Parquet directory of 100k files still needs 100 sequential LISTs (planning warns).
- Counts: rerun pinned 3 steps; Parquet 3 steps (P9).
- Invariants: d §4 validity rule 1.
- Today's code: `crates/store/src/sql/external/` (iceberg.rs, mod.rs).
- Target module: SQL (external providers), Coordinator.
- Covered by test: tests/test_sql.py::test_parquet_snapshots; ::test_delta_versions;
  ::test_iceberg_snapshots; ::test_external_tables_in_an_object_store;
  ::test_lookup_against_an_external_snapshot_streams.

### UD073. Unversioned external read in a stored view
- User does: `p.view("ev", "SELECT * FROM parquet.\"s3://x/\"")` (no snapshot), stored.
- Expected: rejected at `p.run`, naming the current snapshot to pin (d §3.7).
- Data moves: planning lists the external data to name its id.
- Requests, step by step: submit ½, LIST (1 cs), error ½.
- Counts: 2 r.
- Invariants: d §3.7.
- Today's code: tested.
- Target module: Coordinator.
- Covered by test: tests/test_sql.py::test_unversioned_external_reads_need_store_false;
  ::test_now_needs_store_false.

### UD074. `project.table` of another project in the organization
- User does: in project `b`, `p.view("x", "SELECT _id, v FROM a.clips")`; `p.run(x)`.
- Expected: read as `a` reads it; `fg.jobs.inputs` records `{"table": "a.clips", version}`;
  the version is not tagged, so `a`'s gc may remove it, and a later read fails with
  `VersionGone` (d §3.7 "Other projects"; d §10).
- Data moves: `a`'s store → node; the coordinator checks access (auth.md).
- Requests, step by step: as **C**; the coordinator resolves `a.clips`' head from its
  memory of project `a` (both projects are on one coordinator) and puts its manifest in the
  lease.
- Counts: as **C**.
- Invariants: d §10 known limit (no tag across projects).
- Today's code: `engine.rs:213` `sibling`.
- Target module: SQL, Coordinator.
- Covered by test: tests/test_auth.py::test_sql_reads_tables_of_the_other_projects_of_its_organization;
  new: `test_a_version_another_project_read_and_gc_removed_is_version_gone`.

### UD075. `fg share` to another organization, then `--revoke`
- User does: `fg share speech.clips --to acme`; acme queries `org.speech.clips`; then
  `--revoke`.
- Expected: read-only access; after revoke, `PermissionDenied` (pyi). The read runs only on
  an operator node (d §10 shared-cluster limits).
- Data moves: as UD074 on an operator node.
- Requests, step by step: share: CLI → coordinator (1), catalog only. Reads as UD068.
- Counts: share 1 r, 0 store.
- Invariants: auth.md organization boundary.
- Today's code: tested.
- Target module: Coordinator (auth), SQL.
- Covered by test: tests/test_auth.py::test_fg_share_lets_another_organization_read_one_table.

## 9. Catalog, coordinator restart, other writers

### UD076. Catalog rebuild from the store
- User does: lose the Postgres catalog; restart the coordinator.
- Expected: every commit with its code and `limited` is back (inv 36); version → job records
  exact (inv 37); missing tags rewritten from job pins.
- Data moves: coordinator reads transaction properties of recent versions (s4 §4.2 "Fencing
  and records": each version's properties hold its publishes).
- Requests, step by step: per table: LIST `_versions` (1 cs), GET transaction files in
  parallel (1 cs, ranged), tables in parallel. Then accept publishes.
- Counts: 2 sequential cs per wave of tables; requests ≈ tables × (1 + versions read).
  Unverified: how far back it reads (all versions, or since the last catalog snapshot);
  settle against `host.rs:782` `rebuild`, which reads commit-log footers today.
- Invariants: inv 6 ("a rebuild restores only a version with every version below it
  present"), 36, 37.
- Today's code: `host.rs:782` from log footers; logs go away in the target, so the source
  becomes transaction properties.
- Target module: Catalog, Publish (properties written in every commit).
- Covered by test: tests/test_partitions.py::test_an_empty_catalog_is_rebuilt_from_the_commit_logs;
  ::test_a_rebuilt_catalog_keeps_the_code_and_limit_of_each_step;
  ::test_a_log_no_coordinator_built_is_built_by_the_rebuild (renamed for publishes:
  `test_a_publish_acknowledged_before_a_crash_is_in_the_rebuilt_catalog`).

### UD077. Coordinator restart during a job
- User does: kill `fg server` while a job runs; restart within the rejoin grace.
- Expected: nodes keep running; they buffer publishes within the disk budget and resend; a
  resent committed (job, generation, node, table, seq) is acknowledged, not committed twice
  (s4 §4.5); rows failed before the restart still make the job `partial`; a follow job
  continues.
- Data moves: coordinator reads `jobs.json` (`server.rs:405`), each table's head once, and
  recent transaction properties.
- Requests, step by step: restart: per table head: LIST + manifest GET (2 cs) in parallel
  across tables; then each node's resend ½ and its ack; then the normal waves.
- Counts: extra on the job's path: 2 cs + ½ + the outage. T4 0.04 + 0.075 = 0.115 s
  plus outage.
- Invariants: inv 34, 38; s4 §10 risk 2 ("in-memory heads stay current").
- Today's code: `server.rs:400–422` reloads jobs; logs rebuilt (`host.rs:782`).
- Target module: Coordinator, Publish (idempotent seq).
- Covered by test: tests/test_workers.py::test_rows_failed_before_a_coordinator_restart_make_the_job_partial;
  ::test_continuous_job_survives_a_coordinator_restart;
  tests/test_partitions.py::test_a_partitioned_job_is_leased_again_after_a_coordinator_restart;
  ::test_sim_a_follow_job_survives_a_coordinator_restart; new:
  `test_a_publish_resent_after_a_coordinator_restart_commits_once`.

### UD078. Another writer commits to a table the coordinator holds
- User does: an outside process (or a stray `fg` without `FG_CLUSTER`) commits to
  `tables/t.lance` while the coordinator holds `t`'s head.
- Expected: the coordinator's next manifest write fails Lance's put-if-absent check
  (`CommitConflict`); the handler falls back to the default listing, sees the foreign
  version, and retries on it (s4 §4.2); nothing is lost; the coordinator's head is current
  again. Fieldgraph itself never writes outside the coordinator (s4 §4.5).
- Data moves: coordinator ↔ store.
- Requests, step by step: failed manifest PUT (1 cs), LIST (1 cs), rebuild txn (txn PUT 1 cs),
  manifest PUT (1 cs).
- Counts: +3 cs on that commit: T4 +0.06 s, T3 +0.45 s.
- Invariants: inv 34; d §8 "Only Fieldgraph writes".
- Today's code: `layout.rs:616` claim keeps other Fieldgraph processes off.
- Target module: Publish and group commit (commit handler).
- Covered by test: none: new test needed:
  `test_a_foreign_commit_to_a_table_is_seen_and_the_next_commit_lands_on_it`.

### UD079. Duplicate `_id` across two publishes of one job
- User does: a source yields id `x` in batch 1 and again in batch 900 (two publishes).
- Expected: job fails with `DuplicateId` in `fg.errors` (d §3.3 "IDs").
- Data moves: the coordinator checks each publish's `_id`s against the job's earlier ones
  (inv 7: id filter checked against commits since the base).
- Requests, step by step: the second publish's commit is refused (no store write), fail
  reply; job ends (**END** without the data wave).
- Counts: as END.
- Invariants: inv 7.
- Today's code: commit log build checks (partitions.md "Building a log").
- Target module: Publish and group commit.
- Covered by test: tests/test_tables.py::test_a_duplicate_id_across_commits_of_one_job_fails_it_with_a_reason;
  ::test_a_new_parent_yielding_an_existing_id_fails_the_job.

### UD080. Two writers into one table on two nodes
- User does: S2: `p.table("common", to_common(hf_x))` on m1 and `… hf_y` on m2; `p.run(…)`.
- Expected: one `Append` per cycle takes both nodes' fragments (s4 §4.2); rows ordered by
  writer rank then `_pos` (d §3.3 "Writers"); adding a third dataset computes only its rows.
- Data moves: each node publishes its own fragments; no node → node rows.
- Requests, step by step: **I** (`rr` §6d): 1. submit ½. 2. leases ½. 3. input reads on both
  nodes (1 ns). 4. publishes from both (½). 5. wave 1 (1 cs). 6. wave 2 ∥ tags (1 cs). 7.
  job_done ½.
- Counts: sequential 7; path T3 0.75 s, T4 0.51 s; per cycle `common` 3 requests whatever
  the node count.
- Invariants: inv 30; rd rule 4 (writer order).
- Today's code: commit-log units per node; two cell writes on one fragment go stale
  (`conflict_resolver.rs:508–517`, s4 §5).
- Target module: Publish and group commit.
- Covered by test: tests/test_tables.py::test_writers_from_two_scripts_keep_each_other_and_their_order;
  ::test_a_writer_defined_again_replaces_only_its_rows; s4 §8 step 1 use case (new
  `test_sim_a_writer_added_while_compaction_runs_succeeds_and_reruns_compute_nothing`, as UD066).

## Open items found while writing

| # | Item | Case | How to settle |
|---|---|---|---|
| U1 | Where `refresh={op: slice}` evaluates the slice (coordinator read or leased node) | UD014 | read `compute.rs:298` path and the planner; decide before step 5. Superseded by interfaces.md §9.1: on the leased node |
| U2 | Two kinds on one table in one cycle: one Lance version or two in sequence | UD023, UD029 | read lance-table `operation.rs` for a combined `Update`. Superseded by interfaces.md §5.3 step 2: one transaction per kind, in sequence (2 cs each); a 1→N refresh is one `Update` |
| U3 | Rerun with an external input is 3 r against a 2.7 r gate | UD072 | skip the LIST when the snapshot is pinned (Iceberg/Delta); Parquet keeps it (`rr` O7). Superseded by redesign-requests.md §3b P9: check ∥ tags, 2 r, pass |
| U4 | Lance cleanup request pattern | UD044 | read lance `dataset/cleanup.rs`. Superseded by redesign-requests.md P20, interfaces.md §4.7 `table_versions.files`: gc does not call Lance's cleanup |
| U5 | Edits over 256 KB from a client: inline or client PUT | UD026 | decide in the Publish design. Superseded by interfaces.md §3.1 "Edits": inline up to 16 MiB, else `Upload` then name the file |
| U6 | Catalog rebuild depth from transaction properties | UD076 | read `host.rs:782` and Lance transaction file sizes |
| U7 | Manifest bytes per fragment entry at 15k fragments | UD067 | step 8.7. Superseded by interfaces.md §9.3 rule 2: ≤ 485 fragments per 1B rows at rest, ≤ 448,880 B with 427 B per entry (risks-lance R5, interfaces.md §4.2 "Manifest bound") |
| U8 | A publish naming a blob gc just erased (d §8 "Not covered yet") | UD048 | coordinator checks publish blob hashes against its gc's erased set |
| U9 | `p.get` of a blob on a cluster: store direct or through a node | UD060 | read `client.rs:577` |

## Consistency pass 2026-11-25

Aligned with interfaces.md and redesign-requests.md (README "Which file wins"):

- UD002 (C steps): the cell file is a `DataReplacement`, not a `Merge` (interfaces §4.2).
- UD014: slice evaluated on the leased node; cache `Delete` after its `Append`, + 2 cs.
- UD023: a 1→N refresh is one Lance `Update`, 7 steps (interfaces §5.3).
- UD025, UD067, U7: ≤ 485 fragments of up to 2^21 rows per 1B rows at rest, manifest ≤ 448,880 B,
  instead of 15,259 fragments of 65,536 rows (interfaces §4.2, §9.3).
- UD026, U5: edits inline up to 16 MiB else `Upload`; `_pos` from coordinator memory, no
  `reserve` (interfaces §3.1, §3.3, §9.2).
- UD027, UD029: an editable update is a Lance `Update` (4 store requests, 3 r), not an
  in-place `DataReplacement`.
- UD032: template P with the notice in parallel with the reply, 0.45 s / 0.19 s.
- UD034: job refs from catalog `table_versions`, no tag read (requests P17).
- UD038: the coordinator PUTs tag files itself, no HEAD (interfaces §4.5).
- UD044, U4: gc by the coordinator's per-version file lists, not Lance cleanup (requests P20).
- UD066: compaction trigger is 64 small fragments, not every 64 commits.
- UD068, UD071, UD072, U1–U3: requests P16, P19, P9 applied; open items marked decided.
- Commit-log mentions are all "Today's code" and stay.

