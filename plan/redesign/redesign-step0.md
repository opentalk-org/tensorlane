# Redesign step 0: the §5 problems on `main` (2026-11-24)

Checked on `main` at dcd2dfa9 with the existing build (no rebuild). Groups A, B, I, J, K, L
in test mode; C–H by reading the code only. New tests: `tests/test_redesign_repro.py`
(16 tests, all `xfail(strict=True)` today; `timeout 120 uv run --no-sync --project python
pytest tests/test_redesign_repro.py -q` takes under 10 s). A test that passed today was
deleted and its item marked gone.

Status words: **reproduced** (a test fails today), **gone** (a test-mode repro passes),
**still true by code** (read, not run), **could not reproduce in test mode**.

## A. Views

| Item | Status | Test or file:line | Cause |
|---|---|---|---|
| C1–C7 stale views | gone | test_sql.py `test_edits_to_a_listed_editable_table_reach_a_stored_view`, `test_a_left_join_on_parent_keeps_parents_without_children`, `test_a_self_join_is_maintained_from_version_diffs`, `test_reordered_rows_reach_a_view`; test_streaming.py `test_follow_job_deletes_reach_a_view_whose_id_is_an_expression`; test_tables.py `test_literal_rows_switched_back_are_the_table`; test_graph.py `test_editable_tables_inside_a_graph_*` (all pass in tm) | fixed by the backlog commits |
| Stored join view duplicates `_id`s | gone | repro deleted: join of two editable tables when both gain the same `_id`; join of two live op tables when their source gains a row; existing `test_a_row_changed_in_both_joined_inputs_stays_one_row` passes | edfb48c3 (kit patch) is on main |
| Subquery views wrong | gone | `test_a_view_over_an_aggregate_subquery_recomputes_every_row` passes | edfb48c3 on main |
| Dropped view rerun empty | gone | `test_a_dropped_view_defined_again_computes_its_rows` passes | 9944f0fa on main |
| W2 double evaluation of unstored views | still true by code | crates/node/src/execution/stages/view.rs:1800–1825 | after every streaming run, `reconcile` runs the view's whole query twice more (a count and a duplicate-`_id` GROUP BY) over all inputs, `store=False` inputs included; the stage-run half is fixed (`test_a_store_false_view_read_through_sql_is_computed_once` passes) |
| Columns of a `store=False` view read by another view (backlog phase A) | gone | repro deleted | — |

## B. Op keys

| Item | Status | Test or file:line | Cause |
|---|---|---|---|
| Calibration edit in `failures.py` recomputed 18,530 rows | gone (on today's code) | `test_cache.py::test_unreached_code_keeps_the_key` passes; real check: `detect_failures` key of tts-benchmark unchanged after editing `REGULARIZATION` and `_fit` (two copies, two processes) | `detect_batch` reaches 111 names, none of the calibration code. The Nov edit's cause cannot be recovered: failures.py has no history from before the move. A class op is keyed by its whole body (keys.py:351, rule 2), so a calibration method on the op's class would re-key it by design |
| `device` renamed NISQA's op, `keep=` refused | gone (Fieldgraph side) | tts-benchmark `tts_benchmark/models.py:421` (`model_name` hashes the config into the name); repro deleted: same class, same `name=`, `init` gains `device`, `keep=[op]` → all cells cached | the new name means a new op cache, so `keep=` had nothing to keep. Fieldgraph's reason to rename: one process refuses two `init`s under one name (graph/ops.py:232). `init` is in the key on purpose (ops.py:214, 222; §8) |
| A struct field re-keys every row | still true by code | keys.py:351 (a class is keyed by its whole body), ops.py:226 | the output dataclass is reached by the op, so a new field changes the op key. Intended by rule 2; `keep=` plus `refresh=` is the planned fill |
| 21 envs relocked (client packages vs worker env) | reproduced | `test_the_op_key_follows_the_worker_env_not_the_client` | the key's package versions come from the client's `uv.lock` or installed packages (keys.py:128 `find_lock`, keys.py:139), computed at `fg.op` (ops.py:209). `_check_env` (project.py:896) then refuses a worker env whose lock differs, so every env must match the client |
| First run after the repo move needs `keep=` | reproduced | `test_the_same_code_under_a_moved_package_keeps_its_key` | a function's default arguments are keyed under the label `<module>.<qualname>.default<i>` (keys.py:358, kwdefaults keys.py:360), so the module path enters the key; the same code without defaults keeps its key. Other module-name labels: keys.py:377 (absolute `from x import y` inside a function), keys.py:586 (dataclass values as arguments). The moved repo also has its own `uv.lock`, which changes package versions (row above) |

## C–H. Speed, cluster, disk, operations (code reading only)

Read only, nothing run (the speed numbers are measured elsewhere). "Gone" here means the
code no longer has the mechanism; it is not tested.

| Item | Status | file:line | Cause |
|---|---|---|---|
| C. Hand-off waits for a commit (2.5 s per hand-off) | still true by code | crates/node/src/execution/stages/table.rs:1022–1042 | a lease on another node finds upstream rows by polling the table's latest Lance version: committed rows only |
| C. Cache check reads and hashes every input row | still true by code | crates/node/src/execution/stages/table/compute.rs:28, :44 | `cell_keys` for every row read, then a row-by-row `merge_probe`; no skip of unchanged fragments |
| C. Parent joins reread the parent every batch | still true by code | crates/node/src/execution/stages/view.rs:1658–1668 | each batch flushes the parent's sink and drops its pinned version, so the join reads the parent's latest commit again |
| C. Source rows reach other machines every 10 s | still true by code | crates/core/src/config.rs:20 (`commit_interval` 10 s), crates/node/src/node/coordinator.rs:329 | other machines see rows only after the commit log's tick (or 64 MB) |
| C. Leases poll every 200 ms | still true by code | crates/node/src/execution/stages/table.rs:1426 (`TAIL_POLL`), crates/node/src/node/leases.rs:190 | the store tail and the coordinator are both polled |
| D. Cell writes rewrite whole column files | still true by code | crates/store/src/tables/handle/write.rs:688–691 | each touched fragment gets new data files for the written columns (`DataReplacement`) |
| D. Lance commit conflicts fail jobs | partly gone by code | crates/store/src/tables/handle.rs:409–417 | "missing original fragments" and commit conflicts are re-prepared on the latest version; the "DataReplacement … removed by concurrent Update" message is not in that list (not checked further) |
| D. "tag job-… already exists" | gone by code | crates/store/src/tables/handle/versions.rs:183–196 | a `RefConflict` on create updates the tag |
| D. Commit-log bug 24 (a resent log built twice) | unclear | crates/coordinator/src/host.rs:361, crates/node/src/node.rs:367–371 | a sealed log's resend gets stored results; no guard seen against a build still in flight |
| D. Commit-log bug 25 (a late resend overwrites a sealed log) | gone by code | crates/node/src/commit_log.rs:402–403 | each log gets a new path; a sealed footer short-circuits the build |
| D. Commit-log bug 26 (endless retry after compaction) | still true by code | crates/node/src/commit_log.rs:611 | stale writes retry with no cap, a warning every 10 rounds |
| E. GPU memory kept until job end | still true by code | crates/node/src/node/leases.rs:304–308 | workers are reaped only at `job_ended` |
| E. A finished job's worker blocks the next | unclear | crates/coordinator/src/server/placement.rs:236; crates/node/src/node/processes.rs:341 | placement counts only the plan's own workers; the node stops other projects' idle workers when short of memory; same-project idle workers stay 5 min (apps/fg/src/lib.rs:633) |
| E. Placement ignores per-GPU memory | still true by code | crates/coordinator/src/server/placement.rs:236–251 | GPU fractions are subtracted as a count |
| E. Envs built for fully cached ops | still true by code | crates/node/src/node/coordinator.rs:360 → processes.rs:101 | `ensure_workers` builds the env of every placed worker |
| E. A cached rerun needs a GPU host to plan | still true by code | crates/coordinator/src/server/placement.rs:260 | every worker spec is placed; cached ops are not pruned |
| E. Memory reservations block planning | still true by code | crates/coordinator/src/server/placement.rs:300–327 | summed `memory=` above the node limit fails planning |
| F. Poisoned lock after a full disk | still true by code | crates/coordinator/src/server/fleet.rs:124 | `std::sync::Mutex` with `.lock().unwrap()` |
| F. Orphaned jobs (dead client) | still true by code | crates/coordinator/src/host.rs:1091 | `fail_orphans` works only through local SQLite lock files |
| F. Waits without deadline | still true by code | crates/node/src/wait.rs:1, crates/node/src/node/leases.rs:190 | `LongWait` only warns after 60 s; the lease loop has no timeout |
| F. Silent stalls, 10-minute pauses, node link drop, full node disk, `GLIBC_TUNABLES` exit | not checked | — | need a cluster |
| G. Blob cache 64 GB | still true by code | crates/store/src/layout.rs:21 | default `64 << 30` per opened store, `FG_DISK_CACHE` overrides |
| G. Env, uv, image, weight caches unbounded | still true by code | crates/node/src/env.rs, crates/node/src/image.rs | no eviction; only the blob `DiskCache` evicts |
| H. No auto-restart | still true by code | deploy/ (Dockerfile and k3s only) | no systemd units are shipped; systemd is used only for worker scopes (crates/node/src/launch.rs:229) |
| H. Cancel only in process mode | still true by code | crates/node/src/node.rs:783–819 | stop closes a connection or kills a pid; docker.rs and kube.rs never stop or delete |
| H. Node labels from the token | still true by code (when the token names hosts) | crates/coordinator/src/server/nodes.rs:15–27 | token hosts win; `FG_HOST_LABELS` counts only when the token has none |
| H. Certificate tied to the token | still true by code | crates/coordinator/src/server.rs:605–611 | "the node certificate was not issued to this token" |
| H. No `fg node --check` | still true by code | apps/fg/src/lib.rs:44–58 | `fg node` has only `--connect`, `--runtime`, `--policy`, `--memory` |
| H. Missing system packages, manylinux tag, rebuild breaks the cluster | not checked | — | host and build setup, not code |

## I. Visibility

| Item | Status | Test or file:line | Cause |
|---|---|---|---|
| Errors need a second query | reproduced | `test_a_failed_row_shows_its_message_without_a_second_query` | `wait()` prints counts and a "why: SELECT … FROM fg.errors" query, never the message |
| Duplicated error lines (`sql:` prefix) | could not reproduce in test mode | repro deleted (a failing view logs "duplicate _id" once in tm) | `sql: ` is the `Error::Sql` display prefix (crates/core/src/error.rs:23); the cluster log was not checked |
| Disk full shown as "batching queue stopped" | still true by code | crates/node/src/batching.rs:97, :99 | a send or reply on a dead queue task maps to a fixed message; the task's own error is dropped |
| Misleading S3 error for lost credentials | could not reproduce in test mode | — | needs S3 credentials expiring |
| No `fg --version` | reproduced | `test_fg_version` | the clap `Cli` has no `version` attribute (apps/fg/src/lib.rs:26) |
| No `fg.versions` | reproduced | `test_fg_versions_lists_table_versions` | not a system table (KeyError) |
| `information_schema` does not work | reproduced | `test_information_schema_lists_tables` | read as another project's table ("only the project's own tables are readable here") |
| `fg.calls` lags `fg.edges` | still true by code | crates/node/src/execution/runtime.rs:632 | `fg.calls` rows are flushed every `commit_interval` through a commit; `fg.edges` counters are live |
| Set-based views show 0 rows until done | not tried | — | needs a view read mid-run |
| Mislabelled column writers (`ming_requests.~synthesize`) | reproduced | `test_fg_edges_names_a_column_writer_by_its_table` | `p.table("takes", op(view.col))`: fg.edges gives downstream `ming_requests`, the table read, not `takes` |
| JSON output drops null keys (inventory) | reproduced | `test_fg_sql_json_keeps_null_keys` | arrow's `LineDelimitedWriter` default skips nulls (apps/fg/src/lib.rs:726) |

## J. One row fails its batch

| Item | Status | Test or file:line | Cause |
|---|---|---|---|
| One exception fails the whole batch | reproduced | `test_one_bad_row_fails_only_itself_in_a_batch` | 6 rows in one batch, one raises: all 6 are in fg.errors (also with the default `retries=3`) |
| ONNX out-of-memory not split | reproduced | `test_an_onnx_out_of_memory_batch_is_split` (the Nov 17 BFCArena message) | the OOM test is type `OutOfMemoryError`/`MemoryError` or the text "out of memory" (python/fieldgraph/workers/inprocess.py:342); ONNX says "Failed to allocate memory" |

## K. SQL engine gaps (DataFusion 54 today)

| Item | Status | Test or file:line | Cause |
|---|---|---|---|
| `unnest` of list-of-struct needs CASTs | gone | repro deleted: op output `list[dataclass]` with the benchmark's fields (Optional floats, Optional bool, strings), `unnest(criteria)` grouped as in tts-benchmark run.py:927, no CAST | — |
| No `map_concat` | reproduced | `test_map_concat` | DataFusion has no such function |
| No `any_value` | reproduced | `test_any_value` | DataFusion has no such function |
| `InSubquery` unsupported | reproduced inside CASE | `test_in_subquery_inside_case` | "Physical plan does not support logical expression InSubquery". In WHERE it works, also under OR as in the benchmark's `reference_rooms` view (stored view, checked) |
| Column named `values` | gone | repro deleted: `values` on a table and on a view, read by `SELECT *`, by a quoted `d."values"` view, and passed as an op argument (`s["values"]`, as failures.py:1629/1707) | unquoted `values` is a SQL keyword (standard) |
| Ambiguous fields; `push_down_leaf_projections` failure | gone | repro deleted: `SELECT _id, processed.words FROM t WHERE x > 1` over a struct column (the shape from the Oct 21 chat) works | — |
| `array_has` on Utf8 | reproduced | `test_array_has_over_a_list_column_that_is_all_null` | literal rows whose list field is None in every row store a Utf8 column (as the benchmark's `adapters.cloned` can be), and `array_has(a.cloned, v.speaker)` fails at planning: "array_has does not support type Utf8". A list column with values works |
| 1 GB SQL memory pool | could not reproduce in test mode | crates/store/src/sql/engine.rs:225 | the pool is a `FairSpillPool` of the process's budget (`Budget::of_machine()` for `fg sql`, apps/fg/src/lib.rs:336; node or coordinator budget otherwise), so 1 GB means a 1 GB `--memory` budget or a fair share of it |

## L. Schema changes

| Item | Status | Test or file:line | Cause |
|---|---|---|---|
| Table has no columns before its first commit | reproduced | `test_an_op_table_has_its_columns_before_its_first_commit`, `test_an_op_table_defined_but_never_run_has_its_columns` | while the first job runs, a declared `Iterator[Seg]` table says "has no columns: … its row type is not declared" (wrong: it is declared); never run, it is "not found". The E1 fix (be025c8) covers only a finished job with 0 rows |
| Editable schema change fails | gone | repro deleted: literal rows that add a column, drop a column, and `append` with a new column all work | — |
| A removed op class blocks every job | gone | repro deleted: class removed from the module; `p.run(t.d)`, `p.run(t)` and another table's run succeed; `del t["m"]` plus `p.drop("cache:Model")` work | — |
| Removed voice leaves failed rows | gone | repro deleted: voice deleted, rerun leaves only the good row | before the rerun they stay, which is the run rule |

## M. Lost or unchecked releases

| Item | Status | Test or file:line | Cause |
|---|---|---|---|
| Batching fix of v0.4.27 lost | reproduced | existing `tests/test_graph.py::test_rows_of_several_tables_share_one_queue[tm]` fails: 3 batches, one per table, instead of 1 | crates/node/src/execution/stages/misses.rs:378 still keys the queue by op name, call node and schema; 1e5a28f7 is not on main |
| Releases unchecked, tests failing under load | not checked | — | process, outside step 0's tests |

## Where this differs from redesign.md §5 and the inventory

- The inventory's "main is plain v0.4.22" no longer holds: 83444a48, edfb48c3 and 9944f0fa are on main (merge dfdc67fa). Only the batching fix 1e5a28f7 is missing.
- Most of A is gone already. What is left of A is cost (W2's reconcile re-queries), not wrong rows.
- B is not "the key covers too much" in general. Two parts of the key are wrong: package versions come from the client, not the worker env, and module names enter the key through default-argument labels. The calibration and `device` cases are not Fieldgraph key bugs on today's code; the `device` rename comes from the benchmark's `model_name`.
- K: DataFusion is already at 54. `unnest`, `values` and the optimizer failure do not reproduce. Left: `map_concat`, `any_value`, IN-subqueries inside CASE, and `array_has` on an all-NULL literal list column, which is a Fieldgraph typing bug (all-None literal values become Utf8), not a DataFusion gap.
- L: editable schema changes and removed classes work. The open part is narrower: a declared table has no columns while its first job runs, and its error message is wrong.
- `refresh=` taking views is the planned §6.1 addition, not a regression.

## Counts

Groups A, B, I, J, K, L (36 rows):

- reproduced: 15 (B 2, I 6, J 2, K 4, L 1), in 16 tests (L has two)
- gone: 13 (A 5, B 2, K 3, L 3)
- still true by code: 4 (A: W2 reconcile; B: struct field, intended by rule 2; I: "batching queue stopped", `fg.calls` lag)
- could not reproduce in test mode: 4 (I: duplicated `sql:` lines, S3 error, set-based 0 rows (not tried); K: 1 GB pool)

M: the lost batching fix reproduces with an existing test. C–H: 22 still true by code, 3 gone
or partly gone (Lance conflicts partly, tag conflict, commit-log bug 25), 2 unclear (bug 24,
idle worker blocking), 2 rows not checked.
