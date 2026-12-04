# Test plan

This plan lists every test of the from-scratch runtime before any code exists. It follows [plan.md](plan.md) (MVP order, TDD on two levels) and [core-model.md](core-model.md) v4.3 (crates, mechanisms, §4 failure cases). Required behaviour comes from [api/fieldgraph.pyi](api/fieldgraph.pyi), [contract/](contract/README.md), [design.md](design.md), [architecture.md](architecture.md), [invariants.md](invariants.md) and [benchmarks.md](benchmarks.md).

## Rules

- **Hard cap: 40,000 test lines** (Rust, Python and helpers, speed suite included). Per-file budgets below are the plan; a file may grow past its plan when a test needs it, as long as the total stays under the cap and the change is recorded here.
- **Max 400 lines per test file.** Every file below has a budget. No file spans two MVPs. A feature added in a later MVP gets its own product file, and so its own test file (for example `crates/fg-logic/src/tests/chain.rs`).
- **One behaviour, one place, at the lowest level that can show it.**
  - Pure rules go in unit tests: positions, keys, decisions, merges, formats, fencing checks, refusals and validation.
  - Anything a user sees gets one integration test.
  - An integration test never repeats a rule's case table. It checks the observable outcome once.
- **Table-driven.** A rule with several cases is one test function over a list of cases, one line per case. Near-copies are refused in review.
- **No sleeps.** Python tests use `wait_until(cond, deadline)` or `job.wait(timeout)`. Rust tests use `testkit::eventually(deadline, cond)`. Time-based rules (TTL, idle, stall, retention) run on `testkit::FakeClock`, or on a short configured interval whose expiry the test waits on as a condition.
- **Deterministic faults.** Faults are injected by the helpers, never by racing:
  - `FaultStore` fails, blocks or counts object-store requests.
  - The in-memory Link carrier in `fg-link` can hold, cut or delay a stream. This is product code inside `fg-link`'s budget, and the Rust integration tests reach it through `fg-embed`.
  - Cluster fixtures kill or `SIGSTOP` real processes.
- **Modes.**
  - Python integration tests take the fixture `p`. From MVP 1 it runs in `embed` mode: local `fg.project`, one process.
  - From MVP 2, `p` also runs in `cluster` mode: `fg server`, two `fg node`s on loopback TCP+TLS, and a Postgres catalog when `FG_TEST_PG` is set.
  - Running one test in both modes checks one behaviour on two deployments. It is not duplicate coverage.
  - `@embed_only` marks tests that observe this process. `@cluster_only` marks tests that need several processes (node loss, TLS, tokens).
- **Unit test location.** Each crate has one test folder, `src/tests/`, with one test file per product file: `src/<file>.rs` loads `src/tests/<file>.rs` by `#[cfg(test)] #[path = "tests/<file>.rs"] mod tests;`. Inline modules would push 150–400-line product files past the 400-line cap. Pure Python modules have pytest unit tests in `python/tests/`.
- **Golden files.** Golden files (PlanError texts, CLI help, key vectors, frames) live in the crate's `src/tests/testdata/`. They count as test lines only when they are code.
- **GPU tests.** Tests marked `@requires_gpu` skip when no CUDA device is visible. They must pass on a GPU host before MVP 5 is done.
- **No expected failures.** Every behaviour planned here is approved or required by the contract, so no test is `xfail`.

### Runtime targets

| Suite | Command | Target |
| --- | --- | --- |
| Rust unit, all crates | `cargo test --lib` | < 20 s; every test < 1 s |
| Python unit | `pytest python/tests` | < 5 s |
| Rust integration | `cargo test --tests` (in-memory and local stores, Postgres if `FG_TEST_PG`) | < 60 s; every test < 10 s |
| Python integration, embed | `pytest -n 4 tests -m "not cluster_only"` | ≤ 60 s per MVP's files; every test ≤ 10 s (the default `wait_until` deadline) |
| Python integration, cluster | `pytest -n 4 tests --modes cluster` | ≤ 120 s per MVP's files |
| Speed | `pytest benches/speed -m speed` (opt-in, never in the default run) | ≤ 5 min per MVP |

## Shared helpers (685 lines)

One helper per level. Nothing else defines fixtures.

| Helper | Level | Lines | Provides |
| --- | --- | ---: | --- |
| `tests/conftest.py` | Python integration | 396 | `p` fixture over `embed`/`cluster` modes, closing its runtime at teardown; `@requires_gpu`; `Cluster` (start/kill/`SIGSTOP`/restart server and nodes, tokens, Postgres when `FG_TEST_PG`, any store and extra env); local S3 server (moto) with byte counters, request counters by method and a per-request log by kind (G H L P D) with a held latency for sequential round trips; a byte-counting TCP `Relay`; the requests.md parser; `wait_until`; `run_script` (a fresh interpreter in another directory); `fake_cgroup` tree |
| `tests/env_ops.py` | Python integration | 39 | stdlib-only ops for `env=` workers; `gathered` (a call holds until `k` workers called, so a stage starts `k` workers) and `cpus(p)` (`fg.nodes.cpu`) |
| `tests/robust_shapes.py` | Python integration | 370 | every op shape as module source over a row function `g` (`source`, `load`, `build(p, t, n, **opts)`), the `Out`/`Calls` readers, value and callable-form tables and the fresh-interpreter runner of `tests/test_robustness.py` |
| `tests/hygiene_audit.py` | Python integration | 138 | in-session xdist scheduling (slowest test files first) and the shared error-text audit `test_hygiene.py` reads |
| `tests/programs.py` | Python integration | 292 | random programs for the behaviour categories (literal table, 1→1, batch, expand, stream, value, views, joins; an expand always has children) that print as runnable scripts; their plain-Python oracle and SQL readers; `Projects` (a new project per Hypothesis example in the test's mode); `bounded(n)` random-seed settings that print the replay blob, with a shrink time cap; ops that log their pid and hold at a chosen input |
| `crates/fg-testkit` (dev-dependency, depends on `fg-model` only) | Rust unit and integration | 332 | `FaultStore` (an `object_store` wrapper that counts bytes and requests by kind — GET, HEAD, PUT including multipart parts, LIST, DELETE (one per DeleteObjects call of up to 1,000 keys, `Request::keys`), a refused one such as a 404 GET or a failed conditional PUT included — and can fail, report not-found, block or delay by path prefix, deletes included; a blocked request takes the rule that replaces its block, so it can then fail); `FakeClock`; `eventually(deadline, cond)`; temporary store roots; `cases!` table macro; `mvp(n)`, the `FG_MVP` gate of the Python `mvp(n)` mark; `transactions` and `transaction_pages` (the catalog's write transactions and the pages each wrote, from its WAL) |
| `python/tests/conftest.py` | Python unit | 63 | a fake lockfile and a tmp package tree for the code walker; golden key vectors shared with `fg-logic`; autouse `native`: `fieldgraph._native`, or a stand-in with `PlanningError` and `view_reads_itself` when not loaded |
| `benches/speed/_kit.py` | Speed | 191 | 150 ms latency proxy (netem when `CAP_NET_ADMIN`, otherwise a userspace TCP proxy); floor measurement (raw TCP, raw PUT, memcpy, plain-script baseline); RTT counting from elapsed time ÷ 150 ms; result record with assumptions |
| `benches/speed/waits.py` | Speed | 184 | `test_latency.py`'s worker-importable side: its ops (a 1 s-import op, CPU spinners, gated calls that note pid and TMPDIR, an env-package op), a hand-made offline wheel, the `python -c` scripts (big-store build and open, cold first row, a client in `wait()`), `/proc` state and ancestry, and pollers that time a condition |

## MVP 1 — Local core

Scope: local `fg.project`; literal tables, `append`, `update`, `delete`; 1→1 ops; `p.run`, `p.sql`, `p.get`; op keys; cells stored once and the cache key map; coverage; commit rounds; SQLite catalog; worker processes over the shared-memory Link. All of it runs in `fg-embed`.

### MVP 1 · Integration, Python (`tests/`, embed mode) — 1,337 lines, 54 tests

`tests/test_api_surface.py` — **97 lines**
- `public_surface_matches_frozen_stub` — exported names, signatures, defaults and exception classes, and the packaged `__init__.pyi`, all equal `docs/api/fieldgraph.pyi`; an unknown keyword raises `TypeError`.
- `contract_inventory_matches_stub` — the python-api.md index, the system-tables.md columns and the cli.md commands match the stub; every contract Python block compiles; every contract link resolves.

`tests/test_conformance.py` — **106 lines**
- `conformance_example_runs_verbatim` — runs the first Python block of conformance.md, extracted from the file, unchanged.
- `selected_targets_leave_others_uncomputed` — runs the first of two dependent columns; the second reads NULL. Conformance "Selected targets".
- `whole_table_runs_its_dependent_columns` — selecting a table computes both dependent columns. Conformance "Whole table".
- `stored_upstream_is_read_not_run` — after an append, running only the downstream reader reads the unlisted intermediate column as stored. Conformance "Stored upstream".
- `changed_upstream_code_refused_before_execution` — a redefined unlisted producer makes the downstream submit fail, and no call starts. Conformance "Changed upstream code".
- `literal_noop_keeps_version` — redefining identical literal rows leaves `fg.versions` unchanged. Conformance "Literal no-op".
- `missing_edit_target_fails_without_version` — `update` and `delete` of an absent id raise `KeyError`, and the version is unchanged. Conformance "Missing edit target".
- `stored_recipe_runs_in_a_new_process` — a script in another directory runs a stored column without defining its function. Conformance "Stored recipes".

`tests/test_project.py` — **86 lines**
- `local_project_uses_default_store_and_cache_dirs` — the store is `~/.fieldgraph/<name>` and the cache is `$XDG_CACHE_HOME/fieldgraph/<name>`; the registry is written unless `FG_NO_REGISTRY=1`.
- `store_root_holds_one_project` — the root carries `_fieldgraph.json` with the layout version; opening another project there fails, naming the owner.
- `one_definition_in_two_projects_is_no_clash` — one op name and one table name in two projects stay independent.
- `a_process_that_dialed_the_host_takes_over_when_it_exits` — a second process appends through the first opener; once the first exits, its next append and query reopen the store, and it hosts it (contracts §8 #29).
- `a_long_tmpdir_still_hosts_and_runs_workers` — with a 150-character `TMPDIR` a script hosts its store and runs an op: node and worker sockets live in a short directory whatever `TMPDIR`'s length.

`tests/test_tables.py` — **342 lines**
- `literal_sync_follows_the_supplied_rows` — reordered rows come back in the new order; rows switched back are the table again; each change is one version.
- `edits_are_immediate_versions_outside_jobs` — `append`, `update` and `delete` return `None`; `fg.versions.job` and `_job` are NULL; an empty append makes no version.
- `duplicate_literal_ids_fail_with_evidence` — duplicate editable ids fail at definition and name both rows. Conformance "Duplicate identity", editable half.
- `append_of_a_stored_id_fails_naming_it` — appending an `_id` the table holds fails naming it, with no version.
- `reserved_names_in_rows_are_refused` — `_id`, `_pos` and `__fg_*` keys in literal, appended and updated rows fail as reserved; nothing is written.
- `literal_sync_follows_the_supplied_columns` — a redefinition without a column drops it, with a new one adds it; an append without a column reads null there; `[]` empties the table.
- `select_star_is_id_and_user_columns` — `SELECT *` gives `_id` and user columns; `_pos` is `list<int64>`; other system columns must be selected by name.
- `values_round_trip_through_storage` — table of cases: scalars, None, datetimes, bytes, lists, dicts as maps, nested dataclasses, numpy arrays, torch tensors and pyarrow scalars each come back as they went in.
- `declared_schema_holds_for_empty_and_null_outputs` — annotations declare the columns of an op output with no rows and of fields that are None in every row.
- `ints_widen_to_floats_in_literals_and_op_outputs` — at 1 and 1,024 rows per call: ints mixed with floats or numpy scalars read as floats, in literals, list items and an op's outputs (widening rules).
- `a_column_widens_across_jobs_and_appends` — an op column written int, float, int by three jobs reads as floats; a float appended to a stored int column widens it.
- `type_conflict_fails_naming_both_sides` — a string meeting an int column fails the commit and names both values.
- `edits_need_an_editable_table_and_keep_ids` — `append`, `update` and `delete` on a stored view fail as not editable; an `update` that changes `id` is refused; `[]` after a non-empty literal empties the table.
- `column_rename_and_delete` — `t.rename` keeps cached values; `del t["c"]` removes the recipe, and its values stay until GC; an editable input column can be dropped.
- `an_input_rename_recomputes_its_readers_and_theirs` — after x and z swap by renames, `o` (reads x) and `q` (reads o) recompute from the new x.
- `project_rename_and_drop` — `p.rename` returns a handle under the new name; `p.drop` removes the table from `fg.tables`; the next definition starts clean; the old version stays readable `FOR VERSION AS OF`.
- `stored_tables_open_without_fieldgraph` — plain `lance.dataset` opens every dataset under `tables/<stable id>/`; the one holding `t`'s columns reads the same rows as SQL, and its Lance versions are versions of `t` in `fg.versions`.
- `disk_cache_setting_persists_and_serves_reads` — `disk_cache=True` survives reopening; a second job reads the outputs from node disk with no store GET; without it, outputs leave the node once uploaded.
- `a_redefinition_before_a_resync_is_the_one_that_runs` — a column redefined on a table handle, then the table re-synced from literal rows before any run: the run computes the new definition (the re-sync keeps the handle and its local columns), as a fresh store would.

`tests/test_ops.py` — **362 lines**
- `row_op_fills_its_column_in_table_order` — a 1→1 op over 1,000 rows gives one value per row in `_pos` order.
- `class_op_loads_once_per_process_with_resolved_init` — `__init__` runs once per worker process, with `init` values resolved there.
- `async_op_keeps_concurrency_calls_in_flight` — `concurrency=4` keeps exactly four calls in flight per process.
- `a_sync_op_runs_one_call_at_a_time_in_a_process` — the node keeps a second call open per worker (K2), and a sync op's calls still never overlap in one process.
- `container_and_keyword_arguments_bind_per_row` — Columns inside lists, dicts and `**kwargs` resolve per row, like direct arguments (api-consistency §3); a plain `Table` or `.of(dict)` row argument is refused.
- `unnamed_prerequisite_computes_inside_its_consumer` — an unnamed column computes only because a named one reads it, and is not stored.
- `worker_processes_are_reused_and_idle_ones_exit` — the next job reuses the processes, and they exit after the idle interval. The first job's calls hold until each slot runs one (`env_ops.gathered`): a slot starts its worker only when the others are busy, so the processes a job starts follow its peak of calls.
- `unix_socket_link_when_shared_memory_is_off` — with memfd disabled, the same job runs over a plain unix socket.
- `tensors_flow_between_ops_and_out_to_sql` — numpy and CPU torch outputs reach the next op as read-only views of the shared arena, with no copy counted, and read back through SQL.
- `seeded_draws_repeat_and_ignore_other_ops` — a 1→1 op drawing from `random`, `numpy.random` and `torch` draws the same numbers after `drop cache:<op>` and a rerun, different numbers per row, and the same numbers when another op draws first or runs in the same worker.
- `closures_and_lambdas_ship_to_workers` — a closure a module-level name holds runs by name; a closure and an inline lambda with no such name run pickled; a closure over a lock fails at `fg.op` naming `lock`; a `__main__` script's dataclass output reads back in the script (contracts §8 #28), and its unguarded top level that no op reads (a lookup only `__main__` passes, like `sys.argv[1]`) never runs in a worker.
- `a_script_ships_only_what_its_ops_reach` — table over five `__main__` scripts with no guard: a def under `if True:`, an op reading a global set from `sys.argv[1]`, a top-level `p.run` beside a helper naming `job`, a recursive `functools.cache` helper (shipped by value, re-wrapped in the worker), and an op reading a logger and an Enum member (keyed by their pickles); each runs with the values the client had, and no worker runs the script (contracts §8 #12).
- `a_script_global_an_op_reads_keys_it_by_value` — the same script run with argv `1`, `2`, `1` gives `[1, 2]`, `[2, 3]`, `[1, 2]`, and after each it rebinds the global (`STEP += 10`, as a notebook cell does) and runs again in the same process, recomputing (`[11, 12]`, `[12, 13]`): a `__main__` global keys the op by its current value, not its source text.
- `a_script_value_an_op_reaches_that_cannot_ship_fails_before_submit` — an op reading a module-level `threading.Lock()` fails its definition (`t[c] = …`, whose key pickles the lock) with `TypeError` naming `LOCK`; no job is submitted.
- `idle_blas_threads_sleep_at_once_in_client_and_workers` — importing fieldgraph sets `OPENBLAS_THREAD_TIMEOUT=4` unless set, and an op sees it in its worker: idle OpenBLAS threads sleep instead of spinning ~0.3 CPU-s per process.

`tests/test_cache.py` — **236 lines**
- `rerun_executes_nothing_and_stores_no_copy` — the second run calls no user code, and the store's byte count does not grow.
- `code_change_recomputes_only_dependents` — changing one op recomputes it and its readers, not its siblings.
- `edited_row_recomputes_alone` — updating one row recomputes that row's cells only; a column whose arguments did not change is not recomputed.
- `appended_rows_compute_alone` — after an append, the rerun computes only the new rows.
- `sql_and_get_share_recipe_visibility` — after a function change, SQL and `p.get` show the same values before and after the rerun (api-consistency §1).
- `uncomputed_recipe_reads_null` — a recipe no job has computed reads NULL, never another recipe's value.
- `drop_cache_makes_the_next_reader_compute` — after `p.drop("cache:<op>")`, the rerun calls the op again.
- `same_code_and_lock_give_one_key_across_clients` — two clients with different unrelated packages produce equal `fg.ops.op_key` and hit each other's cells.
- `rebinding_a_column_to_other_arguments_recomputes_it` — `t["a"] = f(t.x)`, run, then `f(t.y)`, run: the column reads the new argument (contracts §8 #27).
- `test_cells_committed_over_several_rounds_cover_their_fragment` — ten tables whose cells commit over several 200 ms rounds; a rerun asks no worker (an unplaceable one is refused only for rows to compute).
- `a_slow_row_and_the_rows_it_hands_off_each_run_once` — 40 rows, one sleeping 0.6 s: every row's code runs once, the rows behind the slow one included, and every row has its value.
- `a_rerun_counts_covered_rows_and_hits_as_cached` — after 100 rows ran and one row with a seen value was appended, the rerun's `Job.progress` is 101 rows in, 101 cached, 0 pending; the hit's `fg.calls` record (status `cached`) has `rows_cached` 1.
- `a_1_to_n_op_reads_its_input_column_s_hits_when_the_table_has_two_fresh_fragments` — after a rewrite and an update leave `t` two uncomputed fragments, a 1→N op over a stored column gets that column's cache hits (`a0`, `a1`) as values, never null: the job succeeds and `kids` holds every child.

`tests/test_jobs.py` — **186 lines**
- `wait_status_and_attach` — `wait` returns the same Job; a timeout returns a running job and raises nothing; `p.job(id)` attaches; an unknown id raises `KeyError`.
- `jobs_record_code_inputs_and_targets` — `fg.jobs` holds the bundle hash, `git_commit`, `git_dirty_hash` (an untracked file counts), targets, and inputs from unlisted nodes.
- `planning_error_raises_before_any_job` — a refused plan raises a `ValueError` subclass with the golden text, and no job row exists.
- `recipe_conflict_between_running_jobs` — two running jobs that define one column differently raise `RecipeConflict`.
- `jobs_of_a_killed_local_client_end_failed` — killing the embedding process mid-job, then reopening, shows the job `failed`.
- `bundle_is_uploaded_once_and_resent_when_missing` — an unchanged project uploads no bundle; after `BundleMissing` the client uploads once more and the run succeeds.
- `oversized_project_directory_fails_naming_it` — a run from a directory over the bundle limit fails before submit and names the directory.

`tests/test_sql.py` — **223 lines**
- `result_reopens_its_query_on_each_consumption` — iteration yields `RecordBatch`; a second consumption sees newer data; `to_arrow`, `to_pandas` and `to_pylist` agree.
- `params_bind_positionally_and_by_name` — sequence and mapping params bind; dates become strings through JSON; a string params argument is rejected; a 64-bit integer stays exact, and an integer beyond 64 bits or NaN is refused; `*` over a subquery joined to a table shows no system column; mixed-case names match as written.
- `sql_is_read_only_and_starts_no_computation` — a non-query statement fails read-only; querying an uncomputed column starts no call.
- `version_as_of_number_and_job` — `FOR VERSION AS OF 3` and `'job-…'` read the past, an edited op's column at the earlier job included (its cells under the recipe then); a version that never was raises `KeyError`; a running job's version is an error.
- `system_tables_expose_frozen_columns` — table-driven over all 12 `fg.*` tables: every pyi column plus `_id` and `_pos` with the contract types.
- `fg_ops_and_recipes_record_definitions` — `reaches`, `code_hash`, `doc`, `current` and `defined_in_job` are filled; `fg.recipes` names the op key and the job that defined it.
- `get_reads_columns_in_pos_order` — `p.get(column)` decodes in `_pos` order; an unnamed expression or a field of a column (`t.x.foo`) is rejected naming it; a non-reference, non-string argument raises `TypeError`.
- `fg_versions_and_information_schema` — each edit and job version is listed with its job and row count; `information_schema.tables` lists user tables.
- `fg_tables_rows_ops_and_names_are_the_current_definitions` — `fg.tables.rows` is the head's live rows (a view's too) across two runs, `op` names the 1→N op filling a table, `columns[].op` the column's op, and no `_<hash>` table is listed.
- `a_column_whose_rows_all_failed_has_its_declared_type` — `-> int` with every row failing reads as int64, and `SUM` over it is NULL.
- `fg_ops_reaches_lists_the_op_itself_first` — `reaches[1]` is the op's own function, before the builtins it calls.

### MVP 1 · Integration, Rust (`crates/*/tests/`) — 615 lines, 13 tests

`crates/fg-store/tests/lance_files.rs` — **172 lines** (risk 1; written first)
- `assigned_fragment_ids_survive_commit` — Lance keeps the fragment ids fieldgraph assigns (`with_max_retries(0)`).
- `ids_commit_out_of_numeric_order` — fragment 9 commits before fragment 5, and both read back in `_pos` order.
- `tail_run_reads_by_range` — a key-map run in a Lance global buffer is read by a byte range without opening the data.
- `round_is_invisible_until_every_put_lands` — with one manifest PUT failing in `FaultStore`, the catalog head and SQL stay at the old version.

`crates/fg-store/tests/edits.rs` — **279 lines**
- `update_reinserts_carried_cells_in_one_version` — the re-insert writes the carried cells as one run on the new fragment, in the same version as the delete. (Which cells are carried is `edit_rules`.)
- `literal_sync_reinserts_the_suffix_in_one_version` — a change at row k deletes and re-inserts rows k.., with cell carry-over, as one version.
- `a_renamed_field_reads_the_same_files` — a renamed field reads the same data files under its new name; a dropped field is gone and the others stay.
- `a_change_voids_rows_it_writes_itself` — deletes of rows a change writes itself (a view's or refresh's voids within one part) land, on a table's first commit and on a later one.
- `an_all_null_column_takes_its_first_type` — `retype` gives a column stored as `Null` its first real type (metadata only, old rows read as null); a column with values is refused.
- `fragments_of_other_columns_widen_the_table` — fragments of one commit or of later ones may hold other columns, in any order (a writer yielding records of several types): the table gains them, and rows of a fragment without a column read it as null.
- `a_column_widens_with_its_rows_and_cells_in_one_version` — an int column widened to float: every fragment rewritten with the values cast, cells carried and deletes kept, in one version; a later float fragment and a filter on the column read it.
- `an_empty_first_fragment_keeps_its_schema` — a table whose first commit is a fragment of no rows reads its columns.
- `a_manifest_put_retries_through_an_outage` — a manifest PUT the store answers "unavailable" is retried until the outage ends (at most `stage::OUTAGE`, then the round fails for good); a denied PUT fails at once.

`crates/fg-embed/tests/commit.rs` — **400 lines**
- `a_stale_writers_int_part_commits_as_float_after_another_writer_widens` — writer a's int part is held while writer b's floats commit; the round refuses a's part with the stored type, a casts it up and sends it again, and both commit as floats.
- `multi_table_round_commits_together` — parts for three tables pending in one round commit in one catalog transaction (one `committed` time); a reader sees all three heads or none; `FaultStore` sees the coordinator write manifests and deletion files only, never read table or blob bytes.
- `stale_inflight_cell_after_update_is_never_visible` (§4 #4) — a cell computed for the old row lands on the deleted address and never shows in SQL or `p.get`; the run selects only the column `t.y`, so the edit is not live (execution.md:17) and b stays empty.
- `a_follow_join_over_a_column_takes_appended_rows` — under `follow=True`, a join view over a computed column takes rows appended to both sides: live rows (a column's tee, an uncommitted append with a null `_rowaddr`) join the state by column name.
- `a_follow_view_over_a_column_drops_a_deleted_row` — under `follow=True`, a view reading a column's edge drops a row deleted from the table: the follow watch sends it the deleted rows as −1 rows, and the edge's voids are not passed to it; an update then leaves one row with the new value.
- `a_follow_view_over_fg_calls_started_before_any_call_takes_them` — a `follow=True` view over `fg.calls`, started before any call, takes the calls a later job makes: the system dataset gets a head (created on first use), the follow lease reads it live, and `id` equals `_id`.
- `a_follow_column_over_an_endless_source_computes_each_tick` — under `follow=True`, a column over an endless source in the same lease computes each tick once, and the source's rows commit while its call runs.
- `a_follow_group_by_over_an_endless_source_counts_its_ticks` — a follow group-by view over an endless source counts its ticks as they commit.
- `a_1_to_n_op_over_a_column_of_rows_made_in_the_same_job_runs` — `w = two(v.y)` where `v = two(t.x)` and `v.y` are made by one lease of the same job: w reads every v row with its y, once (the lease's Cell relays the rows its Expand makes; its committed read of v ends nothing early); after an append, a rerun calls only the new row and its children: the coverage of a's branch, recorded at the last version of v the job wrote, holds.
- `hit_reads_its_value_from_another_tables_file` — a key-map entry written for table A serves a hit for equal rows of table B, reading A's file by path.
- `late_round_orders_by_position` (§4 #38) — a part committed one round late appears at its `_pos`, not after rows committed earlier.

`crates/fg-link/tests/carriers.rs` — **110 lines**
- `streams_behave_alike_on_every_carrier` — table over in-memory, unix+memfd and plain unix: in order, exactly once, credit-bounded, close and error propagate.
- `memfd_ref_crosses_processes_without_copy` — a child process maps the arena `Ref` and reads the batch, with zero copies counted.

`crates/fg-embed/tests/hosting.rs` — **96 lines** (two `Embed`s in one process contend for the host lock as two processes do)
- `one_host_per_store_by_any_path_and_a_dialer_takes_over` — a symlink to the store dials the first opener; when the host goes, the dialer's next request reopens the store and it hosts it.
- `the_project_registry_keeps_every_concurrent_opener` — 16 concurrent `Config::project` calls leave 16 registry lines (`projects.lock`).
- `a_host_that_exits_hands_over_between_requests` — a host dropped outside the runtime while a dialer appends 200 rows lets each request finish; no append fails and all rows are stored.

`crates/fg-embed/tests/lifecycle.rs` — **100 lines** (one test: the process is its to inspect)
- `dropping_the_last_handle_frees_what_the_project_held` — after a job ran, dropping the last `Embed` outside the runtime (as Python does) leaves no child process, no descriptor (memfd arena, catalog, socket) and no temp entry that was not there before; `close_all` (Python `atexit`) does the same for workers and temp entries of a live handle.

`crates/fg-embed/tests/foreign_worker.rs` — **76 lines**
- `a_non_python_worker_serves_calls` — a worker written in Rust inside the test, speaking only Link messages and Arrow batches, serves a 1→1 op registered under a test language tag: it receives the call key, seed and arguments, returns results, and its error (type, message, traceback text) lands in `fg.errors`.

### MVP 1 · Unit, Python (`python/tests/`) — 480 lines, 16 tests

`python/tests/test_walker.py` — **224 lines**
- `op_key_walker_rules` — table: formatting and comments keep the key; renaming a local keeps it, renaming a parameter changes it; unreached code keeps it; shared helpers are read once; callable constants hash by type and state; partials hash by code and arguments; path arguments hash by content; module, class and environment state stay out; stdlib and builtins are named; typing aliases and callable objects are followed.
- `dynamic_access_warns` — `eval`, `getattr` with a computed name, and `importlib` warn; a method named `eval` does not.
- `packages_enter_the_key_from_the_worker_lock` — the lockfile version enters the key and the client venv does not; a moved package keeps its key; a git package enters with its commit; two functions of one package get distinct keys.
- `placement_options_stay_out_of_the_key` — an explicit `name=` enters the key (two named ops of one function are two calls); worker cpu, memory, count and hosts, `Batch`, `concurrency`, `store`, `disk_cache`, `index`, `doc` and `idle` keep the key; `init`, params and secret names change it.
- `reaches_lists_each_followed_name` — `fg.ops.reaches` holds `name=hash` for each followed qualified name, the op itself first.
- `op_keys_see_late_names_augmented_constants_lambdas_reloads_and_package_callables` — a helper or constant defined below `@fg.op`, `X += 1`, two lambdas on one line, a reloaded module and a callable without `__dict__` each change the key.

`python/tests/test_codec.py` — **200 lines**
- `dicts_are_records_over_their_keys_unless_a_map_is_declared` — a dict is a struct over the union of its column's keys (each widened, a missing key null) at any batch size; a `dict[K, V]` return or dataclass field annotation makes it a map (contracts §8.33).
- `codec_round_trip_table` — per Python type: the Arrow type and the decoded value; dataclass → struct; dict → struct over its keys (non-string keys → map); `Path` → blob ref; numpy and torch through buffers without pickle (a 1-D one as `list<T>`, which SQL reads as a list).
- `cell_key_ignores_encoding_path_and_layout` — the uniform and general encoders, contiguous and strided arrays, and CPU and GPU tensors give one cell key (the GPU case skips without CUDA, as `@requires_gpu`).
- `value_keys_match_golden_vectors_shared_with_rust` — `codec.value_keys` over each golden argument column, in every encoding and chunking and sliced, equals fg-logic's vectors.
- `unsupported_values_fail_naming_their_type` — an unsupported object fails encoding and names its type and field.

`python/tests/test_bind.py` — **316 lines**
- `shape_follows_callable_and_bindings` — table of the 4×2 shape grid in definitions.md (row, expand, reduce, stream, row_stream, expand_stream, value, source).
- `op_option_validation` — table: `init` on a function, `batch` with yield or a stream, `by` without a stream, `key` on a non-generator, `stream` as a string or an unknown name, `concurrency>1` when sync, `retries<1`, `timeout<=0`, unknown or unannotated `resume`.
- `reference_rules` — `t.x` and `t["x"]`; field paths; a dunder name raises `AttributeError`; `bool` raises for Column and Value and is True for Table; setting an attribute raises; `__setitem__` rejects field projections, other tables, `_` names and naming one expression twice.
- `binding_rules` — row inputs from two tables are rejected; `*args` is unsupported; nested Table or Value is rejected with the offending argument named; an unhashable constant fails at the call.
- `entry_point_validation` — table over project, op `name` (`None` defaults to `__qualname__`, `""` fails), table, view, run, worker, Batch, secret and actor-idle arguments: each documented check raises its documented exception.
- `a_partial_op_is_named_by_its_function_and_ships` — `fg.op(functools.partial(f, k=…))` is named `f`; held or inline, its entry loads back with its bound arguments (pickled).
- `a_feedback_loop_defined_twice_builds_one_graph` — defining a loop's two writers again in one session (`p.table("o")` already has its writer) builds one graph with each writer once, not an endless recursion.
- `a_loop_listed_by_any_member_includes_every_writer` — `p.table("samples")`, a trainer reading it, then samples' writer: listing the trainer's table reaches samples' writer (the declared table stays one object).
- `a_view_read_by_an_op_enters_the_graph_with_its_sql` — an unrun `p.view` read by an op enters the graph IR as a View node, so the reader's job defines it.
- `a_value_argument_brings_its_value_into_the_graph` — a per-row op taking `Value` `total` puts the Value node in the graph IR, so a consumer in the same job waits for it.
- `a_kept_query_result_does_not_keep_its_project_open` — a `p.sql(...)` Result kept after `del p` lets the project close (its runtime and workers go).

`python/tests/test_worker_loop.py` — **257 lines**
- `sync_calls_each_get_a_thread_so_none_waits_for_a_blocked_one` — 40 sync calls blocked at once all run: a `by=` process holds up to 64 open bucket calls.
- `one_call_stream_per_op_shape` — the worker loop serves row, expand and stream calls over one stream type each.
- `exceptions_cross_with_type_message_and_traceback` — a raised exception is serialized with its type, message and traceback; an unpicklable one falls back to text; stdin is `/dev/null`; fd capture marks of concurrent calls may arrive in any order.
- `worker_seeds_generators_from_the_call_seed` — table: `random`, the legacy `numpy.random` global (seed mod 2³²) and `torch` are seeded only once imported; a module imported later is seeded at import; a `Batch` call takes its first row's seed.
- `a_call_over_rows_seeds_each_row_and_fails_rows_alone` — a function's call over several rows seeds each row from `__fg_seed`; a row that raises gets a null value and its error in `__fg_error`, its siblings keep theirs.
- `test_a_row_running_long_sends_the_rows_before_it_first` — a call of several rows sends the rows it finished every 25 ms while a row still runs, in order, then the rest.
- `test_random_and_numpy_are_seeded_only_once_a_row_draws` — `seed_all` seeds `random` and numpy's legacy global at their first use (a row that draws nothing pays nothing, though numpy is always imported), with the same draws and state as when seeded at once, also through `np.random.mtrand._rand`.
- `test_a_call_of_parents_sends_their_yields_together` — a call of several parents sends their yields in one `Yield`, each tagged with its parent (`__fg_row`); a parent yielding nothing ends when a later one yields.
- `test_a_call_of_constants_only_returns_its_value` — a call whose arguments are all constants (a value reading no table) replies `Return` with its value, not a per-row cell.

### MVP 1 · Unit, Rust — 2,750 lines, 86 tests

`crates/fg-model/src/tests/ids.rs` — **97 lines**
- `id_formats_round_trip` — job, generation and file ids (`f<id>`, `c<id>`) encode, parse and order.
- `key_layout_is_bit_stable` — the width, domain tags and encoding of op and cell keys match golden vectors, also for a part past `derive`'s packing buffer.
- `pos_rows_order_lexicographically` — `_pos` lists round-trip through Arrow `list<int64>`, and their `arrow-row` sort keys compare like the lists, across lengths, with negative and `−∞` prefixes.
- `pos_ranges_contain_and_split` — table: prefix `P++*`, tail `P++[n..)`, `[block, >k]` and rank prefixes contain exactly the expected positions.

`crates/fg-model/src/tests/formats.rs` — **100 lines**
- `cell_run_round_trip` — sorted offsets, stored as ranges in the schema metadata, plus cell keys, values (with their field's codec tag, `value_meta`), a failed column and a `(column, op_key)` tag survive the Arrow batch and back; the metadata JSON matches golden.
- `dense_run_stores_no_offsets` — a full-column run costs one range.
- `page_and_footer_round_trip` — 16 KiB pages, fence keys, a blocked Bloom filter and the fixed-width payload of each of the five uses.
- `bloom_has_no_false_negatives` — 100k random keys are all found.

`crates/fg-model/src/tests/record.rs` — **74 lines**
- `schema_files_declare_the_same_tables` — the SQLite and Postgres schema files declare the same tables, columns and keys.
- `catalog_rows_round_trip` — every catalog record reads back from its SQLite table through its `sqlx` derive, with ids and keys bound in their text forms; an unknown state or a negative version fails; two tables cannot hold the same file id. (System-table columns are checked once, by `system_tables_expose_frozen_columns`.)

`crates/fg-model/src/tests/lib.rs` — **21 lines**
- `user_text_keeps_the_cause_and_drops_internals` — DataFusion "Valid fields are" lists lose `__fg_*` and `_pos` (quoted names kept), source paths and Rust error kinds go, a name the user gave stays; `Error::failure` carries the user text (errors.md).

`crates/fg-model/src/tests/wire.rs` — **42 lines**
- `frames_and_messages_round_trip` — every FGP frame, Link message (worker calls with language tag and seed, `DeviceRef` and release), `Rpc` variant and reply, and `Rows`, `Void` and `Mark` round-trip.

`crates/fg-model/src/tests/config.rs` — **31 lines**
- `backoff_schedule` — starts at 100 ms, caps, stops at the deadline, and accounts elapsed attempt time.
- `config_from_env` — `FG_COMMIT_INTERVAL_MS` (10 s, 200 ms in test mode), `FG_RETENTION` (seconds or s/m/h/d, 0 allowed) and `FG_DISK_CACHE` parse; bad values fail and name the variable.

`crates/fg-logic/src/tests/ir.rs` — **165 lines**
- `selection_expands_unstored_and_stops_at_stored` — table: column, table and value targets; unstored prerequisites are included; unlisted stored producers are read, not run; an expansion reads the columns of its `over` table; inside a listed member's `fg.graph` group the stored steps run; a view runs the never stored writers of the tables it reads (a column of `Table.of(T)`).
- `ir_is_canonical` — one graph built in two orders gives the same IR bytes; call sites carry their bound parameters and constants digest, and equal the golden `ir.json` that `python/tests` also checks; a lease IR decodes back to itself.
- `a_value_over_one_column_depends_on_that_column_only` — a value streaming `t.y` depends on t.y, not t.z (no loop with a column of t taking it); one streaming the whole of t on both; a value its consumer takes runs with it.

`crates/fg-logic/src/tests/keys.rs` — **128 lines**
- `keys_match_golden_vectors_shared_with_python` — `op_key` over the walked code and lock, and `cell_key` over call-site constants and argument hashes, equal the vectors `python/tests` also checks.
- `seed_derivation_matches_golden_vectors` — `seed(key)` is the first 8 bytes of `BLAKE3("fg-seed" ‖ key)`; a row call uses its cell key, a chain its call key and then each closed link's key, and every `count=N` rank the group's seed.
- `value_keys_ignore_encoding_layout_and_chunking` — each golden argument column, as IPC streams in several encodings (string, large and view types, dictionaries, list layouts) and chunkings, and sliced past its first row, keys to the vector `python/tests` also checks; nested lists, structs and maps are keyed, map entries in any order.
- `recipe_keys_cover_the_argument_binding` — another column, swapped arguments or a field path is another recipe; no binding keeps the golden key.
- `a_long_column_keys_in_parallel_parts_as_row_by_row` — `value_keys` over 5,000 rows (parts of 1,024 hashed in parallel) gives each row the key it gets alone, across part ends.

`crates/fg-logic/src/tests/refuse.rs` — **151 lines**
- `core_refusal_rules` — table: changed upstream code, a producer with no recorded code, a missing computed input, an unread listed editable table (an expansion over it reads it), two ops with one name, a diamond through an unlisted step, a column waiting on a value that reads its own table whole (one over an input column of it is allowed), an unnamed expansion named by its op.
- `plan_error_texts_are_golden` — every `PlanError` text equals `testdata/plan_errors.txt`; later MVPs add lines only.

`crates/fg-logic/src/tests/order.rs` — **190 lines**
- `pos_rules_by_writer_kind` (§4 #1, #2) — table per §2 writer kind (1→1, 1→N, arm, copy, `by=`, `[block, i]`): positions never collide and never invert input order.
- `positions_ignore_read_timing_and_batches` (§4 #3) — shuffled arrivals and batch boundaries give identical positions.
- `writer_voids_are_rank_prefixes` (§4 #39) — dropping or redefining a writer voids exactly the prefix `[rank]`.
- `k_way_merge_orders_by_pos` — table of producer interleavings: the output is always in `_pos` order.
- `advanced_marks_release_idle_producers` (§4 #12) — a lease that emits nothing but sends `Advanced` never stalls the reader; the live order equals the stored order.
- `reorder_buffer_spills_and_returns_in_order` — rows ahead past the budget spill and come back in order.
- `overlay_newest_run_per_offset` (§4 #42) — up to 8 runs per fragment: the newest per offset wins, under the key set and the recipe mask.

`crates/fg-logic/src/tests/commit.rs` — **270 lines**
- `closure_takes_longest_satisfied_prefix` — table: a stream is cut at its first part with an unsatisfied dep, repeated to a fixed point.
- `closure_keeps_cycles` — the parts of a loop that depend on each other commit together.
- `d_hop_chain_commits_in_one_round` (§4 #36) — a D-hop chain of live deps commits in one round.
- `readdressable_dep_is_met_by_any_gen_of_the_region` — a dep on a cell run or `P++[i]` is met by a relet's recompute.
- `id_merge_join_outcomes` (§4 #11) — table: a duplicate within a part is removed by emit dedupe; a same-job duplicate across parts fails the job with both positions; a cross-job id becomes an upsert delete; a type conflict fails; `Null` widens, also inside a list or struct (a list of only `[]`).
- `emit_dedupe_and_commit_share_one_compare` — the node and the coordinator get equal results over the same sorted hashes.
- `probe_searches_run_pages` — fence keys pick the page; a Bloom miss skips the run; the newest run wins.
- `probe_and_merge_match_btreemap_fuzz` — random inserts, merges and probes agree with a `BTreeMap` (risk 5).
- `per_row_decisions` — table: a fragment covered under the key set gives `Covered`; a key in the map gives `Hit`; otherwise `New`; a failed row is never a hit; coverage needs equal files read.

`crates/fg-link/src/tests/stream.rs` — **138 lines**
- `credit_bounds_bytes_in_flight` — 64 MiB per stream and 256 MiB per link are never exceeded.
- `a_message_received_owed_holds_its_credit_until_dropped` — `recv_owed` keeps the message's credit spent until its `Owed` drops; then the sender gets it back.
- `a_worker_call_and_a_live_edge_hold_less_credit_and_a_bigger_message_goes_alone` — a `call/` stream holds 4 MiB and an `edge/` stream 8 MiB (`credit_of`); a message past the credit takes all of it, the next waits until it is read, then the credit comes back whole.
- `seq_makes_resends_exactly_once_in_order` — duplicated and reordered frames are delivered once, in order.
- `close_and_error_reach_the_peer` — a closed or failed stream ends the peer's reader with the reason.
- `failing_a_stream_ends_a_send_waiting_on_a_silent_peer` — `fail` returns at once and ends a send held by a fault or starved of credit.

`crates/fg-link/src/tests/carrier_unix.rs` — **66 lines**
- `memfd_arena_refs_release_and_backpressure` — refs free on drop; a full arena blocks the writer until a release.
- `memfd_arena_reuses_its_lowest_free_pages` — with two messages live, every put lands in the first two messages' pages, so the pages a link touches stay near its live bytes, not the bytes passed through.
- `memfd_batch_send_copies_nothing` — a batch is encoded straight into the arena: `copied_bytes` stays 0.
- `sockets_go_to_a_short_private_dir_whatever_the_temp_dir` — a short temp dir holds the sockets; a long one gives way to `/tmp/fg-<uid>`, mode 0700, so socket paths fit `SUN_LEN`.

`crates/fg-store/src/tests/objstore.rs` — **168 lines**
- `put_or_multipart_by_size` — ≤ 32 MiB is one PUT; larger is 16 MiB parts; the window floor is 128 MiB.
- `transient_errors_retry_on_the_backoff_schedule` — `FaultStore` 503s are retried until the deadline, then surface.
- `lru_plain_files_within_budget` — never above `FG_DISK_CACHE`; evicts least recent; survives a restart as plain files.
- `sink_streams_parts_past_the_window` — a streaming upload larger than the window sends its parts while writing, within a deadline.
- `a_table_version_opens_with_one_get_once_or_none_when_carried` — a node opens a lease's version by one GET of its manifest, no HEAD, never again; with the manifest file the lease carries, by none.
- `a_node_holds_only_the_manifests_its_leases_and_newest_notices_read` — after notices, a node keeps the decoded manifests of the versions a live lease pins and of the two newest notified; an older one is read again, and an ended lease pins nothing.

`crates/fg-store/src/tests/local.rs` — **80 lines**
- `kept_uploads_are_read_from_disk` — a `disk_cache=` table's uploads, one PUT or multipart, are read back from disk after the remote copy is gone (get, ranges, head); another table's are not; a delete drops the disk copy.
- `unkept_tables_and_aborted_uploads_leave_nothing_on_disk` — an upload after `keep_local(t, false)` and an aborted multipart upload leave no file.
- `held_files_count_against_the_budget_and_survive_a_reopen` — whole files evict least recent within `FG_DISK_CACHE`, one above it is not held, a reopened cache serves them and drops an upload cut short.

`crates/fg-store/src/tests/tables.rs` — **384 lines**
- `a_round_staged_on_the_previous_rounds_bases_lands_first_and_records_after_it` — round 2 stages on round 1's bases and lands first; the heads still move in round order, and round 2's version holds round 1's rows.
- `scan_in_pos_order_across_fragments` — out-of-order fragment ids scan in `_pos` order.
- `version_diff_deletes_carry_address_and_position` (§4 #24) — a diff yields each deleted row's `(fragment, offset)` and its `_pos`.
- `version_diff_names_columns_whose_values_moved_in_a_kept_fragment` — in-place renames that keep a fragment's id list each column whose field or data file changed, never the untouched ones.
- `a_name_recreated_after_drop_keeps_its_earlier_versions` — a table created under a dropped name continues the name's versions, and `table_at` finds the table holding each one (`FOR VERSION AS OF`).
- `a_computed_column_takes_its_ops_declared_type_before_any_cell` — a recipe whose op declares `returns` reads as that type while no cell of it is stored.
- `a_fragment_with_every_row_deleted_leaves_the_live_files` — a fragment Lance removes (every row deleted) is retired in the catalog, so readers never ask for it; so is one a round writes and wholly deletes (a view row replaced at once), which the `_id` check would otherwise still find.
- `an_all_null_column_reads_null_beside_a_typed_one_in_one_round` — a table's first round with an all-null (`Null`) column and a typed one, in either order, takes the type and reads the nulls.
- `a_failed_round_can_be_retried` — after a round fails with some manifests landed (one table's first), the same round commits.
- `a_list_of_only_empty_lists_takes_the_type_seen_elsewhere` — a column committed as `[]`, then `[1]`, then `[]` is `List(Int64)` and reads back `[]`, `[1]`, `[]`.
- `a_small_data_file_is_read_with_one_whole_get` — a fresh store reads a 1 MiB-or-smaller fragment file by one GET of the whole object, and Lance's dependent tail, metadata and page reads are served from it.

`crates/fg-store/src/tests/cellrun_io.rs` — **225 lines**
- `writer_flushes_per_fragment_per_round_or_32mib` — one run per fragment per round, plus a flush at 32 MiB; a null-typed batch (all rows failed) takes the fragment's type.
- `failed_rows_set_the_bitmap_not_values` — failed offsets are marked failed and read as not computed.
- `coverage_rules` (§4 #18) — table: covered when every row has a cell for the key set; failed rows keep it open; another op's cells do not disturb it; a dropped column loses it; a sample records its provenance; a file's recipe as read (K19) is the one it covers under.
- `a_fragment_split_over_runs_is_covered_by_the_run_its_lease_marks_whole` — an unmarked part and a marked run with a failed cell give no coverage; the marked last run does.
- `runs_that_complete_a_fragment_together_cover_it` — a fragment made in its lease, its cells flushed over rounds (3 + 2 rows, then 2 overlapping: 5 distinct of 6, no coverage), is covered in the round of the run that completes it (`keep::together`, distinct offsets read from each run's file; test_expand `unchanged_rerun_reads_no_rows`).
- `a_small_file_of_known_size_is_read_whole_in_one_get` — a 35 KB cell run (over Lance's 4 KiB tail read, under 64 KiB) is read by one GET of the whole file, not a tail GET and then one per page.

`crates/fg-store/src/tests/keymap.rs` — **182 lines**
- `lsm_merge_streams_with_fan_in_8` — merges are size-tiered and memory stays O(runs × page).
- `a_hit_scan_probing_batch_after_batch_reads_each_page_once` — key-map pages stay in memory: a second probe of a multi-page run makes no request.
- `the_writer_of_a_fragment_checks_a_new_id_against_it_with_no_read` — the store that wrote a fragment probes its `_id` run (Bloom of several blocks) for an absent id with no request, as an append's id check.
- `commit_registers_tail_runs` — runs in file tails become probeable when the round's transaction lands.
- `past_the_cap_the_least_recently_used_bloom_filters_go` — the in-memory Bloom filters drop the least recently used one at a time; a run put again replaces its own.
- `a_cold_probe_of_one_key_reads_its_page_not_the_whole_bloom_filter` — a cold probe of 1 key in a 200k-key run reads ≤ the 64 KiB footer suffix + 1 page: a Bloom filter not held is read only when no bigger than the pages the probe reads.

`crates/fg-store/src/tests/catalog.rs` — **160 lines**
- `sqlite_records_round_trip_and_heads_are_atomic` — every `record!` table inserts and selects; a failed transaction leaves every head unchanged.
- `a_catalog_from_before_writer_graphs_opens_and_keeps_its_writers` — opening a catalog whose `writers` lacks `ir` and `bundle` adds them in place; its rows read back without them.
- `a_new_tables_first_block_chunk_is_reserved_by_its_create` — `tables_of(.., block)` reserves a new table's first position chunk in the creating transaction (one tx per create, requests.md); an existing table reserves nothing.

`crates/fg-store/src/tests/schema.rs` — **85 lines**
- `a_type_name_parses_back_without_field_metadata` — the column type a part or catalog row carries parses back, nested codec tags dropped.
- `widening_rules` — table: int→float widens once, also as list items and across interleaved cells; null→struct; a struct field added later reads null before; string vs int conflicts; an int out of range gives a clear error.
- `an_empty_record_column_casts_to_its_type_keeping_its_length` — a column of `{}` (a struct with no fields) casts to its type and keeps its row count (a first call that returned only empty dicts).

`crates/fg-store/src/tests/sql.rs` — **201 lines**
- `a_table_ref_keeps_case_and_puts_system_tables_in_fg` — `Tin` stays as written; `fg.calls` is table `calls` in schema `fg`.
- `a_view_is_its_canonical_statement` — a view's SQL with params bound, parsed and rendered back: whitespace, comments and keyword case give the same text; names stay as written; two statements fail.
- `rewrite_versions_and_params` — table: numeric, `job-`, `call-` and tag versions; `:name` and positional params as literals; the versions a query pins (what GC keeps for a stored view); placeholders never inside strings, comments or array slices; a quote in a version is escaped; non-queries are rejected naming the statement; `information_schema` plans; `*` hides system columns over joins in parentheses, `UNNEST`, unaliased subqueries, `public.t`, `datafusion.public.t`, quoted and unquoted mixed-case names (R1-13).
- `a_blob_column_reads_as_its_hash` (MVP 2) — a client's SQL result shows a blob column as its content hash (null stays null); other columns pass untouched.
- `an_ordered_scan_reads_its_fragments_concurrently_and_merges_them_without_copying` — the plan of `ORDER BY _pos` over three in-order fragments has no sort or merge node; fragments interleaved and out of order in `_pos` read back sorted; with every GET delayed one round trip, the 3-fragment scan takes no more round trips in a row than the 1-fragment one.

`crates/fg-store/src/tests/functions.rs` — **38 lines**
- `extra_functions` — table: `map_concat`, `any_value`, an IN-subquery inside CASE, `array_has` over an all-null list, and JSON `->`/`->>` on string columns.

`crates/fg-store/src/tests/system.rs` — **185 lines**
- `system_provider_rows_from_catalog` — `fg.versions` (a cell-only version counts its cell rows), `fg.tables` (kind, op; columns = visible data columns then current recipes, no `_` columns) `fg.recipes` and `fg.jobs` (targets, inputs) rows derive from catalog records; a call's id is `call-<job>-…`, and `FOR VERSION AS OF` it is its job's input version, the last committed by its start, not the version its job wrote; a dropped job's call is `Gone`.
- `a_dataset_has_its_full_schema_before_any_row` — `fg.errors` over a table with only `_id` stored has every column of its schema, NULL, so a view over it plans before any row; planning keeps it a scan by name (not an inlined `?table?`).

`crates/fg-coordinator/src/tests/indexes.rs` — **79 lines**
- `a_part_that_read_a_failed_append_early_is_dropped_and_relet` — an append to a followed table names its fragment (`Notice::accepted`) before its commit; when the commit fails, a follow part that read it is fenced and relet, never acked.
- `table_options_persist_until_overridden` — `doc=` and `disk_cache=` stay on the table row when a later `p.table(name)` passes neither, and change when it passes one.
- `a_name_only_table_given_a_writer_becomes_an_op_table` — `p.table("samples")` then a writer of `samples` makes it an Op table (a loop's feedback table).

`crates/fg-coordinator/src/tests/intake.rs` — **166 lines**
- `committed_resend_is_answered_before_the_gen_check` — a resend of a committed seq gets the committed answer even from a fenced gen (D-n1).
- `late_parts_of_a_fenced_gen_are_refused` — after a fence, the gen's parts beyond the frontier are refused.
- `acks_are_cumulative_with_id_refills` — acks carry `committed_seq` and new id blocks.
- `a_rewound_stream_takes_its_parts_again` — after a `Transient` commit (a GC-retired pack) the stream drops its queued parts from the first refused seq and accepts them again in order.
- `a_gen_with_a_part_in_a_round_is_not_drained_until_the_round_settles` (R1-1) — a stop or relet ends a gen while a round holds its part; it closes only once that round settles.
- `a_chained_round_that_settles_late_never_lowers_the_committed_seq` — two chained rounds of one stream settle out of order: the committed seq stays at the later one's, so the gen drains (it hung a job whose rows were all computed).
- `a_rank_groups_final_parts_wait_for_every_rank` — the final part of one rank of a spread group waits for the other ranks'; then one round takes them all.

`crates/fg-coordinator/src/tests/pipeline.rs` — **277 lines**
- `a_rounds_manifest_put_starts_while_the_previous_rounds_is_in_flight` — with round 1's manifest PUT held, round 2 on the same table builds on it and starts its own; both record in order, at consecutive versions, with both rounds' fragments.
- `a_round_on_a_failed_round_records_nothing_and_its_parts_are_refused` — round 1's held manifest PUT then fails for good: round 2's landed, but it never records; the head stays and round 2's part is refused, never acked.
- `a_failed_round_leaves_the_round_before_it_to_record` — round 2 fails while round 1's manifest PUT is held: round 1 still records and its part is acked; only round 2's part is refused.
- `a_chained_rounds_rows_the_catalog_already_holds_are_validated_once` — the `_id` rows of a chained round that recorded before the next round's probe are not added again (no "written twice"); nor are rows the round before both wrote and voided (a restarted call's row and its void in one part), which the next round rewrites.
- `a_chain_takes_no_round_while_its_newest_round_has_not_staged` — round 2 took its ticket and round 1 recorded before round 2 staged: no round joins the chain (it would build on round 1's base beside round 2, and one of them fail with "head is not Some(v)") until round 2 stages; the next round then builds on round 2.

`crates/fg-coordinator/src/tests/round.rs` — **343 lines**
- `a_part_wider_than_its_column_waits_for_the_column_to_widen` — a float part over an int column waits while the round widens the column; in a round of ints and floats the ints commit first, whatever the order; a part narrower than the stored type is refused for its writer to cast up (`Plan::recast`).
- `round_triggers` — table: interval, job end, a part asking `now`, a full outbox.
- `parallel_round_only_when_disjoint` — a second round runs only on disjoint tables (or, through `pipeline`, on a staged round's) with no deps in flight.
- `a_rounds_id_probe_reads_only_the_versions_its_ids_hit` — on a table of 51 versions, a round whose 3 ids match 2 rows reads 2 version rows, not all of them (`hits` returns the count).
- `a_rounds_id_probe_reads_pages_only_on_a_bloom_hit` — over 5 rounds of 4,000-row appends, a round's 200 new `_id`s read the new run's Bloom block and a page only per false positive; earlier runs' filters stay in memory.
- `a_rounds_id_probe_skips_rows_a_committed_delete_removed` — an `_id` run still names rows a committed delete removed (a restarted call's void), in a fragment kept with a deletion vector or never added (wholly voided): the probe skips both, so a rewrite is no `_id written twice`.
- `work_per_round_stays_flat_as_files_grow` — a round's `_id` probe costs GETs only for the runs committed since the last round (≤ 2 per round with 2 new fragments each), however many fragments the table holds.
- `a_compaction_keeps_a_job_void_committed_after_it_read` — a job's void of a row a compaction read, committed before the compaction's round, stays void after the rewrite commits.
- `a_part_with_an_uploading_pack_commits_only_after_its_landed` (O-R9) — a part naming a pending pack, and a part reading that pack, are taken only after `Landed` names it.
- `stream_state_is_low_water_plus_window` (§4 #41) — per `(gen, table)` state stays a low-water id plus ids above it, bounded by the outbox window.
- `a_round_validates_only_while_it_holds_its_tables` (R1-4) — a round waits for an edit's table lock before its `_id` and type checks, and holds it through the commit.
- `a_row_its_round_voids_is_not_a_duplicate_of_its_rewrite` — a row a round's parts void (a stream call restarted before its first link) is out of the `_id` join, in one part or two: its rewrite is no duplicate.
- `id_join_fails_same_job_duplicates_and_upserts_across_jobs` — the round's `_id` join: another job's committed id deletes its old row, the same job's fails the job with both positions, another job's id in the same round defers the later part; a restarted chain's rewrite of a row its own kept links wrote deletes the old row, and a row outside them still fails.

`crates/fg-coordinator/src/tests/blocks.rs` — **239 lines**
- `blocks_persist_before_grant_and_rise_across_runs` (§4 #27) — after a simulated crash no block is reused, and later runs sort after earlier ones.
- `file_ids_never_collide_across_gens` (§4 #34) — per-gen id blocks start at 16, double to 1,024 and refill on acks without overlap.
- `unrecorded_edits_reach_the_edit_log_within_their_bound_and_an_ack_waits_for_it` — a deferred edit makes no store request, then reaches `_catalog/edits/` once 1 s passed (not before); an admin edit is in the store when its call returns.
- `a_run_bundle_no_pack_holds_is_put_by_the_lease_it_rides_not_by_the_run` — a run's bundle of at most 1 MiB that no pack holds is not PUT at the run: one lease gets it as `Carried::Put` and stores it beside its first files; every lease before then carries the bytes too (parallel jobs on one node); once stored, leases name it and get the bytes once per node, and the coordinator knows where it is with no store read (a rerun's `put_bundle` GETs nothing).
- `a_job_cancelled_before_any_output_still_stores_its_bundle` — a job cancelled before any lease stored its owed bundle uploads it before its record, so `blob_at` reads it back.
- `a_round_notice_carries_the_manifests_of_followed_tables_only` — a round's notice carries the manifest file of a table a `follow=True` lease reads, and none for a table no follow lease reads.
- `an_edit_round_carries_the_unrecorded_project_edits` — a define's own round carries the project edits deferred before it (its client packs), so the edit log gets none.
- `unrecorded_edits_wait_one_commit_interval_more_for_a_due_round` — past `UNRECORDED_FOR`, deferred edits stay out of the log while parts wait for a round or a lease runs, and go to it once neither holds.
- `a_new_tables_row_and_first_blocks_ride_its_first_round` — a define makes a new table with no transaction of its own: its row and first position blocks commit in its first round (`table.create` tx1); a define of no rows still makes it; a restarted coordinator never hands out the define's block again.
- `a_submit_makes_the_system_tables_without_logging_their_rows` — a cold submit makes `fg.errors`, `fg.calls` and `fg.logs` in its transaction, but queues none of their rows for the edit log (contracts.md §8.16: a table's first manifest carries its row), so a run that writes no error or log leaves no edit-log PUT due after it (test_properties `rerun_is_all_hits[columns]`).

`crates/fg-coordinator/src/tests/edits.rs` — **400 lines**
- `a_define_that_raises_leaves_no_table` — a define checks its whole literal before it writes: a refused one leaves no table; an empty literal defines an empty table.
- `single_row_edits_read_only_their_rows_fragment` — other fragments are probed only in their `_id` runs; an update reads its row's own fragment, a delete reads no row.
- `edit_rules` — table: a missing id fails with no version; update needs a value; an unchanged literal makes no version; the carried cells are those of recipes reading no changed column, nor a column that recomputes (p reads y reads x).
- `written_rows_carry_their_row_stamp` — define, append and update store `__fg_h = row_stamp(block, i)` of each row's `_pos`; a `Reshape::Recompute` rewrite (an input renamed in place) restamps every row, so chains over the table read anew.
- `client_rows_must_widen_to_the_stored_types` — appended, updated and synced rows are cast to the stored types (Int32 into Int64); a string appended or updated into an int column fails naming the column, and nothing is written; a float appended to an int column widens it.
- `an_all_null_column_takes_the_type_of_its_first_values` (MVP 2) — a column stored all-null takes the type and codec tag of the first values an edit brings (one Edit version, `tables::retype`); its old rows read null.
- `dropping_an_input_column_waits_for_the_tables_lock` (R2-2) — dropping an input column waits for its table's lock, as every edit does.
- `request_rows_past_the_cap_are_refused_unbuffered` (R1-6) — an rpc's rows are bounded: past `REQUEST_BYTES` the request fails naming the cap.

`crates/fg-coordinator/src/tests/literal.rs` — **97 lines**
- `literal_sync_streams_its_frames_against_the_table` (R1-6) — a literal sent in frames is compared with the table in `_pos` order: frames equal to it are dropped and nothing is held; from the first difference each frame's rows are written as they come, the old rows they cover are held, and those past the literal's end are only addresses; unchanged makes no version, a longer literal appends, an empty one deletes every row.
- `a_literal_repeating_an_id_in_its_last_frame_is_refused` — no `_id` set is held: a repeat in the last frame of a new table is found in the key-map run of a fragment already written (nothing commits, and the new table is not made); in a stored table, a repeat of a row kept before the first difference is found through the table's key map (no version); a row moved later is no repeat; a redefinition with a column's type changed retypes it.
- `one_row_over_the_frame_cap_passes_and_more_are_refused` — a frame holds at least one row: one row over `REQUEST_BYTES` is a frame of its own; two rows over it are refused naming the cap.

`crates/fg-coordinator/src/tests/jobs.rs` — **399 lines**
- `a_loop_component_is_one_target` — a loop's member targets fold into one lease that writes every member table; the target with a column leads, as its Cell computes on the lease's table.
- `a_row_or_value_op_has_a_progress_row` — a job of a row (stream, 1→N) or value op has a `Job.progress` row for it, counting the rows its parts make; only column ops had one.
- `a_value_reading_no_table_runs_in_its_ops_hidden_table` — a value with no stream argument gets a job and its op's hidden table `_<op_key>`, not `reads no table`.
- `job_state_machine` — table: queued → running → succeeded, partial, failed or cancelled; every row of an op failing gives failed; a bundle or end record that cannot be stored gives failed, and `wait` says so; there is no `cancelling` state.
- `a_live_reader_is_granted_before_its_writer` — a job's lease groups go out with every live reader of a table before its writers (`edges::readers_first`), so a writer's lease names all its followers and pushes no row to nobody.
- `each_gen_gets_fresh_system_blocks` — a lease names `fg.errors` and `fg.calls` and a block of each per gen (`Lease::system`), so the records nodes write never repeat a position.
- `a_stage_repeating_another_waits_for_it_and_its_readers_wait_too` — a target computing a column with the op, constants and inputs (traced through a copy) of an earlier target's column is granted once the job's other leases drained (`edges::later`), and so is every target reading it live; another op, or the same op over another table's column, stays in the first wave.
- `a_consumer_of_a_value_the_job_computes_waits_for_it` — `t.z` taking value `total` (computed by the job, in t's other target) is granted once the others drained, so it reads the value committed; `t.w` on the same table is not held (targets are keyed per target, not per table).
- `a_tables_value_consumers_and_their_readers_split_into_a_later_target` — `edges::split`: t's columns taking a value the job computes (z), and its columns reading those (q), form a second target; with the value not run, one target.
- `a_committed_value_becomes_a_constant_keyed_by_its_content` — `values::put`: an inline stored value through its field path becomes a `Param::Constant` (IPC hex) whose hash is its content key; another value gives another key; a value not committed stays; a missing field fails. A blob value becomes its address (a blob struct) with its field path in `formats::VALUE`, never its bytes, keyed by the blob hash and the path.
- `a_value_over_a_column_and_its_consumer_on_the_same_table_are_two_targets` — through `targets`: value `total` over t.x and `t.z` taking it are two targets on t (no loop component folds them), and t.z waits (`edges::waiting`).
- `a_lease_of_a_column_beside_a_value_keeps_the_columns_coverage` — a lease running covered column `t.y` and value `total` over t (one target) carries y's coverage, so a rerun does not recompute y's cells (test_properties `rerun_is_all_hits[shapes]`).
- `an_expansion_is_unchanged_until_a_column_it_reads_is_redefined` — `options::unchanged`: a 1→N op covered under the current recipe of the column it reads is unchanged; a new recipe of that column at the same Lance version of its input makes it run again (`keys::read_recipes`; test_properties `incremental_equals_fresh` REDEFINED).
- `a_lease_reads_the_recipes_of_an_input_with_no_head_yet` — `facts::lease_state` carries the recipes of an input made in the same job (no head yet), so a 1→N op over its computed column records its expansion under the key a rerun looks up (fg-embed `a_1_to_n_op_over_a_column_of_rows_made_in_the_same_job_runs`).

`crates/fg-node/src/tests/engine.rs` — **399 lines**
- `a_driver_that_takes_no_event_leaves_the_next_in_the_feed_while_rounds_go_on` (O-D5) — while a driver takes no event (`Driver::takes`: a stream call waiting for its worker's pass), the engine reads no event, so the rest wait in the feed with their edge credit, and its rounds go on.
- `calls_complete_in_seq_order` — out-of-order finishes are released in seq order.
- `deletes_queue_behind_inflight_batches` (§4 #5) — a delete arriving mid-batch is applied after that batch, in one FIFO.
- `hits_are_never_reemitted` — a producer's hits never re-enter downstream edges as rows; a `Mark::Hits` notice names each hit row and its cell run.
- `a_steal_gives_up_the_fragments_not_started` — `Stolen` names the stolen fragments still queued; read ones stay.
- `followers_of_each_written_table_go_to_that_tables_push` (O-D5) — a lease writing several tables runs one push per table; `Followers` of a table reach only its push.
- `rows_a_driver_hands_on_keep_their_codec_tags` — a row batch a driver passes to the others keeps each field's codec tag: a `Path` column stays a blob.
- `a_slow_row_holds_back_only_its_slice` — an input batch runs in slices of one call each; the slices ahead of a slow row go out before it ends.
- `one_to_one_is_one_to_n_with_n_1` — the sink writes at the parent's address; a run is `whole` once its fragment's every row has a successful cell (counted across rounds; a failed row keeps it short).
- `a_value_call_that_hit_ends_no_edge_of_the_lease_table` — a value's chain writes no rows, so finishing it (a hit) sends no `Mark::End` on its lease table's edge: a column of that table in the same lease still sends rows its live readers wait for.
`crates/fg-node/src/tests/cell.rs` — **391 lines**
- `one_to_one_is_one_to_n_with_n_1` — the sink writes at the parent's address.
- `a_row_the_new_key_misses_hits_the_cell_of_a_kept_key` — under `keep=`, a row with no cell of the new key hits the kept key's cell, so a partial run's cells (no covered fragment) are reused.
- `coverage_before_probe` — covered fragments are skipped before any probe.
- `a_hit_no_one_in_the_lease_reads_is_a_reference_never_read` — with no reader of its values in the lease, a hit is a null of its run's type, its cell a reference, and its run is never read.
- `only_hits_a_later_stage_reads_a_field_of_are_read` — in `y = f(x)`, `z = g(y)`, `a = h(z.f)`: only z's hits are read; z keys from y's stored value keys.
- `a_later_stage_keys_from_stored_value_keys_and_reads_values_only_to_call` — y hits and z misses: z is computed from y's stored value, read for the call, and z's key equals the key a computed y gives; with z cached too, no run is read.
- `hits_never_cut_a_slice` — `Probed::cut` slices hold one call's misses; hits ride along, a batch of hits is one slice, and each slice carries its part of the one probe.
- `a_plain_row_op_grows_its_calls_to_1024_rows` — 10k rows in 10 batches take at most 10k/1024 full calls (of 1024 rows or more, toward the 25 ms target), about log2(1024) growing ones and the first ones in flight: each slice is cut when its turn comes, at the rows per call then.
- `slices_send_their_calls_in_order` — with a worker serving calls one by one, a held row holds back no row before it: each slice is cut once the one before holds a slot and sent its call (at most a quick call's time after, so a stuck link holds back no other worker).
- `a_fragment_s_cells_committed_out_of_order_sort_into_one_run` — slices commit their cells as soon as computed; a run's entries and hit references are put in offset order.
- `a_covered_row_whose_input_was_computed_again_is_computed_again` — a row whose fragment is covered is computed when an earlier stage of its slice computed what it reads (a sliced refresh reaches its readers).
- `the_feeds_end_of_a_loop_members_table_reaches_its_column_not_the_other_member` — when a column of a loop member's table makes the feed scan it, the scan's end reaches the column only, and the column's rows of it never reach the other member: that member takes the table from its writer alone.

`crates/fg-node/src/tests/publish.rs` — **393 lines**
- `new_rows_are_files_and_their_ids_go_before_the_part` — `Ids` precede the part, sorted with emit dedupe; an `_id` at two positions fails naming both parents, and a sealed fragment keeps only its `_id` and `_parent` columns for that message, not its rows.
- `rows_of_a_wider_type_start_the_next_part_and_narrower_rows_are_cast_up` — int, float, int batches go out as an int part and a float part (the late int cast up); with a stored float column an int batch is written as floats.
- `parts_carry_refs_voids_records_and_open_deps` — deps name only files the last notice had not shown committed; failure records go out as `fg.errors` fragments at the next positions of the lease's block.
- `deps_stamp_through_unstored_stages` (§4 #33) — rows through an unstored stage carry the nearest stored file ids.
- `parts_are_identified_by_gen_table_seq_only` (§4 #35) — resending with other batch boundaries is the same part.
- `a_checkpoint_publishes_before_its_put_lands` (O-R9) — its pack is pending in the part; `Landed` follows the PUT.
- `the_files_of_one_part_upload_in_parallel_and_join_it_at_publish` — `rows`, `write` and `write_errors` return while their PUTs run; the part names them in write order.
- `an_interval_publish_returns_while_its_puts_run_and_its_part_follows_them` — an Interval publish under a blocked PUT returns at once; its part goes out only once the PUT lands.
- `records_of_the_publishers_own_table_are_its_files` (K9) — call records go out as ordinary files of the lease's `fg.calls` part, not as `errors`.
- `a_rounds_yields_append_to_one_fragment` — two chain yields of one round land in one fragment (the second at row 2 of the same file), published as one file: one PUT per chain, table and round, not per yield; rows below the open fragment's last `_pos` (another `by=` bucket) open another, so each fragment stays in `_pos` order.
- `a_round_of_several_tables_starts_every_tables_put_before_waiting_on_any` — a `Now` round of a lease writing two tables starts both tables' fragment PUTs before it waits on either (one RTT, not one per table).
- `a_lease_writing_two_tables_routes_rows_and_publishes_their_parts_together` (R29) — a member's rows reach the member reading them and its own table's followers before any part is acked; each publish sends one part per table, each depending on the other's files.

`crates/fg-node/src/tests/stamp.rs` — **112 lines**
- `arguments_are_one_column_per_parameter_and_constants_key_the_cell` — K10 argument batch; constants, and a read stream's version (K19), enter every cell key.
- `a_class_op_calls_run_on_its_init_instance` — a class op (`OpSpec.init`) has one `Init` row keyed by its op key, and its calls name it; a function has none.
- `children_get_ids_positions_parents_and_stamps` — `key=` else parent `_id/i`; `_pos = P++[i]`; `__fg_h`.
- `arguments_keep_the_codec_tag_of_their_column` — an argument, alone or in a template, keeps its column's field metadata (`fg` tag), so dataclasses and arrays reach the op as themselves.
- `a_generators_records_carry_their_type_for_table_of` — a yield whose batch carries `fg.type` gets the `__fg_type` column `Table.of` selects; an untagged one gets none.
- `a_slice_counts_its_own_rows_bytes_not_its_batchs` — `stamp::bytes` of a 1-row slice is its row's bytes, not its batch's buffers: a 1→N fragment (`parents::Fill`) closes at 65,536 rows or 8 MiB of its own rows.

`crates/fg-node/src/tests/records.rs` — **202 lines**
- `call_records_carry_op_key_status_and_constant_args` — one `fg.calls` record per call attempt with op, op key, status and rows; a batch's cache hits are one record with status `cached` and `rows_cached`; `args` holds the stage's constants as text, decoded once; `worker_s` and `gpu_seconds` come from the worker's `Stats`, null for a failed attempt; `blob_s` is the call's waits on blob reads.
- `an_opened_secret_is_a_constant_its_call_records_name_but_never_show` — a lease's opened secret reaches the worker as a constant; its call record shows `secret:<name>`, never the value.
- `a_calls_failure_row_names_its_op` — a range call's failure row carries its op, type and message; out of memory twice is a `MemoryError`.
- `a_leases_output_lines_become_fg_logs_rows_inside_calls_by_op` — a worker's lines go to the lease of the stage holding it: inside a call as the op's, outside with op null (also lines from before the stage held it); `settle` waits for both end marks of each call sent, at most its wait; a pooled worker's lines wait for its next stage.
- `a_blob_value_constant_opens_to_the_value_through_its_field_path` — `records::open_values` at lease load: a constant holding a blob value's address (inside a list) becomes the value's field `n`, read from the blob; its hash stays and the address marker is gone.
- `held_one_row_batches_become_one_batch_per_64_in_order` — `records::hold` (a publisher's records and chain yields, an actor's log rows, held until the next part) concatenates each run of 64 small batches at the tail into one, in order: rows held for a 10 s commit interval cost their bytes, not arrays and a schema per row (`speed_actor_memory_bounded`, `speed_loop_memory_bounded`).

`crates/fg-node/src/tests/upload.rs` — **248 lines**
- `upload_window_is_the_outbox` — a full window asks for a `now` round; there is no second queue; `depth` is the share held.
- `one_ack_names_the_sibling_streams_the_round_committed` (K9) — an `Ack` on one stream of a lease applies the seqs it names to the outboxes of the lease's other streams (one Ack per round and lease).
- `a_sibling_short_of_ids_publishes_every_table_so_the_refill_comes` — a sibling table (`fg.logs`) that runs out of file ids while writing its records first publishes every table of the lease, so the round that sees the used ids refills them (it deadlocked).
- `a_stored_checkpoint_is_read_from_its_span` (R7, O-R9) — a chain's restart state is read from its stored link's `state_at`; an unplaced state fails.
- `rows_are_pushed_to_each_follower_on_its_edge` (O-D5) — `Push` opens `edge/<writer>/<table>/<follower>`; a follower that leaves is closed.
- `a_slow_follower_holds_the_output_within_its_edge_credit` (O-D5) — a follower that reads nothing holds the writer within its edge's credit; once it reads, every row reaches it live.
- `a_follower_set_after_rows_went_out_gets_no_edge` (O-D5) — a follower that joins after rows were pushed missed them: no edge opens to it (it is relet from the store).
- `an_owed_bundle_keeps_the_last_id_for_its_pack_so_its_files_get_a_refill` — with one id left and the run's bundle owed, the part goes first and carries the bundle pack with its files; else the pack waits for a refill that only an ack of those held files brings, and the lease hangs.

`crates/fg-node/src/tests/procs.rs` — **342 lines**
- `idle_workers_never_hold_the_node_past_its_cap` — with a cap of 2 and workers of four launches that never reuse each other, at most 2 stay alive: a new worker first stops the oldest idle one; three held at once all run (no call is refused), and once given back the extra one exits.
- `workers_idle_in_stage_slots_count_against_the_cap` — calls one at a time on a stage of two slots use one worker; stages of four launches, each holding its slot's worker between calls, keep at most the cap of 2 alive: a new worker stops the oldest one idle in its slot, never one with a call open, and that slot's next call starts another; workers started in the background that never got a call are stopped the same way.
- `idle_workers_exit_with_no_lease_and_one_process_keeps_one_cap` — a worker idle past `idle` exits though no lease ends; the nodes of one process (embedded projects) share one cap: past it, the oldest idle workers of any node exit, on the tick and before a node starts a new worker.
- `spawn_sets_session_deathsig_and_oom_score` — `setsid`, `PDEATHSIG` and `oom_score_adj=1000` are set; the node is the subreaper.
- `slots_are_reused_and_idle_ones_exit` — the process table reuses slots across jobs and reaps idle ones.
- `slots_give_their_workers_back_while_still_shared` — a lease's workers return to the pool even while a clone of its slots lives; a worker still in a call is killed instead.
- `a_pooled_worker_serves_another_bundle_named_on_each_call` — launches differing only in their bundle share an idle worker, and each call it gets names the new job's bundle (`Call.bundle`).
- `live_scaling_grows_slots_and_drains_the_newest` (MVP 5) — after `scale(w, 4)` a stage's next calls start the missing workers; after `scale(w, 1)` the newest drain and stop once they hold no call.
- `starting_slots_start_their_workers_in_the_background` — `Slots::starting` returns before its workers start, so the lease reads its input meanwhile; `release` waits for the starts and gives the workers back.
- `a_worker_reaped_elsewhere_never_signals_its_old_group` — once something other than its tag reaped a worker, signalling it never reaches its old process group (its pid may name a new worker: one died of SIGTERM before dialing in the recycling soak); a process left in that group is not signalled.
- `a_second_call_at_once_starts_a_worker_of_its_own` — while the first slot's worker is still starting (its call holds the slot), a second call takes a cold slot and starts its own worker within the deadline instead of waiting for the first start (a cold lease's workers started one at a time).

`crates/fg-py/src/tests/errors.rs` — **21 lines**
- `native_errors_map_to_python_exceptions` — table: RecipeConflict, VersionGone, PermissionDenied, PlanningError (a `ValueError` subclass), NotFound → `KeyError`, otherwise FieldgraphError.

## MVP 2 — Cluster

Scope: `fg server` and `fg node` over TCP/TLS; leases, fencing and node loss; the ordered merge across nodes; R2/S3; blobs and range reads; table ownership and tokens; the Postgres catalog; worker definitions and environments; the basic `fg` CLI.

From this MVP every earlier Python integration test also runs in `cluster` mode. The conftest parametrization costs no test lines.

### MVP 2 · Integration, Python — 1,257 lines, 54 tests

`tests/test_cluster.py` — **244 lines** (`@cluster_only`)
- `remote_ops_run_over_tls` — ops placed on the second node run over TCP+TLS (`fg.workers.transport`); a node certificate works only with its own token.
- `killed_node_work_moves_and_rows_commit_once` — `SIGKILL` of a node mid-job: its leases move, every row commits once, and committed rows are not recomputed.
- `paused_node_is_fenced_and_its_late_publishes_refused` — `SIGSTOP` past the lease, then `SIGCONT`: the zombie's parts are refused and the rows appear once. The cluster fixture uses test-mode lease and commit intervals, so the lease expires within the deadline; keepalive alone cannot detect a stopped process.
- `restarted_node_keeps_its_id_and_the_job_completes` — a restarted node rejoins with the same id, and the job computes every row.
- `cancel_with_a_silent_node_ends_after_the_deadline` — cancel ends the job even if one node never answers, and drops parts waiting on it.
- `cancelled_job_never_runs_again_when_its_node_returns` — a node rejoining with a cancelled job stops it: two later jobs run while its log stays the same, and it commits nothing more.
- `coordinator_restart_fails_running_jobs` — a restarted `fg server` marks running jobs failed; the catalog, tokens and committed data are intact (approved decision).
- `catalog_sql_needs_no_node` — system-table and data SQL answer with no node connected (the coordinator reads data for SQL; contracts.md §8.9).
- `two_projects_share_one_cluster_and_each_sees_only_its_own` — a second project on the same cluster opens (no store-lease clash), and tables and jobs are scoped by project (K15).
- `work_goes_only_to_nodes_on_the_cluster_version` — a node on another version gets no lease.
- `unplaceable_worker_fails_only_with_rows_to_compute` — a worker no host can hold fails its job only when its op has uncached rows.
- `fg_nodes_show_leases_and_generations` — `fg.nodes.leases` lists each node's `{job, generation, sets}` while a job runs, and the lists empty when it ends.

`tests/test_auth.py` — **227 lines** (`@cluster_only`)
- `org_tokens_keep_organizations_apart` — another org's token gets `PermissionDenied` for SQL naming the org's project; its own project of the same name holds none of the first org's history, jobs or blobs (not found).
- `fleet_tables_scope_by_token` — `fg.projects` and `fg.nodes` show all with no tokens or an owner token, and only the org's projects and serving nodes with an org token.
- `sql_reads_other_projects_of_the_same_org` — `project.table` and `org.project.table` resolve inside the org.
- `table_write_token_owns_the_table` — another token cannot write or edit the table; editable tables accept the owning org's tokens.
- `node_policy_decides_hosts_variables_and_op_versions` — a policy host runs only the listed ops and versions, passes only the listed variables, and says why it refuses.
- `data_port_answers_an_unauthenticated_peer_with_an_error_only` — no data, no hang.
- `revoked_token_cannot_connect` — after `fg token revoke` a new connection is refused; committed work stays.
- `only_an_owner_mints_tokens_join_uris_and_updates` — a client token is refused `token create`, `cluster token` and `update` (MVP 5); the owner mints a join URI.
- `workers_get_no_node_cloud_credentials` — an org's worker environment holds none of the node's store credentials.
- `secrets_resolve_on_workers_and_stay_sealed` — a secret resolves inside the op; its value is in no table, catalog file or snapshot; a printed value reaches the logs as printed; rotation alone does not change keys.
- `unset_secret_fails_naming_it` — a run using an unset secret fails at its preflight, naming it.

`tests/test_blobs.py` — **229 lines** (benchmarks.md "File access"; request counts of cached, peer and cold ranges and of `stat` are rows `blob.*` of [requests.md](requests.md))
- `paths_become_blobs_and_come_back_as_paths` — file and directory paths store as hashes; SQL returns hashes; `p.get(hash)` and nested decoding give local `Path`s; `p.get(bundle)` of a `fg.jobs` row returns the project source.
- `seek_in_a_10mb_blob_fetches_under_512kb` — bytes counted at the S3 server, not requests.
- `small_blob_is_one_range_request_in_memory` — a blob under 256 KiB costs one request and no temporary file.
- `fspath_and_read_bytes_materialize_once` — `str`, `os.fspath` and `read_bytes` download once and return normal types.
- `untouched_returned_blob_keeps_its_hash` — returning an input path unchanged gives the same BLAKE3 with no download, rehash or PUT.
- `libraries_read_blob_file_objects_partially` — table: zipfile, tarfile, PIL, pyarrow, soundfile, h5py and PyAV (Ogg/Opus) each read part of a blob through `open("rb")`.
- `blob_larger_than_memory_round_trips_in_pieces` — a blob over the node budget uploads multipart and reads back equal.
- `blob_comes_from_the_peer_then_the_store` — a blob is fetched from the announcing node, then from the store once that node is cut off.
- `client_upload_commits_blob_rows_before_returning` — `append` of a path returns after its row is committed and readable.
- `appended_and_updated_paths_reach_ops` — a `Path` in `append` or `update` rows is stored and located like one in `p.table` rows: an op reads it.
- `node_prefetches_blobs_of_rows_ahead` — a batch's blobs are requested together, before the worker opens them.

`tests/test_stores.py` — **142 lines**
- `s3_store_round_trips_the_conformance_example` — the conformance example on the local S3 server.
- `table_in_another_store_keeps_its_rows_cache_and_files_there` — `store=` places data, cells and blobs under that root.
- `moving_a_table_keeps_results_versions_and_cache` — a new `store=` moves the table; moving while a job writes it is refused.
- `store_that_cannot_hold_a_table_fails_at_definition` — an unwritable or relative cluster path fails before any job.
- `store_lost_mid_job_fails_the_job_with_the_reason` — the S3 server stopped mid-run fails the job with the store error.

`tests/test_workers.py` — **292 lines** (with `tests/env_ops.py`)
- `test_consecutive_jobs_share_their_workers` — a cell job, an expand job and another op's job in one process run on the same worker processes; the first job's calls hold until each of its slots runs one (`env_ops.gathered`).
- `test_only_a_driver_that_succeeds_gives_its_workers_back_and_never_an_actor` — a 1→N job's worker serves the next job; an actor's worker and a cancelled job's workers never serve a later job.
- `count_and_hosts_place_processes` — `count=3` on `hosts="node-b*"` starts three processes on that node (`fg.workers`).
- `narrowest_assignment_wins_and_conflicting_envs_fail` — an op listing beats a graph listing; equal listings with different envs fail at selection.
- `env_dir_builds_once_per_machine` — a uv env per lockfile digest is built once per machine, and the ops assigned to it run inside it.
- `an_env_worker_keys_its_ops_with_its_lock` — an op assigned to an `env=` worker keys with that env's `uv.lock` versions (here a function-local `import six`), so changing the env recomputes its cells. Env ops live in `tests/env_ops.py` (stdlib imports only), which an env imports without pytest.
- `env_that_does_not_build_fails_the_job_with_the_reason` — the job fails naming the env and the uv error.
- `workers_run_the_client_python_version` — a worker's `sys.version_info` matches the client's.
- `saturated_local_worker_overflows_to_a_remote_one` — with local slots full, rows run on the other node.
- `bundle_changes_reach_warm_workers` — a warm worker reloads edited modules for a new bundle; two concurrent jobs with different bundles keep their own code.
- `fully_cached_op_builds_no_env` — a rerun that is all hits builds and starts no environment.
- `waiting_worker_says_why` — a worker that does not fit shows `fg.workers.status = 'waiting'` with a reason such as `memory: needs 24 GB, 10 GB free on node-b`.
- `one_jobs_stages_keep_the_process_under_its_worker_cap` — four implicit ops of one job (each with a slot per CPU) never have more live worker processes than the cap (two per CPU): a stage warms one worker in the background and starts more only when its started ones are busy.

`tests/test_cli.py` — **189 lines**
- `fg_sql_formats_table_csv_json` — the three `FG_SQL_FORMAT`s match `p.sql`; JSON keeps null keys; a bad format fails.
- `fg_wait_prints_json_and_exits_by_outcome` — exit codes 0, 1, 2 and 3, and the `job`, `status`, `error` object.
- `location_flags_and_env_defaults` — `--project` or `FG_PROJECT` is required; `--store` beats `FG_STORE`; `--store` and `--cluster` conflict.
- `fg_secret_set_reads_stdin_and_rm_removes` — the value never appears in argv or output.
- `fg_worker_start_and_stop` — a hand-started worker joins over TCP with a node token; stop refuses workers held by a job.
- `fg_store_set_ls_unset` — `ls` prints JSON without secret keys; `unset` keeps the bucket data.
- `fg_token_create_and_revoke_validate_grants` — invalid client/node/owner combinations fail in the handler.
- `fg_node_check_exits_1_when_dependencies_are_missing` — a missing dependency is listed and gives exit 1.

### MVP 2 · Integration, Rust — 344 lines, 11 tests

`crates/fg-link/tests/tcp.rs` — **135 lines**
- `tls_stream_loses_nothing_when_its_end_arrives_first` — a TLS link whose sender closes right after 20,000 rows delivers every row.
- `messages_larger_than_a_chunk_cross_the_stripes_whole` — 2 MiB messages, cut into chunks over the link's stripes, arrive whole and in order.
- `dial_falls_back_to_relay` — with the direct route blocked, the stream goes through the coordinator relay with the same semantics.
- `peer_token_is_the_certificate_else_the_hello` — the listener's peer token is the client certificate's CN, else the `FG_TOKEN` the hello carries, else none.

`crates/fg-embed/tests/fencing.rs` — **345 lines** (several nodes in one process; carriers cut by the test; a view `u` over `t.y` is the downstream stage)
- `readdressable_consumer_is_not_fenced_and_skips_read_positions` (§4 #37) — a consumer of a lost per-row producer keeps running, and the relet's recompute fills its address deps.
- `relet_feed_redelivers_uncommitted_rows` (§4 #46) — the new holder reads committed rows to V, follows notices past the old high-water, and receives every row the predecessor had uncommitted.
- `relet_waits_until_the_fenced_gen_has_no_pending_parts` — no relet while a round holding the old gen's parts can still close (its commit blocked; the node's cell runs go through).
- `partitioned_zombie_cannot_feed_consumers` — after the frontier broadcast, consumers drop the gen's streams, and its rows never reach a part.
- `steal_is_not_a_fence` — a shrink hands only unread rows to the idle node, and the holder keeps committing.
- `cross_node_live_edge_merges_in_pos_order` — per-row output of two nodes reaches a downstream stage in `_pos` order, with one node idle and sending only `Advanced`.
- `a_relet_made_while_every_node_is_silent_runs_once_a_node_beats_again` — a relet that finds no node waits, and the first beat of a node back from silence places it.
- `an_embedded_node_silent_for_a_second_keeps_its_lease_by_default` — an embedded node whose beats stall for a second is not fenced (the embed TTL is the cluster default; this file's other tests set 600 ms).

`crates/fg-store/tests/postgres.rs` — **107 lines** (runs when `FG_TEST_PG` is set)
- `postgres_keeps_every_row_of_5000_concurrent_appends` — no lost or duplicated rows.
- `both_backends_answer_records_alike` — the same record operations (put, rows, a filtered delete, chains, system tables) give equal rows on SQLite and Postgres.

### MVP 2 · Unit, Rust — 946 lines, 22 tests

`crates/fg-logic/src/tests/fence.rs` — **55 lines**
- `fence_cascades_only_through_block_producers` (§4 #7) — a `[block, i]` consumer with a dep beyond the frontier is fenced; a consumer of a re-addressable producer is not.
- `cascade_is_the_least_fixed_point` — chained gens are fenced exactly to closure.

`crates/fg-link/src/tests/carrier_tcp.rs` — **36 lines**
- `socket_options_follow_link_kind` — loopback 2/2/4 with a 10 s user timeout, remote 10/5/4 with 30 s; at most one chunk unsent (`TCP_NOTSENT_LOWAT`).
- `stripes_chunks_join_in_seq_order_until_a_stripe_fails` — chunks arriving out of order are read in seq order, and a stripe's failure ends the link.

`crates/fg-store/src/tests/auth.rs` — **68 lines**
- `grant_matrix` — table: client, node and owner tokens × org × resource (SQL, job, table write, actor) → allow or deny.
- `certificates_are_bound_to_their_token` — a certificate with another token's id is refused.

`crates/fg-store/src/tests/seal.rs` — **17 lines**
- `seal_round_trip_and_tamper_fails` — sealed secrets open with the key and fail on any flipped byte.

`crates/fg-store/src/tests/blobs.rs` — **155 lines**
- `pack_rules` — blobs ≤ 4 MiB group into packs ≤ 32 MiB; larger blobs get their own pack; known hashes are not re-uploaded.
- `range_reads_coalesce_and_read_ahead` — adjacent ranges merge; 256 KiB read-ahead.
- `blob_hash_locates_through_the_key_map` — `(pack, off, len)` comes from one probe, with no scan.
- `a_pack_this_process_wrote_is_read_from_the_disk_cache` — the writer's own reads of its pack send no GET.
- `the_blobs_of_a_call_are_read_at_once_ahead_of_their_reader` — a call's located blobs are all GET at once; the reader's later reads send none.

`crates/fg-store/src/tests/lease.rs` — **24 lines**
- `a_store_root_holds_one_project` — the first project writes `_fieldgraph.json` (layout 4, project); the same project reopens; another fails naming the owner.

`crates/fg-store/src/tests/serve.rs` — **169 lines**
- `serve_streams_sql_after_auth` — SQL results come back as a stream of several batches, and an unauthorized request gets only an error; an empty result still carries its schema.
- `fleet_tables_scope_by_token` — an org grant sees its org's projects, its own and fleet-wide nodes, and only its org's leases in `fg.nodes.leases`; an owner sees all.
- `pending_recipes_override_one_query` — a pending `(table, column, op key)` reads that key's stored cells and null elsewhere for one query; a pending view plans for one query, and one over a missing table refuses none; nothing reaches the catalog.

`crates/fg-coordinator/src/tests/leases.rs` — **393 lines**
- `lease_generation_rules` — table: each relet gets a new gen; a stalled lease moves to an idle node; a node that stops reading is declared lost. Submit records the job's ops (`fg.ops`, `defined_in_job`) and the job of each recipe it defines.
- `followers_reach_every_writer` (O-D5) — a writer's lease names the gens that follow its table, a follower's live input names its writers, and every held writer gets `Followers` when a follower is placed or released.
- `every_table_a_lease_writes_reaches_its_followers` (O-D5, R29) — a loop lease gets `Followers` for its other table right after the lease, and again when that table gains a follower.
- `placement_fits` — table: cpu, gpu, memory and host patterns (over node id, host and labels); a `worker:NAME` node (`fg worker start`) takes only leases using NAME; 3.6 GPU workers on 2 GPUs place two and queue one; nodes on another version are excluded.
- `leases_hold_heads_of_every_table_their_ops_read` — stream params, a `Rows` node's `over` table and the job's own outputs (a loop) are in every lease's heads (R17).
- `a_failed_write_of_fg_nodes_is_retried_until_it_lands`, `a_failed_write_of_fg_workers_is_retried_on_the_next_beat` (R3-4, R2-3) — a failed catalog write leaves the fleet's record unchanged, so the next beat writes it again.
- `a_failed_id_refill_is_asked_again_on_the_next_ack` — a catalog error on an id refill grants no block and leaves the grant as it was, so the next ack asks again.
- `a_view_follows_a_table_its_job_writes`, `a_follow_run_leases_with_follow_and_limit` — a view reading an in-job output gets it as a live input; `follow` and `limit` reach the lease.
- `a_lease_reads_its_table_at_the_version_that_recorded_its_new_recipe` — a run defining a recipe leases its table at that metadata-only version, whose manifest the store holds.

`crates/fg-coordinator/src/tests/fence.rs` — **291 lines**
- `a_relet_reader_keeps_a_live_input_whose_writer_is_relet_in_the_same_pass` — a relet's live input counts as written while a lease of its job is held, waiting, or relet in the same pass (`Fleet::written`); another job's writer does not.
- `a_part_that_read_an_append_which_then_fails_is_dropped_and_relet` — a part with a dep on a writer gen's uncommitted file is fenced and relet, never acked, when that writer fails.
- `a_job_whose_store_is_lost_settles_failed_within_one_outage` — with every store request "unavailable", a failed lease's job settles failed with the lease's reason within `OUTAGE` plus 5 s: the first record write waits out the outage and marks the store lost, the later ones (`finish`) try once each.
- `a_failed_start_records_its_failure_or_says_it_could_not` — a submit that fails as it starts writes its `fg.errors` row and job record, retried; a write that never lands is named in the error.
- `fence_steps` — refuse later parts, fix the frontier at committed plus closable, relet only with no pending parts, after a round started after the fence ended and no round holds the gen's parts (a later round may end first); cancel is a fence with no frontier.
- `validation_error_fails_the_job_not_fenced` (§4 #45) — a duplicate id or type conflict fails the job once, and there is no relet loop.
- `silent_node_is_fenced_with_its_frontier_and_relet` — a node that said Hello and sends no Beat for the lease TTL loses its gens (frontier kept), and the work is relet.
- `a_failed_lease_fails_its_job` — an `Ended` with a failed outcome fails the job with the node's message; it never drains as a success.
- `parts_typing_a_column_alike_but_tagging_it_otherwise_both_commit` (R1-3) — field metadata never panics a round; types compare by data type.
- `a_round_naming_a_retired_pack_is_refused_for_a_rewrite` — a part reusing a pack a GC sweep marked is refused `Transient`; the stream takes that seq again.
- `a_followed_head_rides_the_jobs_next_round_with_no_transaction_of_its_own` (requests.md `follow.*` tx) — a new head of a table a follow job reads is no catalog transaction: it joins the job's `fg.jobs.inputs` in memory, and the job's next round writes its row (`round_edits`).

`crates/fg-node/src/tests/stages.rs` — **103 lines**
- `stages_follow_what_they_read` — a lease's column stages are ordered so each runs after the stages it reads; kept op keys are accepted.
- `a_stage_is_covered_only_while_what_it_read_is_current` — a stage's coverage of a fragment holds while its `files_read` equals what it reads now (`keep::reads`) and no stage it reads reruns there.
- `a_stage_reading_a_stream_keys_its_cells_and_coverage_on_its_version` — a stream a stage reads keys its cells and the recipe its coverage holds at the lease's head version (K19, `recipe_at`), so a moved head changes both; a stream with no head fails the lease.

`crates/fg-node/src/tests/chain.rs` — **85 lines**
- `a_yielded_records_key_field_is_its_id` — a stream call's record takes its `key=` field as `_id` (model.md); one without it gets the call key and position.
- `records_passing_input_system_columns_through_get_the_streams_own` — a stream op yielding `{**row, ...}` passes the input's `_id` and `_pos` back: the placed rows carry only the stream's own system columns.
- `an_end_counts_only_once_the_worker_read_past_its_rows` — a checkpoint right after the last row leaves the input's end to the next link.
- `workers_read_column_values_and_table_records` — a column stream sends its values as `value`; a table stream its records without `_pos`, `__fg_*` and `_rowaddr`.

`crates/fg-node/src/tests/feed.rs` — **399 lines**
- `a_followed_append_is_read_once_when_accepted_and_skipped_at_its_commit` — a follow watch reads an accepted fragment as its commit would, and skips it when the commit lands.
- `feed_reads_committed_then_live_overlaying_cells_at_or_below_cursor` — a row read committed takes the cells its live writer sends for it (core-model §5); no position is read twice across the switch.
- `a_read_row_waits_until_its_writers_pass_it` — no committed row goes on before every writer of the edge passed its position or ended; a NULL a writer sends leaves the read value.
- `a_read_row_waits_for_a_writer_granted_after_the_reader` — a live edge with no writer listed yet holds its committed rows until a writer announced by `Push` passes them.
- `a_writer_far_ahead_of_a_held_read_holds_only_its_edge_credit` (O-D5) — while nobody reads the feed, the writer's 500 live rows, passed on over a real edge with their credit owed, still go in; held, they keep that credit. Read, the feed gives the held rows, then every live row, in order, and the credit comes back.
- `every_live_side_of_a_join_waits_for_its_cells` — each live input of a join holds its committed rows and takes the cells its own writer sends.
- `a_read_row_takes_a_cell_its_writer_found_in_a_cache_run` — a writer's `Mark::Hits` notice names a hit row and its cell run; the held row reads its value from the run, and the notice goes no further.
- `a_writer_voiding_read_rows_sends_them_again_after_its_void` — a writer re-copying its rows voids the held committed rows, then sends them anew at or below the cursor: the reader gets the void, then the new rows, never the voided ones.
- `relet_feed_follows_notices_to_the_old_high_water` — the switch to the live tail waits for each producer's committed high-water.
- `chain_calls_key_by_their_streams_and_constants` — a source or stream call's spec, kind and call key from the lease IR; with `count=N` (`WorkerDef.count`), one lease runs all N ranks under `group_key(call, N)`; rank r's chain is `bucket_key` of it and r, and the group's return (rank 0's) is its table's `.result`. Under `keep=`, a group whose old ranks' chains are stored continues under the old group key. A loop's two members are `ChainKind::Loop`, keyed by their outside streams and their own table's name (distinct per member, equal by name or through SQL).

`crates/fg-node/src/tests/merge.rs` — **16 lines**
- `fragments_go_in_position_order_and_gate_only_when_their_ranges_are_disjoint` (core-model §2 "Read order") — a gated feed opens fragments by first `_pos` (concurrent appends commit out of block order), and reads one at a time only when their recorded `span`s are disjoint; an update's overlap, or a fragment with no span, makes the ordered read merge instead.

`crates/fg-node/src/tests/inbox.rs` — **318 lines**
- `a_live_edge_takes_its_next_message_once_the_drivers_took_the_last_ones_events` (O-D5) — while nobody takes the feed's events, the live edge takes one message and the rest stay in the inbox (a held input keeps their credit); taken, the next go on in order.
- `an_in_order_input_holds_its_writer_whichever_lease_was_granted_first` (O-D5) — an in-order live input with no producer listed yet (its reader granted before its writer) holds like one with one; several listed spill.
- `a_live_input_never_holds_its_writers_back_and_spills_past_its_credit` — a live input takes every message at once whoever reads it, keeps the credit in memory, spills the rest to the lease's temporary directory, reads it back in order, and removes the spill; `Ended` reaches every input.
- `a_lone_in_order_input_of_one_writer_holds_its_edge_credit_until_its_rows_are_taken` (O-D5) — the lone in-order input of one writer keeps each message's edge credit (`fg_link::Owed`) until the message goes on: the writer's credit stays spent while nobody reads, and comes back as the rows come out in order.
- `a_held_input_never_stalls_the_messages_of_the_coordinator` — while a held input is unread, its writer's rows and a coordinator message still go in: the live router never stalls.
- `live_rows_of_several_writers_merge_by_pos_and_end_after_every_writer` — an ordered edge releases a row once no writer can still send a lower position; it ends after every writer's `End`.
- `an_arrival_order_input_ends_after_every_writer` — arrival order passes rows on as they come; an unlisted writer joins on its first message.
- `committed_rows_a_writer_passed_go_while_it_holds_a_later_one` — committed rows a@1, b@2 whose cells a writer computes: once it sends a's cell, a goes on while b's waits (a slow call holds back only the rows after it).
- `a_live_edge_that_broke_or_never_opened_fails_its_lease_never_ends_it` (O-D5) — a writer announced by `Push` holds the merge; an opened edge ends by its own `End`; the coordinator's `Ended` for an edge that never opened, or a broken edge's failed `Ended` (`serve::edge`), fails the lease `Gone`, never ends it.
- `a_row_and_its_cell_from_two_writers_at_one_position_go_as_one_row` — a row one writer adds and the cell another computes at the same `_pos` go as one row, the cell's non-NULL value set in.
- `a_fenced_writer_is_dropped_and_its_relet_alone_ends_the_edge` (core-model §3.5.5) — a writer's `Fence` (the coordinator sends it to the fenced gen's readers) drops its queued rows and every later message of it; its relet, announced by `Push`, alone releases the positions and ends the edge.

`crates/fg/src/tests/cli.rs` — **107 lines** (+ `cli_help.txt`)
- `cli_help_and_errors_are_golden` — `fg --help`, every subcommand's help and the parse-error wording equal golden (S2); `logs`, `pin` and `progress` are client calls only (not in cli.md).
- `every_command_parses_to_one_rpc_and_stubs_follow_the_table` — each of the 21 leaf commands of `cli::Cmd` parses and converts to an `Rpc` variant listed in `TABLE`, and every client `Rpc` is a Python method stub (S26).
- `sql_rows_print_as_table_csv_or_json` — `FG_SQL_FORMAT` picks aligned columns (NULL shown), CSV (quoted cells, empty null) or JSON lines; another value is refused naming the three.

`crates/fg/src/tests/tls.rs` — **31 lines** (MVP 5)
- `a_join_uri_round_trips_with_its_pin_last` — `fg-join:<token>@<address>/<pin>` parses back, with no token in a cluster without tokens; malformed URIs are refused.
- `a_join_trusts_only_the_pinned_ca` — the server presents its CA after its certificate; a probe with the CA's SPKI pin gets that CA, and another CA's pin is refused.

## MVP 3 — All op shapes

Scope: chunked 1→N; sources; streams as link chains (rerun, continue, restart after an edit, early cutoff, crash restart) and `_cursor`; `Table.of` and `.result`; `Batch` and OOM split; retries and failed rows; `keep=`, `refresh=` and `limit=`; row-local and set-based views; live joins; edits during runs; multi-writer tables; graphs; `Value` arguments.

### MVP 3 · Integration, Python — 1,313 lines, 71 tests

`tests/test_expand.py` — **374 lines**
- `children_ids_parents_and_order` — `key=` gives `_id`; without it `_id` is the parent `_id` plus an index; `_parent` and `_pos = P++[i]` follow parent order.
- `deleting_a_parent_removes_its_children` — and the children's downstream cells.
- `duplicate_child_id_fails_the_job_with_a_reason` — duplicates across parents, or a new parent yielding an existing id, fail naming both; a deleted parent's ids are free again. Conformance "Duplicate identity", generated half.
- `large_parent_streams_bounded_chunks_before_it_ends` — downstream rows commit before the parent returns; node memory and temp disk stay flat over 200k children.
- `interrupted_parent_keeps_its_chunks_and_restart_matches` — killing the worker near the end keeps the committed chunks; the restart gives the same children in the same order; the partial parent is never a hit.
- `keep_reuses_children_of_done_parents` — after a code change with `keep=`, done parents reuse every child and new parents run the new code.
- `sliced_refresh_replaces_children_and_removes_obsolete_ones` — only the selected parents recompute; their old extra children disappear.
- `unchanged_rerun_reads_no_rows` — a 1→N op and a column on its children rerun with nothing read.
- `async_generator_is_one_to_n_with_concurrency` — an async generator op expands with `concurrency=` in flight.
- `slow_parent_holds_back_no_other_parent` — other parents' children commit while one parent hangs.
- `test_children_read_a_column_computed_in_the_same_run` — an expand over a column another lease of its run computes follows it live and reads its values, not NULL.
- `appended_parents_read_their_computed_column_beside_an_n_to_1` — after an append, an expand over a computed column, beside an N→1 over the same table in both runs, reads the new parents' values, not NULL (test_properties incremental_equals_fresh).
- `parents_read_their_computed_column_beside_an_n_to_1_that_hits` — the same when the N→1's chain is a hit in the lease that computes the column.
- `children_read_a_column_beside_an_expansion_that_hits` — an expansion that hits ends before a slow column of its children in the same run; a 1→N over that column still reads every child's value (its first call starts before the second child's value is computed, so it reads over the live edge, not after a commit).
- `test_calls_are_recorded_like_row_ops` — expand calls land in `fg.calls` with `rows_in` parents and `rows_out` children; parents share calls.
- `test_parents_whose_values_changed_expand_again` — a literal sync that changes parents' values under the same ids leaves no child of an old value.
- `a_covered_parent_is_skipped_before_its_arguments_are_keyed` — a 1→N op over `(t.id, t.c)` covers its one parent while a sibling column of `t` fails; on the rerun the parent's rows arrive without `id`, and it is skipped before its call key reads them, so the run succeeds.

`tests/test_chains.py` — **121 lines** (a fast producer feeding a slow consumer, O-D5; each size runs in a fresh process so its peak RSS, with the cluster's processes in cluster mode, is the run's)
- `a_slow_consumer_bounds_its_producer` — a fast stream op A feeds a slow one B (a sleep per 256 rows) with 4 KiB rows, 2k then 20k rows (past the 64 MiB edge credit): A's lead over B stays within the credit, peak RSS of client, nodes and workers stays ≤ 1.2× as the input grows 10×, and B's output equals a plain run (rows the edge could not carry come from committed fragments). Embed and cluster.
- `a_slow_consumer_on_another_node_bounds_its_producer` — the same with A's worker on node-a and B's on node-b, so the edge crosses TCP (cluster only).

`tests/test_streams.py` — **385 lines** (every stateful call is a chain of links, core-model §2)
- `n_to_1_gives_a_value_and_n_to_m_a_table` — a stream consumer returns a `Value` (`p.get`) or yields a table.
- `each_iter_is_a_new_pass_in_table_order` — two passes each start at row 0 in `_pos` order. Conformance "Stream pass".
- `rerun_hits_every_link` — a rerun on unchanged input calls no user code, and `fg.calls` shows every link a hit.
- `append_continues_from_the_last_link` — after an append, the call restarts from its last checkpoint and reads only the new rows. Conformance "Continue".
- `edit_restarts_from_the_link_before_it` — editing or inserting a row a link read restarts from the link before; the output equals a fresh run. Conformance "Rewind".
- `checkpoints_are_state_not_output_rows` — a `resume=`-type yield is a checkpoint only: the output holds just the other yields.
- `a_delete_recomputes_the_later_links_in_one_call` — after a delete, each recomputed link ends at the state the next stored link starts from but reads other rows: one call runs them all, not a call per link.
- `grown_multi_pass_input_continues_from_its_last_link` — after an append to a two-pass call's input, the call restarts after its last link before pass 1 ended, and the output equals a fresh run. Conformance "Multiple passes" (approved).
- `early_stopped_stream_hits_after_an_append` — a call that stopped reading before the end is a hit after rows are appended past what it read (approved).
- `n_to_1_that_read_to_the_end_reads_an_append` — an N→1 call that read its input to the end runs again after an append and returns the new total (its lease is the input table's, which is not its own output).
- `crash_restarts_from_the_last_link` — with `resume=`, a killed call restarts after its last committed link and voids only rows after it; without `resume=` it is one link, so it restarts and replaces its yields.
- `restart_draws_what_a_fresh_run_drew` — a stream drawing random numbers per yield, killed after link j, yields exactly what an unkilled run yields; two stream calls draw independent numbers.
- `stream_oom_twice_in_one_link_fails_the_call` — one OOM restarts from the last link; a second in the same link fails.
- `source_yields_of_and_result` — a source yields metrics and checkpoints; `t.of(T)` selects exact types; `t.result` is the return value.
- `of_has_exactly_its_types_columns` — a generator yields `Metric` and `Weights`: `t.of(Metric)` and `t.of(Weights)` read as `_id` and exactly the type's fields, before any `Weights` row exists (its fields read as NULL) and after; both store in a run. A user view naming a misspelled column of the same output is still refused at definition.
- `value_arguments_resolve_live_or_committed` — a `Value` feeds per-row ops, sources and batched ops (one value per batch); consumers in the same job wait for it.
- `limit_caps_root_reads` — `limit=` caps editable and stream roots, takes the same rows in a stage, a stream and SQL, and enters the stream call's key.
- `row_plus_stream_reads_the_stream_per_row` — each row's call reads the whole stream; an unchanged rerun runs no op (no lease), and a change of the stream recomputes the rows.
- `each_row_and_pass_of_a_call_reads_the_stream_afresh` — rows of one call read the stream three times each (later passes replay the first): a row's edits of the records it read reach no later pass or row.
- `one_to_n_plus_stream_calls_each_parent_again_when_the_stream_changes` — an unchanged rerun runs no op; a change of the stream calls every parent again and leaves none of its old children.
- `yields_of_a_class_the_worker_cannot_import_rebuild` — downstream readers get records rebuilt from the stored struct.
- `version_as_of_a_call_is_what_it_read` — `FOR VERSION AS OF 'call-…'` reads the input versions the call read.

`tests/test_views.py` — **278 lines**
- `view_definition_rules_at_run` — a view without unique `_id`, or a stored `now()`, fails; `store=False` computes when read, once per query; dropping a table a view reads is refused.
- `row_local_view_streams_and_inherits_positions` — rows arrive before the input ends; `UNION ALL` arm k has `pos ++ [k]`.
- `order_by_view_positions_follow_query_order` (§4 #20) — the view's `_pos` follow its `ORDER BY`.
- `set_based_view_reads_committed_input_then_the_live_tail` — an aggregate over a listed live input gives the final result without waiting a commit round.
- `set_view_applies_deletes_and_updates_as_deltas` — a GROUP BY over a live input edited during the run changes only the touched groups, and equals the same SQL over the final table (Z-set deltas). The run lists `t` itself: listing only `t.y` selects the column and leaves `t` a fixed unlisted input (execution.md:10, :17), so listing `t` is how the edits become live.
- `min_max_survive_deleting_the_extreme` — deleting the row that holds a group's MAX (and another group's MIN) moves it to the next value; other groups are not recomputed.
- `duplicate_view_ids_fail_and_are_recorded` — the job fails and `fg.errors` names the id; a later run producing a duplicate fails too.
- `parent_and_id_joins_of_live_inputs_stream` — a join of a live copy to a live computed column emits as both sides arrive; a left join keeps childless parents; a copy's `_parent` is its source row's `_id` (model.md:29).
- `lookup_join_rejoins_only_changed_ids` — an edit re-emits only the touched ids; a row changed on both sides stays one row.
- `view_params_enter_the_key_and_bind_dates` — changing a param recomputes; dates bind as strings.
- `unknown_view_column_fails_before_any_op_runs` — planning names the column.
- `views_over_system_tables` — a stored view over `fg.calls` and `fg.errors` computes like any view.
- `reformatting_a_view_is_not_a_change` — whitespace and comment edits keep its key; leading comments become its `doc`.
- `an_empty_view_keeps_its_columns` — a view whose first run keeps no row still has its columns.
- `a_set_view_of_an_aggregate_without_retraction` — `first_value` (no `retract_batch`) groups take inserts directly.
- `a_view_runs_the_producer_of_a_table_with_no_rows_yet` — a view over an op table that never ran runs its producer, and that producer's own unrun input, in its job, also from another process (the writers' saved graphs; execution.md:12).
- `a_rerun_of_a_current_stored_view_reads_nothing` — a stored view whose definition and inputs are unchanged since the job that wrote it gets no lease on a rerun (no edge reads a row); an edit to its input makes the next run read it again, and the view holds the edited result.
- `a_live_view_reads_an_op_column_holding_nulls` — four times: 256 rows, a row op returning None for odd rows and a stored view over it in one run: the job succeeds and the view holds every row (a race hung the live edge).

`tests/test_writers.py` — **149 lines**
- `writers_from_two_scripts_keep_each_other_and_their_order` — each writer's rows keep `_source` and rank order.
- `redefining_a_writer_replaces_only_its_rows` — dropping a source table removes its rows from the writers' table.
- `writer_type_conflict_fails_naming_both` — at the second writer's definition, before any run; and a direct self-copy chain is rejected.
- `copied_row_joins_back_to_its_source_by_parent` — `_parent` of a copied row is the source `_id`.
- `row_added_to_an_earlier_writer_restarts_a_reader_from_the_link_before_it` — a stream reader of the table restarts from the link before the new row's position.
- `column_writers_copy_their_views_rows_with_the_column_as_value` — two writers each write an unnamed op's column over a `store=False` filtered view: the rows keep `_source`, `_parent` and rank order, the column is `value`, and a rerun replaces each writer's rows (definitions.md "Naming tables and writers").

`tests/test_failures.py` — **350 lines**
- `partial_result_keeps_successful_rows` — some rows fail; the job is `partial`; good rows commit and flow downstream. Conformance "Partial result".
- `all_failed_op_fails_the_job` — Conformance "All failed".
- `a_job_failure_outside_rows_leaves_an_error_row_naming_it` — a job failed by its commit (a view writing one `_id` twice) has an `fg.errors` row whose message names the cause.
- `retries_count_attempts_and_timeouts_fail_attempts` — `retries=3` is three attempts; a timeout is a failed attempt; `fg.errors` has one row with `attempts`.
- `failed_cell_drops_its_row_only_for_its_readers` — readers of the failed column skip the row and readers of other columns do not; nothing waits on it.
- `oom_splits_a_batch_and_keeps_its_siblings` — an OOM batch is split; successful siblings commit; a row that cannot fit alone is an error.
- `killed_worker_restarts_and_rows_commit_once` — also when a child process holds the worker's socket.
- `hanging_row_holds_up_no_other_row` — other rows commit while one row waits for its timeout.
- `cancel_stops_retry_waits_and_blocked_user_code` — cancel during a backoff wait or a blocking C call ends promptly.
- `each_distinct_traceback_is_stored_once` — 1,000 equal failures store one traceback, and the message shows without a second query.
- `logs_capture_stdout_stderr_and_logging_per_op` — print, logging and raw fd writes reach `job.logs`, filtered by op; `follow` ends at the terminal state.
- `a_batch_op_with_the_wrong_reply_names_the_op_and_the_counts` — a batch op returning too few values or a generator fails its rows with a message naming the op and both counts.
- `logs_cover_every_driver_and_lines_outside_calls` — over every op shape (`robust_shapes.SHAPES`), each call's line is an `fg.logs` row of its op and `job.logs(op=)` yields it; a line printed at import (outside any call) has its worker and op null.
- `fg_calls_record_each_calls_op_and_args` — `args['k']` is filled; `fg.calls.op_key` equals `fg.ops.op_key`. (contracts.md: the `calls` dataset lands in M3)

`tests/test_batch.py` — **98 lines**
- `batch_receives_lists_and_never_runs_one_by_one` — every call gets a list ≤ `max_items`.
- `cost_packs_by_max_cost` — a column or callable cost, computed by the worker, packs within `max_cost`.
- `cost_column_is_checked_against_schemas` — a cost naming no numeric column fails before any op runs; a column that is None so far runs.
- `a_plain_row_op_grows_its_calls_to_1024_rows` — a plain per-row op over 10k rows makes at most 10k/1024 + 26 calls (`fg.calls`), the largest of at least 1024 rows.

`tests/test_cache_options.py` — **323 lines**
- `keep_maps_new_code_to_old_cells` — kept keys persist into later runs, survive a second change, and take the code that computed the cells.
- `keep_works_for_every_shape_after_a_refactor` — table: per-row, 1→N, stream with `resume=`, `by=`, rank group, loop and actor; after renaming or splitting the function with the same output, `keep=` reuses every cell, link and checkpoint, and new input runs the new code from the kept state. A rank group's old rows keep their order within the output, and each rank's new rows follow in its own block, so they may sort before another rank's old rows (core-model, Blocks); its content equals a fresh run's.
- `refresh_recomputes_and_replaces_entries` — the old entries no longer hit.
- `sliced_refresh_recomputes_only_its_rows_and_their_readers` — `refresh={op: view}` with string ids.
- `sample_isolation_refuses_limited_input` (§4 #30) — a full run over a limited stored result is refused as incomplete. Conformance "Sample isolation".
- `limited_rerun_keeps_its_columns_and_a_full_run_reuses_hits` — per-row hits are reused; a whole-sample call is not a hit.
- `cell_computed_on_a_slice_hits_for_the_full_table` — a cell computed through a view or limit is a hit for the full table.

`tests/test_graphs.py` — **142 lines**
- `graph_output_runs_only_the_inner_steps_it_reads` — one branch, or one nested graph's output, runs only its chain.
- `graph_returns_dicts_and_tuples_and_is_one_box` — `fg.ops` records the graph, and inner steps that changed recompute.
- `op_in_a_graph_and_as_a_column_runs_once_per_row` — one cell per row across both uses.
- `trainer_in_a_graph_fills_its_named_yields_when_its_result_is_listed` — listing `.result` runs the call and its named yields.

`tests/test_edits_during_runs.py` — **82 lines**
- `edits_during_a_run_reach_its_outputs` — an update and a delete during a run show in the final committed outputs, with no stale cell.
- `append_then_view_and_n_to_1_never_read_a_null_cell` — consumers never see a row before its cells.
- `listed_table_read_directly_and_through_an_unlisted_op_is_refused` — the planning error names both paths.

### MVP 3 · Integration, Rust — 390 lines, 8 tests

`crates/fg-embed/tests/streams.rs` — **329 lines**
- `a_worker_killed_mid_call_restarts_and_rewrites_its_rows` — a stream call with no resume, sent as Python's worker sends `running` with resume unset (into a hidden table keyed by `id`, copied into `o`): user-keyed dicts and, every 2 rows, a `Seen` record, yields of one type held together until the type changes; its worker exits at row 4 at once and restarts in the node, with manifest PUTs slowed so each round builds on the one in flight: the output is a fresh run's, records in place, with no `_id written twice`.
- `parent_call_key_change_aborts_expansion_only_then` (§4 #6) — with `t` listed (a listed editable input is live, execution.md), relabelling a parent mid-expansion keeps going (`o` never shrinks while it doubles); changing an argument column drops unsent chunks and voids after the sent ones.
- `refresh_voids_are_deletes_and_cascade` (§4 #40) — refresh voids flow as table deltas to every reader.
- `restart_voids_after_the_restart_link_then_appends` (§4 #10) — a call restarted after link k voids `[block, >k]` and writes later links under higher k; no row is replaced in place.
- `early_cutoff_keeps_later_links_and_their_rows` — an edit that leaves link k's state digest unchanged recomputes link k only; links after it hit and keep their rows and stamps.
- `set_view_needs_no_commit_wait` — a set-based view over a live feed reads committed fragments and the spilled tail in one pass.

`crates/fg-embed/tests/joins.rs` — **113 lines**
- `fixed_side_join_spills_to_a_node_run` (§4 #22) — a fixed side larger than memory is spilled to a node-local key-map run and probed.
- `live_join_waits_for_both_sides` — a join of two live inputs (on the source ids: a writer's ids are `a/2`) emits only matched rows, in l's `_pos` order; it holds r's publish stream (`publish/<gen>/<table id>`, the id from the catalog) so l commits alone.

`crates/fg-embed/tests/views.rs` — **163 lines**
- `a_view_reads_the_cells_its_job_computes` — a fresh column and a view reading it in one job: every view row has its cell, typed, in order (the view is granted before the writer).
- `a_view_types_a_column_by_its_first_value` — a column whose first cells are all NULL (untyped) types the view by its first value, not NULL.
- `a_view_widens_a_column_that_later_holds_floats` — a column whose first cells are ints and later ones floats: the row-local view plans again over the floats, and no value is cast down.
- `a_view_types_a_list_column_by_its_first_item` — a list column whose first cells are all `[]` (`List(Null)`) types the view by its first item; the empty lists stay empty.
- `a_view_reads_the_cell_an_update_recomputes` — an update drops a row's cell and re-inserts it in a later fragment; the next run's view takes the recomputed cell, though that fragment is read after the others.

`crates/fg-embed/tests/oom.rs` — **132 lines**
- `oom_sources_classify_alike` — table over real worker processes: `MemoryError`, CUDA OOM text and a foreign SIGKILL all split the batch (siblings keep their values) and fail a lone row once: as `MemoryError` when user code raised it, as `OutOfMemory` (errors.md) when a kill ended the worker (risk 11). The RSS monitor over `memory=` is `budget.rs`'s unit test.
- `rows_ahead_of_a_running_row_commit` — after the input ends, rows computed ahead of a row still running commit within the commit interval. Its worker sends the rows finished before the held one first, as the Python worker does (`Finished`), so a call of rows 4 and 5 commits 4.

### MVP 3 · Unit, Python — 120 lines, 5 tests

`python/tests/test_graph_wrapper.py` — **67 lines**
- `graph_rejects_input_mutation` — adding, replacing or deleting an input column fails and leaves the table unchanged, even when the wiring function raises later (api-consistency §2).
- `graph_returns_the_wiring_result` — the result is unchanged, and tables created inside still work.

`python/tests/test_worker_streams.py` — **203 lines**
- `a_stream_sends_its_yields_before_it_waits_for_more_input`, `a_slow_source_sends_each_yield_held_past_the_hold_time` — live readers see yields without waiting for a full batch; `a_quick_source_sends_its_yields_in_one_batch` — a fast generator's yields go out as one batch (one fragment), not one per 1024, and a batch also closes at `YIELD_BYTES`; `a_yielded_record_is_typed_by_its_dataclass_annotations`.
- `each_iter_opens_a_pass` — the worker records a pass per `iter()` with consumed offsets.
- `a_per_row_call_over_a_stream_answers_each_row_in_a_batch` — a row op taking a stream (`below(t.x, s)`) reads a pass per row and answers in `Batch`es like any row op, not chain `Return`s.
- `a_stream_call_ends_saying_whether_it_read_its_end` — a stream call ends with `Return{read}`: its rows plus one when it read its end, not when it stopped early.
- `checkpoint_is_the_last_yield_of_the_resume_type` — a later yield of another type does not replace it.
- `worker_reseeds_at_each_closed_link` — after link k closes, and at a restart after link k, the worker reseeds from link k's key, before a user `resume=` restores its own generator state.

`python/tests/test_bundle.py` — **268 lines**
- `run_uploads_the_reached_source_and_lockfile_as_one_canonical_tar_zst` — `run` packs the reached source and the lockfile as one canonical tar.zst blob, named by its hash.
- `worker_unpacks_the_bundle_once_and_loads_a_main_script_from_it` — a worker unpacks a bundle once per hash and imports ops defined in a `__main__` script (as `__fg_main__`).
- `a_pooled_worker_drops_the_modules_of_its_previous_bundle` — a call naming another bundle replaces the previous one on `sys.path` and drops its modules, so the new job's code loads.
- `sql_and_get_send_the_definitions_no_run_has_submitted` — `sql` and `get` carry the handle's pending IR (definitions.md:61).
- `run_meta_names_the_git_commit_and_a_hash_of_uncommitted_changes` — `JobMeta.git_commit` and `git_dirty_hash` (fg.jobs).
- `a_directory_blob_is_a_canonical_tar_that_unpacks_on_use` — a directory `Path` encodes as a canonical tar (K21; times do not change its hash) and reads back as a directory, unpacked on first use (`blob / name`).
- `a_blob_keeps_its_file_name_through_encode_and_decode` — a blob cell carries the file name it was made from; a decoded blob's `.name` (and its filled file) is that name, and an untouched blob encodes to the same cell.
- `a_main_script_ships_what_its_ops_reach_as_values` — the bundled `__main__` part loads the op's function (defined under `if`) with the argv value it read in the client, and nothing the op does not reach (`show`, `job`, an unread lock); an op reading a lock fails naming `'locked' reads 'LOCK'`; a lambda made inside a function that reads the lock ships pickled, not its maker.
- `a_main_script_ships_its_cache_helpers_as_the_same_bytes_each_launch` — two launches of a script with a dataclass ship byte-identical parts (class tracker ids from content, not random), so a rerun uploads no bundle; the dataclass's tracker id is the same in the bundle and in an entry's `pickle=`, so a worker loads it once; loaded where `__main__` lacks them, its recursive `functools.cache` helper and dataclass work.

### MVP 3 · Unit, Rust — 984 lines, 28 tests

`crates/fg-logic/src/tests/chain.rs` — **141 lines**
- `first_missing_link_decision` — table: rerun on the same input → `Hit`; append → `From(last link)`; code change or `refresh=` → `From(0)`; a full run over a sample misses its `End(limit)` link; a grown multi-pass input → `From(last link before pass 1 ended)`; a call that stopped early → `Hit` after an append; without `resume=` there is one link.
- `killed_call_restarts_after_its_last_committed_link` (§4 #14) — a call that did not return, with committed links, restarts after the last one, not from zero.
- `insert_misses_the_link_that_read_its_position` (§4 #26) — an insert or edit at position x misses the link whose ranges contain x; every earlier link hits.
- `a_delete_misses_only_the_link_that_read_the_row` (§4 #23) — a deleted row misses only a link whose read span holds it, so a `by=` bucket skips the rows of other buckets between its links; an insert there misses the next link.
- `f4_finds_deleted_and_rekeyed_parents` (§4 #25) — deleted and call-key-changed parents give prefix voids; a relabelled parent does not.
- `early_cutoff_rekeys_from_state_digests` — a recomputed link with an equal state digest makes the next unchanged link hit; with a different digest every later link misses; `by=` never cuts off.
- `link_keys_and_input_digests` — the link key hashes the op key, the previous state digest and the input digest; the input digest covers stamps, cell keys, producer tags, `End` and `limit=`; stamps follow the §2 rules per writer and survive compaction.

`crates/fg-coordinator/src/tests/chains.rs` — **362 lines**
- `a_warm_rerun_of_a_returned_stream_makes_no_lease` — a stream whose chains returned after reading their inputs at today's heads is a hit (streaming.md): the rerun makes no lease and no store request; the versions its own job committed after its lease's planned head (the cells it read live, `resume::returned`) still hit, another job's runs it; an input read at an older version runs it, starting its chains at link 0; a run under another `limit=` runs it afresh, its chains stale (no link holds, not even by cutoff).
- `a_rerun_starts_its_stored_chains_where_they_stopped` (R24) — a round stores a part's chains and links; a rerun's lease carries each stored chain of its ops with its block, `from` (after the last link of a returned chain), every stored link and `state_at` of each checkpoint.
- `a_code_change_supersedes_the_old_keys_chains_rank_groups_too` — a lease of an op under a new key lists, in `LeaseState.stale`, the stored chains (rank group chains too) of the same op name under the old key with their rows.
- `a_value_streams_lease_carries_its_stored_chain` — a value's call over a stream is a chain: its lease carries the stored chain, so a rerun after an append past what it read is a hit (`from` after its returning link); a link that read the end restarts at link 0, though the value runs in its input table's lease.
- `a_code_change_in_one_loop_member_restarts_every_member` — in a loop's lease, a code change of one member makes every member's chain stale (each read the others' old rows): all go to `LeaseState.stale` and none resumes.

`crates/fg-logic/src/tests/view.rs` — **90 lines**
- `view_inputs_resolve_to_listed_producer_edges` (§4 #16) — a view reads the live edges of listed producers and the committed state of others.
- `graph_selection_expands_groups` — selecting a graph output includes its inner unstored steps and nothing else.

`crates/fg-logic/src/tests/shape.rs` — **80 lines**
- `shape_refusal_rules` — table: `keep` with sequence refresh, not run or no earlier key for the same output; refresh of an op not run; mapping refresh to a non-view; `Table.result` on expansion, writers or `by=`; unknown cost column; a listed table read directly and through an unlisted per-row op; writer type conflict; self-copy chain.

`crates/fg-logic/src/tests/voids.rs` — **50 lines**
- `restart_voids_by_kind` (§4 #9) — table: a restart after link k voids `[block, >k]`; a chain returning at link n voids links above n; a parent with n < c voids `P++[n..)`; `From(0)` voids every link of the old call.

`crates/fg-store/src/tests/classify.rs` — **100 lines**
- `a_view_over_one_not_yet_stored_plans_after_it` — views registered in turn until none more plans: a view over another listed before it plans with its columns and `_pos`; one with a missing field is returned.
- `classifier_table` (§4 #21) — table: filter and projection, `UNION ALL` arms, parent and id joins, fixed lookups, aggregates, distinct, window and order, narrowed row-local queries; a view's inputs: stored system datasets but not catalog tables, and a pinned read as `t@v` with its version bound from params; a view reading itself, at any version, names as written.

`crates/fg-store/src/tests/keep.rs` — **55 lines**
- `a_cell_reads_its_fragment_and_the_current_runs_of_its_inputs` — `files_read`: the fragment, then the shown runs of the computed columns the recipe reads (old keys and other columns not).
- `keep_is_an_o1_key_set_alias` (§4 #44) — recording `keep=` writes one alias row; mask, coverage and probes accept the set; a miss on the new key tries the kept keys.

`crates/fg-node/src/tests/batcher.rs` — **96 lines**
- `packs_by_items_cost_and_wait` — a bounded window sorted by cost; `max_items`, `max_cost` and `max_wait_ms`; a row op packs its rows per call.
- `concurrency_shrinks_on_oom_and_grows_on_success` — the slot limit follows OOMs and successes.
- `a_timed_out_call_gives_up_its_worker` — a call past its timeout fails as `TimeoutError` and its stuck worker takes no next call; a call's time (`Limit::timed`) is the worker's `Stats.worker_s`, else from its open stream, so a cold slot's worker start never shrinks the rows per call.
- `rows_per_call_double_at_each_cut_while_the_last_call_returned_quick` — `Limit::cut`: while the last call returned quick, each new call doubles the rows per call up to 65,536 (calls of 1,024 rows idled workers between round trips) without waiting for a call of each size to return (a quick call's time per row no longer caps the step); a call past quick stops the growth.
- `a_call_holds_at_most_call_bytes_of_its_input` — `batcher::fit`: a call's input rows stay within 64 MiB (four 15 MiB rows); a larger row is a call of its own; small rows leave the time bound to decide.

`crates/fg-node/src/tests/flight.rs` — **273 lines**
- `a_row_failing_inside_a_call_is_retried_alone` — a row a call reports failed goes again alone; its siblings keep the call's values.
- `a_row_op_retries_failed_rows_together_and_never_splits_a_raised_call` — a row op's failed rows go again in one call per attempt, and a call that raises as a whole (the op fails to load) is retried whole, never halved: 6 calls, not about 2n.
- `a_timeout_in_a_call_of_rows_calls_each_row_alone` — no halving after a timeout: each row goes alone, and rows per call start over.
- `oom_halves_and_keeps_siblings` — and an all-failed batch splits too.
- `a_call_failing_mid_way_keeps_its_answered_rows_and_hands_the_rest` — a call over several rows failing (a timeout) while one row runs: the rows it answered stand, the running row has spent an attempt, and the rows after it go to calls of their own; no answered row runs again.
- `a_slow_row_never_makes_the_rows_after_it_run_twice` — a column's call over three rows whose first runs 400 ms, on a worker that never gives rows up: all three run once, in that call (the node hands no row on its own).
- `the_rows_a_worker_gave_up_behind_a_slow_row_go_to_calls_of_their_own` — the same worker sending `Gave(1)` after 200 ms: rows 2 and 3 go to calls of their own, each row runs once and has its value.
- `ordered_says_when_it_is_idle_without_taking_its_tasks` — `Ordered::idle` waits for running tasks without taking them, so a lease ending behind a slow slice still commits each interval.
- `a_held_task_holds_back_only_its_release_not_later_work` — a slow task frees its work permit when its work ends; later tasks keep working, and release behind it.
- `a_call_queued_behind_a_slow_row_gives_up_every_row_to_a_call_of_its_own` — a call of one row hands off too: a worker whose turn did not come within `SLOW` (a row before it hangs) gives up from row 0, and the row goes to a call of its own.

`crates/fg-node/src/tests/expand.rs` — **400 lines**
- `a_copy_writer_never_ends_its_table_edge_at_its_source_end` — two copy writers in one lease: the first source's `End` does not go downstream (it would end live readers' edge before the second writer's rows); the lease's edge ends when its push closes.
- `split_keeps_both_limits_and_holds_nothing` — yields are sliced within `CHUNK_ROWS` and `CHUNK_BYTES` (the one fragment rule), never held back for more.
- `one_to_n_retry_reconciles_from_first_mismatch` (§4 #32) — committed children `[0, c)` are skipped; from the first mismatching `_id` the tail is voided and rewritten.
- `partial_parent_is_not_a_hit` — only `done(n)` hits.
- `parents_stream_chunks_in_order_and_a_retry_rewrites_nothing_it_sent` — with one worker, chunks leave in parent and `_pos` order (with more, any parent's chunk leaves when ready: `slow_parent_holds_back_no_other_parent`).
- `a_deleted_parent_voids_its_children_running_ended_or_committed` — a running call stops; ended and committed children are voided; a void of one running parent's position waits, vetted, for the row's next version.
- `small_parents_share_one_fragment_and_each_is_done_after_it_lands` — 10 parents of 1–10 children write one 55-row fragment, in `_pos` order.
- `many_parents_share_calls_and_each_keeps_its_children_order_and_retry` — 2,000 quick parents take at most 1 call per 16 parents; each parent's children arrive once and in order, and a parent failing inside a shared call retries alone; a call sends its parents' children together, each tagged with its parent.
- `a_slow_parent_hands_the_parents_after_it_to_calls_of_their_own` — the parents a worker gave up (`Gave`) behind one that holds go to calls of their own, not held back by it.

`crates/fg-node/src/tests/reuse.rs` — **213 lines**
- `covered_parents_keep_their_children_but_refreshed_ones` — a fragment expanded under this op's recipe, or one it keeps, calls none of its parents but `refresh=` ones; a new fragment's parents run; a failed parent leaves the lease's fragments unexpanded.
- `a_fragment_whose_read_column_moved_is_expanded_again` — a covered fragment whose read column moved since it was expanded (an edit that kept its id) runs its parents again; a move of an unread column, or one at another version, does not.
- `a_redefined_read_column_reopens_its_expansion` — a fragment expanded under the recipe as read (with the current recipe of the computed column it reads, `keys::read_recipes`) keeps its children; once that column has another recipe, at the same Lance version, or when it was expanded before the column was computed, its parents run again.
- `a_live_covered_fragment_is_never_opened_and_stays_expanded` — a live input fragment expanded under an accepted recipe is in the driver's `skips` (the feed never opens it) and is recorded expanded at the lease's version unread; with `refresh=`, or once the fragment is no longer live, it is not skipped.

`crates/fg-node/src/tests/pass.rs` — **258 lines** (what a Range call reads again)
- `a_single_stream_call_takes_no_input_before_its_worker_opens_its_pass` (O-D5) — a call of one stream whose worker has not opened its pass yet holds its first row and takes no next event (the rest wait in the feed with their edge credit) while the lease's rounds go on; once the pass opens, it sends the row and takes the next.
- `a_per_row_call_over_a_stream_is_fed_each_pass_it_opens` — a per-row or 1→N call naming a stream (`Call.streams`) has each `Pass` it opens answered from the store at the lease version (`pass::Feeds`, the chain's `forward`); the caller sees only the answer.
- `unreported_live_rows_keep_only_their_hashes` — rows sent to the worker and not yet reported read keep only a copy of their `_pos` and `__fg_h`, never the decoded rows they slice, so live rows within the hold are never read from the store.
- `a_small_value_rides_its_record_with_no_blob` — a reduce's value of at most 4 KiB of IPC is held in its record (`ValueAt::Inline`); no blob is put.
- `an_edit_of_a_row_a_closed_link_read_reopens_the_chain_at_that_link` — an edit of a row a closed link read reopens the chain at that link from the checkpoint before it, once its writers' mark passed the row, reads the edited row and the store's later rows again, and voids the replaced links' rows.
- `held_rows_of_one_file_join_the_last_event_up_to_64_rows` — rows held for a replay (`rewind::replayable`) join the last held event of their input and file until it has 64 rows, in order; another file starts its own event; the hold still counts each event's bytes (`speed_loop_memory_bounded`: a loop's one-row events cost their bytes, not arrays per event).

`crates/fg-node/src/tests/range.rs` — **385 lines**
- `several_yields_before_each_checkpoint_close_one_link_per_checkpoint`, `an_edit_of_a_row_the_open_link_read_restarts_the_call_with_the_edited_row` (the edit's rows in their own column order).
- `range_driver_closes_links_and_restarts_after_one` — links close only at checkpoints, end of pass or end of input, never at batch boundaries; a restart in the job keeps its block, voids `[block, >k]` and continues at k+1. A run started after the stored returning link calls and voids nothing.
- `recomputed_links_that_read_other_rows_run_in_one_call` — after a delete, each recomputed link ends at the state the next stored link starts from but reads other rows: the call runs on and compares at its next checkpoint (a hit keeps the stored link), one call for all of them.
- `link_part_depends_on_everything_read` (§4 #8) — a link part names every live file its read ranges passed.
- `retry_policy_by_split` — per-row failed rows retry up to `retries`; a stream restarts after its last committed link.
- `rows_of_a_stream_the_call_has_not_opened_queue_without_blocking_the_lease` — rows of an input whose pass the worker has not opened wait in the call; the feed goes on (a value reading m then t beside m's writer).
- `a_bucket_whose_rows_all_left_restarts_and_voids_its_rows` — a `by=` bucket with stored links whose rows all left the input restarts on the input's end and voids its rows (an emptied input leaves no old groups).

`crates/fg-node/src/tests/zset.rs` — **84 lines**
- `arm_void_resolves_to_addresses` — a void of the driving input's positions P on a `UNION ALL` view is the arm voids "prefix P, last element k": it resolves to the `_id`s at `P ++ [k]`, voids their addresses and goes on downstream; a set-based view refuses a void that carries no old rows.
- `a_long_follow_spills_the_positions_of_its_rows` (REVIEW #5) — a view driver under a 1-byte spill budget keeps no written row's `_id`/`_pos` in memory, and a void of positions still finds the spilled rows.

`crates/fg-node/src/tests/view.rs` — **400 lines**
- `view_driver_stores_rows_and_voids_them_by_id` — a view's +1 rows are stored and its −1 rows void their addresses by `_id`; a −1 row the SQL drops (it lacks a cell of this job) still drops the view's row at its position, so the row's +1 replaces it; an update's +1 that comes before its −1 (same `_id` and `_pos`) is stored and that −1 voids the old row, while a +1 of a held `_id` at another `_pos` fails as written twice; a −1 of a row never written fails.
- `a_live_join_delta_comes_out_in_pos_order` — a delta of one side finds the other side's rows in its own order; a row-local view's rows come out in `_pos` order, as a stored fragment keeps them.
- `parent_index_evicts_on_advanced` (§4 #31) — the children buffer drops entries once `Advanced` passes P, so it stays bounded.
- `zset_weights_through_linear_ops_and_aggregates` — table: filter, project, `UNION ALL` and fixed-side joins pass weights (`UNION ALL` arms come out in `_pos` order, as a fragment keeps); COUNT, SUM, AVG and VAR apply ±1; an update is −old/+new; a group at weight 0 becomes a delete; each touched group is one upsert per chunk; an all-null column (a computed column with no cell yet) reads as its declared type.
- `left_join_beside_another_swaps_padded_rows` — a LEFT join next to an inner one: a change to its unkept side reaches the rows its keys touch through both joins and swaps their padded rows both ways.
- `live_left_join_swaps_padded_rows` — a LEFT join of two live inputs: a first match gives −padded +joined, a key with no kept row gives nothing, deleting the last matches brings the padded row back.
- `min_max_recompute_only_when_the_extreme_goes` — a −1 of a non-extreme row keeps the running value; a −1 of the extreme recomputes that group alone from stored rows plus the live tail.
- `a_view_of_fixed_sides_alone_runs_whole` — a view with no live input runs its SQL once at the end over the fixed sides (not the empty tables it planned on), each row at `[block, i]`.
- `a_later_record_type_brings_its_columns_and_lacks_the_others` — a row-local view over one live input plans again with a column a later batch brings; a column a batch lacks reads as NULL.

## MVP 4 — Continuous

Scope: `follow=True`; loops; `by=`; `count=N` groups; actors.

### MVP 4 · Integration, Python — 1,020 lines, 42 tests

`tests/test_follow.py` — **216 lines**
- `follow_reads_listed_and_unlisted_editable_tables_live` — appends reach outputs without a new job.
- `a_follow_run_of_an_up_to_date_column_stays_live` — `follow=True` over a column whose every cell is a hit still runs, and computes a row appended after it starts (streaming.md: until cancellation).
- `follow_derived_rows_follow_deletes` — and so does a view whose `_id` is an expression.
- `follow_update_replaces_a_row_of_a_view_filtered_on_a_computed_column` — an update reaches a view over the job's own column as one replaced row; the job keeps running.
- `follow_restarts_from_the_link_before_an_edited_row` — the stream's output equals a fresh run.
- `follow_keeps_a_join_with_live_fixes_up_to_date` — a fix changes only the joined rows it touches.
- `follow_never_shows_an_appended_row_without_its_cells` — readers see the row and its cells in one version.
- `follow_over_fg_calls_passes_each_record_once` — appended system records are inputs, each read once.
- `follow_job_inputs_name_every_version_read` — `fg.jobs.inputs` grows with each version followed.
- `never_ending_source_runs_downstream_per_tick` — downstream rows commit while the source runs.
- `continuous_job_survives_a_node_restart` — after the lease holder is killed and restarted, rows appended with new values (not cache hits) are each computed once: 10 `double` calls in all.
- `follow_keeps_a_group_by_over_an_unlisted_editable_table_up_to_date` (§4 #17) — appends, updates and deletes reach the aggregate as Z-set deltas; it always equals the same SQL over the table's committed state.
- `group_by_over_an_endless_op_output_runs` — a GROUP BY over a never-ending source updates per tick instead of being refused (approved).
- `chain_of_views_streams_without_commit_waits` — a chain of 5 set views over a followed table reflects an append in the last view within one commit round of the append, not five.

`tests/test_loops.py` — **164 lines**
- `rl_loop_runs_as_one_node_and_ends_when_the_trainer_returns` — listing any member runs the component; a rerun is a hit.
- `loop_closed_through_sql_by_name_has_the_same_key` — closing through a view gives the same loop key, and the loop runs to the trainer's end (the same policy rows).
- `killed_loop_restarts_from_its_last_link` — after a worker kill, every member restarts from the loop's last link (the trainer from its checkpoint); no member's restart invalidates another.
- `co_training_trainers_read_each_other` — two trainers in one loop exchange checkpoints and both end.
- `per_row_op_reads_a_live_stream_inside_a_loop` — a per-row member computes on rows as they arrive.
- `loop_finishes_on_a_node_with_little_memory` — under a 512 MB node budget the loop ends without OOM.
- `loop_children_order_by_production` — a 1→N member feeding its own input writes `[block, i]` positions under its writer's rank, in production order, by the general order rule.

`tests/test_by.py` — **144 lines**
- `by_routes_each_key_to_one_call_and_reads_in_table_order` — readers see table order, not completion order.
- `by_append_continues_each_bucket_from_its_last_link` — after an append, the continued buckets equal a fresh run.
- `delete_restarts_only_its_bucket` (§4 #23) — a delete routed by its old key restarts one bucket's chain, and the others read nothing again.
- `buckets_move_with_their_state_when_a_process_dies` — and keys do not depend on `count`: the rerun under another `count` is checked as a full hit directly (no call in its job, the same call keys, the same output).
- `thousand_keys_run_and_continue_and_a_hot_key_is_one_process` — 1,000 keys finish; one hot key stays on one process; bucket b runs on process b mod `count`.

`tests/test_ranks.py` — **116 lines**
- `count_sets_rank_env_and_all_reduce_ends` — `RANK`, `WORLD_SIZE`, `LOCAL_RANK`, `PEERS`, `MASTER_ADDR` and `MASTER_PORT` are set; a gloo all-reduce ends; the process environment still works.
- `group_size_is_in_the_op_key` — changing `count` re-keys and placement changes do not.
- `dead_rank_restarts_the_whole_group` — killing one rank (on another node in cluster mode) restarts all N after the last group link, with a fresh `PEERS`; all ranks draw from the group's seed.
- `more_ranks_than_rows_still_gives_rank_zero_a_row` — and `Table.result` is rank 0's return.
- `a_group_no_node_holds_spans_nodes_and_commits_once` (cluster) — ranks that each take a node's CPUs run on two nodes, meet in one all-reduce, and get rows `j mod N` from one reader; rank 1 ends 3 s later, and `o` still gets one version.

`tests/test_actors.py` — **374 lines**
- `test_calls_in_flight_take_no_thread_each` — a handle waits for an idle actor's calls with one thread, however many are sent.
- `test_a_handle_keeps_only_the_calls_stop_still_needs` — after 300 answered calls a handle holds at most two; with `resume=` it holds the calls since the last answered checkpoint, which `stop` still names.
- `actor_is_lazy` — `p.actor` starts nothing until the first call. Conformance "Actor laziness".
- `a_session_builds_its_open_request_once` — 50 calls build the `ActorOpen` IR (op key, bundle, workers) once, not per call.
- `a_session_builds_its_open_request_once` — 50 calls build the `ActorOpen` IR (op key, bundle, workers) once, not per call.
- `actor_name_of_another_table_is_refused` — and so is a second local handle with that name.
- `calls_run_in_order_and_futures_decode` — replies decode with blobs as `Path`s; a raised method re-raises its type or `RuntimeError`, and the state stays; `result(timeout)` raises `TimeoutError` and the call continues.
- `call_log_is_a_table_at_its_committed_version` — another job reads the log `[block, seq]` with method, args and reply, which SQL reads as text (`{k: 1}`, `1`); history is in `fg.calls`.
- `at_most_64_unanswered_sends_and_64_mib_of_arguments` — the 65th send (a batch of calls of one method, or a call alone) blocks until a reply; 10,000 calls of one method go in batches; one oversized call proceeds alone.
- `a_batch_answers_each_call_with_its_own_value_or_error` — calls of one method sent as one batch each get their own value or raised error (a multi-line message whole); the log has a row per call.
- `attempts_follow_retries` — with `retries=2`, a call that always fails records two attempts. Conformance "Attempt count".
- `actor_crash_raises_in_flight_calls_and_restarts_from_its_last_link` (§4 #19) — after a process or node kill, every call in flight raises `FieldgraphError` at once; the actor restarts by itself from its last checkpoint (fresh without `resume=`), so state changes since then are lost; later calls work and none raises for the crash; no log id repeats. Conformance "Actor crash" (approved: no replay, no delayed error).
- `a_stopped_actor_starts_again_from_its_last_checkpoint` — after `stop()`, the next call starts the actor from its last checkpoint, not from init; each session logs in its own block, so no log id repeats.
- `resume_reply_commits_before_it_returns` — a checkpoint reply is in the log when its `Future` resolves.
- `stop_answers_sent_calls_and_names_unsaved_ones` — `stop()` answers prior calls; with calls after the last checkpoint it raises naming them; `with` calls `stop()`.
- `idle_stop_only_after_a_checkpoint` — `idle="1s"` stops only right after a checkpoint reply; `idle=None` keeps the process.
- `one_handle_drives_an_actor` — a second driving handle is refused; readers of the log are not.
- `calls_go_straight_to_the_node_and_relay_when_unreachable` — with the node port blocked, calls relay through the coordinator.
- `count_k_actor_runs_every_call_on_every_rank` — rank 0 replies, rank 1 runs the call too (possibly after the reply), and the ranks restart together.
- `cancel_fails_calls_in_flight_and_a_dead_client_leaves_calls_committed` — committed calls stay in the log.
- `count_k_actor_ranks_are_a_rank_group` — a `count=2` actor's ranks start with `RANK` 0 and 1, `WORLD_SIZE` 2 and one `PEERS`; rank 0 replies.

### MVP 4 · Integration, Rust — 160 lines, 8 tests

`crates/fg-embed/tests/loops.rs` — **137 lines**
- `a_loop_flows_live_before_any_commit_round` — with a 1 h commit interval the trainer/actor loop still runs and ends: each chain gets a first round at lease start (`engine::stages`).
- `loop_parts_commit_in_one_round_across_tables` — mutually dependent parts on two tables of a loop commit together.
- `a_loop_closed_through_sql_by_name_ends` — a trainer reading a stored view of the actor's table closes the loop through SQL: the view member writes its own table (the loop lease's table is a column's, else a view's) and its rows carry row stamps, so the trainer reads them and the loop ends.
- `a_loop_with_a_column_member_ends` — a stored column on the actor's table joins the loop lease; the actor hands its rows to the column's Cell only, and the trainer, a loop member, takes them from the Cell, so the loop ends.
- `a_loop_with_a_column_and_a_view_member_ends` — with that column and a view member reading the actor's table, the view writes its own table (no `_id` written twice) and takes the actor's rows from the Cell, so the trainer reads the view and the loop ends.
- `arrival_order_link_records_one_range_per_producer` — endless, loop and `count=N` links keep one `_pos` range per producer in the link record, not in `_cursor` (O7).

`crates/fg-embed/tests/follow.rs` — **83 lines**
- `notices_reach_the_follower_in_commit_order` — two edit notices sent reversed are applied in commit order.
- `follow_turns_commits_into_void_events` — deletes in a followed table reach the feed as `Void` events.

### MVP 4 · Unit, Python — 50 lines, 1 test

`python/tests/test_actor_validation.py` — **88 lines**
- `actor_definition_rules` — table: a non-class op; `batch`, `by`, `stream` or `concurrency>1`; public generator methods; class `stop`, `__enter__` or `__exit__`; unknown or private method names raise `AttributeError`; method signatures bind without `self`.

### MVP 4 · Unit, Rust — 303 lines, 11 tests

`crates/fg-logic/src/tests/loops.rs` — **138 lines**
- `loop_internal_reads_never_invalidate` (§4 #15) — a retraction inside a loop does not cascade into a rewind of the loop.
- `loop_key_covers_members_and_external_inputs` — changing a member or an external input changes the loop key.
- `group_restarts_after_the_last_group_link` (§4 #28) — group link m closes only when every rank has yielded checkpoint m; a restart starts all ranks after the last such link and voids each rank's rows after it.
- `rows_written_in_a_loop_use_block_positions` (§4 #13) — every row written inside a loop component, a 1→N member's children included, gets `[block, i]`, so positions never nest per turn.
- `bucket_of_is_hash_mod_p_per_row` (§4 #29) — the routing is per row; shards are not assumed aligned.
- `by_positions_come_from_the_last_input_read` — `[input pos] ++ [bucket, i]`, with `[−∞]` before the first read (O5).

`crates/fg-logic/src/tests/follow.rs` — **50 lines**
- `follow_and_loop_refusals` — table: live-live joins, window functions and `LIMIT` over endless op outputs; completion waits inside loops or downstream of endless producers; a call reading its own live output as a stream; a per-row op reading its own table live; init values that add a completion dependency. A GROUP BY over live input is accepted.

`crates/fg-node/src/tests/actor.rs` — **264 lines**
- `actor_limits_and_idle_rules` — 64 calls and 64 MiB of retained arguments; idle stop is allowed only right after a checkpoint or with no calls since it.
- `crash_fails_in_flight_calls_and_restarts_from_the_last_link` — on process death every pending future fails at once; the restart passes `resume=<last link's checkpoint>` or nothing, under a new generation; `seq` continues; no later call carries an error.
- `the_log_rows_of_a_round_are_one_fragment` — three calls answered with no checkpoint write their log rows as one batch, at the round's end.
- `actor_route_calls_retry_per_the_ops_retries` — the worker runs a raising call up to `retries` attempts, each raised one ending with `Stats` alone; the node answers the last attempt's reply or error and its `fg.calls` row counts the attempts.
- `calls_go_to_the_worker_before_the_oldest_is_answered` — every queued call is sent to the worker while the first is still unanswered (pipelined, `actor.call` at one RTT each).
- `a_batch_of_calls_is_one_worker_message_one_calls_record_and_a_log_row_per_call` — an `ActorCall` of 3 rows reaches the worker as one message, is answered by one `Return`, writes one `fg.calls` record and log rows at seqs 0, 1, 2; the next seq is 3.

`crates/fg-node/src/tests/ranks.rs` — **132 lines**
- `a_dead_rank_fails_its_lease_so_the_group_is_relet_even_when_idle` — a rank's process dying while no call is in flight ends its lease `Transient`, without a restart in the lease.
- `a_rank_above_zero_runs_each_call_and_logs_nothing` — rank 1 answers each call; its sink gets no rows or records.
- `a_failed_rank_ends_its_lease_instead_of_retrying_in_its_process` — a rank's (or a loop member's) lost call ends its lease with `Transient`, with no second attempt in its process.

`crates/fg-coordinator/src/tests/groups.rs` — **242 lines**
- `count_n_grants_all_slots_or_none` — with N−1 free slots nothing starts; blocks for all ranks come with the grant.
- `count_member_fences_its_group` — fencing one rank fences all N.
- `a_rows_group_lease_keeps_a_block_per_rank` — a rows group's one lease takes N fresh blocks at each relet.
- `steals_spread_to_a_joining_node_and_empty_a_removed_one` — an idle node that joins takes half of a fragment-partitioned lease by steal (not a fence); `cluster rm` stops leasing to the node and steals what it holds, which goes out under new gens.
- `scale_and_drain` — `fg worker scale` sends each node that runs the worker its new count and refuses a worker no node runs; `cluster rm` sends the node `Drain` and leases nothing more to it (the node drains its newest processes: `live_scaling_grows_slots_and_drains_the_newest`). The removed node's certificate stops admitting it and the token it joined with is revoked (`Fleet::forget`; `a_removed_node_cannot_join_again`).
- `a_count_no_one_node_holds_is_split_over_the_nodes_and_every_part_is_placed` — a count split places its first share under the lock it was cut under, and every fragment goes out.
- `a_lease_waiting_on_a_full_node_runs_when_the_other_lease_ends` — a lease end frees its node's capacity and places the waiting leases.

## MVP 5 — Operations

Scope: GC, compaction and indexes; catalog snapshots and the coordinator lease; progress, status and top; preflight; `profile=` sizing; the memory monitor; per-call temp dirs; `p.diagram`; join tokens and SSH-managed nodes; optional FUSE; the control commands (`fg cancel`, `fg retry`, `fg doctor`, `fg cache gc`, `fg worker scale` and live scaling, `fg cluster rm`); CUDA IPC handles and `gpu_seconds`. This MVP also adds the use-case suite from invariants.md.

### MVP 5 · Integration, Python — 860 lines, 39 tests

`tests/test_gc.py` — **209 lines**
- `gc_retention_keeps_latest_pinned_running_and_window` — `p.gc()` with `FG_RETENTION=0` keeps the latest versions, pinned and running jobs' needs, and returns every report key.
- `gc_of_a_table_removes_its_old_versions_now` — a later `FOR VERSION AS OF` the old version raises `VersionGone`; versions pointed into by stored views stay.
- `drop_and_gc_of_a_job` — `p.drop(job)` removes its history and is refused while it runs or owns a latest version; `p.gc(job)` then removes its versions.
- `gc_keeps_bundles_and_blobs_that_cache_entries_need` — unreferenced blobs and files no version names go; a blob a queued part names stays.
- `gc_drops_removed_columns_and_their_cells` — switching back to the old recipe afterwards recomputes and never reads another recipe's value.
- `fg_gc_and_project_rm_on_a_cluster` — `fg gc` applies retention on the coordinator; `fg project rm` removes a project and refuses one with running jobs.

`tests/test_admin.py` — **326 lines**
- `progress_shows_known_totals_before_prefetch` — 8,192 done of 23,112 known rows; unknown live totals stay NULL; rolling rates and ETA are filled.
- `status_top_nodes_leases_errors_are_sql_views` — each command prints its view and `--json` equals the SQL it runs; `fg errors --group-by exception|dataset --limit N` groups failures.
- `preflight_fails_before_launch` — a missing secret fails in < 1 s with no worker started; a removed working directory fails at preflight, not at env install.
- `profile_never_changes_keys_and_explicit_workers_win` — `profile="io"` sizes implicit workers and an op with no profile gets the default `cpu` sizing (one process per CPU); an explicit `p.worker` overrides it; `fg.ops.op_key` is unchanged. One job per profile (io alone fills the worker cap), its calls held until every slot runs one (`env_ops.gathered`).
- `memory_is_enforced_without_writable_cgroups` — under `fg node --memory 2GB` with no writable cgroup, a worker tree over `memory=` is killed and its row reports `OutOfMemory`.
- `call_temp_dirs_are_removed_after_cancel_and_worker_death` — active calls' dirs stay; orphans are swept at node start.
- `diagram_draws_without_running` — `p.diagram` returns boxes, edges, groups and two preview rows, starts no worker, marks current, data-behind and code-behind steps, and draws no CTE names; a 500-node graph takes under 1 s.
- `a_long_chain_checks_only_assignments_that_read_outside_it` — of 500 chained `t[...] =` assignments only the first (it reads `big.x`, which the handle does not define) asks the server to check; the others read only columns already checked, so the chain builds in linear time (bound 5 s); a column reading a missing input is still refused at assignment.
- `fg_graph_and_fg_edges_show_what_a_job_ran` — job counters, steps that never ran, writers other scripts added, and `starved_s`, `saturated_s` and `blocked_s` that say where time went.
- `edges_count_what_reruns_and_appends_read` — `fg.edges.read` is 0 for a rerun and the appended rows' count after an append.
- `edges_count_one_to_n_and_n_to_one_reads_under_op_names` — a 1→N op and an N→1 call each show the 4 rows they read, no edge end has a `_<hash>` name, and `fg graph JOB` prints the same JSON as `--json`.
- `fuse_mount_serves_filename_reads` (`@requires_fuse`) — ffmpeg seeks and `mmap` go through the range path.

`tests/test_admin_nodes.py` — **174 lines** (`@cluster_only`)
- `joined_and_ssh_nodes_serve_jobs` — `fg cluster token` mints a join URI; `fg node join` with its CA pin adds a node and a wrong pin is refused; `fg cluster add ssh://` to a rootless sshd (its own host key, sessions in a temp HOME) installs and tunnels a node that serves a job, and `cluster rm` ends it.
- `a_removed_node_cannot_join_again` — in a cluster with tokens, `fg cluster token` mints a node token into the URI; after `fg cluster rm` the node drains and leaves, and joining again with the same URI is refused as revoked.
- `fg_update_moves_the_cluster_version` — the owner-authorized update restarts the coordinator; nodes update after their work drains: from a wheel of the next patch version, the reply names it and the old coordinator, then every node and the coordinator run it and a job succeeds.

`tests/test_control.py` — **227 lines** (cli.md "Required control surface"; `@cluster_only` except `fg cache gc`, cancel and progress)
- `fg_cancel_matches_job_cancel` — `fg cancel JOB` leaves the job `cancelled`, committed rows stay, and no worker runs it.
- `fg_retry_reruns_failed_work_only` — after a partial job, `fg retry JOB` recomputes only failed rows and every done row hits; `--only-errors` skips rows that never ran; `--filter "exception = 'TimeoutError'"` retries only matching calls; `--workers 1` runs one process and keeps every key.
- `fg_doctor_reports_each_check` — one line per check (store access, coordinator ownership, secret decryption, TLS, cgroup limits, disk headroom, stale commits, orphaned caches); a revoked store credential fails its line and the exit code; `--json` holds the same lines.
- `fg_cache_gc_reclaims_orphans_only` — orphaned temp dirs, unused env dirs and bundles of a dropped project go; a running job's dirs and caches stay.
- `fg_worker_scale_grows_and_drains_without_killing_calls` — scaling 2→4→1 during a job adds processes, then drains the excess; every call has one attempt and every row commits once (benchmarks.md "Scale 32→52 and 56→32", scaled).
- `fg_cluster_rm_drains_and_disconnects_a_node` — the node gets no new lease, its leases move, every row commits once, then it disconnects and its token is refused.
- `cancel_stops_work_and_keeps_committed_rows` — after `cancel`, the status is `cancelled`, committed rows remain, and no worker process runs the job. Embed and cluster.
- `progress_snapshot_counts_add_up` — the progress columns and types hold; `pending = max(0, rows_in-done-cached-failed)`; a consumed progress `Result` keeps its captured counters; another process attached with `p.job(id)` reads the same counters. Embed and cluster.

`tests/test_gpu.py` — **103 lines** (`@requires_gpu`)
- `cuda_tensors_pass_between_local_ops_by_ipc` — a CUDA tensor from one op reaches the next op on the same machine as a tensor on the same device, with no device-to-host copy counted; an unstored column never leaves the GPU.
- `stored_and_remote_reads_get_one_host_copy` — the stored cell, SQL and a reader on another node get equal host values from one copy per value.
- `device_refs_release_and_never_leak` — after the job, and after a reader crashes mid-call, the producer's GPU memory returns to its baseline; a producer killed before its reader opens the ref makes the reader retry and succeed.
- `gpu_call_reports_gpu_seconds` — `fg.calls.gpu_seconds` of a GPU op is above 0 and at most its call time; a CPU op records 0.

`tests/test_recovery.py` — **240 lines** (`@cluster_only`)
- `second_coordinator_is_refused_with_the_holders_identity` — and `--force-takeover` prints its warning. (The TTL wait is `store_lease_by_conditional_put` on `FakeClock`.)
- `fresh_host_restores_from_snapshot_and_readopts_newer_rounds` — after the host is deleted, a new server on the store passes `PRAGMA quick_check`, keeps tokens and job metadata (a client token and a job made after the snapshot too: the edit log), and shows rounds committed after the snapshot, including a recipe, a new table, a rename, a drop and a dropped name reused after it (catalog edits replayed).
- `interrupted_snapshot_upload_keeps_the_previous_head` — a failed upload leaves `head.json` at the old snapshot, and restore works.
- `clean_shutdown_takes_a_snapshot` — SIGTERM snapshots the catalog: a job recorded after the last periodic snapshot survives losing the host.
- `compaction_keeps_hits_order_and_coverage` — after compaction, reruns are all hits with nothing read, `ORDER BY _pos` is unchanged, and a deleted row stays deleted.
- `index_serves_lookups_and_keeps_the_cache` — `index=` makes `=`, `IN` and range lookups touch one page; changing `index=` keeps keys; a bad column fails before work.

`tests/test_use_cases.py` — **215 lines** (scaled happy stories from invariants.md)
- `speech_pipeline_recomputes_only_what_changed` — a scrape → download → transcribe → cut → score chain over fakes: adding a dataset, editing a row, and changing the scorer each recompute only their part.
- `prepare_then_train_then_finetune_on_unread_rows` — a trainer streams a prepared table, checkpoints, and continues later on only the rows it never read.
- `develop_and_debug_loop` — a failing row shows in `fg.errors`; a fix with `refresh=` recomputes it; `keep=` on a log-only change recomputes nothing.
- `examples_and_skill_snippets_run_as_written` — every file in `examples/` and every code block in `skills/fieldgraph` runs against a fresh store.
- `examples_and_skill_snippets_are_found` — a checkout without `examples/*.py`, `SKILL.md` or skill snippets fails (REVIEW #7).

### MVP 5 · Integration, Rust — 274 lines, 7 tests

`crates/fg-embed/tests/maintenance.rs` — **221 lines**
- `compaction_swaps_files_and_remaps_entries_in_one_txn` (§4 #43) — `_id`, cache, blob and `index=` entries hit through the new files in the same version; no entry points at a removed file.
- `compaction_never_touches_a_fragment_under_an_open_lease` — the planner skips fragments with open cell writers; a later void still lands.
- `system_ops_do_not_delay_user_leases` — compaction and run merges use their own slot budget (risk 12).

`crates/fg-store/tests/gc_memory.rs` — **67 lines** (its own binary: the process peak is the test's)
- `gc_live_sets_stream_without_an_in_memory_set` — GC over 10M blob cells named by hash only peaks under 48 MiB, O(runs × page): the hashes are located a chunk at a time (one set of even their 16-byte keys takes over 150 MiB).

`crates/fg-store/tests/ownership.rs` — **116 lines** (`FaultStore` and `FakeClock`)
- `store_lease_by_conditional_put` — table: acquire, renew every 10 s by one conditional PUT and no other request, stop committing at TTL − 5 s, an expired lease taken over, a heartbeat failure, a stale writer refused, clean release; the heartbeat returns once commits must stop.
- `snapshot_holds_no_write_lock_during_upload` — commits proceed while a blocked snapshot upload is in flight.
- `an_idle_catalog_is_snapshotted_once` — a snapshot tick after no commit makes no request; the next commit is snapshotted at the next seq.
- `a_forced_takeover_stops_the_old_holder_without_conditional_writes` — on a local-disk store the displaced holder's next renewal reads the lock and is refused.

### MVP 5 · Unit, Rust — 922 lines, 21 tests

`crates/fg-store/src/tests/gc.rs` — **234 lines**
- `sweep_keeps_what_kept_versions_name` — a sweep deletes the files and manifests no kept version reads, keeps a cell run a kept run hits, and deletes them in one DeleteObjects call; an unnamed pack goes a sweep after its mark.
- `a_sweep_deletes_the_deletion_files_only_removed_versions_name` — vectors past 64 KiB live in files: a sweep deletes the one only a removed version names and keeps the head's, though inline-only tables read no manifest (requests.md `gc.local`).
- `gc_eligibility_table` — table: retention window, pinned jobs, running inputs, cursors, open leases, latest versions (none for a dropped table), `FG_RETENTION=0`, targeted table, cache and job collection.

`crates/fg-store/src/tests/compact.rs` — **150 lines**
- `compaction_folds_live_rows_and_newest_cells` — live rows and the newest cell of each; the written fragments carry index runs for the table's `index=` (the index build for rows written before it), a computed column's from its cells.
- `compaction_plan_folds_runs_and_sizes_fragments` — fold once a fragment has more than 8 runs; 2M-row targets, rising to 4M past 200 kB manifests, under the 256 MiB estimate; fragments group within their size tier (rows within 8×), so a compacted fragment is not rewritten with the small ones after it.
- `a_compaction_keeps_deletes_made_after_it_read` — a delete committed between a compaction's read and its commit maps onto the rewritten fragment (`rebased`) and is deleted in the compaction's round: the voided row does not come back; a stored link's rows follow the rewrite (`moved`), runs split where a row was deleted before it read.
- `a_rewrite_of_a_table_with_no_version_rewrites_nothing` — a round widening a table that was dropped meanwhile (a view's relet) rewrites nothing and asks for no ids; `rewrite_all` counts its ids from the files it read.

`crates/fg-store/src/tests/snapshot.rs` — **91 lines**
- `head_advances_by_conditional_write_only` — a lost race on `head.json` keeps the winner's snapshot.
- `the_head_brings_its_snapshot_in_the_same_round_trip` — the head's snapshot copy is read beside `head.json`; a copy of another seq is not taken.
- `an_empty_catalog_recovers_from_the_head_and_a_used_one_stays` — `recover` restores the head into an empty catalog only.
- `a_fresh_host_replays_the_edit_log_past_its_snapshot_in_order` — a token, its revoke and the rename of a table that never had data, logged after the snapshot, come back in order; an object the snapshot covers is not replayed.

`crates/fg-store/src/tests/reconcile.rs` — **132 lines**
- `reconcile_overwrites_lance_past_the_head` — a version past the reconciled head is rewritten with the head's content; complete newer rounds are re-adopted from `{job, round}` properties; the `files`, `rounds`, `tables` and `blocks/<t>` counters rise past every id the store holds, including an orphaned table's.
- `reconcile_replays_catalog_edits_in_round_order` — a recipe, a rename, a drop and the dropped name's reuse after the snapshot come back from the manifests' `fg.catalog` edits, round by round; the reused name's versions continue the name's.
- `a_cell_only_tables_edits_ride_the_rounds_other_manifest` — a table changed only by cell runs and catalog edits keeps its Lance version: its edits ride the manifest of another table of the round, and reconcile replays them onto it.

`crates/fg-store/src/tests/index.rs` — **42 lines**
- `index_keys_order_for_eq_in_and_ranges` — an 8-byte order-preserving prefix plus an 8-byte hash answers `=`, `IN` and ranges, re-checking collisions.

`crates/fg-node/src/tests/budget.rs` — **106 lines** (`fake_cgroup` trees)
- `cgroup_limits_v1_v2_and_ancestors` — table: fractional quota (61.4 CPUs on 128 threads), the tightest ancestor memory, no writable cgroup (one INFO line, still starts).
- `profile_sizing_table` — io: 2 per CPU, ≤ 128, ≤ 2 GB; cpu: 1 per CPU, ≤ 4 GB; gpu: 1 per GPU; implicit workers share the memory other workers left; thread-pool variables follow the worker's CPUs.
- `throttle_at_80_percent` — RSS, temp disk or ingest queue depth over target blocks new concurrency, and in-flight calls continue.

`crates/fg-node/src/tests/slots.rs` — **116 lines** (`Slots` and the call temp dirs of `tmpdir.rs`)
- `call_tmpdir_lifecycle` — created per call, removed when its stream closes, swept at startup, active dirs protected.
- `a_failed_background_start_fails_its_slots_first_call_with_its_error` — a worker that fails to start fails the slot's first call with the start's own error, and the slot stays down.

`crates/fg-node/src/tests/env.rs` — **63 lines**
- `bundle_is_fetched_once_checked_and_held_against_gc` — a bundle is fetched once per hash (or taken from the lease's bytes, no read), hash-checked, refuses absolute or `..` paths; gc keeps a held bundle's tar, its unpacked dir and live staging dirs.

`crates/fg-node/src/tests/serve.rs` — **31 lines**
- `actor_calls_reach_the_driver_until_the_gen_closes` — `actor/<name>/<seq>/<ticket>` streams reach the actor driver while its gen is open, and are refused after.

`crates/fg-coordinator/src/tests/metrics.rs` — **132 lines** (`FakeClock`)
- `a_live_leases_workers_reach_fg_workers_without_a_round` — a beating node's workers reach `fg.workers` within `blocks::unrecorded_wait` (1 s and a commit interval, at most 2 s) while a lease that commits nothing (an actor) still runs.
- `a_beat_that_only_flips_idle_and_running_changes_no_fg_workers_row` — `fg.workers` shows idle and running workers alike, so a beat that only flips them leaves no row to write (requests.md `run.chain`, `follow.*`: no transaction of its own).
- `stall_detected_after_60_s_without_a_commit` — `STALL DETECTED` appears at 60 s for an active table, and never for an idle one.
- `rolling_rates_and_eta` — 5- and 15-minute rates and the measured ETA from sampled counters.
- `an_ended_jobs_progress_survives_a_restart` — an ended job's progress rows come from the final counts in its catalog row, after the coordinator restarts too.
- `progress_has_the_contract_columns_and_pending_adds_up` — `Job.progress` has exactly op, rows_in, done, cached, pending, failed, throughput and workers; pending = rows_in − done − cached − failed; throughput is done per elapsed second.

`crates/fg-coordinator/src/tests/system.rs` — **156 lines**
- `a_bad_index_column_is_refused_at_definition` — `index=` on a missing column or an unindexable type (a list) fails at definition, naming the column and type; a good one is recorded.
- `small_fragments_get_one_compaction_and_a_failed_one_is_not_retried` — two concurrent checks over 8+ small fragments lease one `Compact`, with no workers; once it failed, the table gets no other on its own.
- `a_compaction_yields_to_a_user_lease_granted_over_its_fragments` — a compaction commits alone; a user lease granted over one of its fragments, or a job still planning on its table, makes it yield (its parts dropped); it is cancelled, not failed, so the table is compacted again once the lease ends; an append since it read does not make it yield, a delete does.
- `a_per_row_lease_computes_only_the_fragments_its_columns_lack` — a per-row lease's region holds the fragments lacking coverage of its column, not the covered ones, so a compaction of those goes on beside it.

`crates/fg-coordinator/src/tests/preflight.rs` — **68 lines**
- `preflight_checks` — table: secret decryption, environment capacity (fail or warn), pinned working directories; all checks run in one pass before leasing, and a failing submit makes no job and no lease.
- `a_rows_rank_group_waits_only_when_the_cluster_cannot_hold_its_ranks` — two ranks span two one-GPU nodes; three wait, saying why.

`crates/fg-coordinator/src/tests/placement.rs` — **30 lines**
- `a_count_reserves_each_process_and_spreads_over_nodes` — a lease reserves `count` × cpu (a rank lease one process); a count no node holds spreads over the fitting nodes, fewest leases first, capped at what they hold, none when no node holds one; fragments go to the shares in proportion, at least one each, and a region with too few fragments stays one part.

`crates/fg-node/src/tests/gpu.rs` — **54 lines**
- `device_refs_route_local_and_copy_otherwise` — table: a reader on the same machine gets the `DeviceRef`; a stored cell, a remote reader and SQL get the one host copy; a hit carries no ref; pins release on the last local release or on a reader's death; a dead producer turns an unopened ref into a transient error.

`crates/fg-coordinator/src/tests/control.rs` — **400 lines** (72 of them MVP 1, 72 MVP 2)
- `a_writer_over_a_missing_input_column_is_refused_before_its_table_exists` — `Check` (a column recipe as it is assigned) refuses a read of a column t lacks; `DefineWriter` checks the source graph first: a read of a column t lacks is refused and no table is created; a column defined but not yet computed is definable.
- `warm_rerun_makes_no_lease_and_no_store_request` (MVP 1) — a covered rerun ends at once with one notice, no lease and no store request; a plain rerun's rows set no edit-log deadline, so none is written later either.
- `client_append_by_write_grant` (MVP 2, O-D5, O-D7) — `Append` with no rows gets a writer gen, ids, one block and a PUT target per file; its part is acked after its round, and closing its publish stream ends the gen.
- `tokens_are_checked_minted_and_revoked` (MVP 2) — hosts and a policy only on node tokens, an owner with no organization, a policy that parses; a minted secret opens its stored token until it is revoked. `fg update latest` answers the running version; a version not installed is refused (MVP 5).
- `column_and_table_renames_drops_and_deletes` (MVP 1) — computed-column rename and delete, an input column renamed in place (its Lance field, after fresh fragment ids so every reader recomputes), table rename and drop; refused for missing, system or taken names and while a running job writes the table.
- `drop_cache_retires_the_ops_cells_so_the_next_reader_computes` (MVP 1) — `drop cache:<op>` retires that op's live cell runs (not another op's) and its columns' coverage at a new table version; the old version still lists them; an unknown op is `NotFound`.
- `a_client_locates_a_blob_and_reads_a_range_of_it` (MVP 2) — `GetBlob` answers where a blob is and its length (`NotFound` when no pack holds it); a `blob/` stream on the client link answers a `BlobGet` with `BlobInfo`, only the range, and `End`; a range past the blob's end is clipped to it.
- `diagram_gc_and_retention` — `FG_RETENTION` parsing (seven days unset); a diagram of a submitted graph; `gc` of a target table removes its old versions without the age window and keeps the latest.
- `retry_selection_and_doctor_checks` — a retry is a new job from the record's graph, options, code and workers (`--workers` sets their count); `--only-errors` and `--filter` give each op a slice of the calls `fg.errors` recorded; `doctor` reads nodes, budgets, stalls and the catalog and writes nothing.
- `secrets_and_store_keys_seal_under_the_state_key` — `seal.key` is made once with mode 0600 and read on restart; with no key `secret set` fails; a set secret is stored sealed, opens for preflight, and `store ls` shows a store's key only as present.
- (warm test) a query's `ir` makes its pending column definitions readable by that query only: null until the column has cells.

`crates/fg-logic/src/tests/diagram.rs` — **40 lines**
- `diagram_boxes_edges_and_groups` — one box per step and view, edges with shape labels, graph groups; CTE names are not boxes.

## Request and round-trip counts ([requests.md](requests.md)) — 260 lines, 5 tests (+60 helper lines)

Each test is table-driven over the rows of [requests.md](requests.md). A shared parser reads the expected values from that file by row `id`, so the numbers live only there. A count test starts each case from the requests.md fixture, takes the request log, primes or clears the disk and footer caches (`warm` or `cold`), then acts. The commit interval is longer than the deadline, so exactly one round runs, at job end. Placement is pinned to one node.

`crates/fg-embed/tests/requests.rs` — **160 lines** (MVP 1)
- `local_requests_match_requests_md` — one case per `.local` row of `open`, `table`, `edit`, `run` (no fan-in), `job`, `sql` (no index), `get`, `part` and `round`. Each case asserts exact G/P/L/H/D from the `FaultStore` log, catalog transactions, and Link messages by kind (Lease, Part, Ack, Notice, Fence) from the in-memory carrier; a row off its target lists each store request. `open` is what `fg.project` does: `Embed::open`, `Open` (the root marker's claim) and the node's hello. The worker (this test binary, re-executed) sends its harness banner nowhere, so `fg.logs` stays empty as the fixture's.

`crates/fg-embed/tests/requests_shapes.rs` — **184 lines** (MVP 3)
- `shape_requests_match_requests_md` — rows `run.fanin`, `sql.index`, `expand.*` and `resume.*`.

`crates/fg-embed/tests/requests_live.rs` — **194 lines** (MVP 4)
- `live_requests_match_requests_md` — rows `follow.append`, `follow.views5`, `actor.call` and `actor.ckpt` are exactly their targets, counted as in `requests.rs`: an append under a warm `follow=True` run of `y` (and 5 views of `t.y`), to its round's Ack and every view's new head (from the catalog), when all 101 rows of `t.y` and of each view are committed (none is left outside the window); one warm actor call, plain or checkpointing, to its reply.

`crates/fg-embed/tests/requests_ops.rs` — **130 lines** (MVP 5)
- `ops_requests_match_requests_md` — rows `restore`, `gc` and `compact` are exactly their targets: a fresh host's lease ‖ newest snapshot and `recover`, one round past the snapshot; `gc t` of 10 old versions; a compaction of 8 fragments with their `y` runs, from its held Lease to its Ack.

`tests/test_requests.py` — **154 lines** (MVP 2, `@cluster_only`)
- `cluster_requests_match_requests_md` — the `.cluster` rows shipped by MVP 2, plus `blob.cold` (every request of a cold run over a blob, so any location probe counts, against `run.cold` plus `blob.cold`), `blob.cached` and `node.loss`. It counts G/P/L/H/D from the moto log (no row may exceed its target; rows below it are printed). Link messages are asserted only in Rust, where the counts are the same by construction. Each act starts once no job runs, so a background compaction is not counted in the next row.

`tests/requests_ops.py` — **10 lines** (helper)
- The ops of `table.op` and the computed fixtures, in a module of their own: their code bundle differs from the one `run.cold` stores, so each row pays only its own bundle PUT.

Helper growth, counted here:
- `fg-testkit` +30: `Op::Head`, apart from a failed GET; multipart create, part and complete logged as PUTs; `Counts` by kind; the requests.md parser.
- `tests/conftest.py` +15: moto counts by method, and the same parser.
- `benches/speed/_kit.py` +15: `rtts(case)` warms connections, then times the case at 0 ms and at 150 ms. It asserts `(t₁₅₀ − t₀) / 150 ms ≤ target + 0.5`, which cancels compute. Rows marked `+ interval` also subtract the coordinator's recorded round wait.
- Product code, not test lines: a per-kind message counter on the in-memory carrier's `Faults`, about 20 lines within `fg-link`'s budget.

**Budget** (owner decision):
- This plan adds 430 lines: 200 Rust, 60 Python, 60 helpers, 70 `baselines.py`, and 40 more in `test_shapes.py` and `test_ops_overhead.py`.
- It replaces 135: `test_rtt.py` −75, `test_actor_follow.py` −25, `test_blobs.py` −20 (`repeated_slice_is_served_from_cache`, `stat_size_without_download`), and `keymap.rs` −15 (`cold_probe_is_one_parallel_round`).
- Net, it adds **+295**, so the plan total becomes **15,362**. Without `tests/test_requests.py` and the conftest parser (Rust counts only, cluster RTTs in the speed suite), the net is +220 and the total **15,287**.
- Either way the total is over the 15,000 cap, so the owner sets the cap.
- The shared-helper table and the MVP 1 unit and MVP 2 integration headers carry these figures. The Summary table, the per-crate table and the Rules line ("15,067 lines … 35 lines of headroom") are not updated yet; the owner updates them with the cap. The Checks bullet "15,067 is under the 15,000 cap" was already false before this change.

## Speed suite (MVP 2 onward) — 600 lines, 15 tests

Per [benchmarks.md](benchmarks.md) and [requests.md](requests.md). Each check measures its floor in the same run (raw TCP through the proxy, raw PUT, memcpy). Its plain-script baseline comes from `baselines.py`. A check asserts the ratio, ≥ 75–80%, and stores the result with its assumptions. Every check runs at 0 ms and at 150 ms per hop. Opt-in only: `-m speed`.

`benches/speed/test_link.py` — **165 lines** (MVP 2)
- `link_reaches_line_rate_at_150ms` — TCP+TLS Link at 0% and 1% netem loss reaches ≥ 80% of raw TCP and of the old `Pipe` figure (risk 2): a cluster client's read of 64 MiB against raw TCP of the same bytes on one connection and on 16 (the old `Pipe` striped a bulk read, one connection per 3 MiB of its window).
- `shared_memory_link_reaches_memcpy_floor` — unix+memfd moves Arrow batches at ≥ 80% of memcpy.

`benches/speed/test_rtt.py` — **100 lines** (MVP 2)
- `round_trips_match_requests_md` — one case per requests.md row shipped by MVP 2, in both modes, including `node.loss` (the consumer's return to the live tail). Each case asserts the measured RTTs are ≤ the row's target + 0.5. Next to them it records the `baselines.py` RTTs and requests for the same row.

`benches/speed/baselines.py` — **70 lines** (MVP 2)
- No test of its own. It holds one plain function per requests.md group (edits, run, SQL and `get`, blobs, streams, actors), written with boto3, pyarrow and sqlite3 or psycopg, against the same moto server and proxy. `rtts(case)` asserts that each function's measured requests and RTTs match the row's `plain` column (+0.5). That keeps the doc's arithmetic honest.

`benches/speed/test_throughput.py` — **132 lines** (MVP 2)
- `ingest_reaches_put_floor` — append and blob upload at ≥ 75% of the raw PUT floor, with the 128 MiB window, at 150 ms.
- `per_row_overhead_vs_plain_script` — a 1→1 op over 1M rows within the ratio of a plain multiprocessing script writing the same Lance output.
- `scan_and_sql_reach_read_floor` — `ORDER BY _pos` scan and an aggregate at ≥ 80% of a raw Lance scan.
- `a_large_file_uploads_with_flat_memory` — one 1 GiB and one 4 GiB file (`FG_BIG_FILE_GIB`, 10 for the full check) stored as a `Path` cell in a fresh process: peak RSS at 4 GiB ≤ 1 GiB's + 256 MiB, and bytes/s ≥ 75% of `cp` + fsync.

`benches/speed/test_shapes.py` — **174 lines** (MVP 3)
- `round_trips_of_shapes` — `round_trips_match_requests_md` over the MVP 3 rows: `run.fanin`, `sql.index`, `expand.*` (the archive's first child) and `resume.*`.
- `archive_expansion_stays_flat` — a scaled 40 GB archive expansion keeps memory and temp disk flat and reaches the ratio of a plain extractor.
- `ordered_merge_under_skew` — reorder-buffer spill under skewed leases; `Advanced` marks flow at least once per commit interval (risk 3).
- `cell_run_overlay_read_cost` — newest-per-offset across 8 runs against a single-file take (risk 4).

`benches/speed/test_actor_follow.py` — **69 lines** (MVP 4)
- `round_trips_of_live_paths` — `round_trips_match_requests_md` over `follow.*` and `actor.*`: an actor call pipelines 64 calls at one RTT each; a checkpoint reply is risk 9; an append reaches a derived row.

`benches/speed/test_ops_overhead.py` — **156 lines** (MVP 5)
- `round_trips_of_recovery` — `round_trips_match_requests_md` over `restore.*`, `gc.*` and `compact.*`.
- `snapshot_and_lease_cost_under_5_percent` — sustained ingest with snapshots and lease renewal on vs off: commit p50/p99 within 5%, with the measurement uncertainty reported.
- `cold_key_map_probe_at_scale` — a scaled 1B-key map: one parallel round per cold probe (risk 5).
- `id_merge_join_cpu_per_round` — CPU per round at 100 simulated nodes stays within the round interval (risk 6).

`crates/fg-coordinator/tests/id_join.rs` — **64 lines** (MVP 5, opt-in: `--ignored`, run in release by `test_ops_overhead.py`)
- `id_merge_join_cpu_per_round` — `validate::ids` over 1M `_id`s from 100 simulated nodes, even and skewed (one node holds half), with 1% committed hits; prints seconds per round.

## Speed: what a user waits for (latency and incremental cost at scale) — 26 tests

What a user feels, measured on the release build, each against a floor taken in the same run. Latency floors are a plain script doing the same work (process start, import, call, Lance write) plus the round trips [requests.md](requests.md) lists × the link RTT; checks pass at ≥ 75% of the floor (wall time ≤ floor / 0.75). "Flat" means the 1M-row figure is ≤ 1.2× the 10k-row figure (plus 1 RTT), so cost follows the change, not the table.

`benches/speed/test_latency.py` — **368 lines** (MVP 2)
- `import_and_open_a_big_store` — `import fieldgraph` + `fg.project()` + `fg.tables` over a store of 10k tables and 100k versions: within the floor of `import pyarrow, lance` + one catalog read, and flat against a store of 10 tables.
- `first_row_cold` — `p.run` until the first output row is visible to `p.sql`, with no worker running and an op importing a 1 s module: ≤ floor / 0.75, the floor being a fresh `python -c` that imports and calls it once.
- `first_row_warm` — the same with warm workers: ≤ floor / 0.75 over a warm plain call, at 0 ms and 150 ms.
- `one_row_job_end_to_end` — submit to `wait()` returning for a 1-row job, warm: ≤ the requests.md round trips × RTT + 50 ms, at 0 ms and 150 ms.
- `cancel_stops_every_worker_quickly` — `job.cancel()` on a job with 8 busy workers: every worker process idle or gone and the job `cancelled` within 1 s; no row committed after the cancel returns.
- `ctrl_c_in_the_client_leaves_a_clean_job` — SIGINT to a client inside `wait()`: the client exits within 1 s, and the job either keeps running to `succeeded` (embed: cancelled) with no orphan process, temp dir or lease left.
- `definition_errors_fail_before_any_worker` — a misspelled column, a type conflict, a missing table: `p.run`/`p.table` raises within 100 ms and no worker process starts.
- `first_run_of_a_new_environment` — an op needing a package not yet in the uv cache: the first run's environment setup is ≤ `uv pip install` of it / 0.75; a second project with the same lock reuses it in ≤ 1 s.
- `a_joining_node_takes_its_first_lease_quickly` — cluster: a node started while a job waits gets its first lease within one commit interval + 1 RTT after it connects.

`benches/speed/test_incremental.py` — **346 lines** (MVP 3)
- `one_changed_row_over_1m_is_flat` — 1M rows computed; update 1 row and rerun: 1 call, and wall time, bytes read and peak RSS flat against the same at 10k rows.
- `one_deleted_row_over_1m_is_flat` — the same for deleting 1 row: no calls, and flat.
- `one_appended_row_over_1m_is_flat` — the same for appending 1 row: 1 call, and flat.
- `one_changed_row_through_a_chain_is_flat` — 1M rows through row op → 1→N expansion → stream → view → join: one changed row makes only its own descendants' calls (counted per op), and wall time is flat.
- `an_edited_op_reruns_only_itself_and_what_it_changed` — edit one op of a 3-op chain over 100k rows so its output is unchanged: only it reruns; edit it so its output changes: it and its descendants rerun, nothing upstream.
- `unchanged_rerun_over_1m_is_flat` — no change, rerun: 0 calls, 0 store writes, and wall time flat (≤ 1.2× the 10k figure + 1 RTT).
- `a_lost_node_redoes_only_its_unfinished_calls` — cluster, 100k rows over 2 nodes, one killed mid-job: total calls ≤ rows + the lost node's in-flight calls, and wall time ≤ the run without loss × 1.5.

`benches/speed/test_incremental_many.py` — **232 lines** (MVP 3)
- `many_small_appends_stay_fast` — 10k one-row appends: p99 append latency ≤ 2 × p50, then a full `ORDER BY _pos` scan and an aggregate within 2× of the same rows appended in one call (fragments compacted).
- `many_concurrent_jobs` — 100 jobs over distinct tables submitted at once: all succeed, total throughput ≥ 75% of one job over all rows, the longest job ≤ 3× the median, and coordinator RSS flat against 10 jobs.
- `a_graph_of_1000_ops_plans_fast` — 1000 ops in a chain/fan: definition plus `p.run` to first lease ≤ 1 s, and an unchanged rerun ≤ 1 s.
- `long_history_time_travel_is_flat` — a table with 100k versions: `VERSION AS OF` an old and the newest version, and listing its history, flat against 100 versions.
- `wide_rows_and_big_cells` — 1000 columns × 10k rows, and 100 MB cells × 20 rows, through a 1→1 op: ≥ 75% of the plain-script floor, peak RSS ≤ 3 cells + 256 MiB.

`benches/speed/test_soak.py` — **386 lines** (MVP 4)
- `a_follow_job_stays_flat_for_ten_minutes` — a follow job fed 10 appends/s for 10 min (scaled soak): RSS, open fds, threads and temp-dir bytes of every fieldgraph process have a least-squares slope ≈ 0 (the last-minute mean ≤ 1.1× the second-minute mean).
- `an_idle_cluster_is_quiet` — a server, 2 nodes and warm workers with nothing to do for 60 s: total CPU ≤ 2% of one core, no store request other than the `_coordinator.lock` renewal (one conditional PUT per 10 s, core-model §5 item 6), and ≤ 1 coordinator message per node per second.
- `workers_recycled_many_times_leak_nothing` — 2000 jobs that each start and stop workers: process count, fds, `/dev/shm` memfds and temp dirs back to their start values.
- `throughput_does_not_decay_over_100_runs` — 100 successive incremental runs of 10k new rows each: the last 10 runs' rows/s ≥ 90% of the first 10.
- `catalog_and_store_grow_linearly` — after the 100 runs above, catalog size and store object count per committed row stay within 1.2× of their value after 10 runs.

## Robustness: messy failures — 6 tests

`tests/test_messy_failures.py` — **371 lines** (MVP 5)
- `a_hung_worker_is_timed_out_and_its_rows_retried` — an op that hangs forever on one row with `timeout=`: the call is killed at the timeout, the other rows of its batch succeed, the hung row is failed with a timeout error, and the job ends.
- `a_worker_killed_mid_batch_retries_only_its_batch` — SIGKILL and a segfault (`ctypes.string_at(0)`) in the middle of a batch: the batch is retried on a fresh worker, every row ends exactly once, and only the dead worker's rows rerun.
- `a_full_disk_fails_loudly_and_recovers` — the temp dir and then the store on a small full tmpfs: the job fails naming the path and ENOSPC, nothing is half-committed (no `y` cell, or no `y` column when its definition could not commit either), and after space is freed a rerun succeeds with the same values.
- `s3_throttling_slows_but_never_fails` — the S3 fake answers 30% of requests with `503 SlowDown` and adds 500 ms to others: the job succeeds with the same values, and retries back off (no request storm: requests ≤ 2× the unthrottled count).
- `two_clients_running_the_same_job_do_the_work_once` — two processes call `p.run(t.y)` on one store at the same time: both see `succeeded` and the same values, and every row's op ran exactly once.
- `a_coordinator_killed_mid_commit_reruns_only_uncommitted_calls` — cluster: the server killed during a round commit, then restarted with its nodes: the restart fails the job and the client resubmits it (core-model.md §3 step 7), values equal a clean run, rows committed before the kill never rerun, calls done but not committed at the kill are at most its largest round, and the calls redone are at most those it began before the kill that no committed round holds (nodes start nothing once their coordinator is gone).

## Request matrix (every shape, embed and cluster) — 38 tests

Each test runs the shape once on a small input and asserts the count of client→coordinator requests, coordinator→store requests and network round trips equals the minimum stated for that shape in [requests.md](requests.md) (a plain-script baseline where requests.md gives one). One parametrized function per mode; each shape is one planned test.

`tests/test_requests_matrix.py` — **400 lines**
- `requests_row_embed` — 1→1 op, embed mode: request and round-trip counts equal the requests.md minimum.
- `requests_row_cluster` — 1→1 op, server + 2 nodes over TCP: request and round-trip counts equal the requests.md minimum, and rows never pass through the coordinator.
- `requests_expand_embed` — 1→N op, embed mode: request and round-trip counts equal the requests.md minimum.
- `requests_expand_cluster` — 1→N op, server + 2 nodes over TCP: request and round-trip counts equal the requests.md minimum, and rows never pass through the coordinator.
- `requests_reduce_embed` — N→1 op, embed mode: request and round-trip counts equal the requests.md minimum.
- `requests_reduce_cluster` — N→1 op, server + 2 nodes over TCP: request and round-trip counts equal the requests.md minimum, and rows never pass through the coordinator.
- `requests_stream_embed` — N→M stream op, embed mode: request and round-trip counts equal the requests.md minimum.
- `requests_stream_cluster` — N→M stream op, server + 2 nodes over TCP: request and round-trip counts equal the requests.md minimum, and rows never pass through the coordinator.
- `requests_row_stream_embed` — row+stream inputs, embed mode: request and round-trip counts equal the requests.md minimum.
- `requests_row_stream_cluster` — row+stream inputs, server + 2 nodes over TCP: request and round-trip counts equal the requests.md minimum, and rows never pass through the coordinator.
- `requests_expand_stream_embed` — expand over a stream, embed mode: request and round-trip counts equal the requests.md minimum.
- `requests_expand_stream_cluster` — expand over a stream, server + 2 nodes over TCP: request and round-trip counts equal the requests.md minimum, and rows never pass through the coordinator.
- `requests_value_embed` — value op, embed mode: request and round-trip counts equal the requests.md minimum.
- `requests_value_cluster` — value op, server + 2 nodes over TCP: request and round-trip counts equal the requests.md minimum, and rows never pass through the coordinator.
- `requests_source_embed` — source op, embed mode: request and round-trip counts equal the requests.md minimum.
- `requests_source_cluster` — source op, server + 2 nodes over TCP: request and round-trip counts equal the requests.md minimum, and rows never pass through the coordinator.
- `requests_actor_embed` — actor calls, embed mode: request and round-trip counts equal the requests.md minimum.
- `requests_actor_cluster` — actor calls, server + 2 nodes over TCP: request and round-trip counts equal the requests.md minimum, and rows never pass through the coordinator.
- `requests_loop_embed` — feedback loop, embed mode: request and round-trip counts equal the requests.md minimum.
- `requests_loop_cluster` — feedback loop, server + 2 nodes over TCP: request and round-trip counts equal the requests.md minimum, and rows never pass through the coordinator.
- `requests_set_view_embed` — set-based SQL view, embed mode: request and round-trip counts equal the requests.md minimum.
- `requests_set_view_cluster` — set-based SQL view, server + 2 nodes over TCP: request and round-trip counts equal the requests.md minimum, and rows never pass through the coordinator.
- `requests_row_view_embed` — row-local SQL view, embed mode: request and round-trip counts equal the requests.md minimum.
- `requests_row_view_cluster` — row-local SQL view, server + 2 nodes over TCP: request and round-trip counts equal the requests.md minimum, and rows never pass through the coordinator.
- `requests_live_join_embed` — live join of two tables, embed mode: request and round-trip counts equal the requests.md minimum.
- `requests_live_join_cluster` — live join of two tables, server + 2 nodes over TCP: request and round-trip counts equal the requests.md minimum, and rows never pass through the coordinator.
- `requests_follow_embed` — follow=True job, embed mode: request and round-trip counts equal the requests.md minimum.
- `requests_follow_cluster` — follow=True job, server + 2 nodes over TCP: request and round-trip counts equal the requests.md minimum, and rows never pass through the coordinator.
- `requests_by_embed` — by= partitions, embed mode: request and round-trip counts equal the requests.md minimum.
- `requests_by_cluster` — by= partitions, server + 2 nodes over TCP: request and round-trip counts equal the requests.md minimum, and rows never pass through the coordinator.
- `requests_ranks_embed` — count=N group, embed mode: request and round-trip counts equal the requests.md minimum.
- `requests_ranks_cluster` — count=N group, server + 2 nodes over TCP: request and round-trip counts equal the requests.md minimum, and rows never pass through the coordinator.
- `requests_batch_embed` — Batch with OOM split, embed mode: request and round-trip counts equal the requests.md minimum.
- `requests_batch_cluster` — Batch with OOM split, server + 2 nodes over TCP: request and round-trip counts equal the requests.md minimum, and rows never pass through the coordinator.
- `requests_blobs_embed` — Path blobs and range reads, embed mode: request and round-trip counts equal the requests.md minimum.
- `requests_blobs_cluster` — Path blobs and range reads, server + 2 nodes over TCP: request and round-trip counts equal the requests.md minimum, and rows never pass through the coordinator.

`tests/test_requests_scale.py` — **192 lines** (each shape and mode a parametrized case, one fresh store per size)
- `requests_scale_with_rounds_not_rows` — every shape, embed and cluster, at n and 10n rows (n = the matrix's small input × 100): store requests grow only by what requests.md allows per extra round (fragments, manifests, records), never per row or per call; client→coordinator requests stay equal; and the sequential round trips on the critical path (the longest chain of dependent requests, as `sequential` computes it) stay equal. A reply or call that waits on a store write, or rounds that commit one after another while calls wait, fails here.
- `round_trips_at_150ms_scale_with_rounds_not_rows` — the same two sizes with the store link at 150 ms: wall time at 10n minus wall time at n ≤ (the extra rounds' requests.md round trips) × 150 ms + the 0 ms difference × 1.2.

## Speed matrix (every shape) — 73 tests

Opt-in (`benches/speed`), run on a quiet machine. Each check prints its percentage of the measured floor to `results/speed.tsv`; the gate is ≥ 75%. A stateful shape's plain script runs in one process, so its timing starts with a worker running (a one-row job first); a stateless shape's plain script starts a pool, so its timing starts cold.

`benches/speed/shapes.py` — **400 lines**: the shared harness (each shape's user functions, definition and plain script; the throughput, memory, copies and 150 ms checks); imports no test framework, as workers import it.

`benches/speed/test_matrix.py` — **311 lines**: one test per shape and check below, each one call into `shapes.py`.

- `speed_row_throughput` — 1→1 op: rows/s at ≥ 75% of the floor (the slower of memcpy, Lance write and the plain-script baseline).
- `speed_row_memory_bounded` — 1→1 op: peak RSS stays flat (≤ 1.2×) when the input grows 10×; nothing loads a whole table.
- `speed_row_copies` — 1→1 op: bytes copied per input byte ≤ the core-model count (Arrow batches cross processes without copying).
- `speed_row_150ms` — 1→1 op across a 150 ms link: wall time ≤ floor + the requests.md round trips × 150 ms.
- `speed_expand_throughput` — 1→N op: rows/s at ≥ 75% of the floor (the slower of memcpy, Lance write and the plain-script baseline).
- `speed_expand_memory_bounded` — 1→N op: peak RSS stays flat (≤ 1.2×) when the input grows 10×; nothing loads a whole table.
- `speed_expand_copies` — 1→N op: bytes copied per input byte ≤ the core-model count (Arrow batches cross processes without copying).
- `speed_expand_150ms` — 1→N op across a 150 ms link: wall time ≤ floor + the requests.md round trips × 150 ms.
- `speed_reduce_throughput` — N→1 op: rows/s at ≥ 75% of the floor (the slower of memcpy, Lance write and the plain-script baseline).
- `speed_reduce_memory_bounded` — N→1 op: peak RSS stays flat (≤ 1.2×) when the input grows 10×; nothing loads a whole table.
- `speed_reduce_copies` — N→1 op: bytes copied per input byte ≤ the core-model count (Arrow batches cross processes without copying).
- `speed_reduce_150ms` — N→1 op across a 150 ms link: wall time ≤ floor + the requests.md round trips × 150 ms.
- `speed_stream_throughput` — N→M stream op: rows/s at ≥ 75% of the floor (the slower of memcpy, Lance write and the plain-script baseline).
- `speed_stream_memory_bounded` — N→M stream op: peak RSS stays flat (≤ 1.2×) when the input grows 10×; nothing loads a whole table.
- `speed_stream_copies` — N→M stream op: bytes copied per input byte ≤ the core-model count (Arrow batches cross processes without copying).
- `speed_stream_150ms` — N→M stream op across a 150 ms link: wall time ≤ floor + the requests.md round trips × 150 ms.
- `speed_chain_memory_bounded` — three stream ops chained (A → B → C over the live edges, one job): peak RSS stays flat (≤ 1.2×) when the input grows 10×; no edge or link buffer grows with the input.
- `speed_row_stream_throughput` — row+stream inputs: rows/s at ≥ 75% of the floor (the slower of memcpy, Lance write and the plain-script baseline).
- `speed_row_stream_memory_bounded` — row+stream inputs: peak RSS stays flat (≤ 1.2×) when the input grows 10×; nothing loads a whole table.
- `speed_row_stream_copies` — row+stream inputs: bytes copied per input byte ≤ the core-model count (Arrow batches cross processes without copying).
- `speed_row_stream_150ms` — row+stream inputs across a 150 ms link: wall time ≤ floor + the requests.md round trips × 150 ms.
- `speed_expand_stream_throughput` — expand over a stream: rows/s at ≥ 75% of the floor (the slower of memcpy, Lance write and the plain-script baseline).
- `speed_expand_stream_memory_bounded` — expand over a stream: peak RSS stays flat (≤ 1.2×) when the input grows 10×; nothing loads a whole table.
- `speed_expand_stream_copies` — expand over a stream: bytes copied per input byte ≤ the core-model count (Arrow batches cross processes without copying).
- `speed_expand_stream_150ms` — expand over a stream across a 150 ms link: wall time ≤ floor + the requests.md round trips × 150 ms.
- `speed_value_throughput` — value op: rows/s at ≥ 75% of the floor (the slower of memcpy, Lance write and the plain-script baseline).
- `speed_value_memory_bounded` — value op: peak RSS stays flat (≤ 1.2×) when the input grows 10×; nothing loads a whole table.
- `speed_value_copies` — value op: bytes copied per input byte ≤ the core-model count (Arrow batches cross processes without copying).
- `speed_value_150ms` — value op across a 150 ms link: wall time ≤ floor + the requests.md round trips × 150 ms.
- `speed_source_throughput` — source op: rows/s at ≥ 75% of the floor (the slower of memcpy, Lance write and the plain-script baseline).
- `speed_source_memory_bounded` — source op: peak RSS stays flat (≤ 1.2×) when the input grows 10×; nothing loads a whole table.
- `speed_source_copies` — source op: bytes copied per input byte ≤ the core-model count (Arrow batches cross processes without copying).
- `speed_source_150ms` — source op across a 150 ms link: wall time ≤ floor + the requests.md round trips × 150 ms.
- `speed_actor_throughput` — actor calls of a running session (one call answered before the timing starts): rows/s at ≥ 75% of the floor (the slower of memcpy, Lance write and the plain-script baseline).
- `speed_actor_memory_bounded` — actor calls: peak RSS stays flat (≤ 1.2×) when the input grows 10×; nothing loads a whole table.
- `speed_actor_copies` — actor calls: bytes copied per input byte ≤ the core-model count (Arrow batches cross processes without copying).
- `speed_actor_150ms` — actor calls across a 150 ms link: wall time ≤ floor + the requests.md round trips × 150 ms.
- `speed_loop_throughput` — feedback loop: rows/s at ≥ 75% of the floor (the slower of memcpy, Lance write and the plain-script baseline).
- `speed_loop_memory_bounded` — feedback loop: peak RSS stays flat (≤ 1.2×) when the input grows 10×; nothing loads a whole table.
- `speed_loop_copies` — feedback loop: bytes copied per input byte ≤ the core-model count (Arrow batches cross processes without copying).
- `speed_loop_150ms` — feedback loop across a 150 ms link: wall time ≤ floor + the requests.md round trips × 150 ms.
- `speed_set_view_throughput` — set-based SQL view: rows/s at ≥ 75% of the floor (the slower of memcpy, Lance write and the plain-script baseline).
- `speed_set_view_memory_bounded` — set-based SQL view: peak RSS stays flat (≤ 1.2×) when the input grows 10×; nothing loads a whole table.
- `speed_set_view_copies` — set-based SQL view: bytes copied per input byte ≤ the core-model count (Arrow batches cross processes without copying).
- `speed_set_view_150ms` — set-based SQL view across a 150 ms link: wall time ≤ floor + the requests.md round trips × 150 ms.
- `speed_row_view_throughput` — row-local SQL view: rows/s at ≥ 75% of the floor (the slower of memcpy, Lance write and the plain-script baseline).
- `speed_row_view_memory_bounded` — row-local SQL view: peak RSS stays flat (≤ 1.2×) when the input grows 10×; nothing loads a whole table.
- `speed_row_view_copies` — row-local SQL view: bytes copied per input byte ≤ the core-model count (Arrow batches cross processes without copying).
- `speed_row_view_150ms` — row-local SQL view across a 150 ms link: wall time ≤ floor + the requests.md round trips × 150 ms.
- `speed_live_join_throughput` — live join of two tables: rows/s at ≥ 75% of the floor (the slower of memcpy, Lance write and the plain-script baseline).
- `speed_live_join_memory_bounded` — live join of two tables: peak RSS stays flat (≤ 1.2×) when the input grows 10×; nothing loads a whole table.
- `speed_live_join_copies` — live join of two tables: bytes copied per input byte ≤ the core-model count (Arrow batches cross processes without copying).
- `speed_live_join_150ms` — live join of two tables across a 150 ms link: wall time ≤ floor + the requests.md round trips × 150 ms.
- `speed_follow_throughput` — follow=True job: rows/s at ≥ 75% of the floor (the slower of memcpy, Lance write and the plain-script baseline).
- `speed_follow_memory_bounded` — follow=True job: peak RSS stays flat (≤ 1.2×) when the input grows 10×; nothing loads a whole table.
- `speed_follow_copies` — follow=True job: bytes copied per input byte ≤ the core-model count (Arrow batches cross processes without copying).
- `speed_follow_150ms` — follow=True job across a 150 ms link: wall time ≤ floor + the requests.md round trips × 150 ms.
- `speed_by_throughput` — by= partitions: rows/s at ≥ 75% of the floor (the slower of memcpy, Lance write and the plain-script baseline).
- `speed_by_memory_bounded` — by= partitions: peak RSS stays flat (≤ 1.2×) when the input grows 10×; nothing loads a whole table.
- `speed_by_copies` — by= partitions: bytes copied per input byte ≤ the core-model count (Arrow batches cross processes without copying).
- `speed_by_150ms` — by= partitions across a 150 ms link: wall time ≤ floor + the requests.md round trips × 150 ms.
- `speed_ranks_throughput` — count=N group: rows/s at ≥ 75% of the floor (the slower of memcpy, Lance write and the plain-script baseline).
- `speed_ranks_memory_bounded` — count=N group: peak RSS stays flat (≤ 1.2×) when the input grows 10×; nothing loads a whole table.
- `speed_ranks_copies` — count=N group: bytes copied per input byte ≤ the core-model count (Arrow batches cross processes without copying).
- `speed_ranks_150ms` — count=N group across a 150 ms link: wall time ≤ floor + the requests.md round trips × 150 ms.
- `speed_batch_throughput` — Batch with OOM split: rows/s at ≥ 75% of the floor (the slower of memcpy, Lance write and the plain-script baseline).
- `speed_batch_memory_bounded` — Batch with OOM split: peak RSS stays flat (≤ 1.2×) when the input grows 10×; nothing loads a whole table. Its 1× run is 2 × `FG_MATRIX_ROWS` rows, enough to busy every worker slot (workers start on demand), so 1× and 10× run the same processes.
- `speed_batch_copies` — Batch with OOM split: bytes copied per input byte ≤ the core-model count (Arrow batches cross processes without copying).
- `speed_batch_150ms` — Batch with OOM split across a 150 ms link: wall time ≤ floor + the requests.md round trips × 150 ms.
- `speed_blobs_throughput` — Path blobs and range reads: rows/s at ≥ 75% of the floor (the slower of memcpy, Lance write and the plain-script baseline).
- `speed_blobs_memory_bounded` — Path blobs and range reads: peak RSS stays flat (≤ 1.2×) when the input grows 10×; nothing loads a whole table.
- `speed_blobs_copies` — Path blobs and range reads: bytes copied per input byte ≤ the core-model count (Arrow batches cross processes without copying).
- `speed_blobs_150ms` — Path blobs and range reads across a 150 ms link: wall time ≤ floor + the requests.md round trips × 150 ms.

## Robustness matrix (every shape × embed and cluster) — 12 tests

From the MVP 1 hole hunt: each test is one bug class, parametrized over every op shape (row, batch, expand, stream, source, set_view, row_view, live_join, actor, loop, by, ranks) and both modes. A shape whose MVP has not landed fails honestly.

`tests/test_robustness.py` — **383 lines** (with `tests/robust_shapes.py`)
- `code_change_matrix_changes_the_key` — a helper or constant defined below the op, `X += 1`, two lambdas on one line, `importlib.reload`, `from pkg import fn`: each edit changes the op key and a rerun recomputes.
- `redefined_arguments_recompute` — the same op over swapped, renamed or omitted argument columns gives values equal to a fresh project's.
- `edits_keep_row_identity` — after every append, update, delete and sync: `_id == str(id)`, ids are unique, reserved names are refused, untouched rows keep `_pos`.
- `values_type_alike_as_literal_and_op_output` — empty, null, mixed int and float, nested records, dataclasses and tensors, as a literal and as op output at 1 and 1024 rows per call: same schema, `p.get` round-trips equal.
- `one_host_per_store_across_processes` — N processes open one store (symlinked path, different `TMPDIR`), exit in random order while appending: one coordinator, exact row count.
- `a_raising_call_leaves_no_state` — every mutating call that raises leaves `fg.tables` and `fg.versions` unchanged.
- `schema_evolves_by_redefinition` — add, drop, retype a column and sync to empty: `SELECT *` equals the input.
- `invalid_definitions_fail_at_definition` — self-reference, empty and reserved names, a missing input column (of a table op or of `t[c] =`), bad option values (`nan`, bools): an error at definition, never at run, and a refused table never reaches `fg.tables`.
- `every_callable_form_ships` — def, lambda, closure, `functools.partial`, class, `__main__` dataclass: run, `p.get` and a key change all work.
- `every_failed_job_records_its_cause` — every failed or partial job has at least one `fg.errors` row naming the cause.
- `reads_match_the_schema_oracle` — `SELECT *` (mixed-case names included) and `p.get` field paths against the schema; params at int64 limits refused or exact.
- `errors_name_the_cause_without_internals` — no `__fg_`, `.cargo` or `fragment` in any user-facing error; each names the table, column or op.

## Behaviour categories (general properties, every shape × embed and cluster) — 12 tests

Each test checks a whole class of behaviour against an oracle instead of one case. Random programs come from `hypothesis` with a random seed and shrinking, so a failure prints a minimal program and the `@reproduce_failure` blob that replays it. Examples per case: 6 (oracle), 8 (incremental, rerun), 5 (placement).

`tests/test_properties.py` — **394 lines**
- `random_programs_match_a_plain_python_oracle` — random graphs (literal tables, 1→1, batch, expand, stream, views, joins) over random values give exactly what plain Python computes.
- `incremental_equals_fresh` — any random sequence of append, update, delete, sync, column redefinition and rerun ends equal to the same final program run in a fresh project. The join table `u` derives from the rows, so each row edit re-syncs it in the history too, as the fresh project defines it. Fixed examples, found by random seeds: a re-synced `t` (a handle defining no columns) listed after a delete, a redefined last column feeding `kids` and `j`, and every shape rerun after a sync and an update (its final job stayed `running`).
- `rerun_is_all_hits` — after any random program, a second run executes 0 calls and makes no store writes, `_catalog/edits/` included (only locks, the catalog database, whose transactions are tx, and its snapshots are left out). A fixed example (2 rows, one 1→1 column) keeps the seed that caught a rerun's job rows logged a second later; that race is pinned by `warm_rerun_makes_no_lease_and_no_store_request`. A second (two 1→1 columns and a stream over `t`) keeps the seed that caught a stream's link reading `t`'s planned head while its job's cells moved it (`a_warm_rerun_of_a_returned_stream_makes_no_lease`).
- `results_ignore_placement_and_batching` — the same program under different rows per call, worker counts for per-row and 1→N ops (a stream's `count` is a rank group that changes keys, design.md:37, so its ops get a one-process worker), memory limits, slices, index and disk-cache options and modes gives byte-equal tables and the same op keys.
- `every_public_name_is_exercised_and_validated` — generated from `docs/api/fieldgraph.pyi`: each public function and parameter accepts its documented types and refuses others at definition time with an error naming the parameter.
- `every_contract_example_runs` — every Python and SQL example in docs/contract/*.md and docs/design.md runs and gives its documented output.

`tests/test_faults.py` — **316 lines**
- `a_fault_at_every_store_write_recovers_to_fresh` — a FaultStore fails or delays each PUT, GET and manifest write of a run in turn; a rerun ends equal to a fresh run, with no duplicated or lost rows. The `shapes` program's data gives parents 0, 1 and 2 children, so the expansion writes rows under each fault (a `kids` with no rows declares no columns, model.md).
- `killing_any_process_at_any_point_recovers` — kill the client, a worker, a node or the server at random points of random programs; reopening and rerunning ends equal to fresh, and committed rows survive. Generated programs with an expansion always give some parent children.
- `concurrent_clients_are_serializable` — several processes run random edits and runs on one store or cluster; the final state equals some serial order of their committed operations, and every read sees a committed version.

`tests/test_hygiene.py` — **397 lines**
- `nothing_leaks_after_any_test` — an autouse teardown check: no extra processes, file descriptors, temp dirs, sockets or memfds remain, and nothing is written outside the test's temp HOME, in the working dir or at the repo root; a run cut off at its deadline fails; only the process singletons of contracts §8 #36 (tokio's signal socketpair, counted as exactly two unnamed connected unix sockets; and pylance's own tokio runtime, its epoll, eventfd and signal pair, in the first test of a process that loads `lance` and starts it) may appear, once per process. Each xdist worker has its own temp dir, so one worker's running test is not another's leak.
- `a_user_script_leaves_nothing_once_it_drops_its_project` — without the `p` fixture: a fresh interpreter twice opens a project, runs a job and drops it with the cycle collector off; the second round leaves no descriptors, threads, child processes or temp entries, and the first only the singletons of contracts §8 #36 (`lance-cpu` threads, at most one per CPU; the two-socket signal socketpair).
- `long_follow_run_stays_flat` — a follow job under continuous appends and edits for 5 minutes keeps RSS, open files and lag flat.
- `error_text_is_actionable_everywhere` — every exception raised across the other suites names its table, column, op or option, has no internals, and its type matches errors.md; a run cut off at its deadline (300 s, so it runs in a long slot, `FG_PT_SECONDS=600`) fails.

## core-model §4 failure cases → tests

Each numbered case from reviews A–H maps to exactly one test. Cases take the labels of their §4 row. In the first row, review G (O5) ties case 3 to read timing, so case 13 is the loop-nesting case. Case 27 is the one cited in parentheses in that row.

| Case | Failure | Test | Level, MVP |
| ---: | --- | --- | --- |
| 1 | positions collide | `pos_rules_by_writer_kind` | fg-logic unit, 1 |
| 2 | positions invert | `pos_rules_by_writer_kind` | fg-logic unit, 1 |
| 3 | positions depend on read timing | `positions_ignore_read_timing_and_batches` | fg-logic unit, 1 |
| 4 | stale cells after update | `stale_inflight_cell_after_update_is_never_visible` | fg-embed integration, 1 |
| 5 | delete races a reader | `deletes_queue_behind_inflight_batches` | fg-node unit, 1 |
| 6 | parent changed mid-expansion | `parent_call_key_change_aborts_expansion_only_then` | fg-embed integration, 3 |
| 7 | rows built on lost uncommitted input | `fence_cascades_only_through_block_producers` | fg-logic unit, 2 |
| 8 | cursor ahead of input | `link_part_depends_on_everything_read` | fg-node unit, 3 |
| 9 | obsolete tails | `restart_voids_by_kind` | fg-logic unit, 3 |
| 10 | continue replaces a row | `restart_voids_after_the_restart_link_then_appends` | fg-embed integration, 3 |
| 11 | duplicate `_id`, cross-job upsert | `id_merge_join_outcomes` | fg-logic unit, 1 |
| 12 | starvation; live and stored order differ | `advanced_marks_release_idle_producers` | fg-logic unit, 1 |
| 13 | positions nest in loops | `rows_written_in_a_loop_use_block_positions` | fg-logic unit, 4 |
| 14 | killed call restarts from zero | `killed_call_restarts_after_its_last_committed_link` | fg-logic unit, 3 |
| 15 | loop retraction cascades | `loop_internal_reads_never_invalidate` | fg-logic unit, 4 |
| 16 | view readiness | `view_inputs_resolve_to_listed_producer_edges` | fg-logic unit, 3 |
| 17 | set views under follow | `follow_keeps_a_group_by_over_an_unlisted_editable_table_up_to_date` | Python integration, 4 |
| 18 | lost progress | `coverage_rules` | fg-store unit, 1 |
| 19 | actor replay | `actor_crash_raises_in_flight_calls_and_restarts_from_its_last_link` | Python integration, 4 |
| 20 | `ORDER BY` positions | `order_by_view_positions_follow_query_order` | Python integration, 3 |
| 21 | narrowed row-local views | `classifier_table` | fg-store unit, 3 |
| 22 | fixed-side joins | `fixed_side_join_spills_to_a_node_run` | fg-embed integration, 3 |
| 23 | `by=` deletes rewind all buckets | `delete_restarts_only_its_bucket` | Python integration, 4 |
| 24 | addresses vs positions | `version_diff_deletes_carry_address_and_position` | fg-store unit, 1 |
| 25 | nothing retracts committed outputs | `f4_finds_deleted_and_rekeyed_parents` | fg-logic unit, 3 |
| 26 | insert before cursor | `insert_misses_the_link_that_read_its_position` | fg-logic unit, 3 |
| 27 | later runs reuse or undercut blocks | `blocks_persist_before_grant_and_rise_across_runs` | fg-coordinator unit, 1 |
| 28 | `count=N` desync | `group_restarts_after_the_last_group_link` | fg-logic unit, 4 |
| 29 | aligned shards | `bucket_of_is_hash_mod_p_per_row` | fg-logic unit, 4 |
| 30 | `limit` reused as complete | `sample_isolation_refuses_limited_input` | Python integration, 3 |
| 31 | unbounded `ParentIndex` | `parent_index_evicts_on_advanced` | fg-node unit, 3 |
| 32 | 1→N retry rewrites chunks | `one_to_n_retry_reconciles_from_first_mismatch` | fg-node unit, 3 |
| 33 | unstored inputs | `deps_stamp_through_unstored_stages` | fg-node unit, 1 |
| 34 | shared ids | `file_ids_never_collide_across_gens` | fg-coordinator unit, 1 |
| 35 | batch hashes | `parts_are_identified_by_gen_table_seq_only` | fg-node unit, 1 |
| 36 | commit lag | `d_hop_chain_commits_in_one_round` | fg-logic unit, 1 |
| 37 | consumers restart on producer loss | `readdressable_consumer_is_not_fenced_and_skips_read_positions` | fg-embed integration, 2 |
| 38 | late commits look like inserts | `late_round_orders_by_position` | fg-embed integration, 1 |
| 39 | non-prefix voids | `writer_voids_are_rank_prefixes` | fg-logic unit, 1 |
| 40 | `refresh=` voids | `refresh_voids_are_deletes_and_cascade` | fg-embed integration, 3 |
| 41 | growing coordinator state | `stream_state_is_low_water_plus_window` | fg-coordinator unit, 1 |
| 42 | cell alignment | `overlay_newest_run_per_offset` | fg-logic unit, 1 |
| 43 | compaction orphans entries | `compaction_swaps_files_and_remaps_entries_in_one_txn` | fg-embed integration, 5 |
| 44 | `keep=` O(table) | `keep_is_an_o1_key_set_alias` | fg-store unit, 3 |
| 45 | validation relets forever | `validation_error_fails_the_job_not_fenced` | fg-coordinator unit, 2 |
| 46 | relet misses rows | `relet_feed_redelivers_uncommitted_rows` | fg-embed integration, 2 |

## Old acceptance tests (`~/fieldgraph-stale/next/tests/`, 25,041 lines, 837 tests)

The old tests are an inventory of cases, not code to copy. Each old case falls into one of four groups:
- **covered**: the behaviour has a new test listed above;
- **dropped**: removed by an approved decision in core-model §6;
- **replaced**: the old test pinned a mechanism v4.1–v4.3 removes, and the behaviour it protected is covered by the named new test;
- **not covered**: listed under "Did not fit".

| Old file (tests) | Covered by | Dropped (approved, §6) | Replaced mechanism → covering test |
| --- | --- | --- | --- |
| `test_actors.py` (48) | `test_actors.py`, `test_ranks.py`, `test_actor_validation.py`, `src/tests/actor.rs`, `grant_matrix` (actor access), speed `round_trips_of_live_paths` | No replay: `a_rerun_with_the_same_calls_is_all_hits`, `a_rerun_past_the_log_catches_up_from_the_last_resume_value`, `a_different_call_rewinds`, `a_changed_init_is_a_rewind_at_row_zero`, `without_resume_catch_up_replays_from_init`, `catch_up_keeps_logged_replies`, `methods_with_replies_of_different_types_replay`, `an_agent_tool_loop_replays_and_rewinds_to_its_snapshot` | `a_killed_process_resends_without_duplicates`, `a_killed_node_restarts_the_actor` → `actor_crash_raises_in_flight_calls_and_restarts_from_its_last_link` |
| `test_api.py` (6) | `test_api_surface.py` | — | — |
| `test_auth.py` (22) | `test_auth.py`, `test_cli.py`, `test_stores.py`, `test_cluster.py`, `grant_matrix` | Sharing: `fg_share_lets_another_organization_read_one_table` | — |
| `test_cache.py` (83) | `test_cache.py`, `test_cache_options.py`, `test_expand.py`, `test_gc.py`, `test_walker.py`, `coverage_rules`, `schema` and `blobs` units | Docker: `a_new_image_digest_rekeys_only_the_ops_reaching_packages` | Separate cache tables: `reruns_do_not_store_copies`, `gc_keeps_only_the_newest_entries_of_a_key_computed_twice`, `gc_shrinks_a_recomputed_columns_cache_back_to_one_recipe`, `refresh_replaces_the_cache_entries_of_the_cells_it_computes` → `rerun_executes_nothing_and_stores_no_copy`, `gc_drops_removed_columns_and_their_cells`, `refresh_recomputes_and_replaces_entries` |
| `test_cluster_rules.py` (26) | `test_cluster.py`, `fencing.rs`, `tcp.rs`, `follow.rs`, `loops.rs`, `src/tests/leases.rs`, `test_streams.py`, `test_use_cases.py` | External: `rerun_of_a_pinned_external_view_makes_no_external_request` | Catalog rebuild: `job_ref_after_a_lost_catalog_row_names_the_rebuilt_version` → `fresh_host_restores_from_snapshot_and_readopts_newer_rounds` |
| `test_contract_docs.py` (6) | `contract_inventory_matches_stub` | — | — |
| `test_examples.py` (5) | `examples_and_skill_snippets_run_as_written`, `env_that_does_not_build_fails_the_job_with_the_reason` | — | — |
| `test_graph.py` (60) | `test_graphs.py`, `test_ops.py`, `test_batch.py`, `test_failures.py`, `test_auth.py` (secrets), `test_walker.py`, `test_admin.py` (diagram, `fg graph`) | No runtime fusion: `nested_graphs_compose_and_fuse` (the fuse half), `an_inner_graph_on_its_own_worker_is_not_fused_into_the_outer`, `fusion_is_placement_only`, `fusing_a_stage_into_a_ddp_worker_keeps_the_results`, `a_fused_op_needs_its_packages_in_the_env`, `fused_graph_runs_every_step_of_a_row_in_one_process` | — |
| `test_invariants.py` (24) | `test_views.py`, `test_follow.py`, `id_merge_join_outcomes`, intake, fence and closure units, `test_blobs.py` | Coordinator restart: `a_coordinator_restart_replans_a_follow_job_from_jobs_json`, `a_coordinator_restart_with_one_node_missing_releases_the_job_whole`, `a_restarted_coordinator_fences_old_generations_and_re_leases_running_jobs` → now `coordinator_restart_fails_running_jobs` | Per-table waits and transaction files: `a_withdrawal_publish_that_overtakes_its_append_lands_after_it`, `an_op_file_for_a_fragment_made_on_another_node_waits_for_its_append`, `a_part_of_a_fenced_generation_whose_wait_cannot_be_met_is_acked_none_and_redone_by_the_new_lease`, `concurrent_hit_only_reruns_share_one_records_commit`, `commit_verifies_inline_transaction_without_transaction_file`, `coverage_of_a_fragment_made_in_the_job_is_recorded_by_its_lance_id`, `one_node_running_two_stage_sets_of_a_job_routes_each_by_its_own_range`, `after_a_lost_catalog_transaction_restart_rebuilds_table_versions_of_an_edited_table_and_gc_keeps_its_files` → `closure_takes_longest_satisfied_prefix`, `fence_steps`, `assigned_fragment_ids_survive_commit`, `reconcile_overwrites_lance_past_the_head` |
| `test_jobs.py` (82) | `test_jobs.py`, `test_conformance.py`, `test_streams.py`, `test_failures.py`, `test_cache_options.py`, refusal units, `test_admin.py`, `src/tests/jobs.rs` | — | Per-table version tagging: `a_job_tags_the_versions_of_its_inputs_all_at_once`, `a_job_commits_its_rows_with_their_cache_entries_and_tags_them_once` → `multi_table_round_commits_together` |
| `test_loops.py` (11) | `test_loops.py`, `follow_and_loop_refusals`, `loop_key_covers_members_and_external_inputs` | — | Loop-member void → `killed_loop_restarts_from_its_last_link` |
| `test_node_rules.py` (13) | `test_workers.py`, `test_failures.py`, `test_ranks.py`, `src/tests/procs.rs`, `test_auth.py` | — | `a_panicking_stage_fails_its_job_and_the_next_job_runs`, `a_stopped_batching_queue_says_why` (a node now crashes loudly on unexpected state) → `killed_node_work_moves_and_rows_commit_once` |
| `test_partitions.py` (40) | `test_cluster.py`, `fencing.rs`, `src/tests/leases.rs`, `maintenance.rs`, `round_triggers`, `pack_rules`, merge units; the eight `sim_*` cases run as cluster-mode tests over two nodes | Coordinator restart: `a_partitioned_job_is_leased_again_after_a_coordinator_restart`, `lease_clocks_pause_while_the_coordinator_is_stopped`, `sim_a_follow_job_survives_a_coordinator_restart` | Fragment partitions → leases as stage sets; `an_empty_catalog_is_rebuilt_from_lance`, `a_rebuilt_catalog_keeps_the_code_and_limit_of_each_step` → `fresh_host_restores_from_snapshot_and_readopts_newer_rounds` |
| `test_python_package.py` (13) | `test_admin.py`, `core_refusal_rules`, `test_walker.py`, `test_codec.py`, `test_sql.py`, `test_jobs.py`, `test_graphs.py`, `test_ranks.py`, `restart_draws_what_a_fresh_run_drew` (independent stream draws) | — | — |
| `test_redesign_repro.py` (16) | `test_cache.py`, `test_failures.py`, `test_sql.py`, `test_cli.py`, `cli_help_and_errors_are_golden`, `extra_functions`, `oom_sources_classify_alike`, `declared_schema_holds_for_empty_and_null_outputs` | — | — |
| `test_speech.py` (1) | `speech_pipeline_recomputes_only_what_changed` | — | — |
| `test_sql.py` (83) | `test_sql.py`, `test_views.py`, `test_gc.py`, `test_use_cases.py`, `classifier_table`, `extra_functions`, `stored_tables_open_without_fieldgraph` | External tables: `parquet_snapshots`, `delta_versions`, `iceberg_snapshots`, `lookup_against_an_external_snapshot_streams`, `unversioned_external_reads_need_store_false`, `external_tables_in_an_object_store` | Views stored as position references: `a_filter_view_over_long_runs_is_kept_as_position_references` → `row_local_view_streams_and_inherits_positions` |
| `test_store_rules.py` (36) | `maintenance.rs`, `schema`, `blobs`, `gc` and `disk_cache` units, `edits.rs`, `test_expand.py`, `test_stores.py`, `test_writers.py`, `postgres.rs` | Coordinator restart: `after_a_coordinator_restart_a_part_naming_a_collected_blob_gets_blob_gone` | Separate cache tables and index files: `gc_rewrites_a_mostly_deleted_cache_fragment_and_its_bytes_leave_the_store`, `recomputing_an_op_twice_keeps_its_cache_size`, `a_widened_column_gets_its_index_rebuilt` → `compaction_swaps_files_and_remaps_entries_in_one_txn`, `rerun_executes_nothing_and_stores_no_copy` |
| `test_streaming.py` (79) | `test_streams.py`, `test_follow.py` (including `follow_keeps_a_group_by_over_an_unlisted_editable_table_up_to_date`, restored, and `group_by_over_an_endless_op_output_runs` for `continuous_jobs_take_a_set_based_view_over_fixed_inputs`), `test_by.py`, `test_ranks.py`, `test_writers.py`, `test_use_cases.py`, `seeded_draws_repeat_and_ignore_other_ops` (both draw cases), decide, merge and feed units | — | Resume cases, cursor rules and the high-water vector → `first_missing_link_decision`, `link_keys_and_input_digests`, `arrival_order_link_records_one_range_per_producer` |
| `test_tables.py` (77) | `test_tables.py`, `test_expand.py`, `test_writers.py`, `test_blobs.py`, `test_stores.py`, `test_recovery.py`, codec and schema units, `keys_match_golden_vectors_shared_with_python` | — | `tables/<stable id>` layout, zone maps, per-table index files: `storage_layout_and_version_cost`, `every_scalar_column_gets_a_zone_map`, `gc_removes_replaced_index_files`, `a_commit_reads_no_more_of_a_table_the_more_commits_it_holds` → `stored_tables_open_without_fieldgraph`, `index_serves_lookups_and_keeps_the_cache`, `gc_keeps_bundles_and_blobs_that_cache_entries_need`, speed `round_trips_match_requests_md` |
| `test_tensors.py` (17) | `test_codec.py`, `tensors_flow_between_ops_and_out_to_sql`, `memfd_ref_crosses_processes_without_copy`, `test_gpu.py` (the four GPU-handle cases and `a_gpu_call_reports_gpu_seconds`), cluster mode | — | memmap naming → `memfd_ref_crosses_processes_without_copy`; the handle path → `device_refs_route_local_and_copy_otherwise` |
| `test_transport.py` (2) | `streams_behave_alike_on_every_carrier`, `serve_streams_sql_after_auth` | — | FGP hello → Link dial |
| `test_use_cases.py` (6) | `test_use_cases.py` | — | — |
| `test_workers.py` (81) | `test_workers.py`, `test_cluster.py`, `test_failures.py`, `test_ops.py`, `test_admin.py`, `test_blobs.py`, `test_control.py`, `src/tests/budget.rs`, `src/tests/procs.rs`, `test_worker_loop.py`, `a_non_python_worker_serves_calls` (`a_worker_in_another_language_serves_an_op`) | Docker and coordinator restart: `a_docker_env_runs_unpacked_in_process_mode`, `the_plan_is_the_same_whatever_mode_the_node_runs_in`, `continuous_job_survives_a_coordinator_restart`, `rows_failed_before_a_coordinator_restart_make_the_job_partial`, `cancel_ends_a_job_the_coordinator_state_lost`, `completed_expand_pieces_keep_cache_and_errors_across_server_restart` | Process-tuning internals: `worker_tokio_runtime_caps_threads`, `a_node_runs_with_a_large_static_tls_reserve`, `fg_sets_its_memory_settings_and_its_workers_do_not_inherit_them`, `calls_over_an_op_cache_with_unindexed_entries_go_in_growing_chunks`, `a_blob_pack_commit_does_not_wait_for_its_hash_index_but_its_job_does`, `edits_write_their_table_data_on_the_coordinator`, `a_node_writes_only_table_data_files` → `profile_sizing_table`, `blob_hash_locates_through_the_key_map`, `multi_table_round_commits_together` |

Old fixture code (`conftest.py`, 441 lines, and `speech_fakes.py`, 337 lines) is replaced by the four helpers above, 585 lines in all.

### Did not fit, or needs a decision

These old cases have no new test. None is dropped silently.

| Old case(s) | Why no test |
| --- | --- |
| `hosted_training_for_a_client`, `a_node_runs_each_project_of_its_organization_in_its_own_processes` | They are covered only through `grant_matrix` and `node_policy_decides_hosts_variables_and_op_versions`. There is no end-to-end hosted-training scenario. |
| `per_row_ops_drawing_at_the_same_time_keep_their_results`, async half | Async calls with `concurrency>1` share one process's generators, so draws after an `await` interleave (core-model §5 limit). The sync half is in `seeded_draws_repeat_and_ignore_other_ops`. |
| `Project.cancel(job)` | Named in cli.md and design.md but not in the pyi; needs owner approval as a new public name (core-model §6). `fg cancel` and `Job.cancel` are tested. |

## Coverage check

### Public names in `docs/api/fieldgraph.pyi`

| Name | Tests |
| --- | --- |
| `project` | `local_project_uses_default_store_and_cache_dirs`, `store_root_holds_one_project`, `entry_point_validation`, cluster mode of every test |
| `op` and its options `name`, `init`, `batch`, `by`, `key`, `stream`, `concurrency`, `retries`, `timeout`, `resume` | `op_option_validation`, `entry_point_validation`, `shape_follows_callable_and_bindings`; `class_op_loads_once_per_process_with_resolved_init` (init); `batch_receives_lists_and_never_runs_one_by_one` (batch); `by_routes_each_key_to_one_call_and_reads_in_table_order` (by); `children_ids_parents_and_order` (key); `n_to_1_gives_a_value_and_n_to_m_a_table` (stream); `async_op_keeps_concurrency_calls_in_flight` (concurrency); `retries_count_attempts_and_timeouts_fail_attempts` (retries, timeout); `crash_restarts_from_the_last_link` (resume) |
| `graph` | `graph_rejects_input_mutation`, `graph_returns_the_wiring_result`, `test_graphs.py` |
| `Batch` | `entry_point_validation`, `test_batch.py`, `packs_by_items_cost_and_wait` |
| `secret` | `secrets_resolve_on_workers_and_stay_sealed`, `unset_secret_fails_naming_it`, `placement_options_stay_out_of_the_key` |
| `Project.name` | `local_project_uses_default_store_and_cache_dirs` |
| `Project.table` (`source`, `store`, `index`, `doc`, `disk_cache`) | `test_tables.py`, `test_writers.py`, `table_in_another_store_keeps_its_rows_cache_and_files_there`, `index_serves_lookups_and_keeps_the_cache`, `fg.tables` columns in `system_tables_expose_frozen_columns`, `disk_cache_setting_persists_and_serves_reads` |
| `Project.view` (`params`, `store`, `index`, `doc`, `disk_cache`) | `test_views.py`, `entry_point_validation` |
| `Project.worker` | `test_workers.py`, `entry_point_validation`, `placement_fits` |
| `Project.run` (`follow`, `refresh`, `keep`, `limit`, `name`) | `test_conformance.py`, `test_follow.py` (follow), `test_cache_options.py` (refresh, keep, limit), `limit_caps_root_reads`, `jobs_record_code_inputs_and_targets` (name), `selection_expands_unstored_and_stops_at_stored` |
| `Project.diagram` | `diagram_draws_without_running`, `diagram_boxes_edges_and_groups` |
| `Project.job` | `wait_status_and_attach` |
| `Project.drop` | `project_rename_and_drop` (table, view), `drop_cache_makes_the_next_reader_compute` (`cache:<op>`), `drop_and_gc_of_a_job` (job) |
| `Project.rename` | `project_rename_and_drop` |
| `Project.gc` | `test_gc.py`, `gc_eligibility_table` |
| `Project.sql` | `test_sql.py`, `sql_and_get_share_recipe_visibility` |
| `Project.get` | `get_reads_columns_in_pos_order`, `n_to_1_gives_a_value_and_n_to_m_a_table` (Value), `paths_become_blobs_and_come_back_as_paths` |
| `Project.actor` | `test_actors.py`, `actor_definition_rules` |
| `Column.__getattr__` | `reference_rules` |
| `Table.name`, `__getattr__`, `__getitem__`, `__setitem__` | `reference_rules`, `row_op_fills_its_column_in_table_order` |
| `Table.__delitem__`, `Table.rename` | `column_rename_and_delete` |
| `Table.of`, `Table.result` | `source_yields_of_and_result`, `of_has_exactly_its_types_columns`, `shape_refusal_rules` |
| `Table.append`, `update`, `delete` | `edits_are_immediate_versions_outside_jobs`, `missing_edit_target_fails_without_version`, `edit_rules` |
| `Value.__getattr__` | `reference_rules`, `value_arguments_resolve_live_or_committed` |
| `Op.name`, `Op.__call__` | `entry_point_validation`, `binding_rules`, `container_and_keyword_arguments_bind_per_row` |
| `Job.id`, `status`, `wait` | `wait_status_and_attach`, `job_state_machine` |
| `Job.cancel` | `cancel_stops_work_and_keeps_committed_rows`, `cancel_stops_retry_waits_and_blocked_user_code`, `fg_cancel_matches_job_cancel` |
| `Job.progress` | `progress_snapshot_counts_add_up`, `progress_shows_known_totals_before_prefetch` |
| `Job.logs` | `logs_capture_stdout_stderr_and_logging_per_op` |
| `Job.pin` | `gc_retention_keeps_latest_pinned_running_and_window` |
| `Actor.__getattr__`, `stop`, `__enter__`, `__exit__` | `calls_run_in_order_and_futures_decode`, `stop_answers_sent_calls_and_names_unsaved_ones`, `actor_definition_rules` |
| `Future.result` | `calls_run_in_order_and_futures_decode` |
| `Result.__iter__`, `to_arrow`, `to_pandas`, `to_pylist` | `result_reopens_its_query_on_each_consumption` |
| `RecipeConflict` | `recipe_conflict_between_running_jobs`, `native_errors_map_to_python_exceptions` |
| `VersionGone` | `gc_of_a_table_removes_its_old_versions_now`, `native_errors_map_to_python_exceptions` |
| `PermissionDenied` | `org_tokens_keep_organizations_apart`, `native_errors_map_to_python_exceptions` |
| System tables `fg.jobs`, `calls`, `ops`, `errors`, `logs`, `workers`, `recipes`, `versions`, `tables`, `edges`, `projects`, `nodes` | `system_tables_expose_frozen_columns` (all 12); content: `jobs_record_code_inputs_and_targets`, `fg_ops_and_recipes_record_definitions`, `fg_calls_record_each_calls_op_and_args`, `each_distinct_traceback_is_stored_once`, `logs_capture_stdout_stderr_and_logging_per_op`, `waiting_worker_says_why`, `fg_versions_and_information_schema`, `fg_graph_and_fg_edges_show_what_a_job_ran`, `fleet_tables_scope_by_token`, `fg_nodes_show_leases_and_generations`, `gpu_call_reports_gpu_seconds` (`fg.calls.gpu_seconds`) |
| Data columns `_id`, `_pos`, `_job`, `_parent`, `_call`, `_cursor`, `_source` | `select_star_is_id_and_user_columns`, `edits_are_immediate_versions_outside_jobs` (`_job`), `children_ids_parents_and_order` (`_parent`), `version_as_of_a_call_is_what_it_read` (`_call`, `_cursor`), `writers_from_two_scripts_keep_each_other_and_their_order` (`_source`) |
| CLI `fg server`, `fg node` (`--connect`, `--policy`, `--memory`, `--check`; `--runtime` is process only, approved) | cluster fixture, `node_policy_decides_hosts_variables_and_op_versions`, `memory_is_enforced_without_writable_cgroups`, `fg_node_check_exits_1_when_dependencies_are_missing`, `cli_help_and_errors_are_golden` |
| CLI `worker start/stop`, `project rm`, `secret set/rm`, `sql`, `gc`, `graph`, `wait`, `token create/revoke`, `store set/ls/unset`, `update` | `fg_worker_start_and_stop`, `fg_gc_and_project_rm_on_a_cluster`, `fg_secret_set_reads_stdin_and_rm_removes`, `fg_sql_formats_table_csv_json`, `fg_graph_and_fg_edges_show_what_a_job_ran`, `fg_wait_prints_json_and_exits_by_outcome`, `fg_token_create_and_revoke_validate_grants`, `fg_store_set_ls_unset`, `fg_update_moves_the_cluster_version` |
| CLI required control surface: `status`, `top`, `errors`, `nodes`, `leases` | `status_top_nodes_leases_errors_are_sql_views` |
| CLI `cancel`, `retry`, `doctor`, `cache gc`, `worker scale` | `test_control.py`, `retry_selection_and_doctor_checks`, `scale_and_drain`, `steals_spread_to_a_joining_node_and_empty_a_removed_one` |
| CLI `node join`, `cluster token`, `cluster add`, `cluster rm` | `joined_and_ssh_nodes_serve_jobs`, `fg_cluster_rm_drains_and_disconnects_a_node` |
| CLI `fg share` | Dropped (approved decision 3) |

### Contract sections

| Section | Tests |
| --- | --- |
| model: Objects; Identity and order; Records and schemas | `reference_rules`, `select_star_is_id_and_user_columns`, `duplicate_literal_ids_fail_with_evidence`, `children_ids_parents_and_order`, `values_round_trip_through_storage`, `declared_schema_holds_for_empty_and_null_outputs`, `source_yields_of_and_result` |
| definitions: Opening a project | `local_project_uses_default_store_and_cache_dirs`, `entry_point_validation` |
| definitions: Wrapping and calling ops | `op_option_validation`, `shape_follows_callable_and_bindings`, `binding_rules` |
| definitions: Naming tables and writers | `test_writers.py`, `entry_point_validation`, `store_that_cannot_hold_a_table_fails_at_definition` |
| definitions: Computed columns | `reference_rules`, `column_rename_and_delete` |
| definitions: Views | `view_definition_rules_at_run`, `entry_point_validation` |
| definitions: Graphs | `graph_rejects_input_mutation`, `test_graphs.py` |
| execution: Project.run | `test_conformance.py`, `selection_expands_unstored_and_stops_at_stored`, `bundle_is_uploaded_once_and_resent_when_missing` |
| execution: Refusals before execution | `core_refusal_rules`, `shape_refusal_rules`, `follow_and_loop_refusals`, `plan_error_texts_are_golden`, `planning_error_raises_before_any_job`, `preflight_fails_before_launch` |
| execution: Job API | `test_jobs.py`, `progress_shows_known_totals_before_prefetch` |
| execution: Diagram | `diagram_draws_without_running` |
| cache: What determines identity | `test_walker.py`, `keys_match_golden_vectors_shared_with_python`, `same_code_and_lock_give_one_key_across_clients`, `env_dir_builds_once_per_machine` |
| cache: Reruns | `rerun_executes_nothing_and_stores_no_copy`, `per_row_decisions`, `coverage_rules` |
| cache: keep; refresh; Per-parent cache requirements; Samples | `test_cache_options.py`, `keep_reuses_children_of_done_parents`, `sliced_refresh_replaces_children_and_removes_obsolete_ones`, `keep_is_an_o1_key_set_alias`, `shape_refusal_rules` |
| streaming: Stream inputs and outputs | `n_to_1_gives_a_value_and_n_to_m_a_table`, `each_iter_is_a_new_pass_in_table_order`, `row_plus_stream_reads_the_stream_per_row` |
| streaming: Expansion requirements | `test_expand.py`, `split_keeps_both_limits_and_holds_nothing`, speed `archive_expansion_stays_flat` |
| streaming: Resume decision | `first_missing_link_decision`, `rerun_hits_every_link`, `append_continues_from_the_last_link`, `edit_restarts_from_the_link_before_it`, `grown_multi_pass_input_continues_from_its_last_link`, `early_stopped_stream_hits_after_an_append`, `early_cutoff_keeps_later_links_and_their_rows` |
| streaming: by and count | `test_by.py`, `test_ranks.py` |
| streaming: follow and loops | `test_follow.py`, `test_loops.py`, `follow_and_loop_refusals`, `classifier_table`, `zset_weights_through_linear_ops_and_aggregates` |
| workers: Project.worker; Resource sizing requirements | `test_workers.py`, `fg_worker_scale_grows_and_drains_without_killing_calls` (live scaling), `profile_sizing_table`, `cgroup_limits_v1_v2_and_ancestors`, `throttle_at_80_percent`, `profile_never_changes_keys_and_explicit_workers_win` |
| workers: Batch | `test_batch.py`, `packs_by_items_cost_and_wait`, `oom_halves_and_keeps_siblings` |
| workers: Class and async lifetime | `class_op_loads_once_per_process_with_resolved_init`, `async_op_keeps_concurrency_calls_in_flight`, `call_tmpdir_lifecycle`, `fg_worker_start_and_stop` |
| workers: secret | `secrets_resolve_on_workers_and_stay_sealed`, `preflight_fails_before_launch` |
| actors: all four sections | `test_actors.py`, `actor_definition_rules`, `actor_limits_and_idle_rules` (approved: log and checkpoints, no replay) |
| storage: Editable rows | `edits_are_immediate_versions_outside_jobs`, `literal_sync_follows_the_supplied_rows`, `edit_rules` |
| storage: Column and table rename; drop | `column_rename_and_delete`, `project_rename_and_drop`, `drop_and_gc_of_a_job` |
| storage: gc and pinning | `test_gc.py`, `gc_eligibility_table` |
| storage: File access requirements | `test_blobs.py`, `fuse_mount_serves_filename_reads` |
| storage: Blobs and Project.get | `paths_become_blobs_and_come_back_as_paths`, `get_reads_columns_in_pos_order`, `pack_rules` |
| sql: Query timing and materialization | `result_reopens_its_query_on_each_consumption`, `sql_and_get_share_recipe_visibility` |
| sql: Query language and parameters | `params_bind_positionally_and_by_name`, `sql_is_read_only_and_starts_no_computation`, `rewrite_versions_and_params` |
| sql: Views and live inputs | `test_views.py`, `classifier_table` |
| sql: Versions and names | `version_as_of_number_and_job`, `version_as_of_a_call_is_what_it_read`, `sql_reads_other_projects_of_the_same_org` (external tables dropped, approved decision 2) |
| errors: Python exceptions | `native_errors_map_to_python_exceptions`, `planning_error_raises_before_any_job` |
| errors: Attempts and row failures | `test_failures.py`, `backoff_schedule`, `retry_policy_by_split` |
| errors: Cancellation and cleanup requirements | `cancel_stops_work_and_keeps_committed_rows`, `fg_cancel_matches_job_cancel`, `cancel_stops_retry_waits_and_blocked_user_code`, `call_temp_dirs_are_removed_after_cancel_and_worker_death`, `memory_is_enforced_without_writable_cgroups` |
| errors: Recovery limits | `killed_node_work_moves_and_rows_commit_once`, `relet_feed_redelivers_uncommitted_rows` |
| system-tables: every table | `system_tables_expose_frozen_columns` (types and nullability), the content tests in the pyi table above |
| cli: Available commands; Location and credentials; Read output and exit status; Mutating commands | `test_cli.py`, `cli_help_and_errors_are_golden`, `fg_gc_and_project_rm_on_a_cluster`, `fg_update_moves_the_cluster_version` |
| cli: Required control surface | `status_top_nodes_leases_errors_are_sql_views`, `joined_and_ssh_nodes_serve_jobs`, `test_control.py`, `fg_doctor_reports_each_check`; `Project.cancel` awaits approval ("Did not fit") |
| conformance: example and all behavioural rows | `conformance_example_runs_verbatim`; rows map to tests marked "Conformance …". "Actor replay" is dropped (approved decision 1); "Actor crash" becomes `actor_crash_raises_in_flight_calls_and_restarts_from_its_last_link`; "Multiple passes" becomes `grown_multi_pass_input_continues_from_its_last_link` (approved) |
| differences.md | Limits, not requirements. Each stated limit that a user can see has its test: `sql_and_get_share_recipe_visibility`, `result_reopens_its_query_on_each_consumption`, `logs_capture_stdout_stderr_and_logging_per_op`, `view_definition_rules_at_run` |
| api-consistency §1–§6 | §1 `sql_and_get_share_recipe_visibility`; §2 `graph_rejects_input_mutation`; §3 `container_and_keyword_arguments_bind_per_row`, `binding_rules`; §4 `large_parent_streams_bounded_chunks_before_it_ends`; §5 no change, because the contract keeps the progress snapshot (`progress_snapshot_counts_add_up`); §6 `keep_reuses_children_of_done_parents` |
| core-model §5 (v4.3): no fusion, GPU handles, language-neutral workers, seeds | `tensors_flow_between_ops_and_out_to_sql`, `test_gpu.py`, `device_refs_route_local_and_copy_otherwise`, `a_non_python_worker_serves_calls`, `seed_derivation_matches_golden_vectors`, `worker_seeds_generators_from_the_call_seed`, `worker_reseeds_at_each_closed_link`, `seeded_draws_repeat_and_ignore_other_ops`, `restart_draws_what_a_fresh_run_drew` |
| design §2–§7 | Covered by the sections above, plus `test_recovery.py` (§4), `test_admin.py` (§5–§6) and `test_auth.py` (§7) |
| benchmarks.md | File access → `test_blobs.py`; ownership and recovery → `test_recovery.py`, `ownership.rs`, speed `snapshot_and_lease_cost_under_5_percent`; workers → `src/tests/budget.rs`, `test_admin.py`; cache and streaming → `same_code_and_lock_give_one_key_across_clients`, `test_expand.py`; observation → `progress_shows_known_totals_before_prefetch`, `stall_detected_after_60_s_without_a_commit`, `rolling_rates_and_eta`; workloads → speed suite |
| invariants.md happy stories | `test_use_cases.py` |

## Summary

Tests and lines per MVP and level. The lines are the file budgets above. Python integration files also run in cluster mode from MVP 2 at no extra lines.

| MVP | Integration, Python | Integration, Rust | Unit, Python | Unit, Rust | Speed | Total |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1. Local core | 59 · 1,335 | 13 · 615 | 16 · 480 | 87 · 2,765 | — | 175 · 5,195 |
| 2. Cluster | 55 · 1,265 | 10 · 328 | — | 20 · 907 | 7 · 335 | 92 · 2,835 |
| 3. All op shapes | 69 · 1,313 | 8 · 390 | 5 · 120 | 27 · 937 | 3 · 90 | 112 · 2,850 |
| 4. Continuous | 42 · 1,020 | 4 · 160 | 1 · 50 | 11 · 303 | 3 · 70 | 61 · 1,603 |
| 5. Operations | 36 · 855 | 7 · 274 | — | 17 · 876 | 3 · 80 | 63 · 2,085 |
| Shared helpers | 225 | 200 (`fg-testkit`) | 40 | (in `fg-testkit`) | 120 | 585 |
| **Total** | **261 · 6,013** | **42 · 1,967** | **22 · 690** | **162 · 5,788** | **16 · 695** | **503 · 15,257** |

Cells read "tests · lines". The helper row has lines only.

Per crate or directory (unit plus Rust integration test budgets, excluding helpers):

| Crate / directory | Lines | Product budget (core-model §7, v4.3) |
| --- | ---: | ---: |
| `fg-model` | 360 | 2,670 |
| `fg-logic` | 1,280 | 3,480 |
| `fg-link` | 400 | 2,130 |
| `fg-store` | 1,635 | 10,280 |
| `fg-coordinator` | 675 | 7,500 |
| `fg-node` | 1,326 | 14,575 |
| `fg-embed` (cross-crate integration) | 1,225 | 150 |
| `fg`, `fg-py` | 80 | 1,630 |
| `python/tests` (client and worker units) | 650 | 4,515 |
| `tests/` (Python integration) | 6,174 | — |
| `benches/speed` | 575 | — |
| Helpers | 585 | — |
| **Total** | **15,067** | **46,930** |

Checks on this plan:
- Every file is ≤ 400 lines; the largest are `tests/test_streams.py` at 310 and `tests/test_views.py` at 300.
- Every §4 case 1–46 appears exactly once in the mapping table.
- No test depends on a later MVP's feature.
- No test is `xfail`; GPU tests skip only without a CUDA device.
- The total, 15,067, is under the 15,000 cap.

## Round-3 Regression Suites

`tests/test_r3_blobs_cache.py` — **380 lines**
- Blobs (`p.get`, `p.sql` nested, 1→N/stream/value blobs, `seek(0, 2)`), `Null -> Struct` widening, 1→N failure recovery, 0-child parent cache, sliced refresh invalidation, unstored columns in 1→N, column-stream vs whole-table upstream failures, type-independent `null()` keys, and mixed error schema normalization.

`tests/test_r3_views_follow.py` — **380 lines**
- Chained SQL views (`delete` zombies, agg→join, join→downstream, live LEFT JOIN dup `_id`, self/non-equi joins, finite aggregate voids), `follow=True` 1→N/join RHS edits/`by=` stream rewinds + schema widening, `by=` rewind data loss, out-of-`_pos` order, and `Outbox` ack wakeup.

`tests/test_r3_loops_api.py` — **380 lines**
- Feedback loops (computed col, two views, external seed cache/invalidation, multi-writer loop, crash-recovery Lance replay, loop error recording), `update` type widening, `rename` view protection, `@fg.graph` worker pool precedence, `init={"m": Value}`, stream/actor/batch timeouts, polymorphic actors, unstored views over unrun deps, diagram groups, GC `VersionGone`, and `__main__` future annotations.


## `.lane` Language & Cut-Over SDK Tests

`crates/fg-lane/src/tests/parser.rs` — **220 lines**
- `.lane` lexer, parser, and real-world 36-pipeline grammar coverage tests.

`crates/fg-lane/src/tests/resolve.rs` — **220 lines**
- `.lane` module/glob imports, `fn`/SQL snippet expansion, column-level DAG, and loop cycle tests.

`crates/fg-lane/src/tests/check_lower.rs` — **340 lines**
- `.lane` Python AST inspector, static type/shape checker, IR lowering, and static cache planner tests.

`crates/fg-embed/src/tests/lane.rs` — **130 lines**
- Embedded `.lane` check, plan, trace, and JSON-to-Arrow batch tests.

`crates/fg/src/tests/lane.rs` — **130 lines**
- `fg` CLI `.lane` subcommands (`check`, `plan`, `run`, `preview`, `trace`, `tag`, `append`, `upsert`, `delete`).

`tests/test_lane_sdk.py` — **80 lines**
- Cut-over slim Python SDK (`TableExistsError`, `upsert`, `delete(where=)`, `inputs`, `trace`, `check_lane`, `plan_lane`).

`crates/fg-lane/src/tests/lsp.rs` — **270 lines**
- `fg lsp` stdio JSON-RPC framing, strict diagnostics, AST semantic tokens, inlay type hints, completions, Quick Fixes, and formatting tests.
