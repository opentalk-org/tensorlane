# Known issues

What is broken, surprising, or different from the design on this build (branch `where-is-flake`, from `fieldgraph` at `f58b4edf`). Each entry says what happens, how it was observed, and where to look. Entries marked "observed" were reproduced by running the build; the rest come from reading the code.

## Runtime behaviour

**Computed cells are reused only within one hosting process (observed).** Running the same target twice from the CLI executes every op again: `fg.logs` shows the op's prints in both jobs, and `fg.calls` has identical `call_key` and `op_key` values with `rows_cached = 0`. Recipes and cell-file records live only in the hosting process's memory; on reopen, the coordinator rebuilds source fragments but not computed ones, so both reuse gates fail. Two runs inside one long-lived Python process (`fg.project(...)` then `run_lane` twice) do reuse cells. `fg plan` compares op keys and recipes statically, so it reports "cached" either way. Results are correct; only the reuse is missing. Code: crates/fg-coordinator/src/frag_cache.rs (`hydrate_from_sources`), options.rs, control.rs.

**A rerun from a new process feeds downstream ops nulls (observed).** In `dataset.tlane` (`tar $= asset(shards.uri)`, then `from untar(shards.tar)`), the second `fg run` doesn't call `asset` again but passes `None` for `shards.tar` to `untar`, which fails with `'NoneType' object has no attribute 'open'`. A scoped `fg sql dataset.tlane` still shows the stored `tar` values. `fg run --refresh asset` makes the run succeed but appends a second copy of every `untar` child row (128 rows, 64 distinct `_id`s). Until this is fixed, rerun such a pipeline only into a fresh store.

**Rerunning a 1→N pipeline from a new process fails (observed).** The second `fg run` of a target with a generator op fails with `_id d1/0 written twice`, for the same reason as above: the new host doesn't know the children already exist. Code: crates/fg-coordinator/src/catalog_put.rs.

**Background compaction advances `main` (observed).** Every finishing job sets a branch ref, and maintenance jobs such as `compact fg.calls` have no branch, so they default to `main`. `refs/heads/main` then points at a maintenance job instead of the last pipeline run. In one store the compaction job failed. Code: crates/fg-coordinator/src/fence.rs, system.rs.

**Branch-qualified tables lose computed columns after a reopen (observed).** `SELECT … FROM "exp/strip".cleaned` from the CLI shows only source columns, and selecting a computed column fails with "No field named norm". The same in-memory state is the cause: within the process that ran the jobs, `"main".cleaned` does include `norm`. Code: crates/fg-coordinator/src/sys_tbl.rs (`ref_table_pins`).

**`fg explain` contradicts itself (observed).** It reports a target as `InSync` and then lists each of its nodes as `[new]: new`.

**`fg run` waits forever for a GPU that local mode can't provide (observed).** Any `vram = …` on a worker, even `vram = 0GB`, asks for one GPU. Preflight treats a worker no node can host as "wait for a bigger node", and in local mode no node ever joins. `fg run` waits with no timeout, while `fg.jobs` already shows the job as `succeeded` and `fg.workers` shows the pool `waiting` with "gpu: needs 1, the largest node has 0". This is why `examples/demo_rl` (`vram = 0GB`) never returns on a machine without a GPU; removing the `vram` line makes it exit in seconds. Code: crates/fg-lane/src/deploy.rs, crates/fg-coordinator/src/preflight.rs, crates/fg/src/lane.rs.

**CLI store and project resolution is inconsistent.**
- `--project` makes `fg run` ignore the `.trun` store and use `~/.fieldgraph/<project>`.
- On a cluster the project defaults to `default`.
- `pin`, `unpin`, `branch` and local `store gc` ignore `--profile` and `--cluster` and fall back to `~/.fieldgraph/default`.
- Local `store gc` ignores its target argument.
- With `FG_STORE` exported, any `--cluster` is a usage error.

Code: crates/fg/src/lane_run.rs.

**`fg run --scratch` deletes the scratch store whatever the job's state**, so a failed scratch run leaves nothing to inspect. Code: crates/fg-embed/src/lane.rs.

**`fg job retry` fails in local mode.** The CLI that hosts the store exits, and the job fails with "coordinator restarted" (observed).

**`--keep` and `--refresh` take op names**, although `fg run --help` says "tables/columns". Code: crates/fg/src/lane.rs, crates/fg-coordinator/src/options.rs.

**Job commands need the project even with a store.** `fg job errors`, `fg job graph` and `fg log` fail with "--project or FG_PROJECT is required" when only `--store`/`FG_STORE` is given.

**Unknown `.trun` arguments are ignored silently.** `fg check` doesn't reject argument names it doesn't know, so typos do nothing. The bundled `examples/demo_rl/dev.trun` uses `disk_cache` (the real name is `disk`) and `idle`, which nothing reads.

**`fg check` misses whole classes of errors.**
- It exits 0 on an undefined op (`nope(…)`), on `from missing`, on undefined names, on SQL syntax errors and on unknown columns; all of these fail only at run time.
- `x.return` and literal columns (`c $= "x"`) also pass the check and fail when run.
- `../` Python imports are documented as rejected, but pass when the path exists.

Code: crates/fg-lane/src/check*.rs, resolve.rs.

**Declaration order matters silently.**
- An `op` used before its `op x = Class(…)` declaration runs with no init arguments.
- A `fn` called before its definition is not expanded.
- When a `fn` has body items, the tier at its call site (`let x $= f(…)`) is ignored and the result is ephemeral.

Code: crates/fg-lane/src/lower.rs, resolve_expand.rs.

**`storage` options don't reach the coordinator.** The lowered table options (`doc`, `index`, `disk`, …) are never sent, so `fg.tables.doc` stays NULL even for root tables. `$~=` on a single column behaves like `$=`; disk caching applies to whole tables only. Code: crates/fg-lane/src/plan.rs, lower_table.rs.

**Smaller language gaps:**
- arithmetic expressions lower to `null`;
- `.tvar` sizes of 1 GiB or more are truncated to whole GiB;
- `{ p: path }` parses as a record, not a schema;
- `fg codegen` emits `timestamp` and `date` without importing them.

Code: crates/fg-lane/src/tvar.rs, parse_expr.rs, codegen.rs.

**No `SHOW TABLES`, `DESCRIBE` or `information_schema`.** `fg sql` rejects the first two as "not a query" and has no `information_schema`. Use `SELECT name FROM fg.tables` and `SELECT * FROM fg.<table> LIMIT 0`; see [sql.md](sql.md).

## Environment

**`fg` is a shell builtin.** In bash and zsh, `fg` resumes a background job. Run `enable -n fg` (bash) or `disable fg` (zsh) once per shell, or call `env fg …` or the binary's path. In bash, `command fg` still runs the builtin.

**Python workers and the native library must come from the same toolchain.** A `python/.venv` built outside the dev shell fails in workers with `version 'GLIBC_2.43' not found`. Recreate it inside the shell: `rm -rf python/.venv && build`.

**Debug binaries only run on the machine that built them.** Debug builds link `target/debug/libfg_deps_dylib.so` and Rust's `libstd` by absolute path, and Nix-built binaries use a `/nix/store` loader, so `fg cluster add` (which copies the local `fg` to the remote host) needs a portable release build.

**The Run IDE needs internet access.** It loads Monaco from `cdn.jsdelivr.net`, and ELK from a hard-coded `/home/coder/projects/metrics-viewer` path or, failing that, the CDN. Code: tools/run_ide.py, tools/ide/.

**The VS Code extension has gaps:**
- it calls `fg preview`, which doesn't exist;
- its `fg check` problem matcher never matches;
- its README installs a `.vsix` version that isn't committed;
- the newest committed `.vsix` is older than the source.

Code: editors/vscode-tlane/.

**Release builds may still link the shared dependency library (unverified).** `fg-coordinator` uses `fg_deps_dylib` outside the debug-only guard, so a release `fg` may depend on `libfg_deps_dylib.so` without a path to find it. This matters for the Nix packages, which have not been built end to end. Code: crates/fg-coordinator/src/chains.rs, rows.rs, values.rs, admin.rs, pipeline.rs.

## Repository health

**14 of 703 Rust tests fail** (`cargo test`, 689 pass):

| Crate | Failing tests | Likely cause |
|---|---|---|
| fg-coordinator | `edits::tests::create_only_upsert_and_delete_where` | |
| fg-embed (lib) | `lane::tests::external_parquet_zero_copy_streams_diffs_and_guards_writes`, `global_naming_isolates_projects_guards_overwrites_and_supports_unquoted_sql_and_mv`, `prunes_unreachable_imported_tables_and_ops`, `inline_literal_auto_diffs_add_remove_change_and_noop`, `run_lowered_rejects_fallback_stores_and_persists_reaches_and_remote_bundle` | |
| fg-embed `maintenance` | `compaction_never_touches_a_fragment_under_an_open_lease`, `compaction_swaps_files_and_remaps_entries_in_one_txn` | |
| fg-embed `requests*` | `local_`, `live_`, `ops_`, `shape_requests_match_requests_md` | runs now make more object-store requests than the targets in `crates/fg-testkit/requests.txt` (a cold local run reads its group file twice) |
| fg-embed `ve_contract` | `gate_4_store_contains_only_ve_prefixes`, `gate_6_zero_swallowed_sqlite_errors_in_product_code` | |

**The line budget is exceeded.** `python3 tools/budget.py` fails: 74,666 product lines against a hard cap of 55,000, and 36 files over the 400-line limit. `AGENTS.md` says an overrun stops feature work until the code is simplified.
- `AGENTS.md` gives the cap as 50,000; `budget.toml` says 55,000, which is what the script checks.
- `budget.toml` points at the deleted `docs/core-model.md` and `docs/tests.md`, so the per-test-file budgets are skipped.
- The script doesn't check `tools/` (`run_ide_assets.py` is 420 lines).

**`ruff` fails.** `ruff check` reports 9 findings and `ruff format --check` lists 9 files. ruff 0.17 also formats Python blocks inside Markdown, so Markdown files are part of that gate.

**Broken examples.**

| Example | Problem |
|---|---|
| `examples/demo_rl/seed.py` | crashes: `pathlib` is not imported, so `gold_eval` stays empty and `rl_online`/`eval_snapshot` fail with "No field named domain" |
| `examples/demo_rl/dev.trun` | needs a secret `HF_TOKEN` even though its scraper generates synthetic data, and its `vram = 0GB` worker makes `fg run` wait forever without a GPU |
| `examples/hn_corpus` | fails with "No field named word_count": its JSONL seed is not loaded |
| `examples/basics/*.trun` | need seed rows that only the matching `.py` scripts insert, into a temporary store |
| `examples/ckpt_evolution` | imports from a hard-coded `/home/coder/projects/fieldgraph/…` path, so even `fg check` fails |
| `examples/basics/failures.py` | fails at line 61–63: a `keep` with a refresh slice writes an overlay edge that SQL never reads |
| `examples/hn_corpus/pipeline.trun` | its default store is an S3 bucket |
| `examples/hf_corpus` | deletes and rewrites files inside the repository when run |
| `examples/pipelines/ml/pipeline1_adtech_graph_composition` | fails |
| `examples/demo_rl/types.tlane` | documents an `fg codegen --package` flag that doesn't exist |
| `examples/README.md` | doesn't list `hn_corpus`, `hf_corpus`, `ckpt_evolution` or three of the pipelines |

**Stale design links.** `docs/design.md` and `docs/architecture.md` link to ten files that the commit `f600ce9f` deleted (`docs/contract/*`, `api-consistency.md`, `benchmarks.md`, `core-model.md`). `docs/value-edge-model.md` still says "design proposal", although the runtime has used that model since early December.

**No CI.** The branch has no CI configuration; the gates in `AGENTS.md` run by hand.

## From the code review

Found while reading the code for this manual; not all were reproduced.

### Caching, refs and SQL

- **`__init__` arguments don't enter the op key.** Changing a literal init argument of a class op (`op asr = Transcriber(precision = "fp16")`) keeps cached outputs, although the design says it shouldn't. Code: crates/fg-lane/src/deploy.rs.
- **`tune op(cache = "value" | "group")` does nothing.** The value is parsed into `op_cache_modes` and never read. Code: crates/fg-lane/src/deploy.rs.
- **`keep` with a SQL-predicated `refresh` slice writes an overlay edge that scoped SQL never reads.** The done bits are recorded under the plain edge, so `examples/basics/failures.py` fails at line 63. Code: crates/fg-coordinator/src/catalog_ops.rs, options.rs.
- **GC keeps only runs a ref names directly**, not everything reachable from refs, and pins don't write `refs/tags/…`. Code: crates/fg-store/src/commit.rs, crates/fg-coordinator/src/fence.rs.
- **Time travel:**
  - scoped queries match column names against snapshot paths and ignore historical edges;
  - after a reopen, tag-based queries fail because versions carry no job;
  - a tag named like `v1` is read as version 1.

  Code: crates/fg-store/src/local.rs, crates/fg-coordinator/src/sql_srv.rs, frag_cache.rs.
- **`fg.tables` metadata is wrong after a reopen:**
  - `created` and `updated` show the open time;
  - `bytes` is 0;
  - `rows` is 0 for seeded roots.

  Code: crates/fg-coordinator/src/frag_cache.rs.
- **Eight `fg.calls` columns are never written.** Code: crates/fg-coordinator/src/values.rs, crates/fg-node/src/records.rs.
- **`fg.nodes` and `fg.workers` keep `alive = true`** after the host process exits.
- **`fg sql --json` is ignored**; only `FG_SQL_FORMAT` changes the output format. Code: crates/fg/src/main.rs.
- **`p.cache.drop("<op>")` frees nothing.**
- **The cache summary attributes runs by substring**, so an op whose name contains another's gets its runs too. Code: crates/fg-coordinator/src/cache_summary.rs.
- **The GPU price table rates an L40S as an L4.** Code: crates/fg-coordinator/src/cache_gc.rs.
- **Parts of the value-edge design aren't built:**
  - edges aren't canonicalized through `canon_fn`;
  - `epacks/`, `masks/`, `stats/` and `index/` are never written;
  - the "8 partial runs before folding" path is unused.

  Code: crates/fg-lane/src/lower.rs, crates/fg-store/src/store.rs, value_edge.rs.
### Ops and the Python client

- **`tune op(concurrency = N)` has no effect.** The lowered op entry never carries it, so async ops run one call at a time per worker; 8 and 1 measure the same. Code: crates/fg-lane/src/deploy.rs, python/fieldgraph/calls.py.
- **`Batch(wait = …)` is never used.** It is parsed into the IR (`max_wait_ms`) and read nowhere. Code: crates/fg-lane/src/deploy.rs, crates/fg-logic/src/ir.rs.
- **A `list[T] -> list[U]` op without `tune … batch` is called once per row.** It isn't an error and there's no warning; add `batch = Batch(…)` in `.trun`.
- **The op key hashes PEP 723 header lines, not the resolved lock**, so an upstream release that satisfies the same header doesn't change the key. Package versions from `uv.lock` are hashed only for files without a header. Code: crates/fg-lane/src/pyast_deps.rs.
- **`dict` and `Any` in op signatures are rejected only by `fg check --strict`**, not by default. Code: crates/fg-lane/src/check_imports.rs.
- **`from f()` where `f` returns a list panics** with "struct array", although the checker accepts it. Code: crates/fg-lane/src/check_table.rs.
- **A table's computed columns can disappear from SQL** when a generator streams that table, depending on declaration order.
- **`.return` of a split** passes the check and fails at run time.
- **Actors:**
  - keyword arguments are applied positionally;
  - a failing method runs three times;
  - `Project.actor` sends no IR, so a job that targets the actor never finishes, and other handles in that process then fail with "driven by another handle".

  Code: python/fieldgraph/worker.py, actors.py.
- **Python API:**
  - `p.get(lane, name)` raises `KeyError` for a generator's return value when given the short name;
  - a second `iter()` over a stream result returns no rows;
  - `preview` filters on `id`, not `_id`.

  Code: python/fieldgraph/project.py, cache.py.
- **`uv lock` failures are cached permanently**, including transient ones such as a network error. Delete `~/.cache/fieldgraph/uv-locks` to retry. Code: crates/fg-embed/src/py_deps.rs.
- **Stale stubs and tests:**
  - `python/fieldgraph/__init__.pyi` lacks `Project.cache`, `CacheManager`, `inspect_lane`, `Job.unpin` and `Result.take`;
  - `_native.pyi` declares a `NativeFuture` that doesn't exist;
  - `python/tests/test_actor_validation.py` and `test_bind.py` use the removed `fg.op` and `p.worker`.

### Runtime and cluster

- **`fg cluster add` never starts a node.** The tunnel keeper it leaves on the remote host runs `fg node join`, which doesn't exist (the command is `fg cluster node join`). Its target also has to be written `ssh://user@host`, although the help says `user@host`. Code: crates/fg/src/ssh.rs.
- **Only local paths, `file://` and `s3://` stores work.** `gs://…` and `r2://…` fail with "unknown scheme"; reach R2 through `s3://` with an endpoint (see [cluster.md](cluster.md)). Code: crates/fg-embed/src/config.rs.
- **`fg cluster node --memory` and `--runtime` are ignored**, and `--policy` takes a JSON file path although its help says "label". Code: crates/fg/src/main.rs, crates/fg-node/src/host.rs.
- **`fg cluster doctor` always reports 0 nodes and no project secrets**, and `fg cluster top <job>` ignores the job. Code: crates/fg/src/cli.rs, views.rs.
- **`--role` replaces the store URI**, which is then lost. Code: crates/fg/src/cli.rs.
- **A cancelled job's waiting lease still blocks `fg worker stop`** ("held by job …"). Observed. Code: crates/fg-coordinator/src/groups.rs.
- **`fg cluster node` without `--connect` falls back to `FG_CLUSTER`**, which is the client port, and fails.
- **Access control has gaps:**
  - `fg project rm` matches projects by name across orgs without a token check;
  - hosts, policy and org on node tokens are never enforced;
  - `fg.projects` is readable by any token;
  - if the first token created isn't an owner token, the cluster can never get one;
  - the CA's `key.pem` is written without 0600 permissions.

  Code: crates/fg-coordinator/src/admin.rs, crates/fg/src/server.rs, tls.rs.
- **Cross-org sharing and per-table stores aren't built.** `fg project` has only `rm`, and nodes never read per-table store state. Code: crates/fg-coordinator/src/leases.rs, sql_srv.rs.
- **The store lock's `host` field is usually empty**: it comes from `HOSTNAME`. Code: crates/fg-store/src/lease.rs.
- **"permission denied: permission denied:"** is printed twice.
- **A cluster node opens the catalog itself** and may write an `EpochFence` into the shared `_commits/`. Code: crates/fg/src/projects.rs.
- **External Parquet seeding commits through the client's own catalog**, not the hosting process's. Code: crates/fg-embed/src/lane_seed.rs.
- **Local mode never snapshots the catalog**, so `_commits/` is never truncated.
- **Node heartbeats always report zero load.** Code: crates/fg-node/src/host.rs.
- **Dead workers count as live.** `fg.workers` keeps `alive = true` after the host exits, so `fg cluster top` counts them.
- **Doc-comment drift:**
  - commit rounds run a quarter interval after the tick, not the documented half (crates/fg-model/src/part.rs vs crates/fg-coordinator/src/lib.rs);
  - `wire.rs` lists `feed/` and `init/` streams that don't exist.
- **Dead code:** `gpu::Pins` and `max_wait_ms` are never used.

### Design documents vs the code

`docs/architecture.md` and `docs/design.md` describe several things the code does differently or not at all:

| Design says | Code does |
|---|---|
| Stores on S3, R2 and GCS | local paths, `file://` and `s3://` only (R2 through `s3://` with an endpoint) |
| Cross-org sharing, per-table stores | not built |
| Catalog at `_catalog.sqlite`, selectable with `FG_CATALOG`, Postgres supported | `<store>/_catalog/catalog.sqlite` (or under the cache directory for S3 stores); no `FG_CATALOG`; the Postgres schema is never loaded |
| Catalog snapshots under `snapshots/<seq>` with `head.json` and `quick_check` | one `_catalog/snapshot.sqlite.zst` written with `VACUUM INTO`, restored only when no local catalog exists |
| Store layout version 4 with `tables/` datasets and `blobs/<hex>/<uuid>.pack` | layout version 5 with single-file `groups/` and `edges/`; packs fill to 64 MiB, not 32 MiB |
| Groups are content-addressed | groups are keyed by table and file |
| Hourly background GC | GC runs only on request |
| A coordinator relay for clients that can't reach nodes | `relay` is exported but never called |
| Docker and k3s runtimes | `docker://` environments are refused; run `fg cluster node` inside the image |
| Separate keepalive settings for loopback | every caller uses the remote settings |
| cgroup usage and throttling feed resource limits | only limits are read |
| 200 ms commit interval in test mode | `Mode::Test` is never selected |
| The join token carries a secret-key bootstrap | not in the join URI |
| 8,192-row adaptive reads at concurrency 8 | not found |
| Op keys include init values and the resolved worker lockfile | init values are left out; PEP 723 header lines are hashed instead of the lock |
| Async `concurrency=` per op | parsed, never applied |
| `fg.op(..., profile=)` and `p.worker(...)` | neither exists in the Python API |

- **Command names in the docs are out of date:**
  - `docs/architecture.md` says `fg server` and `fg node` (now `fg cluster server` and `fg cluster node`);
  - `docs/design.md` says `fg cancel` (now `fg job cancel`);
  - `docs/value-edge-model.md` says `fg append`, `fg upsert` and `fg delete` (now under `fg table`).
- **The agent skill (`skills/fieldgraph`) disagrees with the code in several places:**
  - it names Python API calls that don't exist: `p.inspect`, `p.plan`, `p.sample`, `p.cache.simulate_gc` (the real ones are `fieldgraph.inspect_lane`, `plan_lane`, `preview` and `cache.simulate`);
  - it writes module imports like `import eval_lib:scoring.tlane` unquoted, which is a parse error;
  - it recommends a `fn` call-site `$=`, which is ignored;
  - it says to list only leaf targets in `run`, but unlisted stored producers are not recomputed;
  - its `training.md` passes a stream without `stream()`, leaves types undeclared and uses `run.of(T)`, which doesn't exist;
  - its `pipeline.md` uses `let x $= from words(…) {}`, which isn't valid syntax;
  - it shows per-column `$~=` and `storage t.col(disk = …)`, which do nothing.
- **The skill's `slow.md` names variables the code never reads**: `FG_STATE_DIR`, `FG_LOG` and `RUST_LOG`. The skill's `sql.md` uses `fg share`, which doesn't exist, and `fg store unset ORG`, which takes a target.
- **`skills/fieldgraph/references/sql.md` is wrong in four places:**
  - `fg.tables.columns` and `shared` don't exist;
  - `reaches` is a string, not a list;
  - `FOR VERSION AS OF '<job>'` doesn't work as described;
  - GC isn't hourly, and `FG_RETENTION` applies only to `p.gc`.
