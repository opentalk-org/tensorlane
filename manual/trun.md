# Runtime manifest reference: .trun

A `.trun` file says where and how a pipeline runs: which `.tlane` topology to load, which `.tvar` variables to bind, the project and store, op tuning, per-table storage options, worker pools, and named runs. This chapter documents every clause and every argument the code reads today, with its value type, default and effect, how `fg run file.trun::target` selects what to run, and which CLI flags override which clauses. The shared lexical syntax, `import` and `.tvar` format are in [language.md](language.md); CLI flags in full are in [cli.md](cli.md).

## Clauses

| Clause | Form | Purpose |
| --- | --- | --- |
| `import` | `import ./pipeline.tlane` | Load `.tlane` (or other `.trun`) files |
| `vars` | `vars ./dev.tvar` | Bind variables and table seeds |
| `project` | `project("name", store = ..., fallback = ...)` | Project name and store |
| `tune` | `tune op(...)`, `tune [a, b](...)` | Execution settings per op |
| `storage` | `storage table(...)`, `storage table.col(...)` | Storage and cache options per table or column |
| `worker` | `worker name(...)` | A worker pool and the ops it runs |
| `run` | `run name(targets..., options)` | A named run selectable with `file.trun::name` |
| `type` | `type T { ... }` | Accepted (not flagged), as in `.tlane` |

`.trun` files cannot hold `namespace`, `from python`, `let`, `op`, `actor` or `fn`; those belong in `.tlane` ([language.md](language.md#file-kinds)). Clauses may appear in any order. Clause and argument names follow the usual syntax: `name(arg, key = value, ...)` with an optional trailing comma.

```text
pipeline.trun
  ├── import ./pipeline.tlane ──► topology (types, ops, tables, views)
  ├── vars   ./dev.tvar       ──► scalars and table seeds
  ├── project(...)            ──► project name, default store
  ├── tune / storage / worker ──► placement, batching, storage (never in op keys)
  └── run name(...)           ──► named target sets: fg run pipeline.trun::name
```

Code: crates/fg-lane/src/parser.rs, crates/fg-lane/src/deploy.rs, crates/fg-lane/src/deploy_check.rs

## Argument values

Arguments are evaluated when the project is lowered. Each argument accepts a fixed set of forms; anything else is treated as absent.

| Kind | Accepted forms |
| --- | --- |
| String | String literal, a `.tvar` variable holding one, `env(...)` |
| Number | Integer or float literal, a `.tvar` variable, `env(...)` whose value parses as a number |
| Size | Size literal (`16GB`), string (`"16GB"`), `.tvar` variable, `env(...)`; a bare integer is ignored |
| Duration | Duration literal only (`30s`); variables and `env(...)` are ignored |
| Boolean | `true` or `false` literal only |
| Name list | Literal list of names or dotted paths |
| String list | Literal list of strings; for `hosts` and `fallback` also a `.tvar` variable holding one |

`env("NAME", default = x)` looks up a `.tvar` variable `NAME` (or `name`) first, then the process environment, then `default`, which may itself be a `.tvar` variable. A size literal is passed on as `"<n>GB"` when it is at least 1 GiB, truncated to whole GiB (so `1536MB` becomes `1GB`), and as `"<n>B"` below that; a string passes through unchanged.

Code: crates/fg-lane/src/tvar.rs (`resolve_scalar`, `eval_*_with`)

## import

```trun
import ./pipeline.tlane
import "lib:shared/inputs.tlane"
```

Same syntax and resolution as in `.tlane` ([language.md](language.md#import)). A `.trun` usually imports one entry `.tlane`; it may import several, and may import another `.trun`.

Code: crates/fg-lane/src/resolve.rs

## vars

```trun
vars ./dev.tvar
vars "configs:prod.tvar"
```

Loads a `.tvar` file ([language.md](language.md#tvar-files)). The path resolves like `import`; write the `.tvar` extension, because a bare stem tries `.tlane` and `.trun` first. Several `vars` lines are merged in order and later entries win. `vars` is read in `.trun` files (including imported ones), never in `.tlane`. `--var-file` files on the command line are merged after all `vars` lines.

Code: crates/fg-lane/src/resolve.rs (`Loader::load_file`), crates/fg-lane/src/tvar.rs (`load_tvar_file`)

## project

```trun
project("calls", store = env("FG_STORE", default = "./store"))
project("demo_rl", store = env("FG_STORE", default = store_uri), fallback = ["s3://org-prod@2026-12-05"])
```

| Argument | Type | Default | Effect |
| --- | --- | --- | --- |
| first, positional | String literal (required) | — | Project name: the `<project>` part of every global table name and the default catalog project |
| `store` | String | `~/.fieldgraph/<project>` | Default store. A relative path resolves against the entry file's directory; `://` URIs are kept. |
| `fallback` | String or list of strings | none | Fallback stores, each `uri` or `uri@tag`. Relative paths resolve like `store`; duplicates are dropped. |

The tag in a fallback spec is the text after the last `@` when it is non-empty and has no `/` (`"s3://org-prod@2026-12-05"` → store `s3://org-prod`, tag `2026-12-05`).

`fg run` refuses any project or storage with fallbacks: `fallback store runtime reads are not yet supported (configured fallback = [...])`. `fg check` accepts them.

With several `project` clauses, the last name and store win and fallbacks accumulate. The name and store precedence with CLI flags is in [CLI overrides](#cli-overrides).

Code: crates/fg-lane/src/deploy.rs (`collect_deploy_config`, `parse_fallback_spec`, `resolve_store_path`), crates/fg-embed/src/lane.rs (`run_lowered_in`)

## tune

```trun
tune normalize(batch = Batch(max_items = 64, wait = 20ms), retries = 1)
tune [compute_snr, normalize_text, embed_speaker](concurrency = 4, retries = 2)
tune fetch_hn_story(concurrency = 16, retries = 2, timeout = 30s, profile = "io")
```

The target is an op name, a dotted path, or a bracketed list of them. Settings apply by the name used at the call site: an imported function's local name, an `op` or `actor` name, or the Python class behind an `op`. Each `tune` replaces all earlier settings for the same name; nothing merges. Tune settings never enter op keys ([caching.md](caching.md)).

| Argument | Type | Default | Effect |
| --- | --- | --- | --- |
| `batch` | `Batch(...)` call | none (per row) | Call the op once per batch; see below |
| `concurrency` | Number | 1 | Meant as calls in flight per worker process for `async def` ops. In this version it has no effect: the lowered op entry never carries it, so the worker's gate stays at 1 ([known-issues.md](known-issues.md)) |
| `retries` | Number | 3 | Retry budget for failing calls (the IR describes the default as 3 attempts) |
| `timeout` | Duration | none | Time limit per attempt; without `batch` it applies per row |
| `profile` | String | `"gpu"` on nodes with GPUs, else `"cpu"` | Sizing of implicit workers: `"io"` (2 processes per CPU, at most 128, 2 GB each), `"cpu"` (one per CPU, 4 GB each), `"gpu"` (one per GPU). An `auto-` prefix is accepted. Other values fail on the node at run time. |
| `cache` | `"value"` or `"group"` | automatic | Recorded in the lowered project as the op's cache index mode; no runtime component reads it in this version |

`Batch(...)` arguments:

| Argument | Type | Default | Effect |
| --- | --- | --- | --- |
| `max_items` | Number | 32 | Most rows per call |
| `max_cost` | Number | none | A batch closes before the summed row cost would exceed this |
| `cost` | String | none | Name of a column of the input table holding each row's numeric cost; rows are sorted by it before packing |
| `wait` | Duration | 0 | Meant as the longest wait for a batch to fill; parsed and carried in the IR, but the node never uses it in this version |

The lowerer accepts any call as the `batch` value; only a call named `Batch` gets its `cost` validated.

With `batch`, the worker calls the op once per batch: each per-row parameter receives a list, constants are passed once, and the op must return a list with one value per row (`batch op f returned N values for M rows` otherwise). Write batched ops as `list[T] -> list[U]`; see [ops.md](ops.md).

`resume` is not a `tune` argument. It is read only from the op call in `.tlane` (`train(stream(x), resume = "start")`); see [language.md](language.md#calls-and-call-options).

Code: crates/fg-lane/src/deploy.rs (`parse_exec`, `parse_cache_mode`, `build_op_spec`), crates/fg-logic/src/ir.rs (`Exec`, `BatchSpec`)

## storage

```trun
storage curated_clips(disk = true, index = ["speaker_id"], doc = "Deduplicated high-SNR clips")
storage clips.mos(cache = false)
storage chunks(store = "s3://bucket/chunks")
```

The target is a table (`clips`, `mod.clips`) or a column (`clips.mos`) by its `.tlane` local name.

| Argument | Type | Default | Effect |
| --- | --- | --- | --- |
| `cache` | Boolean | the tier's | On a table block: `false` stops the table being a default target and stores none of its columns; `true` stores all its columns' cells. On a column: the same for that column. A `$=`/`$~=` column with `cache = false` is no longer a target. No effect on views, splits or values. |
| `cache` | `"value"` or `"group"` | automatic | Recorded as a cache index mode under the target name, like `tune ... cache`; not validated and not read at run time |
| `disk` | Boolean | `true` for `$~=` tables | Table `disk_cache` option (worker NVMe cache of the table's data) |
| `index` | List of strings | none | Column indexes; the coordinator rejects unknown or non-indexable columns |
| `doc` | String | none | Table description |
| `store` | String | project store | Store for this table; relative paths resolve against the entry file's directory |
| `fallback` | String or list | none | Added to the project's fallback list (and so makes `fg run` refuse) |

Scope of these options in this version:

- `cache` works on tables and columns: it changes what the lowerer stores and targets.
- `disk`, `index`, `doc` and `store` are looked up only for whole tables. On a column target they are ignored.
- For derived tables (tables with a `from`), the lowered options are not sent to the coordinator. Root tables send them when the seeding step creates or replaces the table. In test runs on this version, `doc` did not appear in `fg.tables.doc` for either kind.

Code: crates/fg-lane/src/deploy.rs (`parse_storage_opts`, `collect_deploy_config`), crates/fg-lane/src/lower_table.rs (`col_store_and_target`)

## worker

```trun
worker gpu_pool(ops = [transcribe, embed], vram = 8GB, ram = 16GB, count = 2)
worker io_pool(ops = [fetch_hn_story], cpu = 1, count = 8, hosts = ["region:eu"])
worker cpu(count = 4)
```

| Argument | Type | Default | Effect |
| --- | --- | --- | --- |
| `ops` | Name list, or `"*"` | omitted | Ops this pool runs. Omitted or `"*"` makes it the catch-all pool. |
| `vram` | Size | none | Per-process GPU memory; any value (even `0GB`) makes the pool a GPU pool |
| `ram` | Size | none | Memory per process |
| `cpu` | Number | 1 | CPUs per process |
| `count` | Number | 1 | Processes |
| `hosts` | List of strings | any node | Node label patterns (one `*` wildcard allowed); the pool is placed only on nodes with a matching label |

`ops` entries are op names (`transcribe`), module paths that name an op (`lib.transcribe`), or `group.op` / `group.*` for ops inside a `loop` named `group` (unverified at run time).

The catch-all pool receives every op of the run that no other pool lists (the internal `_project` op excluded). Only one pool may be the catch-all. Without a catch-all, unlisted ops run in workers the node sizes itself from its CPUs, GPUs, memory and the op's `profile`. For a given run, a pool is sent only if one of its ops is reached; a pool left with no ops at all is always sent.

Removed arguments are errors: `gpu` (use `vram`), `memory` (use `ram`) and `env` (declare dependencies in each Python file's PEP 723 header; see [ops.md](ops.md)).

Code: crates/fg-lane/src/deploy.rs (`lower_worker`, `fill_default_worker`), crates/fg-coordinator/src/placement.rs

## run

```trun
run prep(cleaned, tokens, n_tokens, long_docs, description = "Normalize and tokenize call transcripts")
run fix_bad(numbers.half, keep = [half], refresh = { half = bad_numbers })
run eval_snapshot(gold_eval, eval_delta, tag = "eval-v1")
```

Positional arguments are targets; keyword arguments are options. The name is an identifier, selected with `fg run file.trun::name`. With two runs of the same name, the last wins.

Targets:

| Target | Selects |
| --- | --- |
| Table, view or split name | The table (all its nodes) |
| Value name | The value |
| `loop` name | The loop group |
| `table.column` | One column |
| Module path (`mod.table`) | That table or value |
| A table read by a multi-writer table | That writer edge of the multi-writer table |

| Option | Type | Default | Effect |
| --- | --- | --- | --- |
| `description` | String | none | Job description recorded in `fg.jobs` |
| `tag` | String | none | Tag the job's version (usable as `table@"tag"`) |
| `keep` | Name list | none | Ops (or tables/columns) whose existing cached results are reused even though their code changed |
| `refresh` | Name list | none | Ops (or tables/columns) recomputed unconditionally |
| `refresh` | Record `{ op = view }` | none | Slice: recompute `op` only for rows whose `_id` is in `view` (rendered as `SELECT _id FROM <view>`); `{ op: view }` also parses |
| `limit` | Number | none | Row limit for the run |
| `follow` | Boolean | `false` | Keep running and process new input rows as they arrive (only a literal `true` enables it) |

An op in both `keep` and a list-form `refresh` is an error; combine `keep` with a slice to recompute a subset. Table names in `keep` and `refresh` are mapped to global names. `keep`, `refresh` and slices are explained in [caching.md](caching.md).

A run computes its listed targets and what they need, but stored (`$=`/`$~=`) producers that are not listed are read as last committed, not recomputed. In a test on a fresh store, `run prep(long_docs)` (a stored view over `cleaned`) failed with `No field named norm` until `cleaned` was listed too. List every stored table the run should bring up to date.

There is no `branch` option in a `.trun`; use `fg run --branch`. `scratch` and `replace` are not read in a `.trun` (they appear in the editor completion list); use the CLI flags.

Code: crates/fg-lane/src/deploy.rs (`resolve_run_targets`, `parse_run_options`, `lower_runs_into`), crates/fg-lane/src/prune.rs

## How fg run selects work

`fg run <file>[::<target>]` splits the argument at the first `::`. The same target syntax works for `fg plan` and `fg explain`.

1. Load the project, merge `--var-file` files, check in non-strict mode and lower it.
2. Refuse if any fallback store is configured.
3. Select targets and options:
   - no `::target`: every default target (`$=`/`$~=` tables, columns, views and values; every node if there are none) with default run options;
   - `::name` of a `run` clause: that run's targets and options;
   - otherwise the target is resolved, in order, as a local table name, a global table name (`proj.ns.table`), a value, `<table>.<column>` (local or global table), and finally taken as a table name. A run name shadows a table with the same name.
4. Prune the graph to the selection, seed root tables, merge CLI flags into the run options and submit the job.
5. Wait for it; a state other than `Succeeded` exits with an error.

```sh
fg run pipeline.trun                 # all stored targets
fg run pipeline.trun::prep           # the run named prep
fg run pipeline.trun::cleaned        # one table
fg run pipeline.trun::cleaned.norm   # one column
```

Code: crates/fg-embed/src/lane.rs (`split_target_spec`, `run_lowered_in`), crates/fg-lane/src/names.rs (`resolve_target`), crates/fg/src/lane.rs (`cmd_run`)

## CLI overrides

| Flag (env) | Overrides | Behaviour |
| --- | --- | --- |
| `--store` (`FG_STORE`) | `project(store = ...)` | Wins over the profile and the `.trun` |
| `--project` (`FG_PROJECT`) | `project("name")` for the catalog | Selects the catalog project. Table names still use the `.trun` name. When the project comes from the flag or a profile, `project(store = ...)` is not consulted: the store is `--store`/`FG_STORE`, the profile's, or `~/.fieldgraph/<project>`. |
| `--profile` (`FG_PROFILE`) | — | Supplies `store`, `cluster` and `project` from `[profiles.<name>]`; explicit flags win |
| `--cluster` (`FG_CLUSTER`) | — | Runs on a coordinator; the catalog project is `--project`, the profile's, or `default` |
| `--var-file` (repeatable) | `vars` | Merged after all `vars` lines |
| `-m`, `--description` | run `description` | Replaces |
| `--tag` | run `tag` | Replaces; refused while `fg.local.toml` sets sources, unless `--scratch` |
| `--limit` | run `limit` | Replaces |
| `--follow` | run `follow` | Enables (either side) |
| `--keep` (repeatable) | run `keep` | Appended |
| `--refresh` (repeatable) | run `refresh` list | Appended |
| `--branch` | — | Branch to commit to (default `main`) |
| `--scratch` | — | Run in a temporary store |
| `--replace` (repeatable) | — | Re-seed the named root tables, replacing their rows |

Store resolution without `--project` or a profile project: `--store`/`FG_STORE`, then the profile's `store`, then `project(store = ...)`, then `~/.fieldgraph/<project>`. The `fg.local.toml` lockout for tagged runs checks only `--tag`, not a `tag` option in a `run` clause.

Code: crates/fg/src/lane.rs (`cmd_run`, `parse_run_opts`, `store_or_default`), crates/fg/src/lane_run.rs (`resolve_store`, `connect_for_lane_meta`)

## Checker rules

`fg check` applies these to `.trun` clauses, in addition to the rules in [language.md](language.md#checker-rules):

- `'<kw>' is only allowed in .tlane files, not .trun` for `namespace`, `from python`, `let`, `op`, `actor`, `fn`.
- `unknown tune target 'x'`, `unknown storage target 'x'`, `unknown worker target 'x'`, `unknown run target 'x'`, `unknown run keep target 'x'`; for `t.c` forms, `unknown <kind> target column 't.c'` when `t` has a closed schema.
- `invalid Batch cost expression '...'`: a literal `cost` that is empty or not a dotted identifier path.
- `invalid tune cache mode 'x'; expected "value" or "group"`, or ``tune `cache` option must be "value" or "group"`` for a non-literal.
- `worker 'w': use 'vram = <size>' instead of 'gpu ='`, `use 'ram = <size>' instead of 'memory ='`, `'env =' is removed; ...`.
- `worker 'w' ops must be a list or "*"`.
- `duplicate catch-all worker 'w' (only one worker may omit ops or use ops = "*")`.
- `op 'x' cannot be in both keep and unconditional refresh; pass a SQL slice predicate to refresh a subset`.

### Unknown argument names

`fg check` does not reject unknown argument names in any clause, so a misspelt argument is silently ignored. Bundled examples that do this:

| File | Clause | Ignored argument | Read name |
| --- | --- | --- | --- |
| examples/demo_rl/dev.trun | `storage curated_clips(disk_cache = true, ...)` | `disk_cache` | `disk` |
| examples/demo_rl/dev.trun | `tune reward_actor(idle = 10m, ...)` | `idle` | none |
| examples/basics/train.trun | `tune train(resume = "start")` | `resume` | read on the op call in `.tlane` |

Also in examples/demo_rl/dev.trun, `vram = env("GPU_VRAM", default = gpu_vram)` with `gpu_vram = 0GB` still makes `gpu_pool` a GPU pool.

The editor's option completions come from fixed lists in crates/fg-lane/src/lsp_features.rs, which differ from what the lowerer reads:

| Context | Completion list | Read by the lowerer |
| --- | --- | --- |
| `project(` | `store`, `fallback` | same |
| `tune` | `batch`, `concurrency`, `timeout`, `retries`, `profile`, `cache` | same |
| `Batch(` | `max_items`, `max_cost`, `cost`, `wait` | same |
| `worker` | `ops`, `vram`, `ram`, `cpu`, `count`, `hosts` | same |
| `storage` | `cache`, `disk`, `index`, `store`, `doc` | also `fallback` |
| `run` | `description`, `keep`, `refresh`, `limit`, `follow`, `tag`, `scratch`, `replace` | not `scratch`, `replace` |
| `stream(` | `order_by`, `window`, `batch`, `key` | only `by` |

The completion context is the word right before `(`. For `tune`, `worker`, `run` and `storage` that word is the target or pool name (`tune embed(`), so those four lists are offered only for `tune(`-style text that does not parse. Call options `key`, `by` and `resume` have no completion list.

Code: crates/fg-lane/src/deploy_check.rs, crates/fg-lane/src/tvar.rs (`check_ext_items`), crates/fg-lane/src/lsp_features.rs

## Example

```trun
// pipeline.trun
import ./pipeline.tlane
vars ./dev.tvar

project("demo", store = env("FG_STORE", default = "./store"))

tune normalize(
    batch = Batch(max_items = 64, max_cost = 4096, cost = "text_len", wait = 20ms),
    retries = 2,
    timeout = 30s,
)
tune [words, count](concurrency = 4, profile = "cpu")

storage docs(doc = "Raw documents", index = ["id"])

worker gpu(ops = [normalize], vram = 8GB, ram = 16GB, count = 1)
worker cpu(cpu = 1, count = 4)

run prep(
    cleaned,
    tokens,
    n_tokens,
    long_docs,
    description = "Normalize documents, split them into words, count words, and keep documents longer than min_len",
)
run fix_short(
    cleaned.norm,
    keep = [normalize],
    refresh = { normalize = long_docs },
    description = "Recompute normalized text only for documents selected by long_docs",
)
run daily(cleaned, tokens, tag = "daily", limit = 1000)
```

This file passes `fg check` together with the `.tlane` from the [language.md worked example](language.md#worked-example). `cpu` is the catch-all pool and runs `words` and `count`; `normalize` runs on `gpu`.

```sh
fg run pipeline.trun::prep
fg run --var-file prod.tvar -m "Nightly refresh from production seeds" pipeline.trun::prep
fg run --refresh normalize pipeline.trun::fix_short
```
