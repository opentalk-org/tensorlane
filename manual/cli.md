# The fg CLI

This chapter is the reference for `fg`, the one binary that checks, formats and runs pipeline files, queries and edits stores, manages secrets, tokens and stores, and runs the cluster coordinator and its nodes. It covers how every command finds its store, project and cluster, the `file.trun::target` syntax, each command and subcommand with its arguments, options, output, `--json` shape and exit status, and the gotchas of local mode. Environment variables are listed in full in [environment.md](environment.md); pipeline syntax is in [language.md](language.md) and [trun.md](trun.md); query semantics are in [sql.md](sql.md).

## Invoking fg

`fg` is also the job-control builtin of bash and zsh, so typing `fg run …` in a shell resumes a background job instead of running Fieldgraph. Use one of these:

| Shell | Works | Does not work |
|---|---|---|
| bash | the full path (`./target/debug/fg`), `env fg …`, or `enable -n fg` once per shell | `command fg` (bash's `command` still prefers builtins) |
| zsh | the full path, `command fg …`, or `disable fg` once per shell | plain `fg` |

The dev shell puts `target/debug` on `PATH` but doesn't disable the builtin; its own scripts call the binary by path. The examples in this chapter write `fg` for readability.

```text
fg <command> [<subcommand>] [arguments] [options]
fg --version        # fg 0.5.0
fg help <command>   # or: fg <command> --help
```

A command group without a subcommand (`fg job`, `fg token`) is a usage error, not its help screen.

### Output and exit status

| Situation | stdout | stderr | Exit |
|---|---|---|---|
| Success | the command's output | warnings | 0 |
| Usage error (unknown flag, missing argument, `--store` with `--cluster`) | | clap's message | 2 |
| Any failure | | `fg: <message>` | 1 |

Some commands use other codes; see [Exit status](#exit-status). Query rows print in the format `FG_SQL_FORMAT` names: `table` (aligned columns, the default, `NULL` for nulls), `csv` (header row, empty nulls) or `json` (one JSON object per line). Any other value fails the command.

`--json` is accepted by every command that takes the location flags, but only some commands change their output for it:

| `--json` changes the output of | `--json` is ignored by |
|---|---|
| `check`, `plan`, `explain`, `run`, `status`, `job tag`, `job errors`, `job graph`, `cluster top`, `cluster nodes`, `cluster doctor`, `table append/upsert/delete`, `branch`, `log`, `pin`, `unpin`, local `store gc` | `sql` (use `FG_SQL_FORMAT=json`), `job wait` and `table trace` (always JSON), `job cancel`, `job retry`, `secret *`, `token *`, `store set/ls/unset`, `cluster rm/token/update`, `worker stop/scale`, `project rm` |

Code: crates/fg/src/main.rs, crates/fg/src/cli_fmt.rs

## How fg finds the store, project and cluster

Most commands take the same five location options:

| Option | Environment | Meaning |
|---|---|---|
| `--project <name>` | `FG_PROJECT` | Project name |
| `--store <uri>` | `FG_STORE` | Local directory, `file://` path or `s3://bucket/prefix` |
| `--cluster <host:port>` | `FG_CLUSTER` | Coordinator client address (`fg cluster server` listens on port 7700) |
| `--profile <name>` | `FG_PROFILE` | A `[profiles.<name>]` table of `fg.toml` |
| `--json` | | Machine-readable output |

`--store` and `--cluster` conflict, and clap counts values from the environment: with `FG_STORE` exported, `fg … --cluster host:7700` is a usage error. Unset `FG_STORE` (or `FG_CLUSTER`) for the other mode.

A flag or its environment variable always wins over the profile. A profile sets any of `store`, `cluster` and `project`:

```toml
# fg.toml
[profiles.dev]
project = "calls"
store = "./store"          # relative to the current directory, not to fg.toml
```

`fg.toml` is searched upward from a start directory (up to eight parents, stopping at a directory that contains `.git`), and `fg.local.toml` overlays it. An unknown profile fails with `unknown profile 'x' (not defined under [profiles.x] in fg.toml)`. See [language.md](language.md) for the rest of `fg.toml`.

### Commands that take a pipeline file

`run`, `plan`, `explain`, `status <file>`, `sql <file> <query>` and `check --no-invalidate` read the file and resolve the location like this. The profile comes from the `fg.toml` above the file, not above the current directory.

```text
cluster = --cluster / FG_CLUSTER, else profile.cluster
project = --project / FG_PROJECT, else profile.project
store   = --store   / FG_STORE,   else profile.store

cluster set? ── yes ──► dial the cluster as project <project>, or "default" when none is set
    │ no
project set? ── yes ──► store = <store>, else ~/.fieldgraph/<project>
    │ no                (the file's project(store = ...) is NOT used)
    ▼
lower the file:  project = its project("name") clause, else the file's stem
                 store   = <store>, else its project(store = ...), else ~/.fieldgraph/<project>
```

Two consequences:

- `fg run pipeline.trun --project calls` ignores `project("calls", store = "./store")` in the file and uses `~/.fieldgraph/calls`. It also renames the run's tables to `calls.*`, because the project is part of every table name. Pass `--store` too, or leave `--project` out and let the file decide.
- On a cluster the file's `project(...)` clause doesn't pick the project; without `--project` the connection goes to project `default`.

A relative `store =` in the `project(...)` clause is resolved against the file's directory. `store = env("FG_STORE", default = "./store")`, the usual idiom, reads `FG_STORE` while the file is lowered, so exporting `FG_STORE` changes the store either way.

### Commands that take a job, table or name

`sql <query>`, `status <job>`, `job *`, `table *`, `log`, `secret *`, `token *`, `store set/ls/unset`, `store gc --cache`, `project rm`, `cluster rm/token/doctor/update/nodes/top` and `worker stop/scale` don't read a pipeline file:

```text
profile from the fg.toml above the current directory
cluster set? ── yes ──► dial the cluster; project = --project / FG_PROJECT / profile.project
    │ no                (dropped for token *, store set/ls/unset and cluster doctor,
    │                    which go to the cluster's own coordinator)
    ▼
project required ("--project or FG_PROJECT is required")
store = --store / FG_STORE, else profile.store, else ~/.fieldgraph/<project>
```

A store alone is not enough: `fg log --store ./store` fails until `--project` names the project.

### Commands that open the catalog directly

`pin`, `unpin`, `branch` and `store gc` (without `--cache` or a cluster) open the store's catalog themselves, without the host lock described below. They ignore `--profile` and `--cluster` (except that `store gc` with a cluster sends a request instead):

```text
project = --project / FG_PROJECT, else "default"
store   = --store / FG_STORE, else ~/.fieldgraph/<project>
```

With only `FG_PROFILE` set, `fg pin job-1` therefore opens (and creates) `~/.fieldgraph/default`.

### Commands that need no store

`fmt`, `codegen`, `export`, and `check` without `--no-invalidate` work on files only. `cluster server`, `cluster node`, `cluster add` and `worker start` have their own flags, described in [Cluster](#cluster).

### Local mode

Without a cluster, the CLI runs the coordinator in its own process. The first process to open a local store for writing becomes its host: it locks `<store>/_catalog/host.lock`, writes the path of a Unix socket into it, and runs the coordinator plus one embedded node with its Python workers. Later processes (another `fg`, a Python `Project`, the Run IDE) dial that socket and share the host. Read-only commands (`sql`, `status`, `plan`, `explain`, `check --no-invalidate`, `log`, `table trace`, `job errors`, `job graph`, `cluster top`, `cluster nodes`) dial an existing host, or else open the catalog in-process with no node and no lock.

When the hosting process exits, its unfinished jobs end as failed with "coordinator restarted". That matters for commands that submit work and return:

- `fg run` waits for its job, so the job completes.
- `fg job retry` prints the new job's id and exits. If that `fg` process was the host, the retried job dies with it. Run it while another process (a Python session, the Run IDE) hosts the store, or on a cluster.
- `fg job wait` and `fg status <job>` in a process that just became the host see only the catalog record of earlier jobs.

Code: crates/fg/src/main.rs, crates/fg/src/lane_run.rs, crates/fg/src/lane.rs, crates/fg-embed/src/lib.rs, crates/fg-embed/src/config.rs, crates/fg-lane/src/manifest.rs

## Targets: file.trun::target

Commands that run or plan a pipeline take `<file>[::<target>]`. The file is a `.trun` (or a `.tlane`). An empty target (`file.trun::`) means none. The target resolves in this order:

1. the name of a `run` block in the file: its targets and its options (`description`, `tag`, `branch`, `limit`, …);
2. a table or view, by short name (`cleaned`) or full name (`calls.pipeline.cleaned`);
3. a value;
4. `table.column`;
5. otherwise the text is taken as a table name.

Without a target, `fg run` runs every table and value the file declares, and `fg plan` plans them all. `fg explain` requires a target.

`fg table append`, `upsert` and `delete` also accept `<file>::<var>` for the table: `var` must be a root table bound with `from_store("<table>")` in a `.tvar` file, and the command writes to that store table. Any other binding fails with `cannot append to read-only target 'calls' in pipeline.trun (must be bound via from_store(...) in .tvar)`.

Code: crates/fg-embed/src/lane.rs, crates/fg-lane/src/names.rs, crates/fg/src/lane_run.rs

## Authoring

### fg check

```text
fg check [OPTIONS] <file.tlane|file.trun>
```

Parses, resolves and type-checks a project starting at the file, with strict type and SQL hygiene checks on by default. Warnings print to stderr as `warning: <line>:<col>: <message>`; errors fail the command with `fg: <line>:<col>: <message>`, one per line.

| Option | Default | Effect |
|---|---|---|
| `--no-strict` | off | Disable strict type and SQL hygiene checks |
| `--fix` | off | Format the project's `.tlane`/`.trun` files in place first; prints `formatted N file(s)` when any changed |
| `--no-invalidate` | off | Also plan against the store and fail if any existing op's key or recipe changed (a CI guard). Uses the location options |
| `--envs` | off | Resolve the Python environment of each worker and list its ops |
| `--var-file <file>` | none | Merge a `.tvar` file over the project's variables and seeds; repeatable |

Output:

```text
$ fg check pipeline.trun
ok: 1 ops, 2 tables, 0 values, 0 views, 0 actors
$ fg check pipeline.trun --envs
ok: 1 ops, 2 tables, 0 values, 0 views, 0 actors, 0 envs
```

With `--envs`, each environment adds a line `  env <key> (<source>, py <version|default>, <n> deps, <m> ops): <ops>`. With `--no-invalidate` and a changed op, each stale node prints to stderr as `invalidated: <node> [stale(op)|stale(recipe)] (op: <name>)` and the exit status is 1.

`--json` prints one object: `{"ok", "ops", "tables", "values", "views", "actors", "warnings": [{"line", "col", "message"}]}`, plus `"envs_count"` and `"envs": [{"key", "source", "requires_python", "dep_count", "ops"}]` with `--envs`, or `"ok": false` and `"invalidated": [{"node", "op", "status"}]` when `--no-invalidate` finds changes.

Exit status: 0 when the project checks, 1 on errors or invalidated ops.

### fg fmt

```text
fg fmt [--check] <file_or_dir>...
```

Formats `.tlane` and `.trun` files, including SQL blocks and long lists, in place. A directory is searched recursively for `*.tlane` and `*.trun`, skipping hidden directories, `target`, `node_modules` and `__pycache__`. `.tvar` files are not formatted.

| Option | Effect |
|---|---|
| `--check` | Change nothing; print each file that would change and exit 1 if there is any |

```text
$ fg fmt --check .
./pipeline.tlane
$ fg fmt .
formatted 1 file(s)
$ fg fmt .
already formatted (3 file(s))
```

Exit status: 0, or 1 with `--check` when a file is not formatted.

### fg codegen

```text
fg codegen <file> --out <out> [--style dataclass|typeddict]
fg codegen --all
```

Writes a Python module with one class per `type` declared in a `.tlane` file, plus a `_FG_SCHEMA_HASH_<Type>` constant for each, so op code can import typed rows.

| Option | Default | Effect |
|---|---|---|
| `<file>` | required unless `--all` | The `.tlane` file with the types |
| `--out <out>` | required unless `--all` | The Python file to write |
| `--style <style>` | `dataclass` | `dataclass` or `typeddict` |
| `--all` | off | Run every `[[codegen]]` entry (`file`, `out`, `style`) of the `fg.toml` above the current directory, with paths relative to that `fg.toml` |

```text
$ fg codegen types.tlane --out generated_types/demo_rl_types.py --style typeddict
generated 21 types -> generated_types/demo_rl_types.py
```

`--all` fails when no `fg.toml` is found or it has no `[[codegen]]` entries.

### fg export

```text
fg export <file> --out <dir> [--allow-local]
```

Copies a project into a self-contained directory: every `.tlane`, `.trun` and `.tvar` file it loads, the local Python files its imports reach, and each named source of `fg.toml` it uses. A local named source is copied to `_vendor/<name>` (skipping `.git`, `__pycache__`, `.venv`, `target` and `node_modules`); `git:` and `github:` sources stay as references. It writes a pruned `fg.toml` with only the used `[sources]`, plus all `[profiles.*]` and `[[codegen]]` entries.

| Option | Effect |
|---|---|
| `--out <dir>` | Required. The output directory (created if missing) |
| `--allow-local` | Export even when an `fg.local.toml` overrides `fg.toml`; without it the command refuses |

```text
$ fg export pipeline.trun --out ../bundle
exported 3 file(s) and 1 source(s) to ../bundle
```

### fg lsp

`fg lsp [--no-strict]` is the `.tlane` language server over stdio, for any editor: the VS Code extension, the Neovim plugin in `editors/nvim`, or any other LSP client. `--no-strict` checks like `fg check --no-strict`. Besides standard LSP it answers `fg/plan`, `fg/status` and `fg/sql` requests against the store a file resolves to. See [tools.md](tools.md).

Code: crates/fg/src/lane.rs, crates/fg/src/export.rs, crates/fg-embed/src/lane.rs, crates/fg-embed/src/py_deps.rs, crates/fg-lane/src/fmt.rs, crates/fg-lane/src/codegen.rs

## Running

### fg run

```text
fg run [OPTIONS] <file.trun[::target]>
```

Lowers the file, seeds its root tables, submits one job for the target, waits for it to end, and prints the job id. Rows of root tables come from `.tvar` seeds and inline literals and are written before the job starts.

| Option | Default | Effect |
|---|---|---|
| `--limit <n>` | none | Each lease reads at most `n` rows from its first input |
| `--follow` | off | Streaming follow mode: the job keeps consuming new input rows and doesn't end on its own, so `fg run` waits until the job is cancelled |
| `--keep <op>` | none | After a semantics-preserving change to op `<op>`, keep the cells its earlier code computed instead of recomputing; repeatable. Fails if there is nothing to keep (`op normalize has no earlier code that wrote the same output to keep`) |
| `--refresh <op>` | none | Recompute op `<op>`'s outputs even if cached; repeatable. A name that isn't an op of this run fails (`refresh names op calls.pipeline.cleaned, which this run does not run`) |
| `--tag <tag>` | none | Pin the resulting job and point `refs/tags/<tag>` at it once it succeeds |
| `-m`, `--description <text>` | the `run` block's | A message stored in `fg.jobs.description` and shown by `fg log` |
| `--branch <name>` | `main` | The branch ref a successful run advances (`refs/heads/<name>`) |
| `--scratch` | off | Run in a temporary store that is deleted afterwards (see below) |
| `--replace <table>` | none | Allow the run to overwrite this existing table and re-seed it from its `.tvar` or inline rows; repeatable |
| `--var-file <file>` | none | Merge a `.tvar` file over the project's variables and seeds; repeatable |

Flags override the same options of the target's `run` block; `--keep` and `--refresh` add to the block's lists. The help text calls their values "tables/columns", but the coordinator matches them against op names; a short table name given there is qualified with the file's project and then fails as an unknown op.

Behaviour worth knowing:

- In local mode, a run refuses to re-create a root table the file declares when a table of that name exists and isn't editable, unless the table is listed in `--replace`: `refusing to overwrite '<table>' (use --replace/--refresh)`. (A table name in `--refresh` also passes this guard but then fails as an unknown op.) On a cluster this guard is skipped.
- With `--tag` and an `fg.local.toml` present, the run refuses (`refusing tagged/prod run while fg.local.toml overrides are active`) unless `--scratch` is given.
- A `project(...)` that lists fallback stores fails with `fallback store runtime reads are not yet supported`.
- `--scratch` doesn't connect anywhere: it creates an empty store in the temporary directory (project from `--project`, the profile, the file's `project(...)`, else `scratch`), runs and waits, prints the job id and deletes the store. It exits 0 even when the job failed, and the printed id can't be inspected afterwards.

Output is the job id, or `{"job": "job-1025"}` with `--json`.

```text
$ fg run pipeline.trun::prep -m "second" --tag v1
job-1025
$ fg run pipeline.trun::prep --branch exp/a --refresh normalize
job-11265
```

Exit status: 0 when the job succeeded. When it ends in any other state the command fails with `fg: job job-N finished with status Failed` (or `Partial`, `Cancelled`) and exits 1. Errors during submission (`fg: preflight: secret "HF_TOKEN" is not set, or does not open with this cluster's key`) also exit 1.

`fg run` waits without a timeout. If the job can never finish, the command never returns. One known case: a worker pool that no connected node can host (for example a `worker` with `vram = …`, which always asks for one GPU, on a machine without one) stays in `fg.workers` with status `waiting` and a reason such as `gpu: needs 1, the largest node has 0`. Preflight treats that as waiting for a larger node to join, which in local mode never happens. Meanwhile `fg.jobs` can already show the job as `succeeded` while `fg status <job>` says `running`. Check `SELECT name, status, reason FROM fg.workers` from another shell, then stop `fg run` with Ctrl-C.

### fg plan

```text
fg plan [OPTIONS] <file.trun[::target]>
```

Compares the file's graph with what the store holds and lists every node with its status: `cached`, `stale(op)` (the op's code changed), `stale(recipe)` (its inputs or arguments changed) or `new`. Nothing runs. It uses the stored ops, the calls that succeeded, the tables, and the graphs of the last eight successful jobs.

| Option | Effect |
|---|---|
| `--branch <name>` | Diff against the job a branch (or tag) ref points to, instead of the latest successful jobs |
| `--all` | Also show internal plumbing nodes: the `_project` op, `<table><-<source>` edges and `_<hex>` names |
| `--var-file <file>` | As for `fg run`; repeatable |

```text
$ fg plan pipeline.trun
NODE                         OP         STATUS
calls.pipeline.cleaned.norm  normalize  cached
summary: 1 cached, 0 stale, 0 new (1 internal nodes hidden; use --all to show)
```

`--json` prints the full report, including hidden nodes: `{"entries": [{"node", "op_name", "op_key", "recipe_key", "edge_hash", "status"}], "cached", "stale", "new_nodes"}`, with `status` one of `Cached`, `StaleOp`, `StaleRecipe`, `New`.

### fg explain

```text
fg explain [--var-file <file>] <file.trun::target>
```

Explains why one target is in sync, stale or not run: its bucket, then each upstream node with its status and reason. The target is required (`fg explain requires <file>::<target>`).

```text
$ fg explain pipeline.trun::cleaned
Target: calls.pipeline.cleaned (InSync)
  - calls.pipeline.cleaned.norm [new]: new
  - calls.pipeline.cleaned<-calls.pipeline.calls [new]: new
```

`--json` prints `{"project", "store", "target", "bucket", "rows", "job", "source_file", "line", "root_causes": [{"node", "op_name", "status", "reason"}], "cached_upstream", "total_upstream", "build_key"}`. The bucket and the node statuses come from different checks and can disagree, as above; see [known-issues.md](known-issues.md).

### fg status

```text
fg status [OPTIONS] <job | file>
```

With a pipeline file (an argument ending in `.trun`, `.tlane` or `.lane`, any existing file, or any `--var-file`), shows how the store compares with the code: each table and view in one of `In sync`, `Stale`, `Not run` or `Orphans`.

```text
$ fg status pipeline.trun
Project: calls  Store: /home/me/calls/store (LOCAL)
In sync (2):
  calls.pipeline.calls [table] ok
  calls.pipeline.cleaned [table] ok
```

`--json` prints `{"project", "store", "store_kind", "manifest", "in_sync", "stale", "not_run", "orphans"}`, each list holding `{"name", "kind", "bucket", "rows", "bytes", "job", "source_file", "line", "reason", "build_key"}`.

With a job id, shows the job's state as the coordinator knows it now, then one row per op: `op`, `total`, `rate_5m`, `rate_15m`, `eta_s` and `status` (`ok` or `STALL DETECTED`).

```text
$ fg status job-1 --project calls --store ./store
{"status":"succeeded","error":null}
op  total  rate_5m  rate_15m  eta_s  status
```

With `--json` it prints one object, `{"status", "error", "ops": [...]}`. The state is one of `queued`, `running`, `succeeded`, `partial`, `failed`, `cancelled`. Exit status is 0 whatever the state; use `fg job wait` to test it.

### fg job wait

```text
fg job wait [--timeout <seconds>] <job>
```

Waits until the job ends, or until the timeout (fractional seconds allowed) passes, and prints `{"job": "job-1025", "status": "failed", "error": null}` (always JSON).

| Exit | State |
|---|---|
| 0 | `succeeded` |
| 1 | `failed` or `cancelled` |
| 2 | `queued` or `running` when the timeout passed |
| 3 | `partial` |

### fg job cancel

`fg job cancel <job>` stops a running job and fences its leases. It prints nothing and exits 0, also when the job had already ended.

### fg job retry

```text
fg job retry [OPTIONS] <job>
```

Submits a new job from the recorded graph, options, worker definitions and code bundle of `<job>`, and prints the new job id. It doesn't wait; see [Local mode](#local-mode) for why a local retry needs another process hosting the store.

| Option | Effect |
|---|---|
| `--only-errors` | Run only the rows that have errors in `fg.errors` for that job, per op |
| `--filter <sql>` | Further restrict those rows with a predicate over `fg.errors` columns (`error_type = 'Timeout'`); implies the row selection of `--only-errors` |
| `--workers <n>` | Override every worker pool's `count` |

### fg job errors

```text
fg job errors [--group-by exception|dataset] [--limit <n>] [<job>]
```

Lists the failures recorded in `fg.errors` for a job, by default the latest submitted job. Without `--group-by` the columns are `op`, `error_type`, `message`, `_id`, `time`, ordered by time. `--group-by exception` counts by `error_type` with an example message; `--group-by dataset` counts by op. `--limit` caps the rows. With `--json`, a JSON array of the rows.

```text
$ fg job errors job-1025 --group-by dataset --project calls --store ./store
dataset    count
normalize  2
```

### fg job graph

`fg job graph [<job>]` prints, as a JSON array (with or without `--json`), what each step of the job (default: the latest) read, wrote and waited for: one object per edge of `fg.edges` with `upstream`, `downstream`, `op`, `rows_in`, `queued`, `read`, `starved_s`, `saturated_s`, `blocked_s`.

### fg job tag

`fg job tag <job> <name>` pins the job (garbage collection keeps it) and points `refs/tags/<name>` at it. It prints `tagged job-1 as first`, or `{"job": "job-1", "tag": "first"}` with `--json`. An empty name is refused.

Code: crates/fg/src/lane.rs, crates/fg/src/lane_run.rs, crates/fg/src/views.rs, crates/fg/src/cli.rs, crates/fg-embed/src/lane.rs, crates/fg-embed/src/lane_status.rs, crates/fg-coordinator/src/control.rs, crates/fg-coordinator/src/admin.rs

## Data and history

### fg sql

```text
fg sql [OPTIONS] <query>
fg sql [OPTIONS] <file.trun|file.tlane> <query>
```

Runs one read-only SQL query and prints its rows in the `FG_SQL_FORMAT` format (`--json` has no effect here). With a pipeline file first, the query is scoped to that file: short table names after `FROM` and `JOIN` (`cleaned`) are rewritten to the file's full names (`"calls.pipeline.cleaned"`), the file's graph is sent along so its computed columns resolve, and the store and project come from the file as for `fg run`. Without a file, the project must be given.

```text
$ fg sql pipeline.trun "SELECT id, norm FROM cleaned"
id  norm
c1  hello there
c2  thursday at nine works
$ FG_SQL_FORMAT=csv fg sql --project calls --store ./store "SELECT id, status FROM fg.jobs"
id,status
job-1,failed
job-2049,succeeded
```

An unscoped query sees stored columns only: `SELECT norm FROM "calls.pipeline.cleaned"` fails with `No field named norm` where the scoped query above succeeds. Names, system tables and SQL rules are in [sql.md](sql.md).

### fg table append and upsert

```text
fg table append <table> <json_file_or_inline>
fg table upsert <table> <json_file_or_inline>
```

Writes rows to a table. The second argument is a path to a file if one exists, else inline text. The text is a JSON array of objects, one JSON object, or JSON lines. A non-object value becomes a row `{"value": …}`. Column types are inferred from the JSON. Columns starting with `_` are reserved (`fg: column "_id": names starting with _ are reserved`): the row identity comes from an `id` field. `upsert` replaces rows with the same identity and inserts the rest; on a table that doesn't exist yet it creates it.

`<table>` is a full table name or `<file>::<var>` bound by `from_store(...)` (see [Targets](#targets-filetruntarget)).

```text
$ fg table append calls.pipeline.calls '{"id":"c3","text":"  New CALL "}'
appended 1 rows -> calls.pipeline.calls
$ fg table upsert calls.pipeline.calls '{"id":"c2","text":"changed"}' --json
{"rows":1}
```

### fg table delete

```text
fg table delete <table> [--id <id>]... [--where <predicate>]
```

Deletes rows by `_id` (`--id`, repeatable) and/or by a SQL predicate (`--where "id = 'c3'"`). At least one is required. The table must be editable (a root table); deleting an id that doesn't exist fails. It prints `deleted from <table>`, or `{"table", "deleted_ids", "where"}` with `--json`, where `deleted_ids` is the number of ids given, not the number of rows removed.

### fg table trace

```text
fg table trace <table> --id <id>
```

Prints, as pretty JSON, one row's provenance and history: `{"table", "id", "row": {"_id", "_pos", "_job", "_parent", "_call"} | null, "errors": [...], "logs": [...]}`. `errors` are its rows of `fg.errors`; `logs` are the `fg.logs` lines of every job that wrote the row or failed on it. `--id` is the `_id` as stored (the unscoped one, `c1`, not `calls.pipeline.calls/c1`); an unknown id gives `"row": null`.

### fg branch

```text
fg branch [-d <name>]
```

Lists the branch refs (`refs/heads/*`) and the job each points to; `-d`/`--delete` deletes one. Deleting `main` is refused, as is an unknown branch. `--json` prints `[{"branch", "ref", "run_id", "updated_ms"}]` or `{"deleted": "refs/heads/<name>"}`. The location is resolved as in [Commands that open the catalog directly](#commands-that-open-the-catalog-directly).

```text
$ fg branch --project calls --store ./store
exp/a                    job-11265
main                     job-1025
```

### fg log

```text
fg log [--branch <name>] [-n <limit>]
```

Without `--branch`, lists the newest jobs by start time: id, status and description (`-n`, default 20). With `--branch`, starts at the job the branch points to and follows each job's `parent_job` back, so it shows that branch's history. `--json` prints `[{"id", "status", "description"}]`.

```text
$ fg log --project calls --store ./store --branch exp/a
job-11265    succeeded  on a branch
job-1025     succeeded  second
job-1        succeeded
```

### fg pin and fg unpin

```text
fg pin <run_id>
fg unpin <run_id>
```

Marks a run (job) snapshot as pinned so the local `fg store gc` keeps it, or removes the mark. They print `pinned job-1`, or `{"run_id", "pinned"}` with `--json`. An unknown id fails with `not found: run 'job-1'`. The location is resolved as in [Commands that open the catalog directly](#commands-that-open-the-catalog-directly). This is a different flag from the one `fg job tag` sets; see [caching.md](caching.md).

Code: crates/fg/src/lane_run.rs, crates/fg/src/main.rs, crates/fg-embed/src/lane.rs, crates/fg-embed/src/lane_seed.rs, crates/fg-store/src/fleet.rs

## Store and access

### fg store gc

```text
fg store gc [OPTIONS] [<target>]
```

Two different collectors share this command.

Without `--cache` and without a cluster, it runs the store-level collector in this process, opening the catalog directly: it tombstones containers that no live ref, pinned run or active lease reaches and that are older than the retention window, and deletes those tombstoned earlier. `<target>` is ignored.

| Option | Default | Effect |
|---|---|---|
| `--older-than <duration>` | `7d` | Retention window: integer with `ms`, `s`, `m`, `h` or `d` (`0s` allowed) |
| `--dry-run` | off | Report counts without changing the store |
| `--budget <budget>` | none | A plain integer caps the number of containers; otherwise a duration caps the time spent |
| `--max-bytes <size>` | none | Cap the bytes processed: integer, or with `k`, `m`, `g`, `t` and an optional `b`/`ib` (powers of 1024) |

```text
$ fg store gc --dry-run --older-than 0s --project calls --store ./store
[dry-run] tombstoned 2 containers, deleted 0 containers
```

`--json` prints `{"dry_run", "tombstoned", "deleted"}`.

With a cluster, it asks the coordinator to collect instead, using `FG_RETENTION` on the coordinator host (default seven days) and keeping pinned jobs, and prints `collected N jobs, forgot N, removed N versions (N bytes), N cache entries, N blobs, N copies, N workers`, plus `dropped column <c>` lines. Here `<target>` narrows it: a job id forgets that job and collects the tables it wrote; `cache:<op>` drops the cached cells of one op; a table name collects that table.

With `--cache`, every connected node collects its per-cell caches, and the reply is a JSON object of what each node removed.

`--older-than`, `--dry-run`, `--budget` and `--max-bytes` only apply to the store-level collector; combined with `--cache` or a cluster they fail.

### fg secret set and rm

```text
printf '%s' "$HF_TOKEN" | fg secret set <name>
fg secret rm <name>
```

`set` reads the value from stdin (trailing newlines removed), seals it with the coordinator host's sealing key (`FG_SEAL_KEY_FILE`, default `~/.config/fieldgraph/seal.key`, created on first use with mode 0600) and stores it in the project's catalog. Ops receive it through `secret("<name>")` in `.tlane`; the value never enters a cache key. In local mode the sealing key is on your machine, so a store copied elsewhere can't open its secrets without the key. `rm` deletes it, failing with `not found: "<name>" is not set` for an unknown name. Both print nothing.

### fg token create and revoke

```text
fg token create [--org <org>] [--node | --owner] [--hosts <h1,h2>] [--policy <file>]
fg token revoke <id>
```

Tokens authenticate cluster clients and nodes; a cluster with no tokens admits everyone as owner. These commands act on the cluster's own coordinator, not on a project.

| Option | Effect |
|---|---|
| (none) | A client token |
| `--node` | A node token (conflicts with `--owner`) |
| `--owner` | An owner token; can't take `--org` |
| `--org <org>` | The organization the token belongs to; a client sees the projects of its organization |
| `--hosts <list>` | Node tokens only: the hosts the node may claim, comma-separated |
| `--policy <file>` | Node tokens only: a JSON file `{"ops": [...], "env": [...]}` of strings |

`create` prints `{"id": "tok-4bb0…", "secret": "tok-4bb0….b4b9…"}`; the secret is what `FG_TOKEN` takes. `revoke` marks the token revoked and fails if it already is.

### fg store set, ls and unset

```text
fg store set <target> [OPTIONS]
fg store ls [--org <org>]
fg store unset <target> [--org <org>]
```

Record, list and remove object-store credentials for an organization, in the cluster's own catalog. Today only `fg cluster doctor` uses the records: it connects to each one to check it answers.

| Option of `set` | Effect |
|---|---|
| `<target>` | The store URI, such as `s3://bucket/prefix` |
| `--org <org>` | The organization; default the current one |
| `--role <role>` | Replaces `<target>` as the recorded name |
| `--endpoint <url>` | S3 endpoint |
| `--region <region>` | S3 region |
| `--access-key <id>` | Access key id |
| `--secret-key-stdin` | Read the secret key from stdin and seal it |
| `--allow-http` | Allow a plain-HTTP endpoint |
| `--default` | Mark as the organization's default store |

`ls` prints a JSON array of `{"org", "target", "endpoint", "region", "access_key", "secret", "allow_http", "default"}`, where `secret` is whether a secret key is stored. `set` and `unset` print nothing; `unset` of an unknown target fails.

```text
$ fg store set s3://bucket/x --endpoint http://localhost:9000 --allow-http --default
$ fg store ls
[{"access_key":null,"allow_http":true,"default":true,"endpoint":"http://localhost:9000","org":"local","region":null,"secret":false,"target":"s3://bucket/x"}]
```

### fg project rm

`fg project rm <name>` removes a project from a cluster: its row in `fg.projects`, its open coordinator, and, for a local-filesystem cluster store, its directory. It only works on a cluster, connected to the project being removed (`--project <name>` or `FG_PROJECT`), and is refused while that project has a running job. In local mode it fails with `project rm needs a cluster`. (unverified on a cluster)

Code: crates/fg/src/cli.rs, crates/fg/src/lane_run.rs, crates/fg-coordinator/src/admin.rs, crates/fg-coordinator/src/control.rs, crates/fg/src/projects.rs

## Cluster

A cluster is one `fg cluster server` (the coordinator) and any number of `fg cluster node` processes. The server listens on two ports: clients (the CLI and the Python client) use the first, nodes the second. Everything runs over TLS with a CA the server creates. [cluster.md](cluster.md) walks through a setup; this section is the command reference. The examples here were not run against a live cluster.

```text
 fg (client) ──TLS──► :7700  fg cluster server ◄──TLS── :7701  fg cluster node
   FG_CLUSTER=host:7700        --store <root>               --connect host:7701
   FG_CA, FG_TOKEN             ~/.fieldgraph/server/        FG_CA, FG_TOKEN, FG_STORE
```

### fg cluster server

```text
fg cluster server --store <uri> [--force-takeover] [--snapshot-interval <interval>]
```

Runs the coordinator for every project under the store root: project `p` lives in `<root>/p`, and project `p` of organization `o` in `<root>/_org/o/p`. Projects found under the root start restoring at startup; others open on first use.

| Option | Default | Effect |
|---|---|---|
| `--store <uri>` | `FG_STORE`; required | The cluster's store root |
| `--force-takeover` | off | Take the store lease even if another coordinator holds a live one (that coordinator stops committing) |
| `--snapshot-interval <n><unit>` | `60s` | How often each catalog is snapshot to the store; units `ms`, `s`, `m`, `h` |

On first start it creates `~/.fieldgraph/server/` with `ca.pem`, `ca-key.pem`, and a server certificate for `FG_HOST` (default `localhost`) and `127.0.0.1`; set `FG_HOST` before the first start if clients will dial another name, because the certificate isn't reissued later. `~/.fieldgraph/server/coordinator-id` keeps its identity so a restart takes its own lease back. The client listener binds `FG_LISTEN` (default `0.0.0.0:7700`) and the node listener the next port; `FG_LISTEN=127.0.0.1:0` picks a free pair. It prints `fg server: clients on <addr>, nodes on <addr>` to stderr. SIGTERM or Ctrl-C takes a final snapshot of every catalog and releases the lease.

Clients and nodes trust the CA through `FG_CA` or `~/.fieldgraph/ca.pem`; copy `~/.fieldgraph/server/ca.pem` there, or join nodes with a join URI, which carries the CA's pin.

### fg cluster node

```text
fg cluster node [--connect <host:port>] [--policy <file>] [--check]
fg cluster node join <uri>
```

Runs a worker node that serves every project of the cluster: it hears the open projects from the server, joins each with a link of its own, and serves peers on a data port of its own. Work directories go to `~/.cache/fieldgraph/node/<project>`. Data is read under `FG_STORE` when set, else under the root the server announces.

| Option | Default | Effect |
|---|---|---|
| `--connect <host:port>` | `FG_CLUSTER` | The server's node address (port 7701 by default). Required unless `join` is used. Authenticates with `FG_TOKEN` and trusts `FG_CA` or `~/.fieldgraph/ca.pem` |
| `--policy <file>` | none | A JSON file `{"ops": [...], "env": [...]}`: the ops (`name` or `name@op_key`) this node may run, and extra environment variables its workers may see. A bad policy fails before the node joins |
| `--check` | off | Print `missing: <dependency>` for each missing host dependency (uv, pidfd support, `/proc`, …) and exit 1 if any, else exit 0 |
| `--runtime <runtime>` | | Accepted but not used |
| `--memory <size>` | | Accepted but not used |

On a cluster node, workers never see `AWS_*`, `AZURE_*`, `GOOGLE_*`, `FG_STORE`, `FG_TOKEN` or `FG_SEAL_KEY*`; with a policy that lists `env`, they also lose every variable outside a base set (`PATH`, `HOME`, `LANG`, `TMPDIR`, `XDG_*`, `UV_*`, `PYTHON*`, `VIRTUAL_ENV`, `CUDA_*`, `LD_LIBRARY_PATH`, `FG_*`, …) and the list.

`join <uri>` takes a join URI from `fg cluster token` (`fg-join:<token>@<host:port>/<pin>`), fetches the server's CA over TLS, checks it against the pin, saves it as `~/.fieldgraph/ca.pem`, and then runs as above with the URI's token.

A node exits when the server goes away or a project drains it (`fg cluster rm`). Because `FG_CLUSTER` is also the client variable, a shell that exports `FG_CLUSTER=host:7700` for clients needs `--connect host:7701` for its node.

### fg cluster token

`fg cluster token` prints a join URI for a new node, `fg-join:<token>@<host:port>/<pin>`. When the cluster has tokens, each call mints a new node token for the URI; without tokens the token part is empty. The address is the node listener's, with `FG_HOST` (default `localhost`) in place of `0.0.0.0`. It needs a cluster; in local mode it fails with ``this needs a cluster (`fg server`)``.

### fg cluster add

```text
fg cluster add <ssh://[user@]host[:port]> --cluster <host:port> [--project <name>]
```

Adds a remote machine as a node over SSH, using your SSH configuration in batch mode. It gets a join URI from the cluster at `--cluster` (`FG_CLUSTER`, required), installs `uv` on the host if missing, copies this `fg` binary to `~/.local/bin/fg` there if the host has no `fg` on `PATH`, and returns. A detached copy of the command then keeps an SSH tunnel with a remote forward to the node port and runs the node through it, reconnecting with backoff and giving up after 30 failures in a row; its output goes to `~/.fieldgraph/cluster-add.log`. The help text says `user@host`, but the target must start with `ssh://`. (unverified) The tunnel runs `fg node join …` on the host, a command this CLI doesn't have (it's `fg cluster node join`), so as written the remote node can't start; see [known-issues.md](known-issues.md).

### fg cluster rm

`fg cluster rm <node>` drains the node with that id (as `fg cluster nodes` shows it; a cluster node's id is its `FG_HOST` or host name): its leases move elsewhere, its certificate stops admitting it, and the node token it joined with is revoked unless another listening node shares it. The node process then exits. An unknown id fails with `not found: node "<id>"`. Prints nothing.

### fg cluster nodes

`fg cluster nodes` lists the nodes from `fg.nodes`: `id`, `host`, `alive`, `cpu`, `gpu`, `memory`, `budget`, `version`, `started`, `labels`. With `--json`, a JSON array.

```text
$ fg cluster nodes --project calls --store ./store
id       host       alive  cpu  gpu  memory       budget       version  started                      labels
embed-0  workstat   true   4.0  0.0  16772685824  16772685824  0.5.0    2026-12-15T15:49:05.670141Z  []
```

### fg cluster top

`fg cluster top [<job>]` counts the live workers by status: `status`, `workers`, `hosts`. On a terminal it prints again every 2 seconds until interrupted; with `--json` or when stdout isn't a terminal it prints once. The optional job argument is accepted and ignored: the view shows no per-job progress (use `fg status <job>`).

### fg cluster doctor

`fg cluster doctor` runs health checks and prints one line per check, `ok <name>: <detail>` or `FAIL <name>: <detail>`: `store` (the project store and every `fg store set` record answer), `coordinator`, `secret` (every secret opens with the sealing key), `tls` (connected nodes), `cgroup` (nodes over their memory budget), `disk` (at least 1 GiB free in the temporary directory), `stale commits` (jobs with no commit for 60 s), `orphaned caches`. On a cluster it checks the cluster's own coordinator. `--json` prints `[{"name", "ok", "detail"}]`. Exit status is 1 if any check fails.

```text
$ fg cluster doctor --project calls --store ./store
ok store: 1 store(s) answer
ok coordinator: serves the project (round 0)
ok secret: 0 secret(s) open
ok tls: 1 node(s) connected over mutual TLS
ok cgroup: nodes over their memory budget: []
ok disk: 158601 MiB free in /tmp
ok stale commits: none
ok orphaned caches: 0 cache file(s) of no op (gc removes them)
```

### fg cluster update

`fg cluster update <version>` upgrades a running cluster. On the server host it runs `uv tool install --force` for `fieldgraph` (`latest`), `fieldgraph==<version>`, or a wheel (an argument ending in `.whl` or containing `/`), and prints `{"version": "<installed>", "coordinator": "<running>"}`. When the versions differ, the server tells every node, stops cleanly and replaces itself with the installed `fg` on the same addresses; each node installs the same requirement, waits up to two minutes for the server to listen again, and replaces itself too. It needs a cluster. (unverified)

### fg worker start, stop and scale

```text
fg worker start <name> --connect <host:port>
fg worker stop <name>
fg worker scale <name> <count>
```

`start` runs a node, like `fg cluster node`, that keeps one worker of pool `<name>` up and takes only that pool's leases, until `fg worker stop <name>`. `--connect` (`FG_CLUSTER`) is required; it takes no policy. `stop` scales the pool to 0, refused while a job holds it. `scale` sends a new process count for the pool to every node. Both fail with `not found: worker "<name>"` when no lease or node knows the pool, and print nothing. (unverified on a cluster)

Code: crates/fg/src/server.rs, crates/fg/src/projects.rs, crates/fg/src/tls.rs, crates/fg/src/fleet.rs, crates/fg/src/ssh.rs, crates/fg/src/views.rs, crates/fg-coordinator/src/groups.rs, crates/fg-coordinator/src/preflight.rs, crates/fg-node/src/env.rs

## Exit status

| Command | 0 | 1 | Other |
|---|---|---|---|
| any | success | failure (`fg: …` on stderr) | 2: usage error |
| `fg run` | job succeeded | job ended otherwise, or submission failed | |
| `fg job wait` | succeeded | failed, cancelled | 2: still queued or running at the timeout; 3: partial |
| `fg check` | checks | errors, or invalidated ops with `--no-invalidate` | |
| `fg fmt --check` | all formatted | some file would change | |
| `fg cluster doctor` | all checks ok | a check failed | |
| `fg cluster node --check` | nothing missing | a dependency is missing | |
| `fg status <job>` | any job state | | |

Code: crates/fg/src/cli_fmt.rs, crates/fg/src/main.rs
