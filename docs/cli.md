# Tensorlane CLI and project configuration

Build the [launcher](../crates/tl/src/main.rs) with `cargo build --locked -p tl` and put `target/debug` on `PATH`. **Fourteen commands have local implementations**, with limitations below. `init`, `check`, `fmt` and `lsp` work on source files. `plan`, `run`, `retry`, `branch`, `reset`, `log`, `wait`, `status`, `cancel` and `sql` use the [local host](#local-host). Start with the [walkthrough](#walkthrough).

The target has 26 commands. The [command parser](../crates/tl-cli/src/args.rs) exposes the implemented subset. The remaining 12 are targets, including `server`, `node` and `ui`. A type or a component test alone does not make a command available. Use `tl --help` to check an installed binary.

[Flags](#global-flags) · [Commands](#commands) · [Walkthrough](#walkthrough) · [Configuration](#configuration) · [Run lifecycle](#planning-and-runs) · [Storage](#history-and-transfers) · [Deployment](#services)

## Global flags

| Flag / Env Var | Meaning | Precedence |
| --- | --- | --- |
| `--store <path>` / `TL_STORE` | Local directory for host operations | Flag > environment > `tl.local.toml` > `~/.config/tl/config.toml` > `.tensorlane` |
| `--branch <name>` / `TL_BRANCH` | Data branch | Flag > environment > plan preset > local > project > user > `main` |
| `--json` | JSON for all local commands except LSP. SQL, branch listings and log return arrays. A watch streams one JSON object per update. LSP uses its own protocol. | CLI flag |
| `--locked` | Check dependency pins and refuse local overrides during `check`, `plan` and `run` | CLI flag |

Relative store paths from flags and the environment start in the working directory. Configured paths and the default start at the Git root. For SQL outside Git the working directory takes its place. Use a new or recognized owner-controlled store directory. The local client rejects hosted selectors such as `cluster:audio` and bucket URLs.

The [deployment contract](architecture.md#process-boundaries) adds authenticated `--store remote:project` sessions. For runs `--detach` releases the listener after admission. `wait` and `status -w` observe an existing run. The two-second watch refresh is a target. Local watch delivers coalesced events as progress changes.

## Commands

Availability follows the [launcher](../crates/tl/src/main.rs). Each table separates the operation's contract from remaining integration work.

### Repository and language

| Usage and target owner | Behavior and component tests | Availability and remaining work |
| --- | --- | --- |
| [`tl init [dir]`](#initialize-a-project)<br>`repo::init` | Create missing project files, a starter pipeline and ignore rules. Print the checkout root.<br>[Binary tests](../crates/tl/tests/init.rs) | Available locally |
| `tl check [--codegen] [--locked \| --update-lock] [--deny-warnings] [--allow <code>]`<br>`cli → repo, lang, sql` | Check the repository offline. Explicit options write generated types or refresh dependency locks.<br>[Python and Rust file generation](../crates/tl-lang/src/tests/codegen.rs), [invocation checks](../crates/tl-lang/tests/invocations.rs) | Available locally. Hosted verification remains open |
| `tl fmt [--check] [<file>.tlane...]`<br>`cli → repo, lang` | Format the selected files or the whole repository. Check mode reports drift without writes.<br>[Ordering and wrapping](../crates/tl-lang/src/tests/syntax.rs) <br>[Local integration tests](../crates/tl/tests/check.rs) | Available locally |
| `tl lsp`<br>`cli → lang` | Serve diagnostics, semantic tokens and deltas, hover, definitions, hints and formatting over stdio.<br>[UTF-16, semantic tokens, deltas and navigation](../crates/tl-lang/tests/lsp.rs), [cancellation and version changes](../crates/tl/tests/lsp.rs) | Available locally |

### Versioning and store sync

The local [branch handler](../crates/tl-coord/src/project/branches.rs) and [log](../crates/tl-coord/src/project/observation.rs) work on data history. Git refs are separate.

| Usage and target owner | Behavior and component tests | Availability and remaining work |
| --- | --- | --- |
| `tl fetch <remote:proj> [branch]`<br>`Project::fetch` | Track remote metadata and Git refs. Fetch data on demand. | Authorized upstream metadata and local tracking |
| `tl pull <remote:proj> [branch] [--slice "<SQL>"]`<br>`Project::pull` | Materialize reachable data or a SQL slice for offline reads.<br>[Range receipt validation](../crates/tl-storage/tests/handoff.rs) | Pull planning, sliced materialization and offline source |
| `tl push [branch] --to <remote:proj> [--branch <dst>]`<br>`Project::export → plan_push → commit_push` | Transfer missing objects and conditionally publish a checked destination.<br>[Protected provenance predicate](../crates/tl-server/tests/handoff.rs) | Git sync, destination grants, verified uploads and ref update |
| `tl branch [-d <name>]`<br>`Project::refs / change_branch` | List data heads or delete an unprotected data branch. | Local listing and deletion. Hosted checks remain open. |
| `tl reset <ref\|commit> [--branch <name>]`<br>`Project::change_branch` | Move a branch back to a retained commit. Unavailable data returns `VersionGone`. | Local conditional reset to an earlier available ancestor. |
| `tl log [--branch <name>] [-n <N>]`<br>`Project::log` | Show data history and corresponding source revisions. | Local parent history in pages of 16. The default limit is 20. Target names and post-eviction statistics need verification. |
| `tl diff <a..b>`<br>`Project::diff` | Compare code, manifests and row changes between versions.<br>[Historical alias binding](../crates/tl-plan/tests/history.rs) | Two-sided source, changed chunks and row comparison |
| `tl pin <path\|commit> [--ref <branch\|commit>] \| ls \| rm <path\|id>`<br>`Project::pin / pins / unpin` | Protect a commit, table or column, list pins or remove one.<br>[Historical alias binding](../crates/tl-plan/tests/history.rs) | Path and column resolution, scoped blob roots and pin edits |
| `tl gc [--dry-run] [--drop <target>] [--config get\|set ...]`<br>`Project::gc / policy_get / policy_set` | Preview or apply reclamation, request a drop or manage policy.<br>[Preview isolation](../crates/tl/tests/assembly/maintenance.rs), [active protections](../crates/tl-gc/tests/handoff.rs), [tombstone order](../crates/tl-store/tests/maintenance.rs) | Inventory, policy, preview details, deletion and Git cleanup |

### Planning, execution and queries

| Usage and target owner | Behavior and component tests | Availability and remaining work |
| --- | --- | --- |
| [`tl plan (<file>.tlane[:target] \| <file>.tlane <targets...> \| <preset>) [--from <ref>] [--cache "<stmts>"]`](#local-preview)<br>`Project::plan` | Return a preview with states, stages, estimates and a hash.<br>[Binary tests](../crates/tl/tests/host/plan.rs), [persisted results](../crates/tl-coord/tests/catalog/preview.rs) | Available locally. Fetched refs, remote inputs and hosted previews remain open. |
| `tl run (<file>.tlane[:target] \| <file>.tlane <targets...> \| <preset>) [-m <msg>] [--from <ref>] [--plan <hash>] [--cache "<stmts>"] [--detach]`<br>`Project::run` | Capture a unique run revision. Reject a stale expected hash before dispatch. Publish against the expected destination head.<br>[Admission, cached execution and destination fencing](../crates/tl/tests/assembly/main.rs) | [Limited local execution](#planning-and-runs). Full scheduling, progress, recovery and hosted execution remain open. |
| `tl retry [run_id] [--only-errors] [--workers <N>] [--filter "<SQL>"]`<br>`Project::retry` | Recover failed or partial work, optionally narrowing the affected rows.<br>[Partial plan fixture](../crates/tl-plan/tests/handoff.rs) | [Local whole assignments](#planning-and-runs) and worker cap. Prefixes and row filters remain open. |
| `tl cancel <run_id>`<br>`Project::cancel` | Cancel this subscription to shared work and stop work that has no remaining owners.<br>[Revoked event rejection](../crates/tl-coord/tests/handoff.rs) | Local cancellation before publication. Shared-work ownership and multipart abort remain open. |
| `tl wait [run_id] [--timeout <dur>]`<br>`Project::observe → cli::wait_exit` | Waits for the terminal event or timeout. Exits with `0` for success, `1` for failure (including publication conflict) or cancellation, `2` for timeout and `3` for partial success.<br>[Deadline and terminal exit codes](../crates/tl-cli/tests/handoff.rs) | Local wait supports integer deadlines in `ms`, `s`, `m` and `h`. Partial runs and hosted reconnect remain open. |
| `tl status [run_id] [-w\|--watch] [--errors] [--group-by <col>] [--workers]`<br>`Project::observe` | Show progress, worker state, error groups and stalls. | Local snapshot and watch, active assignment counts and terminal errors. Grouping, per-row failures, stalls and rates remain open. |
| [`tl sql "<SELECT\|EXPLAIN>" [--params <json>] [--format table\|csv\|ndjson]`](#local-sql)<br>`Project::sql` | Stream a read-only DataFusion query.<br>[Local host](../crates/tl/tests/host.rs), [projected scans](../crates/tl-coord/tests/sql_reads.rs) | Available on the embedded node. Multi-version binding, system tables and remote dispatch remain open. |
| `tl ui [--host <ip>] [--port <N>]`<br>`server → Project` | Serve the Workbench for the selected project. | Asset serving and authorized browser operations |

### Administration and services

These are target commands. The private local host serves reads without an explicit `tl server` command.

| Usage and target owner | Behavior and component tests | Availability and remaining work |
| --- | --- | --- |
| `tl doctor`<br>`cli + Project::health` | Check environment, connectivity, credentials and storage health. | Health probes and findings |
| `tl secret set <NAME> \| ls \| rm <NAME>`<br>`cli + server secret authority` | Read secret values from stdin. Listing returns names only. | Encrypted provider, stdin and runtime injection |
| `tl auth [--name <alias>] login <url> [--token-file <path>] [--ca <path>] \| logout \| token create --role client\|node\|owner \| share <table> [--to org\|public] [--revoke]`<br>`cli + server identity service` | Manage sessions, role tokens and read-only grants. See [auth contract gaps](#administration). | Session, roles, share target and revocation |
| `tl server [--listen <addr:port>] [--config <server.toml>]`<br>`tl → server::start` | Host projects and their store owners. See [development server setup](#private-development-server).<br>[Verified source](../crates/tl-coord/tests/handoff/provenance.rs), [owner binding](../crates/tl/tests/assembly/main.rs) | Listeners, registry, recovery, Git, grants and node sessions |
| `tl node [--server <url>] [--join-token-file <path\|->] \| --scale <ops=N> \| --drain`<br>`tl → node::join / scale / drain` | Join with a token file or stdin, adjust capacity or drain the local node.<br>[Session validation](../crates/tl-node/tests/worker.rs), [credit](../crates/tl-net/tests/handoff.rs) | Join, worker processes, feedback, peer streams, scale and drain |

## Walkthrough

For the Python example below, install a dedicated worker from the Tensorlane checkout before the first host command. On Linux this requires `setpriv` with Landlock support. Put the environment outside the checkout. The sandbox reads the installed packages and the frozen project files. An editable installation can refer back to an inaccessible directory.

```sh
worker="$(mktemp -d)/env"
UV_PROJECT_ENVIRONMENT="$worker" uv sync --locked --project py --no-dev --extra worker --no-editable
export TL_WORKER_PYTHON="$worker/bin/python"
```

The host inherits this path at startup. Changing the variable in the client shell leaves a running host unchanged. Keep the environment available while using the host. The starter project, literal SQL and Rust-only operations work without a Python worker.

Use an empty location **outside any existing checkout** to create a new project. Within a checkout, `init` uses its Git root.

```sh
tl init my_project
cd my_project
tl check --codegen
tl fmt --check
tl plan pipeline.tlane:samples
tl --json --locked plan pipeline.tlane samples --cache 'REFRESH pipeline.tlane:samples WHERE _pos = 1'
tl sql 'SELECT $1 + 1 AS answer' --params '[41]' --format ndjson
```

The first preview shows a new source stage with at most three input rows. The second binds a refresh predicate. The SQL query returns `{"answer":42}` without needing a published table. **Planning never materializes `samples`.** Querying it by name requires a branch containing a stored result.

To execute two functions in `my_project`, continue in the same shell with the worker configured above.

```sh
cat > leaf.py <<'PYTHON'
def double(x: int) -> int:
    return x * 2
PYTHON
cat > example.tlane <<'TLANE'
from "leaf.py" import double
let raw = [1, 2, 3]
let first = double(raw.value)
let answer = double(first.value)
TLANE
tl check --codegen --update-lock
tl --json --locked run example.tlane:answer
tl --json --locked run example.tlane:answer
tl --json sql 'SELECT value FROM "example.tlane:answer" ORDER BY _pos'
```

The first run computes the three stages. The second reports three hits and zero leases with a new run ID and Git revision. The query returns `[{"value":4},{"value":8},{"value":12}]`.

The following hosted example is a **future workflow**. It assumes a configured team project and a matching checkout.

```sh
tl auth --name cluster login https://pipe.team.internal:7750
tl fetch cluster:audio_tts main
tl run pipeline.tlane:sft_metrics --branch exp/vad --from cluster:audio_tts/main
tl status --branch exp/vad --errors
tl plan pipeline.tlane:all_metrics --store cluster:audio_tts --branch main
tl run pipeline.tlane:all_metrics --store cluster:audio_tts --branch main --detach
tl wait --store cluster:audio_tts --branch main
tl pin pipeline.tlane:all_metrics --store cluster:audio_tts
tl gc --store cluster:audio_tts --dry-run
```

To guard a run against drift, pass the full hash from the matching preview as `--plan <hash>`. Supply the same branch, selection, seed and cache program. Use a specific run ID for `wait` when several runs share a branch.

### Standalone Rust workers

From the Tensorlane checkout on Linux, build the executable and the SDK together. This [real command test](../crates/tl/tests/host/rust.py) creates a disposable project, runs two Rust functions, checks ordered SQL results and exercises a source edit and a compiler error. A second graph checks 15 targets and rejects mismatched vector results and an interrupted expansion.

```sh
cargo build --locked -p tl -p rs-worker
python3 -IB crates/tl/tests/host/rust.py target/debug/tl
```

Keep `librs_worker.rlib` beside `tl` with its `deps` directory. For a separate installation set `TL_RS_WORKER_RLIB` to the absolute path of that library before the host starts. Use the same Rust toolchain for both. The builder requires `rustc`, `getconf` and Linux `setpriv` with Landlock and parent-death signal support.

Import public synchronous functions from a standalone `.rs` source. The local path covers single-output sources, scalar and vector maps, selected expansions, list and iterator inputs, records, reductions, cogroups, logical windows, ranks and tuple ports. The [tuple cases](../crates/tl/tests/host/rust.py) include aligned pairs, independent vectors and empty outputs. A selected file gets a build lease in addition to its execution leases. Cached results need neither. Cargo package builds, general output shapes and hosted builds remain open. See [workers and delivery](runtime.md#workers-and-delivery).

## Configuration

A project has one Git root. Keep `.tlane` modules, generated `ops/_types.py` and `ops/dsp/src/types.rs`, Python leaves, Rust crates, small local fixtures and lockfiles inside it. Ignore `.tensorlane/`, `tl.local.toml`, `.venv/`, `/target/` and `__pycache__/`. The sample names `pipeline.tlane` and `types.tlane` have no special entry-point status.

| Scope | Keys and owner |
| --- | --- |
| Tracked `tl.toml` | `[project]` branch and `require_clean_git_refs`, `[deps]`, `[python]`, `[rust]` and `[run.<preset>]` targets, branch and cache. No project name, `[vars]`, operation, actor, loop or GC settings. Constants and [tuning](language.md#graph-macros-feedback-and-tuning) live in source. |
| Machine | `~/.config/tl/config.toml` for defaults and logins, `tl.local.toml` for store and dependency overrides. Keep tokens and local secrets out of Git. |
| Store and server | Catalog settings own the store UUID, format, durability, provider, region, GC and pricing. Edit policy via `tl gc --config`. The server registry owns bucket credentials, provider metadata and `[worker.*]` pools. |

For current `plan` and `sql` precedence see [global flags](#global-flags). Machine defaults use top-level `store` and `branch`. Tracked branch settings use `[project]`. Presets live in `[run.<name>]`. Hosted sessions will also resolve `TL_SERVER` and `TL_AUTH_TOKEN` and enforce [protected references](#destination-checks).

## Dependencies

Local checks and previews resolve source pins offline. Each project uses its own tracked manifest and lock, including the exact commits of its dependencies. An import inside a dependency cannot select a namesake from the caller. During `check --update-lock`, the caller updates its direct pins and fetches the exact descendants named by those pins. Before installing the new root lock, the updater checks the pinned descendants and any effective local overrides. Missing children and invalid overrides prevent installation. An explicit update may already have fetched private refs at this point. It never fetches inside an override.

The [source adapter](../crates/tl-repo/src/tree.rs) limits each dependency expansion to 1 MiB for qualified mount paths, repository names and revisions combined, and 16 MiB for mounted file paths and their 40-byte Git identities. Paths are counted in UTF-8 bytes with the full mount prefix. These budgets exclude the caller's own files and charge a shared dependency separately for each mount.

A local preview rejects a selected dependency that requires a missing upstream store snapshot. The registry, store grants and cross-store lookups below are hosted requirements.

- **Consuming another repository.** Declare a dependency in `tl.toml`.
  ```toml
  # rl_train/tl.toml
  [deps]
  audio_prep = { git = "https://github.com/opentalk-org/audio_prep", rev = "v2.1.0", store = true }
  ```
  - `import "@audio_prep/pipeline.tlane" as prep` imports the locked source. With `store = true` or `store = "required"` the requested upstream snapshot must exist. Missing or evicted data is an error. Downstream results belong to the selected destination store.
  - For a hosted dependency store, resolve the latest successful clean commit on the registered default branch with `base_git_sha == tl.lock.sha`. Record the origin store, commit, ports and schemas in the plan and commit. Grant scoped reads, recheck access and retention before cache reuse and preserve the archived origin for history. Local development will use an authenticated server or the override store’s `host.sock`.
- **Editing two checkouts.** In `tl.local.toml`, bind the alias to a Git checkout root. The project reopens each proposed revision under the configured root. `--locked` rejects overrides.

  ```toml
  [deps.override]
  audio_prep = { path = "../audio_prep" }
  ```

  A future override store can add `store = "../audio_prep/.tensorlane"`. A durable destination cannot depend on a local-only artifact.

## Destination checks

This matrix specifies the target deployment policy. Local preview currently supports [Git-visible inputs](#local-preview).

| Reading via `fetch` / `@dep` / file ↓ \ Writing `--store` → | Local (`./.tensorlane`) | Remote (`tl server`) |
| --- | --- | --- |
| **Same store** | Works *(offline)* | Works *(shared GPUs, single-owner GC + in-flight dedup)* |
| **Other local filesystem store** | Works *(same host)* | **Refused** *(must `tl push` first)* |
| **Hosted SQLite + R2 test store** | Authorized read-only access | Allowed for hosted tests with local durability. Copy before use in a durable destination. |
| **Remote `durable` store (`fetch` / `@dep`)** | Works *(read-only presigned GETs, NVMe LRU)* | Works *(read-only; org share + egress warn)* |
| **External files (`parquet` / `jsonl`)** | Local paths + URLs | Remote URLs only |

1. **Protected references.** Preserve server-enforced minimum protections regardless of submitted configuration. For remote runs and pushes matching `require_clean_git_refs`, check the resolved destination, including any preset branch. Reject dirty or overridden sources, stale locks and promoted tips with dirty provenance. A local development run can capture uncommitted changes.
2. **Remote execution gate:** `tl server` remote runs reject laptop-local `file://` external inputs.
3. Enforce `read.durability >= target.durability`. A local path defaults to `"local"` and a hosted cloud store defaults to `"durable"`. A [hosted SQLite test store](#private-development-server) has local durability even when its payloads live in R2. Copy its dependencies into a durable store before referencing them from a durable project.
4. **Egress check:** `tl plan` warns when read (`origin_stores` / `@dep` / external) and write (catalog provider and region or server registry) cross cloud providers or regions.

## Repository tools

Run these commands from a pipeline Git checkout with the built `tl` on your path.

```sh
tl check
tl check --json
tl check --locked --deny-warnings --allow short-sql-alias
tl fmt --check
tl fmt leaderboard.tlane
tl lsp
```

**Check.** The [local adapter](../crates/tl-repo/src/tree.rs) discovers the Git root, includes visible tracked and untracked files, skips ignored paths and rejects symlinks. [Checked compilation](language.md#compilation) covers every visible pipeline, including independent graphs, generated types, run targets and SQL. DataFusion analyzes each query using declared schemas. Ordinary checks run offline, write nothing and require no store, workers or pipeline data. Diagnostics include file, one-based line and column, byte offset, severity, code and message in JSON.

Errors fail the check. Warnings fail only under `--deny-warnings`. Repeat `--allow` or pass comma-separated codes to suppress specific warnings. An unknown code fails before any requested file changes. The error identifies the offending code when it consists of lowercase words separated by hyphens and fits in 64 bytes. These switches leave graph identity and execution unchanged.

| Warning | What to review |
| --- | --- |
| `short-sql-alias` | A one-letter table alias such as `r` or `m`. |
| `filtered-left-join` | A `WHERE` condition discards unmatched rows. Testing `m.variant_id IS NULL` preserves them. |
| `unordered-limit` | A row limit or offset has no ordering in the same query. |
| `unused-import` | An imported pipeline or Python name appears unused. |
| `unused-parameter` | A Python or Rust operation leaves an argument unused. Prefix intentionally unused parameters with `_`. |
| `unused-temp` | A temporary table or column has no consumer. |
| `global-list` | A global operation requests a whole input as a list. Consider streaming large inputs. |
| `disjoint-record-reads` | Different consumers select separate fields of a stored record with potentially large values. |
| `worker-cache` | A Python cache decorator can retain arguments and results between calls. |
| `mutable-global` | A Python operation references a mutable module-level collection. |

**Explicit changes.** `tl check --codegen` regenerates Python and Rust types and reopens the checkout. An existing output needs the generator header before it can be overwritten. Removing the last declaration or Rust use can leave a stale generated module. Regeneration replaces its contents with a comment so the module remains importable without obsolete definitions.

**Dependency updates.** `tl check --update-lock` can access the network. It fetches Git pins into private refs and runs package resolvers in a temporary directory for Cargo, uv and PEP 723. Review and commit changed locks including `tl.lock` and `*.py.lock`. Combine with `--codegen` if needed. `--locked` verifies pins offline and rejects local dependency overrides and `--update-lock`. See [lock tests](../crates/tl/tests/locks.rs).

**Format.** `tl fmt` selects all visible `.tlane` files or the supplied paths. It sorts imports, indents by two spaces and wraps at 110 columns where safe. Wide SQL projections use one expression per line. Quoted values and comments retain their contents. Only changed files are replaced. `--check` reports drift and exits unsuccessfully without writes.

**Editor.** `tl lsp` serves JSON-RPC over stdio. Full unsaved buffers overlay the checkout until closed. It tracks UTF-16 positions and document versions, ignores stale edits and shares compiler diagnostics with `tl check`. The server reads control messages while a compiler thread works through a bounded queue. `$/cancelRequest` cancels a queued or active request with `RequestCancelled` (−32800). A newer edit or a closed buffer invalidates affected replies with `ContentModified` (−32801). Each request receives one reply. See [editor setup and protocol](../editors/README.md) for VS Code, Neovim, Zed and the graph and target extensions. The compiler checks for cancellation between files and bindings. An individual Git operation, parse or SQL analysis can finish after the cancellation reply.

### Initialize a project

`tl init` uses the current directory. `tl init my_project` selects a directory and creates it if needed. [Initialization](../crates/tl-repo/src/init.rs) finds the containing Git checkout or initializes Git in an empty destination. It rejects a nonempty directory outside Git, the filesystem root, `..`, symlinks in the destination, reserved `.git` or `.tensorlane` components and unsafe starter paths.

| At the checkout root | Behavior |
| --- | --- |
| `tl.toml` | Create with `[project]` and `branch = "main"` when missing. |
| `pipeline.tlane` | Create with `let samples = [1, 2, 3]` when missing. Select it with `pipeline.tlane:samples`. |
| `.gitignore` | Preserve existing rules and append effective entries for `.tensorlane/`, `tl.local.toml`, `.venv/`, `/target/` and `__pycache__/` as needed. |

Rerun after interruption. Writes are atomic per file. Existing configuration and pipeline contents remain intact, so an existing pipeline may have different targets. Initialization refuses ignored starter files and tracked deletions. It preserves Git history and the index, and creates no store, commit or data ref. `tl --json init` returns `{"project":"<absolute checkout root>"}`. Use `tl check` for source validation.

### Local preview

Run `tl plan pipeline.tlane` for the file's terminal targets, `tl plan pipeline.tlane:samples` for one binding or `tl plan pipeline.tlane a b.score` for several tables or columns. File arguments are relative to the current directory inside the checkout. Use repository-relative paths in presets and cache selectors. For example, add this preset to `tl.toml` and run `tl plan quick`.

```toml
[run.quick]
targets = ["pipeline.tlane:samples"]
branch = "experiment"
cache = "REFRESH pipeline.tlane:samples WHERE _pos = 1"
```

An explicit `--cache` replaces the preset program. Separate ordered [cache statements](runtime.md#cache-programs) with semicolons inside one argument. Preview checks selectors, types and predicate inputs. Filtering rows and writing overlays belong to execution.

The index of the current Git worktree must be a regular file or absent. A symbolic link is rejected even when it points to a valid index. The client freezes a clean commit or a proposed tree for a dirty or unborn checkout. Git can write unreferenced objects. The host can create or recover the store. A preview creates no run, commit, ref or lease and leaves the index and checkout unchanged apart from store setup. The owner checks the entire snapshot before selecting work.

- `--from` accepts a local successful branch or commit. Missing seeds, failed refs, unavailable origins and fetched selectors fail. See [seed resolution](#planning-and-runs).
- A new `external` table starts empty. For `jsonl` or `parquet` the selected path must resolve to a file in the frozen Git tree. Its blob ID contributes to the input version. Planning reads no file rows or Parquet footers. Remote URLs and paths outside the snapshot have no verified local version.
- `--json` returns [`PlanSummary`](../crates/tl-api/src/lib.rs) with `branch`, `seed`, `destination`, `generation`, `targets` and `plan_hash`. `nodes` gives names, additional output labels, states, reasons, pending observations, pruning and persistence. `cached` counts hits. `stages` lists work with an `Exact` chunk count and input row upper bound or `Dynamic` blockers. An empty blocker list can mean an unknown source size. `warnings`, `est_worker_s` and `est_usd` complete the report. An unavailable estimate is null. A full hit or a metadata-only plan has no worker estimate. With an exact positive row bound an explicit zero price produces `est_usd` of zero.

Eligible [live chains](runtime.md#live-streams) can pass the first rows through a Python or Rust scalar or vector map and a row-local SQL view before the producer finishes. Use an iterator parameter for a group consumer that can start before its group closes.

### Local SQL

`tl sql` runs read-only `SELECT` and `EXPLAIN`. Supply JSON scalar parameters as a list for `$1` or `?` and an object for `:name` or `$name`. The client streams Arrow results as tables, CSV or NDJSON. `--json` selects an array. Check the exit code even after receiving rows.

```sh
tl --json sql 'SELECT :n + 1 AS answer' --params '{"n":41}'
```

On an empty branch, literal queries work. For a populated branch, use `tl sql 'SELECT * FROM "pipeline.tlane:samples"' --branch main`. The [owner](../crates/tl-coord/src/project.rs) binds table references against the archived Git revision and KEEP map. The query pins one head. The [worker](../crates/tl-node/src/query.rs) executes on the embedded node and streams one batch at a time. A literal or a local CTE name does not select a stored table. It can also read a stored extension. The [binding](../crates/tl-coord/src/project.rs) requires the same row domain and block counts across contributing ports. Only projected fields need payloads. Selecting an unavailable computed column fails. Tables with temporary fields and unverified origins remain unavailable. A dirty working tree cannot replace the archived source. The [SQL checklist](requirements.md#sql) also covers future time travel, remote views and system tables.

## Planning and runs

The [local preview](#local-preview) implements the read side of [preparation](runtime.md#preparation). The [run handler](../crates/tl-coord/src/project/run/admit.rs) shares preparation and checks an optional plan hash before Git capture. Local binary probes cover stored inline inputs, Python sources, multi-block row maps, a two-function chain, replacements and appends across several selected blocks, whole-stage refresh, shared scalar inputs, extensions, simple SQL filters paired with their ancestor rows and [finite Python invocations](verification.md#finite-python-invocations). The embedded node also handles selected [iterator chains](runtime.md#live-streams), SQL projections and filters over open inputs and sibling streams, [predicate refresh and undo](runtime.md#workers-and-delivery) across aligned blocks, scalar Python actors with ordered state across call sites and bounded feedback. See the [combined tests](verification.md#local-streaming-and-state). The [walkthrough](#walkthrough) shows how to set `TL_WORKER_PYTHON` before starting the host. See the [run evidence](verification.md#local-run-probes) for limitations.

Use `tl run pipeline.tlane:samples --detach` to return a queued run ID after admission. `tl status` reads the latest run on the selected branch. `tl wait --timeout 20s` waits for it. To follow that exact run across another submission, pass its ID to `status` or `wait`. `tl log -n 5` follows up to five successful branch entries, including edits. A timeout ends the wait only. `tl cancel <run_id>` requests a stop, then `wait` reports the terminal outcome.

Run `tl retry` for the latest failed run on this branch or `tl retry <run_id> --workers 2` for a specific failure. The [local owner](../crates/tl-coord/src/project/preview.rs) reopens the archived tree and checks the recorded selection. A successful retry has its own ID and Git revision. Look for `retry_of` in JSON status and history. The positive worker cap limits concurrent assignments within the four local slots.

Local recovery can reuse verified whole assignments and resume a [supported loop](runtime.md#actors-and-loops) at its last sealed checkpoint. A loop body can use SQL for projections, filtering, joins and aggregates alongside Python and standalone Rust calls. A completed consumer of a temporary result can survive a later failure. Use `--only-errors` when the remaining assignment matches the recorded failure. The SQL filter currently accepts constant predicates that select the entire remaining assignment. A false predicate, a row-dependent expression, missing evidence or conflicting inputs can prevent admission. Prefix recovery, narrowed row selections and sampled inputs remain open.

The rest of the execution, retry, observation and remote behavior below defines the target contract. Authorize the effective project, operation and branch. No client-supplied plan may reach dispatch. Bind the selected seed, current destination and ref generation separately. Check the generation even after a reset back to the same commit or deletion and recreation of the branch.

`--branch` selects the destination for data publication. `--from` selects the starting data snapshot for binding, cache checks and refresh predicates. It leaves the Git checkout and destination unchanged. Resolve both under one catalog read fence and pin the selected commits.

| Request | Data seed | Parent on successful publication |
| --- | --- | --- |
| Existing destination, no `--from` | Destination head | Destination head |
| New destination, no `--from` | Empty | None |
| Explicit `--from` | Resolved ref or commit | Destination head if present, otherwise the seed |

For fetched data use `--from remote:project/branch`. Accept `remote:branch` only if it identifies one fetched project unambiguously. Reject missing or ambiguous refs. A stale preview fails with `PlanStale` before dispatch. A destination conflict at publication leaves the head unchanged, preserves progress under the failed ref and reports `failed` with a conflict reason.

- **Hosted plan** requires Read. Transfer missing Git objects through the project endpoint, verify provenance and pins and reopen the same proposed tree or commit. Reject nonportable host paths before transfer. The [compiler](../crates/tl-lang/src/source.rs) retains literal external URIs. Keep paths and credentials private and record verified content identities. Preserve [local preview](#local-preview) semantics and report egress and [retention decisions](runtime.md#cache-and-cost). Use zero internal payload requests for planning. Count external permission and version checks separately.
- **run** requires Run. `RunHistory::capture` writes a unique append-only `refs/tl/runs/<run_id>` with `Tensorlane-Run: <run_id>` even for a clean cache hit. Parent is HEAD or absent on an unborn branch. Use a temporary filtered index for dirty trees, at most 10 MiB total untracked data, preserving HEAD, index and worktree. Record base SHA, dirty flag, message and dependency overrides. Replay of the same capture returns the same SHA. Git commits alone launch nothing. Even a full hit creates a fresh data commit over reused roots. Wait for [durable publication](storage.md#publication) before reporting success. On a lost reply look up the same operation ID.
- For a hosted run, `GitTransfer::push_run` acknowledges the immutable ref before submission. Never move a shared Git branch. Verify ref, SHA, locks and provenance before compiling that revision. Check working directory, secrets, worker environments and node health before leasing. Missing secrets must fail in under one second. Register [admission and publication](runtime.md#admission-and-completion). Detach prints the ID and drops only the listener. Otherwise stream to terminal outcome. Check real Python, Rust, SQL, spreads, loops, actors, temporary data, stale hashes, conflicting heads and disconnected clients.
- **retry** requires Run. Resolve a missing ID once to the branch's latest failed or partial run. Open its failed ref with source, locks, selection and committed progress. Intersect error selection and SQL filter. Verify expansion prefixes. Reuse the original seed, input versions, observed order and sampled `latest` values. Revalidate recovered chunks against these pins and fail with `VersionGone` if a required version is unavailable. Merge compatible destination edits and reject conflicts. Keep the failed snapshot separate. Use a new `tl run` for changed inputs. A retry cannot override the seed. A positive worker cap affects scheduling only. Create a linked run with a fresh ID and Git revision over the archived tree and locks. Transport replay retains ID and SHA. A filtered retry with unresolved failures cannot promote the branch. Test interruption, changed checkout, divergent prefixes, duplicates, limits and failure without head advance.
- **cancel** requires Run and access to that run. Apply once. Preserve work with other subscribers. Verify deadlines even during blocked uploads, a surviving subscriber and rejection of late events.
- **wait and status** require Read. Resolve an omitted ID once for the selected branch. Pair `Subscription::initial` with sequenced `next` events without a gap. Reconnect by ID with a fresh snapshot including terminal state, even across a new submission or restart. Waiting uses no scheduler slot. At the deadline `wait_exit(state, timed_out)` gives [terminal state priority](../crates/tl-cli/src/lib.rs). Timeout drops only the listener. `Status` currently has ID, sequence, state, completed, prefetched and failed counts. Add `group_by` and [live detail](requirements.md#observability-and-workbench) and test grouped results, reconnects and zero storage reads per tick.

## History and transfers

Use `tl --json branch` for a list of live data branches with `name`, `commit` and `updated_at` in Unix seconds. This omits failed runs and deleted names. A listing interrupted by concurrent changes can return `PlanStale`. Discard partial results and list again.

Use `tl reset <commit> --branch dev` to move `dev` back to an earlier ancestor. A data branch name can replace the commit ID. A Git SHA cannot. `tl branch -d dev` removes the name. Both commands require Edit. The local owner protects `main` and names beginning with `v` against both operations. The JSON result has `branch` and the resulting `commit`, which is null on deletion. Neither operation changes the checkout or deletes objects.

The following table covers target behavior beyond [local SQL](#local-sql). Use [one historical binding](runtime.md#historical-reads) per distinct version. Construct `Head`, `PinEntry`, storage grants and `RefEdit` inside the owner after authorization. Data branches, tags, pins, failed refs and remote tracking entries live in the catalog. At [50B rows](requirements.md#scale-verification), stream history, diffs, previews and transfer decisions through bounded pages tied to the authorized snapshot. Recheck access on continuation. Preserve protections across pages and release them on closure or expiry. Git holds source refs separately. Test each operation against head drift and permission failures.

A table share permits scoped reads. Git, history, sibling columns, logs and offline export need separate rights. The full transfer cases below assume those rights. Otherwise fetch a scoped view or reject the operation. Bind each continuation and cache hit to current permissions, immutable origins and generations. If a provider cannot restrict a pack to authorized bytes, project or repack on a trusted host. Protect every origin through completion. Lasting dependencies need origin retention or a verified copy. Revocation blocks future access. An authorized offline export can survive revocation.

| Command | Owner behavior and acceptance |
| --- | --- |
| `sql` | Extend the [local binding](runtime.md#historical-reads) to multiple KEEP maps, historical and fetched slices, system views and offload. Verify early disconnect and zero scans on denial. |
| `branch` | `Project::refs → References::refs` lists authorized `RefEntry` heads only. Write permission and expected head/epoch gate `edit_ref(Delete)` on unprotected branches. Preserve other refs, shared objects and Git. Deleting a Git branch also preserves data. |
| `reset` | Require an available earlier ancestor. Check head, ancestry and availability again under the same fence as `edit_ref(Reset)`. Reject forward or unrelated moves and eviction. Leave abandoned commits for GC and Git files untouched. |
| `log` | Freeze the head once. Traverse parents to the requested bound or root in bounded indexed batches. Return commit ID, SHA, message, targets, status, keeps and statistics after eviction too. No payload reads. |
| `diff` | Authorize both sides. Use the proposed `compare_revisions` and `changed_chunks` for code and manifest differences including effective masks and overlays. Descend only unequal subtrees and count tree depth, output size and requested row comparisons. Stream zero-copy cross-version SQL row and metric differences. Test identical versions, renames, deleted graphs, one changed chunk and independence from the working tree. |
| `pin` | Resolve the remote owner first. Accept `<file>.tlane:<var>`, `<remote:proj>:<file>.tlane:<var>` and `<target>.<col>`. Use the proposed `pin_objects(commit, target, column?)`. Pin a commit's closure or a table/column's scoped artifacts and transitive blob IDs by metadata. Preserve canonical path, kind, column, lineage and snapshot. Extend `PinEntry` for unambiguous scope. Fence additions by live version. Require write access and unique resolution for removal by path or ID. Protect passthrough blobs and shared packs while any required range is live. Acquire matching origin-side retention or make a durable copy for remote pins. Test a rename followed by GC without exposing sibling columns. |
| `gc` | Authorize policy reads or edits separately. For collection require Collect. Resolve drops at the owner and follow [reclamation](runtime.md#reclamation). Test dry-run isolation, surgical drops, stale epochs, concurrent pins, tombstone failure, re-upload and a reader appearing after inventory with no epoch change. |
| `fetch` | Authorize remote read and local tracking update separately. Match `export_metadata` to `GitTransfer::fetch`. Persist commit, origin IDs and a read-only pointer scoped by remote, project and branch. Keep temporary URLs and credentials out. Expect about 16 KiB of fixture metadata plus Git and zero data bytes. Later lazy range reads never write upstream. |
| `pull` | Authorize both ends. Use the proposed `plan_pull` to find missing objects at the selected destination, verify scoped ranges, deduplicate chunks and blobs, and sync source, Git refs, locks and dependency snapshots for offline use. A slice is a distinct SQL input commit. `SyncStore::pull` exposes it only after durable closure. `Transfers::pull` still needs a pull planner. Test offline full and sliced reads, then repeat for byte reuse. |
| `push` | Check local overrides and locks. Export the authorized immutable manifest and Git provenance. Verify destination rights and promoted tip independently. Synchronize Git by fast-forward and preserve separate run refs. Reject unresolved overrides on every push. |

Push proceeds through `PlanPush`, [direct transfer](runtime.md#uploads) and `CommitPush`. The destination resolves its head and generation, registers pending protection and computes the missing set. Bind the expiring grant to principal, store, head generation, manifest root, missing-set root and eviction epoch. Supply missing IDs in bounded pages. Extend `Transfer` with these facts. Copy reachable origins server-side or upload locally materialized data. Fail on unreachable dependencies. Revalidate grant, provenance, completeness and head. Rewrite origin and blob locations for durable self-containment, preserve provenance and publish conditionally with the retirement of pending protection. Test replay, wrong store, expiry, partial transfer, dirty promotion, stale destination and third-server origins. No laptop needs bucket credentials.

### SDK

The [Python SDK](../py/tensorlane/__init__.py) wraps CLI subprocesses. With this binary, use `open`, `plan`, `iter_sql` for streaming NDJSON and `sql` for a materialized result. The SDK exports one exception type. The local SDK uses an internal upload command for [append, upsert and deletion](runtime.md#chunks-and-edits) on a declared editable table. A derived table or alias cannot receive edits. Local `run`, `status`, `wait` and `cancel` use the same commands as the CLI. The timeout and cancellation case passed on the [local binary](verification.md#local-run-probes). The edit wrapper spools stdin with a 1 MiB memory threshold. See [SDK verification](requirements.md#python-worker).

For a Python declaration such as `actor a = Counter(base=3)` in `flow.tlane`, use the qualified name or an unambiguous short name. The [example worker](../py/tests/scenarios/actor_rpc.py) implements `add`.

```python
import tensorlane as tl

with tl.open(repo).actor("flow.tlane:a") as counter:
    first = counter.add(x=1)
    second = counter.add(x=2)
    assert second.result(timeout=10) == 6
    assert first.result(timeout=10) == 4
```

Public synchronous and async instance methods return futures. A timeout leaves the call active. The SDK preserves selected built-in exception types and reports other worker exceptions as `RuntimeError`. Arguments accept finite JSON values, lists and dictionaries with string keys. Dataclass replies become dictionaries. Shared mutable objects and lossy conversions are rejected. Private names, state hooks, static methods, class methods and generator methods are unavailable. Exit the context or use `stop()` to release the service. See [recovery and queue limits](runtime.md#actors-and-loops).

## Services

### Local host

The client connects to `host.sock` or starts the same executable in a private detached role. For long Linux paths, [both endpoints](../crates/tl-net/src/local.rs) address the same socket through an open store directory under `/proc/self/fd`. [Local startup](../crates/tl-server/src/local.rs) acquires `host.lock` before replacing a stale socket. Competing openers connect to the winner. The host opens the [local store](storage.md#local-implementation), recovers interrupted work and pending uploads and drains retired generations before admitting clients. It verifies the Unix peer UID and serves plan, run, observation, cancellation, log, SDK edits, actor startup, SQL and health through [one session](architecture.md#assembly). It exits after 60 idle seconds without clients, active queries or active runs.

The embedded node handles a subset of stored and streaming graphs. Bind feedback before heartbeat. Admitted jobs, uploads and publication must survive client disconnect. A host crash fails interrupted local jobs. Test detach and recovery with real execution.

### Server and node

The remainder of this guide specifies future service and deployment behavior.

`tl server` opens the private control directory, bare Git repositories, TLS identity, encrypted state, org policy, worker pools and multi-bucket S3/R2/GCS registry. A durable team store uses synchronously replicated PostgreSQL near the owner and replicated Git. Use the proposed `open_provider` to bind capabilities, initialize provider and region metadata, acquire a fenced owner term and run `Recovery::recover` before admitting work or GC. Restore journal positions, lease generations, pending transfers, skipped units and eviction state. Reattach surviving nodes or record interrupted jobs under failed refs. Serve Git, client operations, UI, grants, node sessions and relay. Stop admission on shutdown. Test overlapping project names, cross-project denial and crashes during upload with and without a surviving node. Prevent duplicate publication.

`tl node` takes the endpoint and CA SPKI pin from a compact token where available. Verify the endpoint and optional encrypted bootstrap. Check Join, project, host and allowed environment before binding worker identity. Use a token file or stdin, keeping bytes out of argv and logs. Send capacity, labels, region, ABI, peer address, build capability, free CPU/GPU/RAM/disk, warm operations and NVMe chunks. Give explicit pools priority, allocate remaining capacity by profile and preserve affinity only at valid placements. An optional external autoscaler may watch pending demand. No SSH or provisioning. Handle heartbeats, completion and cancellation concurrently.

Authorize local scaling by worker profile. Node-wide drain stops new admissions and waits for active calls before exit. Test bad pins, disallowed nodes, scaling, live drain and stale completions after disconnect. See [assignment handling](runtime.md#workers-and-delivery).

### Backup and restore

Follow the [recovery procedure](storage.md#recovery-and-migration) for an installation loss. Restore the verified catalog watermark with matching Git, policy, encrypted control state and protected payload generations. Report the recoverable point. A bucket listing cannot reconstruct branch heads, permissions or in-flight work. `fetch` transfers metadata and `pull` materializes a selection. Neither operation creates an installation backup.

### Administration

- **doctor** checks lock or login, endpoint trust, keyring and disk locally. Query authorized health for the catalog, replication and owner term, last verified backup, protected Git revisions, scoped payload access, configuration, decryption, cgroups, headroom, stale commits and orphan caches. Report actionable text or JSON without credentials. Thresholds remain open. Break each dependency independently to test redaction and read-only behavior.
- **secret** reads stdin without echo. Store encrypted secrets in the OS keyring or `~/.config/tl/secrets.enc` locally and KEK-wrapped control state remotely. Require management rights for writes. List names only. Limit decryption to preflight, health and runtime injection. Unlock locally before authenticated socket delivery. Test rotation and removal. Never persist plaintext or expose it in logs, hashes, events, manifests or argv.
- **auth** verifies trust before sending credentials. Scope sessions by alias. Authorize org-scoped client, node and owner credentials. Restrict sharing to read-only grants on a specific table for an org or public audience. Test two aliases, role mismatch, sibling isolation and revocation. `AuthCommand::Login` needs bootstrap and CA options. Logout and `create_token` need alias selection. `AuthCommand::Share` needs a table selector. Return credentials only to the requesting principal.

### Workbench

The proposed `serve_ui(listen, project, branch)` returns the URL. The local host serves bundled assets and highlighting queries. The launcher prints a URL and holds a session. Hosted servers provide the same assets. Returning the hosted URL directly is proposed. [The browser](../ui/app.js) reads `/mode.json` and clears a local fragment token or collects a hosted project and bearer token. Authorize local `/api/` and hosted `/v1/{project}/ui/` requests. Bind branch and optional historical commit on every operation.

| Browser request | Owner input → response |
| --- | --- |
| POST `state` | Version → source, rekeyed graph, tables, history, workers and current progress. Include `kind` and compute `shape`. Supply `keep` only for an eligible selector. Reuse live owner state for refresh. |
| POST `rows` and `trace` | Target, position, filters or row ID → bounded grid page or authorized trace of parent, port, key, actual executable and reuse origin |
| POST `sql` and `diff` | Query or second commit → [authorized results](#history-and-transfers) or version differences |
| GET `media/{ticket}` | Scoped ticket and Range → validated bytes, HTTP 206 and Content-Range |
| POST `gc` | Dry-run request → retention preview |
| POST `run` | Active head, target and Keep or Slice action → [run ID](#planning-and-runs). Recheck the head, permissions and [KEEP eligibility](runtime.md#cache-programs) before capturing a unique revision. |

The [browser suite](../ui/tests/browser.js) uses 128 rows on loopback. Test both hosts with bounded history and SQL previews. Preserve 64-bit counts losslessly across JSON and JavaScript. Bind paged cursors and media tickets to the reader, projection and immutable version. Enforce the 100K-row sort guard at the server. Recheck permissions on continuation. Reject direct historical POST run requests at the owner. Measure storage traffic as viewers join.

## Private development server

Target deployment in milestone 7. Keep server state and the config outside the pipeline repository. This loopback `server.toml` selects SQLite and local durability.

```toml
root = "./tl-state"
listen = "127.0.0.1:7750"

[project.audio]
org = "default"
durability = "local"

[worker.preview]
labels = ["cpu"]
```

For **hosted testing with R2**, register R2 as the project's payload provider in the server registry and keep `durability = "local"` explicit. Place `root` on a persistent volume for SQLite, Git and server state. A replacement coordinator can reuse that volume after the previous owner is fenced. See [recovery and migration](storage.md#recovery-and-migration) for volume loss and the later move to PostgreSQL.

Run `tl server --config server.toml` in the directory containing the config. On first startup, the server writes a private owner credential to `tl-state/bootstrap.token` unless you supplied `token_file`. In another terminal, log in and join a worker from that same directory.

```sh
tl auth --name cluster login http://127.0.0.1:7750 --token-file tl-state/bootstrap.token
tl auth --name cluster token create --role node | tl node --join-token-file -
```

From a pipeline Git root, check the cluster and start a run on a development branch.

```sh
tl doctor --store cluster:audio
tl run pipeline.tlane --store cluster:audio --branch exp/preview
tl status --store cluster:audio --branch exp/preview --workers
```

Use `tl node --scale ops=2` to change capacity and `tl node --drain` to finish active work before stopping the local node. Pool selectors support `host`, `hosts`, `node`, `nodes`, `labels`, `region`, and minimum `cpu`, `gpu`, `ram_bytes`, and `disk_bytes`. Set `TL_NODE_LABELS` to comma-separated labels and `TL_REGION` to the worker region.

For network deployment, configure `tls_cert`, `tls_key`, `ca`, and a reachable HTTPS `public_url`. Use `tl auth login <url> --ca <certificate>` for private trust roots. Set `TL_PEER_ADDR` to the local IP workers can reach on each node. A server with `relay_listen` set to a reachable IP and port can also pair outbound TLS connections when a direct connection fails. Only run code from trusted project members on a node. Worker subprocesses execute the project's native code with the node user's filesystem permissions.

### Full installation

These installation requirements apply to the future worker and UI deployment. For the current binary use the [walkthrough](#walkthrough).

Use the pinned Rust toolchain, Git, Python 3.13, uv, Node.js and npm on Linux. Build the [Rust record SDK](crates/README.md#rust-operator-records) with `cargo build --locked -p rs-worker`. Direct compilation of generated Rust leaves uses `--extern rs_worker=target/debug/librs_worker.rlib -L dependency=target/debug/deps` from the workspace root. The [standalone path](#standalone-rust-workers) uses the same SDK.

The worker deployment target uses the SDK from the Cargo build directory. Keep `target/debug/deps` with `target/debug/tl`. A separate installation must support `TL_RS_WORKER_RLIB` pointing to the matching worker library with its dependencies. Cargo-based operators also need the matching `rs-worker` source tree at the path recorded at build time.

Build with `cargo build --locked -p tl` and put `target/debug` on `PATH`. After the local run, start `tl ui --port 0`.

Open the printed URL in a browser. The Workbench uses the active data branch. Select a commit in History to view that run's source and results. Return to the branch head before starting a Keep or Slice action. Keep needs a compatible compute call and a matching cache selector. SQL, loops and reductions are ineligible. The default local bind address is `127.0.0.1:7749`. A non-loopback listener requires `TL_TLS_CERT` and `TL_TLS_KEY`. Treat the URL printed by such a listener as a secret. The hosted Workbench uses the server URL, a project name and a server credential.

For workers with access to Linux FUSE, set `TL_FUSE=1` before starting the local host or joining a worker. When a mount is available, Python path conversion and Rust `Blob::mounted_path()` expose a private read-only file named by content hash. Other hosts use the Python path wrapper and Rust range reads. The worker cache uses 256 KiB blocks. Set `disk_cache = "off"` or `disk_cache = "pin"` in an operation's `tune` statement to bypass caching or protect admitted data from normal LRU eviction.
