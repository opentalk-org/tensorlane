# Tensorlane requirements and verification

Each checkbox is an acceptance criterion for the [Tensorlane constraints](../AGENTS.md), [architecture](architecture.md) and [storage design](storage.md). An unchecked box can have partial coverage. The tables separate component evidence from outstanding work. The [verification index](verification.md) relates current tests to the original source lines. The [command guide](cli.md#commands) lists eleven commands with local implementations and fifteen further targets. The [local probes](verification.md#local-run-probes) record remaining gaps in execution, observation and storage budgets.

[Language and projects](#language-and-projects) · [Repository boundary](#repository-boundary) · [Compute shapes](#compute-shapes) · [SQL](#sql) · [Identity and planning](#identity-and-planning) · [Commits and branches](#commits-and-branches) · [Storage and reclamation](#storage-and-reclamation) · [Execution and security](#execution-and-security) · [Observability and Workbench](#observability-and-workbench) · [Architecture and testing](#architecture-and-testing) · [Performance](#performance) · [50B rows](#scale-verification) · [Milestones](#milestones) · [Verification](#verification)

## Language and projects

- [x] [Initialize a project](cli.md#initialize-a-project) safely in an empty directory or existing checkout. Preserve user files, Git history and the index. Repeated and interrupted initialization leave a selectable `pipeline.tlane:samples`. See the [binary tests](../crates/tl/tests/init.rs).
- [ ] Accept the declarative [grammar](grammar.ebnf). Reserve `@key`, `@order`, `@batch` and `@ranks` for invocation options. Forward unprefixed keyword arguments to the function. Reject imperative control flow and side effects between nodes.
- [ ] Enforce [shallow storage types](language.md#types-and-generated-records). Separate delivery wrappers from stored cells. Reject recursive types, nested stored lists, arbitrary mappings, `Any` and ambiguous union inputs.
- [ ] Use `external` for named or inline editable roots, `let` or `temp let` for results and postfix `extend` on any [table expression](language.md#tables-and-computed-columns). Expand graph macros statically. Keep derived names in the source map and out of artifact identities.
- [ ] Define each binding once. An extension preserves the original rows and columns. Require fresh column names and one result per input row. Accept singleton tables and reject ambiguous multi-port results.
- [ ] Column references are explicitly qualified (`table.col`). A bare table argument selects a record projection or the sole `value` cell of a scalar table.
- [ ] Acyclic column-level dependencies across table definitions are allowed (`docs.text -> vocab -> docs.tokens`); cyclic dependencies outside encapsulated `loop` blocks are static errors.
- [ ] First-class configured ops (`op m = Model(k = v)`) bind constructor args separately from per-row call args; first-class actors (`actor a = Scorer(k = v)`) declare long-lived stateful RPC services kept separate from table-producing `OpNode`s.
- [ ] Bind [tuple results by position and union alternatives by record type](language.md#choose-the-output). Route every output of one invocation to its own stable port. Preserve alignment for sequences of tuples and independent lengths for tuples of lists.
- [ ] Use SQL for row joins, predicates and relational aggregates. Invocation `cogroup by` accepts only complete `==` chains. Reject a single `=` in any such chain. SQL keeps its own equality syntax.
- [ ] Store ordinary bindings by default. Stream `temp` through bounded buffers with zero payload uploads and reject SQL access. Only `store = "auto"` permits [dropping an intermediate](runtime.md#cache-and-cost). Require a replayable, non-target, single-consumer 1→1 result with no SQL, `latest` or other durability demand. Require more than 1 MiB per row at batch size one, break-even below one day and negative retention gain. Store on missing estimates or zero denominator. Persist the stage decision before discarding bytes and preserve it across retries. Test two eligible 2 MiB rows with six-hour break-even and opposite retention gains, including restart. Exercise live delivery for stored and temporary outputs.
- [ ] Keep the [three configuration layers](cli.md#configuration) separate. Pipeline constants and hyperparameters belong in `.tlane`. Only secret values are injected at runtime.
  1. Track portable project settings in `tl.toml`. No `[vars]`, implicit entry file, `[project].name` or per-operation tuning tables.
  2. Keep credentials, machine defaults and `tl.local.toml` overrides out of Git. Track portable project defaults in `tl.toml`. Reject dependency overrides for protected remote submissions.
  3. Keep store identity, format, durability, pricing and retention with the store. The server registry owns provider credentials and worker pools.
- [ ] Apply [configuration precedence](cli.md#configuration) consistently for CLI flags, environment (`TL_STORE`, `TL_BRANCH`, `TL_SERVER`, `TL_AUTH_TOKEN`), project and machine settings, and defaults.
- [ ] Lockfiles (`tl.lock`, `uv.lock` + PEP 723 `# /// script` headers, `Cargo.lock`) pin resolved external Git SHAs and Python/Rust package versions; `tl check` and `tl plan` resolve the source pins offline. Only explicit `tl check --update-lock` updates locks. Plan preparation still consults the owner for the selected data versions.
- [ ] Use [file-scoped `tune` rules](language.md#graph-macros-feedback-and-tuning) for execution settings. Resolve precedence per field and reject invalid, unknown, conflicting or incompatible rules. A `batch` rule replaces the inline size while preserving the [batch mode](language.md#batch-independent-rows). Hash the effective window size, grouping, rank assignment, ordering, delivery, emitted keys and loop bounds. Exclude physical hints from semantic hashes. `concurrency` overlaps calls in one worker and `replicas` adds independent capacity.
- [ ] Target paths, SDK access, and `@dep` imports address tables strictly by repo + `.tlane` path + variable name (`<file>.tlane:<var>` locally, or `<repo>:<file>.tlane:<var>` / `import "@dep/file.tlane" as alias` across repos) with zero `pub` keyword or global variable namespace.

| Component evidence | Remaining work |
| --- | --- |
| [Grammar](../crates/tl-lang/tests/grammar.rs), [annotations](../crates/tl-lang/tests/annotations.rs) and [macros](../crates/tl-lang/tests/functions.rs) check token classes, diagnostic locations, table types, caller scope and 500-step reference chains. [Macro tests](../crates/tl-lang/tests/macro_depth.rs) cover 161 functions, with separate cases for finite expansion and recursion. Column tests cover 256-column chains within and across tables. | Exercise the full matrix in both workers. |
| [Spread tests](../crates/tl-lang/tests/spread.rs) check duplicate writers and projected columns, glob expansion, historical names and nullable numeric widening in either order. [Projection tests](../py/tests/scenarios/pick.py) exercise standalone `pick` and `omit`, chained extensions, edits, historical visibility, duplicate occurrences and repeated writers through the local CLI. [Optional spread picks](../py/tests/scenarios/optional_pick.py) check missing values, SQL, diagnostics and cache reuse after reordering and restarting the host. | Verify materialized values and order in both deployments. |
| [Actor lowering](../crates/tl-lang/tests/identity.rs) distinguishes equal constructors and repeated calls, including a macro invoked inside a loop. | Verify actual state, ordering and recovery during execution. |
| [Syntax](../crates/tl-lang/src/tests/syntax.rs) and [compiler](../crates/tl-lang/tests/compiler.rs) cover named and inline roots, postfix extensions, collisions, contextual clauses, required `==` and the separation between `@` options and function arguments. | [Local edits](../crates/tl-store/tests/edits.rs) are available through the store library. CLI editing remains open. |
| [Compiler](../crates/tl-lang/tests/compiler.rs) and [queries](../crates/tl-lang/src/tests/query.rs) cover row alignment, qualification, projection and acyclic column references. | Exercise persisted masks through the execution driver. |
| [Paired Python and Rust signatures](../crates/tl-lang/tests/matrix.rs) and [input cases](../crates/tl-lang/tests/matrix/inputs.rs) check scopes, grouping, tuple and union ports, list cells, vector parent association and side inputs. | Execute the cases on real workers and verify values, membership, delivery order and recovery. |
| [Signatures](../crates/tl-lang/tests/invocations.rs), [latest inputs](../crates/tl-lang/tests/latest.rs), [SQL checks](../crates/tl-lang/src/tests/query.rs) and [orders example](../crates/tl/tests/check.rs) and [guide fragments](../crates/tl/tests/guide.rs) cover configured calls, actors, ports, unions, temporary fields, SQL isolation and the orders cogroup. The [interpolation probe](verification.md#frontend-evidence) exercised 81 checks and formatter outcomes. | Actor sessions and ephemeral transport remain runtime work. |
| [Configuration](../crates/tl-lang/tests/config.rs), [source reuse](../crates/tl-lang/src/tests/sources.rs), [lock updates](../crates/tl/tests/locks.rs) and [preview](../crates/tl/tests/host/plan.rs) cover manifests, pins, overrides and local selection. | Verify hosted settings, credentials and registry policy. |
| [Tuning](../crates/tl-lang/tests/tune.rs), [target selection](../crates/tl-plan/src/tests/targets.rs) and [auto storage tests](../crates/tl-plan/tests/roots.rs) cover overrides, conflicts, target kinds, bound outputs and required retention. | The owner still needs cost estimation and durable stage decisions. Hosted endpoints and the complete SDK remain open. |

## Repository boundary

- [ ] Keep `tl.toml`, `tl.lock`, `uv.lock`, `Cargo.lock` and every transitive Tensorlane, Python and Rust source under one Git root. Check `#[path]`, `include!`, `build.rs` and Cargo path dependencies. Resolve `@dep` inside its own pinned Git tree. Compile every visible `.tlane` file into one `DesiredGraph`, including independent pipelines, for check, LSP, UI, SQL, plan, run, pin and diff.
- [ ] Every symbol used in a `.tlane` file is declared or explicitly imported in that file (`from "ops/a.py" import f, g as h`, `from "ops/dsp/src/lib.rs" import resample`, `import "models/*.tlane" as models`); `import` exposes a module's top-level definitions directly by file path (`import "models/*.tlane" as models`, `import "@dep/pipeline.tlane" as alias`), and no implicit global flattening occurs across files.
- [ ] All `.tlane`, local `.py`, and local Rust import paths must resolve to **non-gitignored** files inside the Git repository root: `.tlane` virtual paths anchored at repo root (`"ops/embed.py"`, `"ops/dsp/src/lib.rs"`), locked external Git dependency aliases (`"@utils/nlp.py"` / `"@dep/pipeline.tlane"`), relative/package Python imports whose target stays inside the repo root, or locked third-party packages (`uv.lock` / PEP 723 / `Cargo.lock` / `pkg "lib.mod"`).
- [ ] Reject any path, symlink escaping root, relative `..` escape outside repo root, gitignored `.py`/`.rs` import, dynamic/config path escape (`sys.path`, `importlib`, `pyproject.toml`/`uv.lock` `file://`/`path = "../..."`, `Cargo.toml` `path = "../..."`, Rust `#[path]`/`include!`/`include_str!`/`include_bytes!`), or out-of-repo `.py`/`.tlane` reference (`[deps.override]` in local mode enforces containment inside its overridden repo root), and never store raw host filesystem paths (`/home/...`) inside commits (local external `parquet`/`jsonl` paths outside repo root store only content hashes + anonymized URIs in commit metadata).
- [ ] Constants (`let lr = 3e-4`), secrets (`let k = secret("NAME")`), cross-repo datasets (`import "@dep/pipeline.tlane" as d`), and external files (`parquet(url)` / `jsonl(path)`) live directly in `.tlane` with zero `[vars]` or config variable indirection (secret values inject at runtime via `tl secret` without entering `op_hash`).
- [ ] `.tlane` `type` declarations are the single schema source of truth: `tl check --codegen` generates matching typed Python dataclasses and Rust `#[derive(Record)]` structs (scoped to types declared in imported `.tlane` modules / used by that Rust crate), and `tl check` rejects stale generated files (including post-`git merge` drift), merge-conflict markers, unannotated ops, `*args`/`**kwargs` wildcards, recursive types, nested `list[list[...]]` in stored cell schemas, `T??`, `dict`, `dict[...]`, `Any`, `total=False`, or macro/unresolved Rust types.
- [ ] Static validation rejects undefined symbols, type mismatches, SQL syntax/DDL/DML errors, `temp` references in SQL, cycles outside `loop` and incompatible [invocation signatures](language.md#pick-the-scope). Reject unrelated bare rows, multi-domain `group`, single-domain `cogroup`, scalar driving parameters in grouped calls, partial or repeated domains in `cogroup by`, missing or incompatible keys, unsupported batching, multi-domain windows or ranks, and combining `@ranks` with grouping keys or windows. A mask may project its ancestor’s columns.
- [ ] Check the full visible snapshot and transitive local imports over `&dyn Vfs` without invoking Python or `rustc`. Use [one checked compiler entry point](language.md#compilation) and the same schema-only SQL validator for offline tools and the project. Reject invalid SQL, `temp` references inside SQL and `latest` over temporary tables or projected temporary fields, validate the output schema of every view and use the same checked types for editor hints and planning.
- [ ] Verify [unique Git capture](cli.md#planning-and-runs) for clean, dirty and unborn HEAD. Use `base_git_sha = null` without a parent. Workers, coordinator and server/UI read the same `GitVfs` from `Repository::at_commit` with the recorded Git SHA and `tl.lock` pins. Allow local VFS for dependency overrides. Prohibit custom `tree_blob` archives.

| Component evidence | Remaining work |
| --- | --- |
| [Compilation after edits](../crates/tl-lang/src/tests/sources/project.rs) compares graphs and changed tables against clean builds. The [verification index](verification.md) records the release fixture and work counts. | Repeated use of the same frontend revalidates the bytes and can reuse syntax. Measure the complete repository and planning path separately. |
| [Rust source checks](../crates/tl-lang/tests/rust_dependencies.rs) exercise inherited dependencies, local patches and profiles. [Include tests](../crates/tl-lang/src/tests/leaf/includes.rs) cover aliases, glob re-exports, path escapes and changes to literal bytes in files also read as source or metadata. | The [Cargo probe](verification.md#frontend-evidence) exercised local patch selection, build profiles and custom targets in real builds. Verify dispatch against these inputs on the assigned worker. |
| [Python scope tests](../crates/tl-lang/src/tests/leaf/boundary.rs) cover assignment aliases, shadowed standard types and package exports. [Rust tests](../crates/tl-lang/src/tests/codegen/rust.rs) cover SDK paths, type aliases and re-exports. The [CLI probes](verification.md#frontend-evidence) include both languages. | Verify execution with the same worker environments and module layouts. |
| [File inputs](../crates/tl-lang/src/tests/sources/file_inputs.rs) and [repository probes](verification.md#repository-and-preview-probes) cover mounted files and Python diagnostic locations in the CLI and editor. | Verify actual worker reads and replay from archived dependency stores. |
| [Mounted sources](../crates/tl-lang/src/tests/sources/dependencies.rs), [Git tests](../crates/tl-repo/tests/dependencies.rs) and [launcher selections](../crates/tl/tests/host/origins.rs) exercise nested pins, name collisions, stale locks, overrides and same-value project aliases. | Verify worker assignment, hosted grants and historical origin selection. |
| [Source checks](../crates/tl-lang/src/tests/sources.rs), [leaf analysis](../crates/tl-lang/src/tests/leaf.rs) and [checkout tests](../crates/tl-repo/tests/checkout.rs) cover path containment, import reachability, frozen overrides and missing Git objects. | Extend [local snapshot planning](../crates/tl/tests/host/plan.rs) to hosted compilation and worker assignments. |
| [Generated files](../crates/tl-lang/src/tests/codegen.rs) and [checked compilation](../crates/tl-lang/tests/contracts.rs) cover schema drift, validation and lowering. [Record tests](../crates/rs-worker/tests/records.rs) and [direct leaf calls](verification.md#frontend-evidence) exercise generated Rust values. | [CLI tests](../crates/tl/tests/check.rs) exercise DataFusion schema validation without execution. Cross-check results against the runtime once available. |
| [Run identity](../crates/tl-run/tests/identity.rs) and [source verification](../crates/tl-coord/tests/handoff/provenance.rs) check revision consistency and verification order. [History tests](../crates/tl-repo/tests/history.rs) cover capture, replay, backup protection and checked release. [Transfer tests](../crates/tl-repo/tests/transfers.rs) use local bare Git remotes. | Verify the [Git integration](#git-integration) through the project service, catalog owner and recovery path. |

### Git integration

- [x] **Local planning.** [Preview](../crates/tl/tests/host/plan.rs) a clean commit or frozen dirty or unborn Git tree. Reopen the proposed revision at the owner and verify dependency pins. Create no run commit, run ref or lease.
- [ ] **Hosted planning.** Transfer missing objects through the project Git endpoint. Verify the proposed revision and pins on the host. Compare local and hosted plans after editing the checkout.
- [ ] **Hosted runs.** Authorize Git access per project in `tl-server`. Wait for `GitTransfer::push_run` to acknowledge the immutable run ref before submission. Verify the ref, SHA, locks and [destination policy](cli.md#destination-checks) before compilation. Test cross-project denial, conflicting refs and replay after a lost reply.
- [ ] **Source delivery.** Give each node only its assigned revision and pins. Verify workers, retries, history and the UI read the archived source with the client checkout inaccessible. Keep local overrides out of hosted runs. Exercise the Linux `/proc` file descriptor paths used by [snapshot capture](../crates/tl-repo/src/snapshot.rs) and [atomic writes](../crates/tl-repo/src/output.rs) in the deployment environment.
- [ ] **Retention.** Have the store owner persist pending Git releases and [recheck liveness](runtime.md#reclamation) under its fence before calling `RunHistory::release` with the expected SHA. Test new pins, active runs, retained history, backup watermarks and restart during cleanup.
- [ ] **Durability and recovery.** Require replicated Git durability before publishing a durable data commit. Bind `protect`, `verify_protection` and `unprotect` to the [catalog backup watermark](storage.md#recovery-and-migration). Verify recovery after owner loss and reject restores missing any required Git revision or dependency.

## Compute shapes

- [ ] Preserve [logical call identity](language.md#pick-the-scope), dependency tracking and per-row cache behavior under physical batching. Support at least 1,024 rows per batch and check [result alignment and parent indices](language.md#batch-independent-rows).
- [ ] Apply the [logical output rules](language.md#choose-the-output) and reject missing, null or duplicate emitted identities within one invocation. Keep deterministic `_pos`, bounded output chunks and schema-checked partial tails. Recover a committed prefix exactly once and mask a deleted parent’s child range in O(1) after index lookup.
- [ ] Implement [grouping and cogrouping](language.md#grouping-and-cogrouping) over source domains, including missing groups and projected arguments. Expose each leftmost grouping column on every output and reject name collisions. Apply [windows and deterministic ranks](language.md#windows-and-ranks) before delivery. Treat `H(prev_state, input_digest, canonical_op_hash)` as a checkpoint candidate. Require [exact restoration](runtime.md#checkpoints-and-replay) and declared append safety before extending prior state.
- [ ] Invoke once when there are no drivers. `group all` and `cogroup all` each run once even if every input table is empty. Honor [shared inputs](language.md#delivery-and-shared-inputs) and independent collection delivery. Never implicitly zip or cross-join domains. Include projected dependencies, grouping columns and consumed versions in cache identities.
- [ ] Stateful actors keep state across recorded RPC calls (`Future`) with bounded unanswered queues (64 calls / 64 MiB retained-arg budget), replayable call logs, exception propagation on `Future.result()`, and `TimeoutError` on `Future.result(timeout)` without cancelling the call; actor calls are uncached by default (planner re-runs via `NonDeterministicActor`, hoisting `Loop`-inner actors cleanly and booting actors only for non-cached stages) unless declared `deterministic actor` in `.tlane`.
- [ ] Encapsulated feedback loops (`OpKind::Loop { body, stop_cond, max_iters, bindings }`) use seeded previous-iteration snapshots, keep the outer graph a strict DAG, persist iteration checkpoints (`keep_checkpoints` controls retention of intermediate iterations while final outputs stay protected), expose iteration outputs cleanly, resume after interruption, and terminate on `stop_cond` or `.tlane` `max_iters`.
- [ ] Runs consume finite snapshots. `@order="input"` preserves input order by default. `@order="ready"` consumes completion order and records it for reproducible replay. Iterators can consume verified prefixes or explicitly admitted provisional data while producers run. Lists wait for their scope to close. All incremental edges, including `temp`, require bounded buffers, backpressure, checkpointing and recovery.
- [ ] Keep `Once`, `Source`, `Map1To1`, `Expand1ToN`, `Reduce` and `ManyToMany` independent of Python or Rust workers. Compose with `Sql` and `Union`. Render virtual `_source` from `ChunkAlias` writer lineage as `file.tlane:var` or hex. Keep display names out of managed files. Delegate SQL evaluation to DataFusion.
- [ ] Test [scope assignment](storage.md#invocation-scopes) across chunks and worker counts. Gather filtered positions 0 and 2, preserve repeated spread occurrences and keep identical independent tables separate. Exercise a missing middle cogroup domain, A→B key movement, empty ranks, a reopened short window, changed ready order and different sampled versions in a vector.
- [ ] Enforce [all-port completion](storage.md#output-completion) across frames and retries. Check an empty success against an interrupted prefix, interleaved parents, a lost tuple leg, a duplicate key after restart, `A,B,A` versus `A,A,B` across drains, and an A→B union refresh followed by undo through B. Reject incompatible replay. Verify signed zero and non-finite key rules consistently.
- [ ] Restore consumed cursors of 9 and 1 despite equal prefetch, verify every output prefix and rewind before the first changed input. Test equal actor constructors with separate state, late and duplicate replies, invalid stop cardinality, a changed loop stop and final exports. Compare state and results to a clean execution. Require an idempotent sink or reconciliation for uncertain external effects.
- [ ] Resolve the [explicit selection](runtime.md#preparation) after full compilation. Include only stale work within that closure, including unnamed and temporary prerequisites and loop bodies. Merge identical nodes using `Stored > Auto > Ephemeral`. Carry forward unaffected sibling graphs with their inputs, blobs, checkpoints, origins, overlays and KEEP maps. Retire graphs deleted from the source.
- [ ] Persist verified progress incrementally. Failure or cancellation preserves committed chunks and external effects. Only the final catalog transaction can advance the successful branch.
- [ ] No predefined ML training schemas; training loops, metrics, checkpoints, RL rollouts, audio processing, and evaluations compose from the same general primitives.

| Component evidence | Remaining work |
| --- | --- |
| [Call matrix](../crates/tl-lang/tests/invocations.rs), [output binding and singleton inference](../crates/tl-lang/tests/outputs.rs), [planner](../crates/tl-plan/tests/planning.rs) and worker cases below test cardinality, grouping, ranks, side inputs, keys and domain counts. | Cross-dispatch state, replay and prefix recovery need the execution driver. |
| [Historical outputs](../crates/tl-plan/tests/history.rs) cover exported ports and identity. The [loop driver tests](../crates/tl-exec/tests/loop_stop.rs) cover stop cardinality, retries and final snapshot selection. | Scheduling, production loop body execution, durable checkpoints and actor state transitions are outstanding. |
| [Freshly compiled worker cases](../py/tests/worker_graphs.py) and [delivery tests](../py/tests/test_delivery.py) check finite dispatch, independent page requests and replay of supplied orders. [Rust signatures](../crates/tl-lang/src/tests/leaf.rs) are checked statically. Separate [direct calls](verification.md#frontend-evidence) exercised two Rust leaf crates. A [standalone worker](../crates/tl/tests/host/rust.py) ran two functions through the local CLI. | Producer scheduling, durable order recording, full Rust dispatch and recovery remain open. |
| [Planning](../crates/tl-plan/tests/planning.rs) exercises target closure and progress metadata. [Job validation](../crates/tl-job/tests/jobs.rs) checks receipts. [TTS lineage](../pipelines/tts-benchmark/tests/lineage.rs) exercises a real project graph. | Real partial publication, retry and training execution remain open. |

## SQL

- [ ] Use DataFusion SQL. A pipeline view accepts one read-only `SELECT` including CTEs. Interactive queries also allow read-only `EXPLAIN`. Reject writes and DDL on both surfaces.
- [ ] Parameters: support positional (`$1`, `$2`, `?`) and named (`:name`, `$name`) parameters bound as literals; alpha-renamed canonical parsed AST (`$in0`, `$in1`) defines SQL op identity blind to whitespace, formatting, and table/column renames.
- [ ] System column visibility: `SELECT *` and `t.*` hide internal metadata columns; explicit `_id`, `_pos`, `_job`, `_parent`, `_call`, `_cursor`, and `_source` remain selectable.
- [ ] Table references: support `${table}` interpolation inside `.tlane`, plus path-addressed branch/fetched-remote/time-travel SQL queries in `tl sql` & SDK (`"main"."<file>.tlane:<var>" JOIN "exp/v2"."<file>.tlane:<var>"`, `"remote:proj/branch"."<file>.tlane:<var>"`, and `"<file>.tlane:<var>" FOR VERSION AS OF <ref|commit>`); zero global table names.
- [ ] Projections & scalar expressions: arithmetic, comparisons, boolean logic, `CASE WHEN`, `COALESCE`, `CAST`, string/math/date/list/struct functions, and per-row computed expressions.
- [ ] JSON & map extensions: support `json -> key` (JSON text) and `json ->> key` (unquoted text) on string columns, `map_concat(a, b, ...)` (later map wins), and `x IN (SELECT ...)` in expressions outside `WHERE`.
- [ ] Use per-chunk visibility masks for `WHERE` at selectivity ≥5% and compact below 5% when cheaper. Prune by safe Lance or external Parquet statistics and projected dependencies. Check the [whole plan](runtime.md#sql-execution), including overlays, residual predicates, subqueries, system columns, volatile expressions and order. Compare a base maximum of 4 and a delta of 9 under `WHERE x > 8` against a fresh query. Test first and last qualifying matches in a duplicate left join.
- [ ] For supported `INNER JOIN` and `LEFT JOIN` equijoins, broadcast only when the right side fits the byte budget and has at most 16 chunks. Otherwise partition both sides by key and handle right inserts and deletes incrementally. Test one oversized chunk and 17 small chunks. Use bounded full-snapshot evaluation for unsupported predicates, `RIGHT JOIN`, `FULL OUTER JOIN` and `CROSS JOIN`.
- [ ] Aggregations & deduplication: `GROUP BY` + `HAVING` (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `ARRAY_AGG`, `MEDIAN`), `DISTINCT`, and `COUNT(DISTINCT ...)` (2-stage partitioned incremental where associative).
- [ ] Windows & ordering: partitioned `WINDOW (PARTITION BY k ...)` (partitioned execution), unpartitioned `WINDOW ()` (global), `ORDER BY` (lazy read-time without `LIMIT` and with order-insensitive consumers; materialized when `LIMIT` or order-sensitive consumers like streaming/windowing apply), and `LIMIT`/`OFFSET`.
- [ ] Subqueries & CTEs: non-recursive `WITH` CTEs, scalar subqueries, `IN (SELECT ...)`, and `EXISTS (SELECT ...)`.
- [ ] Disallowed inside pipeline views (handled by native primitives): `UNION`/`UNION ALL` (use table spread unions), `UNNEST`/`LATERAL` (use `1->N` generators), and `RECURSIVE` CTEs (use feedback loops).
- [ ] Streaming query execution: clients stream Arrow batches without materializing full tables unless explicitly requested; CLI supports `table`, `csv`, and `ndjson` output formats.
- [ ] 13 read-only SQL system tables expose:
  - `jobs` (id, name, description, status, submitted, started, finished, parent_job, git_sha, base_git_sha, dirty_worktree, run_message, targets, options, pinned, target-pruned DesiredGraph/op snapshots)
  - `refs` (name, kind, commit_id, updated_at)
  - `pins` (id, kind, label, lineage_hash, snapshot_hash, created_at)
  - `ops` (name, hash, code_hash, packages, reaches, init, args, doc, current, keeps)
  - `calls` (id, job, op, op_hash, call_key, worker, attempt, status, rows_in, rows_out, rows_cached, worker_s, wait_s, blob_s, transfer_s, bytes_in, bytes_out, peak_ram_bytes, peak_vram_bytes)
  - `errors` (job, op, call, attempts, error_type, message, traceback, _id, time)
  - `logs` (job, op, worker, process, stream, line, time)
  - `tables`, `edges`, `nodes`, `workers`, `versions`, `projects`

| Component evidence | Remaining work |
| --- | --- |
| [Map tests](../crates/tl-sql/tests/map_concat.rs) check schema-only analysis, exact DataFusion rows, nulls and memory limits. [Blob expression tests](../crates/tl-sql/tests/blob_expressions.rs) compare schema-only results, ordered inputs and interactive SQL with ordinary bytes as a control. [Null cases](../crates/tl-sql/tests/nullable_expr.rs) check tags and nullability across aliases. | The [CLI probes](verification.md#dependency-selection-and-sql) cover formats and nested queries. Verify stored pipeline results. |
| [SQL selection](../crates/tl-sql/tests/selection.rs), [catalog reads](../crates/tl-coord/tests/catalog/bindings.rs) and [launcher queries](../crates/tl/tests/host/read.rs) cover nested CTE scope, selective proof reads, a stale computed table after an edit, a pinned query during an edit, isolated projects, restart and damaged unrelated entries. | Verify remote grants, historical qualifiers, system tables, live overlays and large shuffles. |
| [Sort alias tests](../crates/tl-lang/src/tests/query/ordering.rs) and [DataFusion comparisons](verification.md#repository-and-preview-probes) distinguish projected and source columns with the same spelling. | Verify incremental results with changed sort keys and persisted inputs. |
| [Compiler](../crates/tl-lang/src/tests/query.rs) and [DataFusion](../crates/tl-sql/tests/sql_execution.rs) tests cover pipeline validation, binding, projection, aliases, parameter handling and cancellation. | Verify incremental masks, pruning and memory bounds at scale. |
| [Query reads](../crates/tl-coord/tests/sql_reads.rs) cover joins, windows and empty sources. [Store reads](../crates/tl-coord/tests/sql_store.rs) project one historical column. | Expose historical aliases and scoped remote views in the service. |
| [Host tests](../crates/tl/tests/host.rs) exercise protected published tables, streamed results and backpressure. | Implement the 13 system tables and scheduled pipeline SQL. |

## Identity and planning

- [ ] Verify [lineage and snapshot hashes](runtime.md#identity) for every Input, Sql, Union, Compute and Loop. Keep `let` names out of artifacts. Use named or positional compute slots, SQL `$in0`, `$in1` and ordered union slots. No global mutable name registry.
- [ ] Hash reachable code, worker dependencies, normalized SQL with bound parameters, constructor values and semantic options.
- [ ] Test rename, formatting, unreachable code and Git history invariance. Resolve editable roots by path and name, and project current names over stored ports.
- [ ] Verify [cache checks](storage.md#cache-checks) from selected root down to partial masks. Scale covered rows and artifacts by 100× at fixed bound roots. Require bounded probe and publication bytes and allocations on valid full hits. Repeat after unrelated GC and deletion of all optional indexes. Recheck permissions and retention before accepting a hit.
- [ ] Edit only a label without reading audio. A one-clip change should invalidate one projected row. Equal returned text should allow pure downstream reuse with new provenance. Preserve all semantic keys across repacking. Bind equal reused payloads to their actual parent, group and port.
- [ ] Gate value dedup by [cost and hysteresis](runtime.md#cache-and-cost). Exercise zero to complete duplication, skew, partial GPU batches and losing remote probes. Verify authorized policy overrides, invalid overrides and failure fallback. A forced probe still requires a valid result.
- [ ] Exercise ordered [cache programs](runtime.md#cache-programs) across branches, loop bodies, compatible and incompatible KEEP, wildcard skips, stacked masked refresh, rollback and UNREFRESH without a rewrite. Bound reads to one base and one delta per logical chunk. Refresh a child after KEEP merges two sites and verify only the selected site’s executable runs. Restore original sibling ranges, routes and ordering after repeated resize, empty and variant-changing overrides.
- [ ] Partially completed `1->N` parents are never treated as complete cache hits.
- [ ] Retries: `retries=N` (`N >= 1`; `0` rejected statically) means at most `N` total attempts with capped exponential backoff starting at 100 ms; a call timeout counts as a failed attempt; failed rows are recorded in `errors` and never cached as valid or null outputs.
- [ ] Report `succeeded` only after full selected coverage across required ports, zero unresolved failures and durable branch publication. Accept a verified empty selection. Report `partial` for unresolved row failures with committed siblings, `failed` for fatal errors, all rows failing or a publication conflict, and `cancelled` for cancellation. Only success moves the branch.
- [ ] Compile, probe once between pure planning steps, then execute admitted stages. Read no internal objects during [preparation](runtime.md#preparation). Bind predicates during planning. Evaluate refresh, retry and subquery filters against their pinned views at execution. Refresh external Parquet footers only on version change.
- [ ] Use archived KEEP for [historical reads](runtime.md#historical-reads). Follow [seed resolution](cli.md#planning-and-runs) for planning and execution. Test a new branch, an existing branch and two fetched projects with the same branch name. Compare plan hashes before dispatch. Return `PlanSummary`, keep `ExecutionPlan` private.
- [ ] Report exact upper bounds or dynamic blockers, re-probe newly committed chunks and expose recomputation reasons, time and cost. Leave unknown estimates unset.
- [ ] Persist per-store NVMe TinyLFU/LRU with `disk_cache` auto, pin and off.
- [ ] Use consistent prices for planning, warnings, automatic retention, local residency and GC. Account for latency in time units and retention in monetary units. Verify index lookup and fill decisions independently of storage and transport.

| Component evidence | Remaining work |
| --- | --- |
| [Lineage](../crates/tl-graph/tests/contracts.rs), [leaf](../crates/tl-lang/src/tests/leaf.rs), [key](../crates/tl-plan/src/tests/keys.rs) and [version tests](../crates/tl-plan/tests/versions.rs) cover slot identity, reached code, canonical aliases and changed writers. | Measure reuse across worker placements. |
| [Cache programs](../crates/tl-plan/src/tests/targets.rs) and [plans](../crates/tl-plan/tests/planning.rs) exercise ordered KEEP and refresh rules, historical compatibility, invalid selectors, overlays and partial hits. | Per-value indexes, durable overlay writes and cost thresholds remain open. |
| [Planner cases](../crates/tl-plan/tests/planning.rs) preserve incomplete work and intersect retry filters. [Invalidation tests](../crates/tl-plan/tests/invalidation.rs) cover append propagation, stale selections, read-only snapshots, fan-in, recovery and eviction. [Retry tests](../crates/tl-plan/tests/scale.rs) check changed inputs. [Wait tests](../crates/tl-cli/tests/handoff.rs) check terminal precedence. [Publication conflicts](../crates/tl/tests/handoff.rs) map to failure. | Workers must reconcile emitted prefixes, retry failed rows and publish the correct ref. |
| [Root tests](../crates/tl-plan/tests/roots.rs) cover empty ports and stale responses. [Real certificates](../crates/tl-coord/tests/catalog.rs) exercise edits, group moves and eviction. [Propagation](../crates/tl-plan/tests/propagation.rs) and [assignment tests](../crates/tl-coord/tests/propagation.rs) cover refinement. | Verify partial output coverage and live worker receipts through publication. |
| [Archive tests](../crates/tl-coord/tests/catalog/archive.rs) and [publication checks](../crates/tl-coord/tests/catalog/publication.rs) cover projected columns, replay after producer changes, unavailable inputs and store reopen. | Verify the same operations through worker-driven runs, cross-store grants and retention. |
| [Loop bounds](../crates/tl-plan/tests/loop_domains.rs) and [spread completion](../crates/tl-plan/tests/handoff.rs) check counts, dynamic blockers, repeated writers and overflowing sums. | Verify the generated work against execution, spill and recovery. |
| [Schema binding](../crates/tl-plan/tests/schemas.rs), [pricing](../crates/tl-plan/tests/pricing.rs) and [version tests](../crates/tl-plan/tests/versions.rs) cover stale typed probes, selected roots, missing history, full hits and explicit zero prices. | The [archived selection tests](../crates/tl-coord/tests/catalog/history.rs), original admission hashes and [rendered reports](../crates/tl-coord/tests/catalog/preview.rs) passed. Verify execution against the same snapshot. |
| [History](../crates/tl-plan/tests/history.rs) and [local preview](../crates/tl-coord/tests/catalog/preview.rs) cover seed selection and cache hits. The warm fixture uses two read transactions, one logical probe and zero object requests. | Measure complete runs and remote version checks separately. |
| [Work tests](../crates/tl-work/tests/contracts.rs) cover the break-even calculation. [Tuning](../crates/tl-lang/tests/tune.rs) checks hint validity. | No deployed NVMe policy, automatic placement or economic eviction engine. |

## Commits and branches

- [ ] Every admitted run records its outcome. Successful and salvaged snapshots create immutable commits in a parent-linked DAG bound to the run's unique Git commit (`git_sha`, `base_git_sha`, `dirty_worktree`, `run_message`, `deps_overridden`), `origin_stores`, targets, `keep_map`, `refresh_overlays`, metrics, calls, and errors.
- [ ] [Publish](storage.md#publication) the commit, destination move, protections and terminal outcome in a single catalog transaction after Git and payload durability. A full hit still gets a unique revision. Verify idempotent resolution after lost replies and fresh linked IDs on user retries. Preserve failures and stale publications under failed refs. A filtered retry cannot promote unresolved failures. Retry with original versions, order and samples after editing a failed row and an unrelated sibling. Reject conflicting publication and preserve compatible siblings. Verify a post-compute head conflict returns `failed` and `tl wait` exit 1 even after replay.
- [ ] Fence runs, edits, transfers and ref changes by term, expected head and ref generation, grants and reclamation epoch. Race A→B→A and delete/recreate against a stale writer. Check ancestry, availability and branch protections before reset. Reject evicted reads with `VersionGone`.
- [ ] Protect commits and cached outputs through catalog tags, branch policy (`keep_history`) and scoped pins. Verify remote retention or a durable copy for foreign dependencies.
- [ ] Check [append, upsert and delete](runtime.md#chunks-and-edits) with schema widening, primary keys, indexed deletion masks, sparse deltas and read-only rejection.
- [ ] Branch diff (`diff a..b`) compares pipeline/op code diffs, commit manifest chunk diffs, and zero-copy cross-ref SQL row/metric diffs.

| Component evidence | Remaining work |
| --- | --- |
| [Manifest round trip](../crates/tl-store/tests/contracts.rs), [publication](../crates/tl-store/tests/publication.rs) and [ref operations](../crates/tl-store/src/history/refs.rs) cover local persistence and destination fencing. | Local [branch tests](../crates/tl/tests/host/branches.rs) exercise minimum protections and reset. Verify hosted policy, long histories, pins and tags through public commands. |
| [Sparse edits](../crates/tl-store/tests/edits.rs) preserve history and row identity. [Historical binding](../crates/tl-plan/tests/history.rs) resolves archived names. | Complete cross-version diff and end-to-end editing. |

## Storage and reclamation

- [ ] Use one [authoritative catalog](storage.md#layout) per store. Test SQLite WAL with full synchronization on a persistent volume for local use and hosted testing. Durable hosting requires synchronously replicated PostgreSQL, fenced failover and survival of one owner or catalog node failure. Protect Git to the same durability.
- [ ] Run a hosted SQLite + R2 test with a joined worker. Replace the coordinator using the original volume, verify the same head and a cached run, then test recovery from volume loss with a verified backup. Migrate to PostgreSQL and confirm unchanged history and R2 payload generations with zero payload rewrites.
- [ ] Use standalone Lance for managed values, Arrow maps for large vectors, immutable blobs and state, Parquet for telemetry, interchange and compatible existing files. Benchmark indexed Parquet against Lance for projected reads, sparse takes, streaming scans and updates. Repack with active readers and verify IDs, grants, checksums and generations.
- [ ] Exercise [direct uploads](runtime.md#uploads) across the single PUT threshold, URL renewal, owner restart, cancellation and orphan cleanup. Persist skipped units before discarding buffers. Reserve unique keys, hash while writing and preserve concurrent deduplication winners.
- [ ] Restore a [verified export](storage.md#recovery-and-migration) on a clean host. Include catalog watermark, Git, ACLs, encrypted control state and protected object inventory. Test incomplete copies, recovery of journal and grants, stale owner rejection and independent backup loss scenarios. Report the last recoverable point. Verify recovery fails safely with only a bare bucket.
- [ ] Rehearse a legacy import under a write and GC fence. Verify historical reads and reject old writers after switching authority. Test rollback before and after the first new write.
- [ ] Verify [blob range and materialization budgets](runtime.md#blobs-and-external-data) for metadata, seek, small reads, paths and directory archives.
- [ ] Pass durable 52-byte descriptors through without download, hashing or upload. Retain every transitive `blob_refs` entry across masks and aliases. Test objects over 4 GiB. Keep a newly returned temporary path alive after worker cleanup and promote it once if a durable descendant references it.
- [ ] Inline byte values through 64 KiB. Pack through 4 MiB into immutable packs up to 32 MiB and store larger objects standalone. Test authorized dense pack reads, sparse range reads and revoked sibling access.
- [ ] Optional read-only FUSE mounts serve `<fuse_dir>/<hash>` (including `mmap`) via the same range and block cache. Unprivileged containers without FUSE use the `Path` wrapper.
- [ ] Read external Parquet and JSONL directly with [version checks](runtime.md#blobs-and-external-data). Fail on mid-run drift.
- [ ] Resolve [pins](cli.md#history-and-transfers) by explicit commit or qualified local or remote table or column path. Store canonical `<repo>:<file>.tlane:<var>`, `LineageId`, snapshot hash and scoped blob references. Support `protect_branches`, `protect_tags`, `keep_history`, `keep_branch_tips` and `keep_failed` via `tl gc --config`.
- [ ] Test [single-owner GC](runtime.md#reclamation) in all four modes. Cover active roots, pins, backup watermarks, overflow, grace, external origins, dry runs, selective eviction, generation-specific tombstones, reupload, compaction, Git retention and separate cache TTL/LRU. Race new protections against inventory and restart during deletion.

| Component evidence | Remaining work |
| --- | --- |
| [Filesystem operations](../crates/tl-storage/tests/local.rs), [owner fencing](../crates/tl-store/tests/owner.rs), [publication](../crates/tl-store/tests/publication.rs) and [restart](../crates/tl-store/tests/local_recovery.rs) exercise the local provider and SQLite. | Verify direct remote uploads, replication, backup restore and R2 request budgets. |
| [Metadata pages](../crates/tl-store/src/tests/pages.rs) cover the encoded page limit, corruption, missing leaves, 64-bit ordinals, catalog record limits and restart. [Map coverage](../crates/tl-coord/tests/catalog/coverage.rs) checks the count and row domain against the parent at publication. [Stored proof checks](../crates/tl-store/tests/certificates.rs) exercise damaged scopes, roots, order and unexpected routes after reopening. [Blob cell tests](../crates/tl-store/src/tests/blob_cells.rs) cover list offsets, hint-only edits, conflicting lengths, null padding and the inline limit. [Location tests](../crates/tl-store/src/tests/locations.rs) check batched inserts, rollback and competing writes. [Identity tests](../crates/tl-store/tests/identities.rs) cover different deletion histories with equal surviving IDs, and a mismatched table index after restart. The [allocation test](../crates/tl-store/src/tests/allocation.rs) checks exhaustion before object I/O. [Dense receipt tests](../crates/tl-store/tests/publication/receipts.rs) check zero-row ports, nested descriptor links through SQLite, hidden children and exact contents after reopening. [Protected blob queries](../crates/tl-coord/tests/catalog/inline.rs) check both append orders of inline and descriptor blocks. [Comparison tests](../crates/tl-coord/tests/catalog/inline_comparison.rs) use a 52-byte inline value byte-identical to a descriptor in another column. | Verify worker receipts, prefixes, routes, spills and the same failures across deployments. |
| [Block edits](../crates/tl-coord/tests/catalog/edits.rs) check mixed unchanged values, projected positions, composite key moves and swaps. [Keyed edits](../crates/tl-coord/tests/catalog/ordinal.rs) exercise reverse order, duplicates and deletion across lookup batches. [Blob integrity](../crates/tl-store/tests/blob_integrity.rs) and [revocation](../crates/tl-store/tests/revocation.rs) cover full and partial reads, generation boundaries, buffered delivery and count-only batches. | [Group projections](../crates/tl-coord/tests/catalog/field_groups.rs) and [wide edits](../crates/tl-store/tests/edits.rs) passed focused local checks. Verify the same masks with worker execution, large edits, remote providers and historical recovery. |
| [Lance and blobs](../crates/tl-store/tests/payload.rs), [position pages](../crates/tl-store/tests/positions.rs) and [worker cases](../py/tests/test_worker.py) cover projection, packing, restart and conversion. | Verify FUSE, external scans and end-to-end zero-copy delivery. |
| [Protections](../crates/tl-gc/tests/handoff.rs), [preview](../crates/tl/tests/assembly/maintenance.rs) and [reclamation](../crates/tl-store/tests/maintenance.rs) cover active units, epoch drift and tombstone ordering. | Connect paged inventory, retention and deletion under the owner through the GC command. |

## Execution and security

- [ ] Isolate [workers](runtime.md#workers-and-delivery) over common Arrow IPC. Share uv packages. Build Rust once per ABI on a matching node or in CI.
- [ ] Use [one operation interface](architecture.md#process-boundaries) and layout. Default disk to local durability and hosted cloud to durable. Permit [hosted SQLite with R2](cli.md#private-development-server) under explicit local durability. Reject SQLite for durable hosting and raw bucket URLs as store selectors.
- [ ] Fetch metadata only. Read scoped remote ranges lazily. Require [dependency snapshots](cli.md#dependencies) when selected. Keep local writes on disk. Offline reads need local data and export rights. Test table shares without Git access, partial pack grants, revoked continuation and origin loss during transfer.
- [ ] Enforce [self-containment](cli.md#destination-checks). Keep origins read-only, fail evicted inputs with `VersionGone`, rewrite origins and blob references on push and give a sliced pull its own commit.
- [ ] Host Git alongside the store. Transfer only the immutable run ref on remote submission and retain it while any live commit or pin requires the revision. Reject dirty provenance and overrides on [protected destinations](cli.md#destination-checks), default `main` and `v*`. Deleting a Git branch preserves data. Deleting a data branch preserves Git history.
- [x] Use the same binary for the [local host](cli.md#local-host). Verify locking before socket replacement, crash recovery and 60 idle seconds before shutdown.
- [ ] Require [tl server](cli.md#server-and-node) for remote operation. Cover bare Git, multi-bucket S3/R2/GCS registry, region and egress, workers, ACLs, scoped credentials, KEK-encrypted control recovery, Web UI and optional SQL offload.
- [ ] Coordinator schedules leases from live node heartbeats (`region`, `labels`, ABI tuple, free CPU/GPU/RAM/disk, warm ops, NVMe warm chunks, `peer_addr`): explicit `[worker.*]` assignments always override `profile` hints, implicit profile workers size from remaining capacity after explicit placements, idle workers retain job affinity only on nodes where that job places them, nodes rank by data locality -> warm worker locality -> headroom, and an optional external autoscaler watches pending queue demand.
- [ ] Exercise [peer transfers](runtime.md#transport) for temporary data, concurrently stored data and actor RPCs. Verify reconnect, relay, spool eviction and replay after producer failure with zero temporary PUTs. Gate committed-input consumers and prevent provisional descendants from publishing on late errors. Test isolation of co-located secrets, shared buffers, signed media and peer handles. Reject host-specific paths before remote source transfer and prevent submitted configuration from weakening protected refs.
- [ ] Check every transport tier, including Unix fallback, TLS credit, Arrow C Stream and CUDA IPC.
- [ ] Reuse [authenticated connections](runtime.md#connection-reuse-and-parallelism) across compatible streams without another handshake. Verify independent progress during a stalled dial, a stalled consumer and peer loss. Reject a duplicate socket, changed scope or mismatched layout. Check aggregate [credit](runtime.md#credit-and-window-sizing) under concurrent transfers and account for both directions across pools.
- [ ] Test tight ancestor limits, fractional CPUs, process trees, OOM splitting, preservation of successful siblings and [memory and disk throttles](runtime.md#memory-and-throughput).
- [ ] Queues are bounded and memory budgets are enforced jointly across a lease's node and worker processes.
- [ ] [Stop revoked work](runtime.md#admission-and-completion) and multipart uploads in under two seconds. Preserve other subscribers and reclaim call-specific `TMPDIR` on crash or cancellation.
- [ ] Check [preflight](cli.md#planning-and-runs) and secret decryption before dispatch. Reject missing secrets in under one second.
- [ ] Serialize writes and GC under one owner. Test head drift, shared work, active run recovery, cluster-wide storage switches, pending uploads, eviction fences and the 15 s retry plus 5 s in-flight outage budget.
- [ ] Verify [join tokens](cli.md#server-and-node) via file and stdin, live scaling and drain. Keep credentials out of `/proc/cmdline` and provisioning and upgrades outside the tool.
- [ ] Verify [organization roles, cross-org read-only shares and encrypted secrets](cli.md#administration). Restrict node hosts and environment variables.
- [ ] Error hygiene: user-facing errors name the exact table, column, op, or parameter and never leak internal metadata columns, host paths, or Rust debug types; distinct exported exceptions for schema/definition conflicts, `PlanStale`, `VersionGone`, permission denials, planning errors, not-found, and runtime errors.

| Component evidence | Remaining work |
| --- | --- |
| [Local host](../crates/tl-server/src/local/tests.rs) and [process tests](../crates/tl/tests/host.rs) cover locking, idle shutdown, reconnect and crash recovery. [Worker binding](../crates/tl-node/tests/worker.rs) uses supplied components. | Complete worker isolation, Rust builds and hosted sessions. |
| [Imported snapshots](../crates/tl-plan/tests/planning.rs), [provenance](../crates/tl-server/tests/handoff.rs) and [storage validation](../crates/tl-storage/tests/handoff.rs) check supplied versions, origin and receipts. | Live transfer, credentials, protected publication, hosted Git service. |
| [Assignments](../crates/tl-job/tests/jobs.rs) and [event handling](../crates/tl-coord/tests/handoff.rs) check lease scope and sequence. | Production placement and node sessions. |
| [Channels](../crates/tl-net/tests/channels.rs), [shared memory](../crates/tl-net/tests/memfd.rs), [TLS and relay](../crates/tl-net/tests/network.rs) and [connection pools](../crates/tl-net/tests/pool.rs) cover release, cancellation, authentication, reuse, parallel dials and aggregate limits. | Node integration, live grant revocation, adaptive sizing, deployed relay and recovery under loss. |
| [Scoped reads](../crates/tl-exec/tests/handoff.rs), [coordinator tests](../crates/tl-coord/tests/handoff.rs) and [lease coverage checks](../crates/tl-coord/tests/ranges.rs) cover allowed inputs, terminal events, missing receipts and revoked leases. | Resource enforcement, bounded queues, OOM recovery, shared work and timed cancellation. |
| [Core tests](../crates/tl-core/tests/contracts.rs) check redacted diagnostics. [Provenance tests](../crates/tl-server/tests/handoff.rs) reject dirty or mismatched promotions. | Deployed health checks, security services, recovery, join, scaling, encrypted secrets and end-to-end error hygiene. |

## Observability and Workbench

- [ ] Expose all 26 commands in the [CLI specification](cli.md), preserving selection, output, error and exit semantics. SDK calls and Workbench actions use the same authorized operations. Support `--json` on reads. Submit each logical store operation once. Planning, leasing and publication stay with the owner.
- [ ] Live `status -w` reports known upstream totals separately from prefetched rows (never fabricating unknown live totals), succeeded/cached/pending/failed counts, rolling 5/15-minute throughput, measured ETA, error groups, worker states, upload queue depth/wait, commit rate/latency/last-commit age, effective CPU/throttling/RAM/disk/cache/network traffic, and emits `STALL DETECTED` after `60s` without a commit. Live `status`, `wait` and attached runs use coordinator snapshots and events. Display refreshes and additional subscribers issue zero store requests.
- [ ] `doctor` verifies local `host.lock` or `tl server` auth & scoped payload access, catalog health, owner term, protected Git, replication, backup watermark, secret decryption, TLS, cgroup limits, disk headroom, stale commits, and orphaned caches.
- [ ] Single unified browser workbench (Git commit history rail + `Code|Graph` center toggle + context-aware right Inspector + collapsible SQL drawer + top-bar Storage/GC and Workers popovers) with zero repeating features across tabs.
- [ ] Editor tooling combines Tree-sitter (`editors/tree-sitter-tlane/` with `grammar.js`, `queries/highlights.scm`, and `queries/injections.scm` injecting SQL inside `` sql`...` `` around `${...}` splices) for instant `<1ms` local/browser syntactic highlighting with `tl lsp` (`textDocument/semanticTokens/full` & `delta`, `hover`, diagnostics, `goto-def`, `inlayHints`) over `&dyn Vfs` distinguishing `type`, `table`, `temp` columns, `op`, `actor`, `fn`, `loop`, `tune` keys, imported aliases, and `sqlparser` SQL tokens cleanly across all repo `.tlane` files.
- [ ] Interactive compiler controls in editor & Graph: SQL, `Union`, Python, Rust, and `Loop` `OpNode`s render uniformly with inline cached/stale/failed status, `op_hash` pills, SQL/Python/Rust AST diff hover, column-level lineage edges, and inline `[Keep]` and `[Slice N]` actions. Allow only authorized actions on the active head. Disable Keep on SQL, loops, reductions and other unsupported nodes. The owner revalidates the selector. Historical commits are read-only.
- [ ] Exercise the UI at 10M, 1B and 50B rows using catalog summaries and lazy file statistics, keyset/`_pos` jump (never blind `OFFSET`), streaming first-50-match filter with cancelable scan progress, global sort guard above 100K rows, branch diffing over unequal subtrees, instant `errors`-table jump, lazy HTTP Range audio/video/image players, and single-row provenance trace.

| Component evidence | Remaining work |
| --- | --- |
| The [launcher](../crates/tl/src/main.rs) exposes `init`, `check`, `fmt`, `lsp`, `plan` and `sql`. See [command coverage](cli.md#commands). | Complete the remaining commands, live status and diagnostics. |
| [Editor requests](../crates/tl-lang/tests/editor.rs), [protocol tests](../editors/tests/protocol.py), [LSP tests](../crates/tl-lang/tests/lsp.rs), [stdio and cancellation tests](../crates/tl/tests/lsp.rs), [Tree-sitter checks](../editors/tree-sitter-tlane/verify.py) and [Workbench grammar](../ui/tests/grammar.js) cover tokens, editing, SQL injection ranges and example parsing. | The [editor runs](verification.md#editor-hosts) include a Chromium grammar probe. Highlighting still exceeded 1 ms on some files. Live Workbench actions and large data remain open. |

## Architecture and testing

- [ ] Graph authoring lives exclusively in declarative pipeline files; Python and Rust are strictly leaf operations (plus minimal client SDK: `open`, `append`/`upsert`/`delete`, `plan`, `run`, `sql`, `status`, `wait`, `cancel`).
- [ ] Pipeline files lower directly to the unified content-addressed `OpNode` IR (`Input | Sql | Union | Compute { shape, runtime } | Loop { body }`) with no intermediate mutable-table translation layer.
- [ ] Keep one version history in the catalog. Use the [documented formats](storage.md#files-and-reads). Require benchmark evidence for extra storage tiers or custom containers.
- [ ] Support [50 billion rows per table](#scale-verification). Keep zero per-row state in the coordinator. Bound memory by active graph, concurrency, configured caches and in-flight bytes, including maintenance.
- [ ] Every bug test fails when its fix is reverted; zero `sleep`-based waits (deadline-driven condition polling only) and zero mocked/stubbed production paths; reusable opt-in load benchmarks compare against equivalent plain scripts with hardware-based targets. Apply the [original speed suite and rollback rules](#performance) to performance changes. Every applicable request and latency limit must pass, including writes.
- [ ] Preserve the [optimization firewall](architecture.md#optimization-firewall). No artifact access in the compiler. Use logical `UnitKey` and `ArtifactId` downstream and bounded pages of logical inventory for GC. Keep independent work, status and cancellation responsive during slow I/O. Verify [logical round trips and provider requests](#performance) separately.
- [ ] Enforce the [target production imports](crates/README.md#target-imports). Keep `tl-core` within 1,200 lines with no heavy dependencies. Every crate must build and test independently.
- [ ] Keep `lang`, `plan`, `RetentionPolicy::plan_gc`, `Scheduler::select_node` and `exec` state machines Sans-I/O. Keep `source::Vfs`, `storage::ObjectStore` and `exec::WorkerCall` at their actual I/O boundaries. Only the worker interfaces may carry assignments and events into transport adapters.
- [ ] One `coord::Project` owns each store’s operations, scheduler and accepted event journal. Bind a trusted caller and [operation arguments](architecture.md#process-boundaries). Never accept a client-supplied plan, catalog view, provider callback or protection set.
- [ ] Restrict publication and exclusive reclamation to the store owner. Give SQL scoped reads for the stream lifetime. Give execution scoped reads, writes, worker calls, progress and an ordered SQL view. Neither engine may acquire the store.
- [ ] Small, focused modules (`<=400` lines per file) under a hard total product line cap (`<=75,000` product lines, tests excluded).
- [ ] Local and hosted execution must share operation types, handlers and state machines. Require scheduling, leases, completion and publication even on one machine.
- [ ] Authenticate and authorize at the process boundary. Call the coordinator directly. Require [zero internal RPCs, forwarding envelopes and codec passes](#service-boundaries).
- [ ] Require [deployment parity](#deployment-parity-tests) from milestone 7 onward. Fail the release if either deployment misses a shared case.

| Component evidence | Remaining work |
| --- | --- |
| [Compiler tests](../crates/tl-lang/tests/compiler.rs) check direct lowering. | Real storage format interoperability and complete SDK operations. |
| [Compiler regressions](../crates/tl-lang/src/tests/codegen.rs) check stale generated types. | A production scheduler, runtime fault injection and [speed workloads](#performance) are still required. |
| [Dependency checks](../scripts/dag.py), [boundary tests](architecture.md#current-interfaces) and [scoped assembly](architecture.md#assembly) exercise current imports and capability restrictions. | The [target package graph](crates/README.md#target-imports), hosted sessions and scheduler remain outstanding. |
| [Size check](../scripts/size.py) measures product and core lines and file limits. | Recheck after each change. |
| [Local sessions](../crates/tl/tests/host.rs) exercise the owner in a separate process. [Assembly tests](../crates/tl/tests/assembly/main.rs) supply local and hosted providers. | Replay the same cases against a deployed server and measure forwarding and request costs. |

## Performance

The budgets apply to both store modes. [Local measurements](#verification) cover planner and store operations. The delayed HTTP figures below come from the earlier runtime. End-to-end execution timings require the compute driver.

For example, suppose A and B are ready, C needs A and D needs B. With spare capacity, dispatch A and B together. If B finishes first, start D as soon as its input is valid. A slow upload for A can delay C. It must leave B and D free to proceed.

### Scale verification

**Required target, unverified.** Run each case at 50M, 10B and 50B logical rows. Keep graph, concurrency, byte budgets and hardware fixed. Record those limits before testing. Vary artifact count, key skew, fan-out and retained history independently. Include a catalog larger than RAM. Use the same [bounded metadata contract](storage.md#bounded-metadata) locally, with hosted SQLite + R2 and with durable PostgreSQL.

- [ ] **Open, plan and publish.** At fixed selected roots and valid dependencies, require one logical probe, bounded metadata bytes and allocations, zero internal object requests and zero compute leases for a full hit through durable publication. Repeat after restart and loss of disposable indexes. Measure page reads inside the provider as well as messages. A probe that enumerates every artifact fails.
- [ ] **Change and read.** Exercise a single-cell edit, append, delete, key move, masked refresh, rollback, cold historical read, branch diff and scoped pin. For an indexed row map require work proportional to the affected paths and output. Verify the last row, offsets across 32-bit boundaries, order, duplicate occurrences and every port. Compare global dependencies against a full recomputation.
- [ ] **Execute.** Stream a full pass with a key larger than RAM, all-distinct keys, slow projections, an exhausted spool and a failed peer. Bound queued tasks, buffers, receipts and retries. Exercise spill, a large SQL shuffle, live cancellation, checkpoint replay and an oversized materialized list. Reject impossible allocations explicitly. Keep status and independent jobs responsive.
- [ ] **Maintain.** Exercise [paged GC](runtime.md#reclamation), pushes, exports, restore and catalog migration. Include a generation shared by many roots, an object reachable only through the last partition, a missing page, a mid-scan pin, reupload and a crash between batches. Compare decisions with a reference traversal and global budget order. Require no lost protection, duplicate physical deletion or unbounded candidate list.

Measure peak resident memory per process and total host memory including caches, maximum live work, page and request counts, spill, bytes, throughput and p50/p95 latency. Fail on budget overrun, per-row coordinator state or whole-inventory allocation. Report actual rows processed, physical objects and stored bytes. Keep synthetic metadata tests, sampled payloads and full end-to-end runs separate. Publish no 50B capacity claim until the corresponding workload passes.

### Service boundaries

Count operations at each process boundary. For one authorized store operation, trace one client submission and one invocation of the selected coordinator handler. A failed entry authorization must never reach the coordinator. Resource checks inside a selected project can still deny the operation. Record authentication, Git sync, node traffic, storage requests and retries separately.

Inside the host or server, require **zero internal RPCs and zero serialization passes** between the request handler and `tl-coord`, in either direction. Count codec calls as well as sockets so an in-memory encode/decode round trip also fails. For subscriptions, apply the same check to every event. Keep these counters in test instrumentation.

Run the [same scenarios locally and remotely](#deployment-parity-tests). On a cold run trace the lease to its actual node and the completion back to its owner. On a fully cached run require zero compute leases in both deployments. Verify the test detects a deliberately inserted internal serialization pass.

### Measurements by boundary

Use the [operation paths](architecture.md#process-boundaries) to place counters. Count logical waits independently of actual provider requests. Parallel GETs can finish in one round trip and still incur many requests.

| Boundary | Record | Expected behavior |
| --- | --- | --- |
| Client and host | Submissions, handler calls, auth, Git, codec calls, stream reconnects | No mandatory plan before run. A watcher adds no store traffic. |
| Repository and compiler | Snapshot time, reused sources and checked compilation time | Invalidate changes to source, dependencies, locks and effective configuration. |
| Planner and owner | Probe batches, lease grants, dynamic blockers, event latency | One batched probe per planning snapshot. Combine newly available dynamic keys. Never lease cached work. |
| Workers and transport | Pool starts, reuse, batch sizes, queue depth, handshakes and peer round trips | Preserve bounded credit and independent progress under load. |
| Storage | Method, bytes, provider retries, serial waits and durable acknowledgements | Combine independent writes within a durability boundary. Measure Git durability and the atomic catalog publication separately from payload requests. |

Scope live state to the authorized project and snapshot. Invalidate affected facts on ref changes, eviction, failed progress or loss of ownership. Recover from durable state before trusting cached facts after restart. Count a historical lookup or restart separately from watching an active run.

### Reference limits and measured gaps

Use the full `fieldgraph` speed suite at `a4964b94474f97b9400ed37a7e6354f3b6b4225f` through the [Tensorlane adapter](../benches/speed/reference.py). The original tests and `crates/fg-testkit/requests.txt` at that revision govern acceptance. Use them as tests only. Preserve every workload, assertion, comparison and limit.

The local `tl` executable covers a [subset of runs](verification.md#local-run-probes). The adapter translates finite inputs to [current syntax](language.md#pick-the-scope). Its [coverage report](../benches/speed/coverage_report.py) lists eight blocked cases. The proxy checks selected local object requests. Separate [local execution probes](verification.md#local-run-probes) count WAL transactions, node assignments and provider methods in a two-map workload. The retained cold path still rereads the intermediate. Cluster traffic and the complete suite still require instrumentation. Compilation alone supplies no timing evidence. Report continuous runs, coordinated training ranks and explicit resume as unsupported wherever the original contract cannot be reproduced. Independent `@ranks` partitions do not exercise coordinated training.

These five local cases are a diagnostic sample from the `restored` run against an emulated S3 endpoint. HTTP counts are from the fastest 150 ms trial. The suite measures added round trips as `(best_150_ms - best_0_ms) / 150 ms`. The maxima include the original 0.5 RTT tolerance. Request limits apply to **every** trial, with zero allowed for omitted methods.

| Local case | Observed HTTP | Observed RTT | Maximum HTTP by method | Maximum RTT |
| --- | ---: | ---: | --- | ---: |
| `run.warm` | 34 | 25.14 | 0 | 0.5 |
| `table.same` | 14 | 14.17 | 1 GET | 0.5 |
| `edit.append` | 11 | 11.13 | 2 PUT | 1.5 |
| `sql.small` | 5 | 5.01 | 2 GET | 1.5 |
| `run.cold` | 50 | 33.85 | 3 GET, 3 PUT | 3.5 |

**Historical gap.** The fastest delayed cached run took 4,055.65 ms with 18 GET, 5 HEAD, 5 LIST and 6 PUT requests. Local [publication](storage.md#local-writes-and-reads) records the manifest and branch pointer in one SQLite transaction. The zero-request and 0.5 RTT limits still need measurement. Include Git, synchronization and durable acknowledgement in the measured interval.

### Python parity

Compare the same two pure functions on one known immutable input. Each stored result fits one ordinary PUT. Use one worker, warm metadata and connections, empty payload caches on cold runs and no extra model, discovery, checkpoint or telemetry objects. Completion returns a result reference. These are **target R2 budgets** for this fixture.

| Execution | GET | PUT |
| --- | ---: | ---: |
| Efficient Python script | 1 | 1 |
| Cold Tensorlane, temporary intermediate | 1 | 1 |
| Cold Tensorlane, two separately stored results | 1 | 2 |
| Fully cached with valid roots, source versions and grants | 0 | 0 |
| Download the cached result on a cold client | 1 | 0 |

Require zero HEAD and LIST in this fixture. Count every additional request in broader workloads, including footer ranges, source discovery, index probes, multipart creation, parts, completion, retries, logs and checkpoints. Charge bytes even for co-packed outputs. Compare single PUT and multipart for both buffered and streamed inputs.

1. Run a bare script with the same functions, parameters, layout opportunities, hardware, batching, model loads, overlap, connection reuse and requested outputs. Include in-memory intermediates. Also compare a script with equivalent retained outputs, version publication, recovery and lineage. Report additional guarantees and their cost separately.
2. Alternate paired trials on cold and warm processes, connections and data caches, locally and remotely, against a latency-controlled endpoint and real R2. Match region, hardware, result correctness and the point at which the result is usable. Include submission, authentication, Git, scheduling, transfer, compute, retries, synchronization, telemetry and durable acknowledgement.
3. Report p50 and p95 elapsed time, paired ratios and uncertainty, first output, rows/s, requests by method, serial waits, bytes by path, peak RAM/VRAM, CPU/GPU utilization and cost. Predeclare sample sizes, pairing and exclusions. For each case and baseline estimate the ratio of matching elapsed-time quantiles `T_tl / T_python` using paired bootstrap resampling. Require the upper 95% confidence bound ≤ 1 at both p50 and p95 to claim parity. Report a lower bound above 1 as slower and an interval crossing 1 as inconclusive. Retain the original suite limits. Matching GET and PUT counts alone cannot prove parity.
4. Include tiny functions and large intermediates. Measure whether an extra grant and receipt adds a serial RTT. Measure queueing, copies and shared NIC demand when peer traffic overlaps uploads. Count startup, first batch, drain, barriers and publication even when steady-state throughput matches Python.

### Streaming parity

Compare `total(double(source()))` against the [live pipeline](runtime.md#live-streams), then substitute identical streaming R2 readers and writers. Measure first upstream yield to first downstream consumption and first downstream yield, total time, live bytes, copies, idle time, spill and durable completion. Include freezing mutable yields.

Withhold the second value until the consumer acknowledges the first. Run this test in process, over shared memory and sockets, between peers and via relay. Reusing an object mutated from 11 to 12 must deliver `[11, 12]`. Cover empty input, short tails, 1,023/1,024/1,025 rows, an oversized item, one-frame credit, reversed cogroup pulls, early exit with slow fan-out, peer loss, spool eviction, a late duplicate key and a blocked upload. Require bounded memory, returned credits, one published result and zero temporary PUTs.

### Verification and rollback

1. Collect the baseline and identify every repeated wait and provider request before editing. Include client, owner and worker activity. Count retries, HEAD, LIST, range reads and direct uploads. Keep Git, transport and object-store counts separate.
2. Test one coherent change against the affected original cases and correctness checks. Vary unit count, worker count and watcher count independently. Verify that a larger known batch adds no probe round trips and that concurrent subscriptions add no store traffic.
3. Hold A's upload open behind a test barrier with spare capacity. Require B and D to finish and a status request to return before releasing A. Verify C stays blocked until its input is valid. Repeat with a slow subscriber and check that cancellation still works.
4. Exercise completion during subscription, reconnect, branch drift, GC eviction, crashes after upload, after durable progress, during the publication transaction and after commit before reply, dynamic output and failed checkpoint recovery. Revert each guard in isolation to show its test fails.
5. Roll back any change that still misses an applicable original limit, including writes. Refine the design from the measured cause before trying again. A relative improvement alone fails the gate.
6. Before handoff, run **all** original speed cases, including cluster cases, alongside the [project checks](#verification). Report unsupported, skipped and failed cases explicitly. Only a complete pass qualifies.

The adapter command below exercises only the covered cases. A complete gate also needs the blocked and cluster cases above. Run from the workspace root with a built `tl` and the reference commit available locally. Use a fresh output name per run to retain timings, HTTP traces, RTT results and case outcomes.

```sh
TL_SPEED_OUT=target/speed/candidate.jsonl uv run --python 3.13 --script benches/speed/reference.py -q
```

## Milestones

Verify each milestone before starting the next. Build the value contracts with their first consumers. The [migration plan](crates/README.md#migration-and-proof) describes how to move the existing providers and tests without changing the order.

1. **`tl-core` → `tl-lang`.** Keep the pure `InMemoryVfs` test loop below one second. Cover repository parsing, formatting, generated types, invocation checks and graph lowering.
2. **Planning and source.** Connect `tl-plan`, `tl-repo` and schema-only SQL validation to `tl-cli` and `tl`. Verify pure two-step planning, lineage, snapshots, `plan_hash`, `WorkVolume::Dynamic`, `Repository::at_commit` and `refs/tl/runs/*`. Exercise full-repository check, formatting, LSP semantic tokens and `editors/tree-sitter-tlane/` on real repositories.
3. **Local data path.** Connect `tl-storage`, `tl-store` and `tl-sql` through the detached host and `tl-net` session. Deliver SQLite, immutable catalog pages, Lance, 52-byte blob handles, generation-checked ranges and DataFusion. Verify a protected local `tl sql` read.
4. **Local execution.** Connect `tl-net`, `tl-exec`, `tl-python`, `py/`, a Rust worker, `tl-node`, `tl-coord` and `tl-cli`. Exercise Input, SQL, Union, 1→1, Source, `memfd` and `tl plan`, `run`, `retry` and `status`. First prove a two-function path with one read and one write, an unchanged run with zero object requests and a one-cell edit with one affected parent. Measure local [Python parity](#python-parity).

   **Current progress.** 4.1 reviewed execution contracts. 4.2 delivered [initialization](cli.md#initialize-a-project). 4.3 delivered [local preview](cli.md#local-preview). The local launcher now exercises [scheduling, worker dispatch, run and status](verification.md#local-run-probes), including [selected row maps](verification.md#local-row-maps-and-refresh). [Whole-assignment retries](verification.md#local-linked-retry) have local coverage. Partial retries, full invocation coverage, hosted verification and performance acceptance remain open.

5. **Streaming and reuse.** Verify incremental 1→N, N→1 and N→M calls, all ports, scoped coverage, group indexes, SQL deltas, overlays, checkpoints, loops, actors, optional value indexes and `store = "auto"`. Run local [streaming parity](#streaming-parity).

   **Current progress.** [Finite local Python tests](verification.md#finite-python-invocations) exercise closed inputs, groups and output routing through the built executable. The [local streaming and state tests](verification.md#local-streaming-and-state) cover selected live chains, actor state, loop retry, aligned SQL changes and single-block refresh and undo. The [additional local tests](verification.md#live-maps-and-loop-sql) cover open maps, SQL in loops, temporary ancestry on retry and Rust tuple ports. The [local recovery tests](verification.md#shared-state-and-live-receipts) exercise shared actor state, host loss during a SQL loop, direct fan-out and live map identity. The [local policy and feedback tests](verification.md#local-policies-and-mixed-loops) exercise duplicate inputs, automatic retention, sibling streams and mixed Python, SQL and Rust loops. The [selection tests](verification.md#projected-changes-and-predicate-refresh) cover multiple fields of aligned SQL outputs and cross-block refresh and undo. The [service and filter tests](verification.md#actor-replies-and-filtered-sql) cover local futures, recovery of sealed replies and changing filter membership. General streaming, incremental coverage and performance acceptance remain open.
6. **Reclamation.** Connect pure `tl-gc` planning to single-owner `Project::gc` and `store::apply_gc`. Test catalog tombstones, generation fencing, backup protection, reader races, orphan grace and recovery.
7. **Hosted deployment.** Test `tl-net` and `tl-server` with SQLite and R2 first. Cover P2P, TLS, CUDA IPC, registry, encrypted control state, scoped transfers, `tl fetch`, `push` and `pull`, single-flight Rust builds, `tl auth` and `tl node --join-token-file`. Then migrate to replicated PostgreSQL and Git. Verify failover, backup restore, migration and both performance suites including real R2, direct peers and relay.
8. **Workbench.** Exercise `ui/` at 10M, 1B and 50B rows with the same authorized reads and operations.

### Deployment parity tests

Use one suite of scenarios and assertions for both deployments. Vary only service setup, access and store selection. Give each case one ID and require a local and a remote result under that ID. Every shared operation must reach the [same handlers](architecture.md#process-boundaries). The local host and the server both invoke the coordinator directly.

| Milestone | Required evidence |
| --- | --- |
| 4 | Start the shared suite against the built `tl` and its detached host. Exercise job assignment and completion through the node interface. In a separate transport test, round-trip the same typed requests, replies, errors and events through `tl-net` with non-default fields such as ordered cache rules and an expected plan hash. Verify the receiving handler sees every field. |
| 5–6 | Extend those cases to every compute shape, actors, loops, retries, checkpoints, pins and GC as they land. |
| 7 | Replay the entire shared suite through the built CLI, a real `tl server` and a separately joined `tl node` over TLS. Use separate filesystems and caches. Make the client checkout inaccessible to both server and node. Verify the worker ran the pushed snapshot on the assigned node with scoped storage access. Disconnect the sole node, submit uncached work and verify the server cannot silently run it locally. |
| 8 and later changes | Run affected cases in both deployments. Require both results for each shared case before release, including SDK and Workbench operations. Missing, skipped or failing remote cases block release. |

Use the same committed source contents, locks, inputs and equivalent initial store state. Run real Python and Rust operations. Compare selected work, cache decisions, output rows and schemas, anonymous lineage, error categories, exit codes and branch outcomes. Check each run's unique Git commit independently. Compare plan hashes only with identical planner inputs.

Exercise cold and warm runs, ordered `--cache` rules, stale plans, failed-job retry, cancellation during upload, reconnecting a watcher and concurrent branch updates. Assert the same completion and publication guarantees under different event timing. Include a multi-node case that moves an intermediate between machines.

Test deployment policies separately. A remote request with invalid credentials or access to the wrong store must fail before dispatch. Verify protected refs, rejection of laptop-only inputs, scoped transfers and server restart recovery. A disk-backed loopback demo alone cannot establish remote parity.

Apply the [performance and rollback rules](#verification-and-rollback) to each implemented path. Run applicable [scale cases](#scale-verification) alongside physical request checks from milestone 3, independent dispatch from milestone 4, reclamation races from milestone 6 and both deployments from milestone 7.

## Verification

Run the SDK, editor, Workbench and benchmark checks separately from the workspace gate.

Run `cargo build --workspace --locked` and `bash scripts/verify.sh` from the repository root. The script runs the [worker gate](#python-worker) excluding `test_sdk.py`, then checks formatting, size limits, crate boundaries, Clippy, workspace and per-crate tests, and agreement between their logs. For focused development, run `bash scripts/gate.sh tl-core tl-lang` with the affected packages.

Run focused checks for the compiler, planner, job receipts and Workbench from the repository root.

```sh
cargo test --locked -p tl --test check --test lsp --test init --test host --test tts_benchmark
cargo test --locked -p tl-lang --lib --test latest --test check --test invocations --test tune
cargo test --locked -p tl-plan --lib --test roots --test scale
cargo test --locked -p tl-work --test proofs
cargo test --locked -p tl-coord --lib --test ranges --test catalog --test sql_reads --test sql_store --test propagation
cargo test --locked -p tl-sql --test sql_execution
cargo test --locked -p tl-store --test edits --test publication --test payload --test local_recovery
npm test --prefix editors/tree-sitter-tlane
python3 editors/tests/protocol.py target/debug/tl
npm test --prefix editors/vscode
node ui/tests/grammar.js
node ui/tests/actions.js
```

Run the handoff and assembly checks against the shared in-memory test inputs.

```sh
cargo test --locked -p tl-cli --test assembly
cargo test --locked -p tl-cli --no-default-features
cargo test --locked -p tl --test assembly
cargo test --locked -p tl-node --test worker
cargo test --locked --workspace --test handoff
cargo test --locked -p tl-plan --test history --test invalidation
cargo test --locked -p tl-store --test maintenance
cargo test --locked -p tl-lang --lib -- formatter_orders_groups_and_wraps stale_generated_types_block_compilation
cargo test --locked -p tl-job --test jobs
```

Run `cargo bench --locked -p tl-plan --bench planning` for the [in-memory planner benchmark](../crates/tl-plan/benches/planning.rs). It models 500 operations at 50M, 10B and 50B logical rows using synthetic metadata. Separate cases propagate one changed row through three maps and stop propagation on equal output. Graph construction, catalog I/O and worker execution are outside the timer.

Run `TL_SCALE=1 cargo test --locked -p tl-coord --test catalog metrics::persisted_operations -- --nocapture` for the [persisted fixture](../crates/tl-coord/tests/catalog/metrics.rs). It stores 100,000 rows and measures 101 trials each of cached preparation, preparation with registration and publication, and one-cell replacement. Defaults are 500 rows and three trials. Record p50, p95, peak process RSS, queries, transactions, pages, requests and bytes. Git identities are synthetic. SQLite and local Lance payloads are real. Full [scale verification](#scale-verification) remains open.

### Peer transport benchmark

Run `cargo bench --locked -p tl-net --bench transport` for the [transport benchmark](../crates/tl-net/benches/transport.rs). The following medians from five local runs illustrate separate effects of credit and connection count. They are diagnostic measurements. Real links, loss, worker decoding and durable completion require separate trials.

| TLS workload | Window per direction | Median payload rate |
| --- | --- | ---: |
| One data stream, 200 ms added RTT | 32 MiB | 154 MiB/s |
| One data stream, 200 ms added RTT | 128 MiB | 619 MiB/s |
| One data stream, 200 ms added RTT | 256 MiB | 1,213 MiB/s |
| Four streams on one socket, loopback | 32 MiB total | 2,815 MiB/s |
| Four streams on four sockets, loopback | 32 MiB total | 6,358 MiB/s |

The delay proxy holds TLS bytes for 100 ms each way, including authentication. TCP setup stays local. The proxy imposes no rate cap. On one runtime thread, warm one window then time 512 MiB of 1 MiB frames with 1,024 frame slots. Across 15 opens, cold admission took 407 ms and claiming a second authorized stream after the first finished took 1.5 µs. Both times exclude payload transit. The first small payload still took about 101 ms to arrive.

The parallel trial uses four runtime threads, four streams of 256 KiB frames and 8 MiB per stream. Warm each stream, then time 256 MiB total from simultaneous release through the last receive. Alternate one and four sockets twice per run with setup outside the timer. Keep aggregate credit fixed when comparing connection counts.

### Python worker

Run from the repository root. The [worker extra](../py/pyproject.toml) builds [tl-python](../crates/tl-python/pyproject.toml) with maturin. The extension requires a matching Python ABI. A source build needs the pinned Rust toolchain, uv and Python 3.11 or later. Run `uv sync` after native edits. The lockfile and source cache keys cover the Rust manifest and source files.

```sh
uv sync --project py --locked --extra worker
bash scripts/gate.sh tl-python
```

The focused gate checks formatting, dependency boundaries, Clippy, Rust tests and the Python worker suite. The [iterator handoff test](../py/tests/test_delivery.py) connects two real worker processes with a test host that forwards Arrow pages. The producer waits for each consumer result before yielding again. Both Unix socket and sealed shared-memory paths must make progress. [Native tests](../py/tests/test_native.py) check Arrow buffer ownership, C Stream export, conversion failures, mutable values and bounded frames. [Compiler handoff tests](../py/tests/worker_graphs.py) build the four compiler libraries in a temporary workspace using the repository lockfile. They compile windows, vector expansion, cogroup, independent ports and a [package call from a dependency](../py/tests/test_package_sources.py) directly from source. No saved graph snapshots are required.

For selected worker and SDK tests use the installed environment.

```sh
py/.venv/bin/python -m pytest -q py/tests/test_invocations.py py/tests/test_worker.py py/tests/test_routing.py py/tests/test_delivery.py py/tests/test_streaming.py py/tests/test_package_sources.py
TL_BIN="$PWD/target/debug/tl" py/.venv/bin/python -m pytest -q py/tests/test_sdk.py
```

[Invocation tests](../py/tests/test_invocations.py) and [routing tests](../py/tests/test_routing.py) exercise a Python subprocess over Arrow batches, including one-sided cogroups, empty ranks, aligned batches, invalid parent indices, scoped duplicate keys and sample selection. [Worker tests](../py/tests/test_worker.py) exercise the underlying worker. The [SDK suite](../py/tests/test_sdk.py) covers local planning, SQL and argument validation. Five cases pass. Two require the missing `edit` command and four require `run`.

For the previous runtime, use `git show 2dc755d1:docs/requirements.md` with the matching `docs/audit/{cli,language,data,runtime}.md` files at that revision. The speed suite uses a [different revision](#reference-limits-and-measured-gaps).
