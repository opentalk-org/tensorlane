# Tensorlane requirements and verification

These are acceptance criteria for the [Tensorlane constraints](../AGENTS.md), [architecture](architecture.md) and [storage design](storage.md). Record results per build using the [verification guide](verification.md).

[Language and projects](#language-and-projects) · [Repository boundary](#repository-boundary) · [Compute shapes](#compute-shapes) · [SQL](#sql) · [Identity and planning](#identity-and-planning) · [Commits and branches](#commits-and-branches) · [Storage and reclamation](#storage-and-reclamation) · [Execution and security](#execution-and-security) · [Observability and Workbench](#observability-and-workbench) · [Architecture and testing](#architecture-and-testing) · [Performance](#performance) · [50B rows](#scale-verification) · [Milestones](#milestones) · [Verification](#verification)

## Language and projects

- [Initialize a project](cli.md#initialize-a-project) safely in an empty directory or existing checkout. Preserve user files, Git history and the index. Repeated and interrupted initialization leave a selectable `pipeline.tlane:samples`.
- Accept the declarative [grammar](grammar.ebnf). Reserve `@key`, `@order`, `@batch` and `@ranks` for invocation options. Forward unprefixed keyword arguments to the function. Reject imperative control flow and side effects between nodes.
- Enforce [shallow storage types](language.md#types-records-and-inputs). Separate delivery wrappers from stored cells. Reject recursive types, nested stored lists, arbitrary mappings, `Any` and ambiguous union inputs.
- Use `external` for named or inline editable roots, `let` (with optional `temp`, `store` or `disk` prefix, where `store` and `disk` are contextual keywords) for results and postfix `extend` (with optional `temp`, `store` or `disk` column prefixes) on any [table expression](language.md#computed-columns-pick-omit-and-spreads). Expand graph macros statically. Keep derived names in the source map and out of artifact identities.
- Define each binding once. An extension preserves the original rows and columns. Require fresh column names and one result per input row. Accept singleton tables and reject ambiguous multi-port results.
- Column references are explicitly qualified (`table.col`). A bare table argument selects a record projection or the sole `value` cell of a scalar table.
- Acyclic column-level dependencies across table definitions are allowed (`docs.text -> vocab -> docs.tokens`); cyclic dependencies outside encapsulated `loop` blocks are static errors.
- First-class configured ops (`op m = Model(k = v)`) bind constructor args separately from per-row call args; first-class actors (`actor a = Scorer(k = v)`) declare long-lived stateful RPC services kept separate from table-producing `OpNode`s.
- Bind [tuple results by position and union alternatives by record type](language.md#multiple-outputs-tuples-and-unions). Route every output of one invocation to its own stable port. Preserve alignment for sequences of tuples and independent lengths for tuples of lists.
- Use SQL for row joins, predicates and relational aggregates. Invocation `cogroup by` accepts only complete `==` chains. Reject a single `=` in any such chain. SQL keeps its own equality syntax.
- Enforce the 4-tier persistence ladder (`temp < auto (default) < store < disk`) via inline prefixes on `let` (including destructuring) and `extend` columns and the unified `tune { persist = "temp" | "auto" | "store" | "disk" }` override. Stream `temp` through bounded buffers with zero payload uploads and worker disk cache off, rejecting SQL, `latest`, direct run targets, `external` and `?` optional spread fields. Default ordinary bindings to `auto`, using store-level `gc_pricing` for write-time dropping plus demand-based worker disk cache (admitting on 2nd access). Auto-promote `auto` to `store` when required by hard constraints (explicit run target, SQL, `latest`, `loop` capture, fan-out to 2+ selected consumers, non-deterministic actor or non-droppable shape). Only drop an eligible replayable, single-consumer 1→1 `auto` intermediate larger than 1 MiB per row at batch size one with `break_even_days < min_break_even` and negative write-time retention gain (counting upload time/bandwidth + transfer + ongoing storage against expected future recompute savings). With valid `gc_pricing` and a live-attached consumer, cold start runs deferred-commit pilot sampling (streaming row 1 with zero stall, observing two non-overlapping windows, and dropping before Block 0 only when both windows justify it); conservatively retain when `gc_pricing` is missing, estimates are invalid, denominator is zero, or no live consumer is attached. Persist `auto_drops` to `refs/runs/<run_id>` (and `refs/failed/<run_id>` / `Commit.auto_drops`) before discarding bytes and freeze it across retries. Querying an auto-dropped intermediate via SQL reports an error suggesting adding `store` or running it directly. Always persist `store` durably with demand-based worker disk cache; always persist `disk` durably and pin it in the worker local disk cache from the 1st read. Test two eligible 2 MiB rows with six-hour break-even and opposite retention gains, including restart. Exercise live delivery for durable and temporary outputs.
- Keep the [three configuration layers](cli.md#configuration) separate. Pipeline constants and hyperparameters belong in `.tlane`. Only secret values are injected at runtime.
  1. Track portable project settings in `tl.toml`. No `[vars]`, implicit entry file, `[project].name` or per-operation tuning tables.
  2. Keep credentials, machine defaults and `tl.local.toml` overrides out of Git. Track portable project defaults in `tl.toml`. Reject dependency overrides for protected remote submissions.
  3. Keep store identity, format, durability, pricing and retention with the store. Cluster and server configuration owns provider credentials and worker pools.
- Apply [configuration precedence](cli.md#configuration) consistently for CLI flags, environment (`TL_STORE`, `TL_BRANCH`, `TL_SERVER`, `TL_AUTH_TOKEN`), project and machine settings, and defaults.
- Lockfiles (`tl.lock`, `uv.lock` + PEP 723 `# /// script` headers, `Cargo.lock`, `pixi.lock` made from `pixi.toml`) pin resolved external Git SHAs and Python, Rust and [system package](cli.md#system-packages) versions; `tl check` and `tl plan` resolve the source pins offline. Only explicit `tl check --update-lock` updates locks. Every remote `pixi.lock` package requires a SHA-256 or MD5 checksum, or a full 40-digit commit SHA for a PyPI Git source. Reject a `pixi.lock` without its `pixi.toml` or the selected `[system]` environment. Plan preparation still consults the store refs for the selected data versions.
- Use [file-scoped `tune` rules](language.md#tuning-tune) for execution settings. Resolve precedence per field and reject invalid, unknown, conflicting or incompatible rules. A `batch` rule replaces the inline size while preserving the [batch mode](language.md#windows-physical-batching-and-ranks). Hash the effective window size, grouping, rank assignment, ordering, delivery, emitted keys and loop bounds. Exclude physical hints from semantic hashes. `concurrency` overlaps calls in one worker and `replicas` adds independent capacity.
- Target paths, SDK access, and `@dep` imports address tables strictly by repo + `.tlane` path + variable name (`<file>.tlane:<var>` locally, or `<repo>:<file>.tlane:<var>` / `import "@dep/file.tlane" as alias` across repos) with zero `pub` keyword or global variable namespace.

Check the full matrix in both workers and deployments, including materialized values, membership, ordering, persisted masks, state and recovery. Repeat [SDK edits](../sdks/python/tests/test_sdk.py) and derived-table rejection on hosted data. Verify cross-host actor sessions and ephemeral transport, credentials, registry policy and estimates against actual costs.

## Repository boundary

- The project root is the nearest directory at or above the working directory that holds `tl.toml`, never above the Git root. A checkout without `tl.toml` is one project at its Git root, and a project at the Git root captures exactly the tree and commit it did before projects could live in subdirectories. Reject a `tl.toml` nested below another project's `tl.toml` in `tl check` and `tl init`, naming both files.
- Keep `tl.toml`, `tl.lock`, `uv.lock`, `Cargo.lock`, `pixi.toml`, `pixi.lock` and every transitive Tensorlane, Python and Rust source under one project root, or under a same-repository mount (`[deps] alias = { path = "../../libs/x" }`) that the snapshot carries as `@alias/`. A mount path starts at the project root, names a directory of the same Git repository outside the project and crosses no symbolic link. Reject a `Cargo.toml` or `pyproject.toml` that inherits from a workspace above the project root. Check `#[path]`, `include!`, `build.rs` and Cargo path dependencies. Resolve `@dep` inside its own pinned Git tree. Compile every visible `.tlane` file into one `DesiredGraph`, including independent pipelines, for check, LSP, UI, SQL, plan, run, pin and diff.
- Every symbol used in a `.tlane` file is declared or explicitly imported in that file (`from "ops/a.py" import f, g as h`, `from "ops/dsp/src/lib.rs" import resample`, `import "models/*.tlane" as models`); `import` exposes a module's top-level definitions directly by file path (`import "models/*.tlane" as models`, `import "@dep/pipeline.tlane" as alias`), and no implicit global flattening occurs across files.
- All `.tlane`, local `.py`, and local Rust import paths must resolve to **non-gitignored** files inside the project root: `.tlane` virtual paths anchored at the project root (`"ops/embed.py"`, `"ops/dsp/src/lib.rs"`), locked external Git dependency aliases (`"@utils/nlp.py"` / `"@dep/pipeline.tlane"`, optionally one directory of the pinned repository with `path`), same-repository mount aliases, relative/package Python imports whose target stays inside the project root, or locked third-party packages (`uv.lock` / PEP 723 / `Cargo.lock` / `pkg "lib.mod"`).
- Reject any path, symlink escaping root, relative `..` escape outside the project root (a same-repository mount may leave the project root but never the Git root), gitignored `.py`/`.rs` import, dynamic/config path escape (`sys.path`, `importlib`, `pyproject.toml`/`uv.lock` `file://`/`path = "../..."`, `Cargo.toml` `path = "../..."`, `pixi.toml`/`pixi.lock` package sources and local channels that use `file:`, `/`, `~` or an escaping `..`, Rust `#[path]`/`include!`/`include_str!`/`include_bytes!`), or out-of-repo `.py`/`.tlane` reference (`[deps.override]` in local mode enforces containment inside its overridden repo root), and never store raw host filesystem paths (`/home/...`) inside commits (local external `parquet`/`jsonl` paths outside the project root store only content hashes + anonymized URIs in commit metadata).
- Constants (`let lr = 3e-4`), secrets (`let k = secret("NAME")`), cross-repo datasets (`import "@dep/pipeline.tlane" as d`), and external files (`parquet(url)` / `jsonl(path)`) live directly in `.tlane` with zero `[vars]` or config variable indirection (secret values inject at runtime via `tl secret` without entering `op_hash`).
- `.tlane` `type` declarations are the single schema source of truth: `tl check --codegen` generates matching typed Python dataclasses and Rust `#[derive(Record)]` structs (scoped to types declared in imported `.tlane` modules / used by that Rust crate), and `tl check` rejects stale generated files (including post-`git merge` drift), merge-conflict markers, unannotated ops, `*args`/`**kwargs` wildcards, recursive types, nested `list[list[...]]` in stored cell schemas, `T??`, `dict`, `dict[...]`, `Any`, `total=False`, or macro/unresolved Rust types.
- Static validation rejects undefined symbols, type mismatches, SQL syntax/DDL/DML errors, `temp` references in SQL, cycles outside `loop` and incompatible [invocation signatures](language.md#calling-functions). Reject unrelated bare rows, multi-domain `group`, single-domain `cogroup`, scalar driving parameters in grouped calls, partial or repeated domains in `cogroup by`, missing or incompatible keys, unsupported batching, multi-domain windows or ranks, and combining `@ranks` with grouping keys or windows. A mask may project its ancestor’s columns.
- Check the full visible snapshot and transitive local imports over `&dyn Vfs` without invoking Python or `rustc`. Use [one checked compiler entry point](language.md#tables-rows-columns-and-let) and the same schema-only SQL validator for offline tools and the project. Reject invalid SQL, `temp` references inside SQL and `latest` over temporary tables or projected temporary fields, validate the output schema of every view and use the same checked types for editor hints and planning.
- Verify [unique Git capture](cli.md#planning-and-runs) for clean, dirty and unborn HEAD. Use `base_git_sha = null` without a parent. Capture lists, hashes and stages only the project root and its mounts: a commit, an uncommitted edit or a staged change elsewhere in the repository changes neither the tree nor the dirty flag. For a project below the Git root the run commit is rooted at the project, and `base_git_sha` is a parentless commit of the project's directory that names the checked-out commit, so pushing a run transfers the project's objects and no other history. `base_git_sha` stays null when the checked-out commit lacks the project's directory.
- Monorepo acceptance tests ([capture](../crates/base/tl-repo/tests/monorepo.rs), [mounts](../crates/base/tl-repo/tests/mounts.rs), [scan](../crates/app/tl-cli/tests/monorepo.rs), [runs](../sdks/python/tests/scenarios/monorepo.py)): two projects in one repository run independently with their own stores; a change outside a project leaves its tree and dirty flag unchanged and one inside changes them; a top-level project keeps its tree and parent commit; a linked worktree, an unborn HEAD and a staged-only change resolve the same project; a run pushed to an empty remote carries only the project's objects; a mount is importable as `@alias/...`, appears in the run tree and dirties the run when edited; a `..` path leaving the repository, a symbolic link out of it and a nested `tl.toml` are rejected; a pinned dependency with `path` mounts only that directory; `tl ui --scan` lists each project once and the language server resolves each file's own project. Workers, engine and server/UI read the same `GitVfs` from `Repository::at_commit` with the recorded Git SHA and `tl.lock` pins. Allow local VFS for dependency overrides. Prohibit custom `tree_blob` archives.

Measure the full repository and planning path separately. Match real builds to assigned workers across local patches, profiles, targets, environments and module layouts. Verify archived dependency reads, origin selection, scoped prefix grants, snapshot compilation, runtime SQL schemas and [Git recovery](#git-integration) through the engine and store.

### Git integration

- **Local planning.** Preview a clean commit or frozen dirty or unborn Git tree. Reopen the proposed revision in the engine and verify dependency pins. Create no run commit, run ref or compute dispatch.
- **Hosted planning.** Transfer missing objects through the project Git endpoint. Verify the proposed revision and pins on the host. Compare local and hosted plans after editing the checkout.
- **Hosted runs.** Authorize Git access per project in `tl-server`. Wait for `GitTransfer::push_run` to acknowledge the immutable run ref before submission. Verify the ref, SHA, locks and [destination policy](cli.md#destination-checks) before compilation. Test cross-project denial, conflicting refs and replay after a lost reply.
- **Source delivery.** Give each node only its assigned revision and pins. Verify workers, retries, history and the UI read the archived source with the client checkout inaccessible. Keep local overrides out of hosted runs. Exercise the Linux `/proc` file descriptor paths used by [snapshot capture](../crates/base/tl-repo/src/snapshot.rs) and [atomic writes](../crates/base/tl-repo/src/output.rs) in the deployment environment.
- **Retention.** Persist pending Git releases and recheck liveness under the fenced GC epoch before calling `RunHistory::release` with the expected SHA. Test new pins, active runs, retained history, backup watermarks and restart during cleanup.
- **Durability and recovery.** Require replicated Git durability before publishing a durable data commit. Bind `protect`, `verify_protection` and `unprotect` to the [backup watermark](storage.md#recovery-and-migration). Verify recovery after node or server loss and reject restores missing any required Git revision or dependency.

## Compute shapes

- Preserve [logical call identity](language.md#grouping-and-cogrouping), dependency tracking and per-row cache behavior under physical batching. Support at least 1,024 rows per batch and check [result alignment and parent indices](language.md#windows-physical-batching-and-ranks).
- Apply the [logical output rules](language.md#multiple-outputs-tuples-and-unions) and reject missing, null or duplicate emitted identities within one invocation. Keep deterministic `_pos`, bounded output chunks and schema-checked partial tails. Recover a committed prefix exactly once and mask a deleted parent’s child range in O(1) after index lookup.
- Implement [grouping and cogrouping](language.md#grouping-and-cogrouping) over source domains, including missing groups and projected arguments. Expose each leftmost grouping column on every output and reject name collisions. Apply [windows and deterministic ranks](language.md#windows-physical-batching-and-ranks) before delivery. Treat `H(prev_state, input_digest, canonical_op_hash)` as a checkpoint candidate. Require exact restoration and declared append safety before extending prior state.
- Invoke once when there are no drivers. `group all` and `cogroup all` each run once even if every input table is empty. Honor [shared inputs](language.md#shared-inputs-singletons-broadcast-and-latest) and independent collection delivery. Never implicitly zip or cross-join domains. Include projected dependencies, grouping columns and consumed versions in cache identities.
- Stateful actors keep state across recorded RPC calls (`Future`) with bounded unanswered queues (64 calls / 64 MiB retained-arg budget), replayable call logs, exception propagation on `Future.result()`, and `TimeoutError` on `Future.result(timeout)` without cancelling the call; actor calls are uncached by default (planner re-runs via `NonDeterministicActor`, hoisting `Loop`-inner actors cleanly and booting actors only for non-cached stages) unless declared `deterministic actor` in `.tlane`.
- Encapsulated feedback loops (`OpKind::Loop { body, stop_cond, max_iters, bindings }`) use seeded previous-iteration snapshots, keep the outer graph a strict DAG, persist iteration checkpoints (`keep_checkpoints` controls retention of intermediate iterations while final outputs stay protected), expose iteration outputs cleanly, resume after interruption, and terminate on `stop_cond` or `.tlane` `max_iters`.
- Runs consume finite snapshots. `@order="input"` preserves input order by default. `@order="ready"` consumes completion order and records it for reproducible replay. Iterators can consume verified prefixes or explicitly admitted provisional data while producers run. Lists wait for their scope to close. All incremental edges, including `temp`, require bounded buffers, backpressure, checkpointing and recovery.
- Keep `Once`, `Source`, `Map1To1`, `Expand1ToN`, `Reduce` and `ManyToMany` independent of Python or Rust workers. Compose with `Sql` and `Union`. Render virtual `_source` from `ChunkAlias` writer lineage as `file.tlane:var` or hex. Keep display names out of managed files. Delegate SQL evaluation to DataFusion.
- Test [scope assignment](storage.md#invocation-scopes-and-output-completion) across chunks and worker counts. Gather filtered positions 0 and 2, preserve repeated spread occurrences and keep identical independent tables separate. Exercise a missing middle cogroup domain, A→B key movement, empty ranks, a reopened short window, changed ready order and different sampled versions in a vector.
- Enforce [all-port completion](storage.md#invocation-scopes-and-output-completion) across frames and retries. Check an empty success against an interrupted prefix, interleaved parents, a lost tuple leg, a duplicate key after restart, `A,B,A` versus `A,A,B` across drains, and an A→B union refresh followed by undo through B. Reject incompatible replay. Verify signed zero and non-finite key rules consistently.
- Restore consumed cursors of 9 and 1 despite equal prefetch, verify every output prefix and rewind before the first changed input. Test equal actor constructors with separate state, late and duplicate replies, invalid stop cardinality, a changed loop stop and final exports. Compare state and results to a clean execution. Require an idempotent sink or reconciliation for uncertain external effects.
- Resolve the explicit selection after full compilation. Include only stale work within that closure, including unnamed and temporary prerequisites and loop bodies. Merge identical nodes using `Disk > Store > Auto > Temp` (`temp < auto < store < disk`). Carry forward unaffected sibling graphs with their inputs, blobs, checkpoints, origins, overlays and KEEP maps. Retire graphs deleted from the source.
- Persist verified progress incrementally. Failure or cancellation preserves committed chunks and external effects. Only the final atomic [branch publication](storage.md#publication) can advance the successful branch.
- No predefined ML training schemas; training loops, metrics, checkpoints, RL rollouts, audio processing, and evaluations compose from the same general primitives.

Exercise every dispatch shape with both workers. Test scheduling, durable order, partial publication, training, mixed loops and actor recovery. Replay partial prefixes on replacement nodes and repeat [retry cases](../sdks/python/tests/sdk_retry.py) on hosted deployments.

## SQL

- Use DataFusion SQL. A pipeline view accepts one read-only `SELECT` including CTEs. Interactive queries also allow read-only `EXPLAIN`. Reject writes and DDL on both surfaces.
- Parameters: support positional (`$1`, `$2`, `?`) and named (`:name`, `$name`) parameters bound as literals; alpha-renamed canonical parsed AST (`$in0`, `$in1`) defines SQL op identity blind to whitespace, formatting, and table/column renames.
- System column visibility: `SELECT *` and `t.*` hide internal metadata columns; explicit `_id`, `_pos`, `_job`, `_parent`, `_call`, `_cursor`, and `_source` remain selectable.
- Table references: support `${table}` interpolation inside `.tlane`, plus path-addressed branch/fetched-remote/time-travel SQL queries in `tl sql` & SDK (`"main"."<file>.tlane:<var>" JOIN "exp/v2"."<file>.tlane:<var>"`, `"remote:proj/branch"."<file>.tlane:<var>"`, and `"<file>.tlane:<var>" FOR VERSION AS OF <ref|commit>`); zero global table names.
- Projections & scalar expressions: arithmetic, comparisons, boolean logic, `CASE WHEN`, `COALESCE`, `CAST`, string/math/date/list/struct functions, and per-row computed expressions.
- JSON & map extensions: support `json -> key` (JSON text) and `json ->> key` (unquoted text) on string columns, `map_concat(a, b, ...)` (later map wins), and `x IN (SELECT ...)` in expressions outside `WHERE`.
- Use per-chunk visibility masks for `WHERE` at selectivity ≥5% and compact below 5% when cheaper. Prune by safe Lance or external Parquet statistics and projected dependencies. Check the whole SQL plan, including overlays, residual predicates, subqueries, system columns, volatile expressions and order. Compare a base maximum of 4 and a delta of 9 under `WHERE x > 8` against a fresh query. Test first and last qualifying matches in a duplicate left join.
- For supported `INNER JOIN` and `LEFT JOIN` equijoins, broadcast only when the right side fits the byte budget and has at most 16 chunks. Otherwise partition both sides by key and handle right inserts and deletes incrementally. Test one oversized chunk and 17 small chunks. Replay `RIGHT JOIN` and `FULL OUTER JOIN` equijoins whose leading order is the right key or `COALESCE` of both keys, keyed semi and anti joins, and small-broadcast `CROSS JOIN` by affected partition or range only. Use bounded full-snapshot evaluation for unsupported predicates and other outer or cross joins.
- Aggregations & deduplication: `GROUP BY` + `HAVING` (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `ARRAY_AGG`, `MEDIAN`), `DISTINCT`, and `COUNT(DISTINCT ...)` (2-stage partitioned incremental where associative).
- Windows & ordering: partitioned `WINDOW (PARTITION BY k ...)` (partitioned execution), unpartitioned `WINDOW ()` (global), `ORDER BY` (lazy read-time without `LIMIT` and with order-insensitive consumers; materialized when `LIMIT` or order-sensitive consumers like streaming/windowing apply), and `LIMIT`/`OFFSET`.
- Subqueries & CTEs: non-recursive `WITH` CTEs, scalar subqueries, `IN (SELECT ...)`, and `EXISTS (SELECT ...)`.
- Disallowed inside pipeline views (handled by native primitives): `UNION`/`UNION ALL` (use table spread unions), `UNNEST`/`LATERAL` (use `1->N` generators), and `RECURSIVE` CTEs (use feedback loops).
- Streaming query execution: clients stream Arrow batches without materializing full tables unless explicitly requested; CLI supports `table`, `csv`, and `ndjson` output formats.
- 13 read-only SQL system tables expose:
  - `jobs` (id, name, description, status, submitted, started, finished, parent_job, git_sha, base_git_sha, dirty_worktree, run_message, targets, options, pinned, target-pruned DesiredGraph/op snapshots)
  - `refs` (name, kind, commit_id, updated_at)
  - `pins` (id, kind, label, lineage_hash, snapshot_hash, created_at)
  - `ops` (name, hash, code_hash, packages, reaches, init, args, doc, current, keeps)
  - `calls` (id, job, op, op_hash, call_key, worker, attempt, status, rows_in, rows_out, rows_cached, worker_s, wait_s, blob_s, transfer_s, bytes_in, bytes_out, peak_ram_bytes, peak_vram_bytes)
  - `errors` (job, op, call, attempts, error_type, message, traceback, _id, time)
  - `logs` (job, op, worker, process, stream, line, time)
  - `tables`, `edges`, `nodes`, `workers`, `versions`, `projects`

Verify stored results, historical aliases, scoped remote views, live overlays and all 13 system tables. Cover [job and operation fields](cli.md#local-sql), individual calls, worker inventory, activity, failed process logs, scoped shares and large joined scans. Test distributed operators with oversized blocks, wide shuffles, skew, durable indexes and replay. Check incremental joins, changed sort keys, masks, pruning and memory bounds at scale.

## Identity and planning

- Verify lineage and snapshot hashes for every Input, Sql, Union, Compute and Loop. Keep `let` names out of artifacts. Use named or positional compute slots, SQL `$in0`, `$in1` and ordered union slots. No global mutable name registry.
- Hash reachable code, worker dependencies, normalized SQL with bound parameters, constructor values and semantic options.
- Test rename, file move, formatting, unreachable code and Git history invariance. Identify data files by content and editable roots by a root ID allocated in `tl.lock`; renaming or moving a declaration keeps its ID. Project current names over stored ports.
- Verify [cache checks](storage.md#cache-checks) from selected root down to partial masks. Scale covered rows and artifacts by 100× at fixed bound roots. Require bounded probe and publication bytes and allocations on valid full hits. Repeat after unrelated GC and deletion of all acceleration indexes. Recheck permissions and retention before accepting a hit.
- Edit only a label without reading audio. A one-clip change should invalidate one projected row. Equal returned text should allow pure downstream reuse with new provenance. Preserve all semantic keys across repacking. Bind equal reused payloads to their actual parent, group and port.
- Enable value reuse automatically by cost and hysteresis for eligible operations: not actors, not secret readers, not ready-ordered. Reuse equal values within a run once per node. Exercise zero to complete duplication, skew, partial GPU batches and losing remote probes. Verify authorized policy overrides, invalid overrides and failure fallback. A forced probe still requires a valid result.
- Exercise ordered cache programs (`KEEP`, `UNKEEP`, `REFRESH`, `UNREFRESH`) across branches, loop bodies, compatible and incompatible KEEP, wildcard skips, stacked masked refresh, rollback and UNREFRESH without a rewrite. Bound reads to one base and one delta per logical chunk. Refresh a child after KEEP merges two sites and verify only the selected site’s executable runs. Restore original sibling ranges, routes and ordering after repeated resize, empty and variant-changing overrides.
- Partially completed `1->N` parents are never treated as complete cache hits.
- Retries: `retries=N` (`N >= 1`; `0` rejected statically) means at most `N` total attempts with capped exponential backoff starting at 100 ms; a call timeout counts as a failed attempt; failed rows are recorded in `errors` and never cached as valid or null outputs.
- Report `succeeded` only after full selected coverage across required ports, zero unresolved failures and durable branch publication. Accept a verified empty selection. Report `partial` for unresolved row failures with committed siblings, `failed` for fatal errors, all rows failing or a publication conflict, and `cancelled` for cancellation. Only success moves the branch.
- Compile, probe once between pure planning steps, then execute admitted stages. Read no internal payload objects during preparation. Bind predicates during planning. Evaluate refresh, retry and subquery filters against their pinned views at execution. Refresh external Parquet footers only on version change.
- Use archived KEEP for historical reads. Follow [seed resolution](cli.md#planning-and-runs) for planning and execution. Test a new branch, an existing branch and two fetched projects with the same branch name. Compare plan hashes before dispatch. Return `PlanSummary`, keep `ExecutionPlan` private.
- Report exact upper bounds or dynamic blockers, re-probe newly committed chunks and expose recomputation reasons, time and cost. Leave unknown estimates unset.
- Persist per-store NVMe slab cache (64-way S3-FIFO/LRU) driven by the 4-tier `persist` ladder: `disk` pins from the 1st read, `auto` and `store` admit on the 2nd access (demand-based), and `temp` disables disk caching.
- Use one shared store-level `gc_pricing` cost model (with optional per-worker or per-profile `workers` overrides) across planning, warnings, write-time `auto` retention, local residency and GC break-even eviction (counting upload at write time and treating upload as sunk at GC time). Account for latency in time units and retention in monetary units. Verify index lookup and fill decisions independently of storage and transport.

Measure reuse across worker placements, hosted costs, NVMe placement and economic eviction. Verify eligible overlays and value reuse, replayed prefixes, row retries, partial receipts and publication against the admission snapshot. Exercise cross-store shares, retention, spill and recovery. Measure remote version checks separately.

## Commits and branches

- Every admitted run records its outcome. Successful and salvaged snapshots create immutable commits in a parent-linked DAG bound to the run's unique Git commit (`git_sha`, `base_git_sha`, `dirty_worktree`, `run_message`, `deps_overridden`), `origin_stores`, targets, `keep_map`, `refresh_overlays`, metrics, calls, and errors.
- [Publish](storage.md#publication) the commit, destination move, protections and terminal outcome atomically (`ObjectRefs` CAS or `PostgresRefs` transaction) after Git and payload durability. Locally and under `PostgresRefs`, a full hit records a lightweight revision with zero R2 HTTP; under `ObjectRefs` on R2, a warm full hit returns a fresh `run_id` referencing the unchanged `head` commit without issuing a redundant commit PUT unless explicitly forced. Verify idempotent resolution after lost replies and fresh linked IDs on user retries. Preserve failures and stale publications under failed refs. A filtered retry cannot promote unresolved failures. Retry with original versions, order and samples after editing a failed row and an unrelated sibling. Reject conflicting publication and preserve compatible siblings. Verify a post-compute head conflict returns `failed` and `tl wait` exit 1 even after replay.
- Fence runs, edits, transfers and ref changes by expected head, ref `CasToken`/generation, scoped prefix credentials and reclamation epoch. Race A→B→A and delete/recreate against a stale writer. Check ancestry, availability and branch protections before reset or fast-forward. Reject evicted reads with `VersionGone`.
- Protect commits and cached outputs through tags, branch policy (`keep_history`) and scoped pins. Verify remote retention or a durable copy for foreign dependencies.
- Check append, upsert and delete with schema widening, primary keys, indexed deletion masks, sparse deltas and read-only rejection.
- Branch diff (`diff a..b`) compares pipeline/op code diffs, commit manifest chunk diffs, and zero-copy cross-ref SQL row/metric diffs.

Exercise hosted policy, long histories, pins, tags, protection, reset, cross-version diffs and edits through public commands.

## Storage and reclamation

- Use the [3-primitive storage kernel](storage.md#kernel-primitives) (`tl-objects`, `tl-refs`, `tl-storage`) with immutable [bucket and local layouts](storage.md#layout). Default to `ObjectRefs` (atomic `CasToken` refs in R2/S3/GCS or local disk, zero database, zero coordinator, self-restorable from the bucket + Git). Support optional 3-table `PostgresRefs` (`refs`, `commits`, `kv_cache`, zero coordinator) for high-frequency commits (`> 1/s` on one branch) and zero R2 metadata HTTP. Support migrating refs and commits between `ObjectRefs` and `PostgresRefs` with zero payload rewrites.
- Verify local disk and hosted R2 operation (both `ObjectRefs` and `PostgresRefs`), including peer restart, server restart, cached hit with zero R2 requests, and recovery on a clean host.
- Use [Lance v2.1](storage.md#files-and-reads) for managed columns (with direct Arrow-buffer BLAKE3 hashing and raw/zero-copy tensor paths), immutable 32–64 MiB `.pk` packs, `<= 64 KiB` binary `.mpk` CoW B+Tree manifest pages, and Parquet for telemetry, interchange and external files. Benchmark codec alternatives for projected reads, sparse takes, streaming scans and updates. Repack with active readers and verify IDs, checksums and generations.
- Exercise direct uploads across the 32 MiB single-PUT threshold (streaming multipart above 32 MiB, `UNSIGNED-PAYLOAD` for data PUTs, `Content-MD5` only on batch deletes), peer restart, cancellation and TTL orphan cleanup. Persist `auto_drops` before discarding buffers. Reserve unique 128-bit UUIDv7 pack IDs and hash while writing.
- Restore a store from bucket + Git (`ObjectRefs`) or from a [verified export](storage.md#recovery-and-migration) (`PostgresRefs` snapshot, Git, encrypted server control state and backup watermark) on a clean host. Test incomplete copies, stale writer rejection and independent backup loss scenarios. Report the last recoverable point.
- Verify blob range and materialization budgets for metadata, seek, small reads, paths and directory archives.
- Pass durable 52-byte descriptors (`blake3[0..32] + tagged_hint[32..44] + length_u64_le[44..52]`) through without download, hashing or upload. Retain every transitive `blob_refs` entry across masks and aliases. Test objects over 4 GiB. Keep a newly returned temporary path alive after worker cleanup and promote it once if a durable descendant references it.
- Inline byte values through 64 KiB. Pack 64 KiB–4 MiB into immutable `.pk` packs (32–64 MiB) and store larger objects standalone with `gen: u48` embedded in `[32..44]`. Test authorized dense pack reads, sparse range reads and prefix-isolated [shares](storage.md#sharing-multi-bucket-and-reclamation) (`shared/<share_id>/`).
- Optional read-only FUSE mounts serve `<fuse_dir>/<hash>` (including `mmap`) via the same range and NVMe slab cache. Unprivileged containers without FUSE use the `Path` wrapper.
- Read external Parquet and JSONL directly with version checks (`ETag`/generation). Fail on mid-run drift.
- Resolve [pins](cli.md#history-and-transfers) by explicit commit or qualified local or remote table or column path. Store canonical `<repo>:<file>.tlane:<var>`, `LineageId`, snapshot hash and scoped blob references. Support `protect_branches`, `protect_tags`, `keep_history`, `keep_branch_tips` and `keep_failed` via `tl gc --config`.
- Test [fenced TTL GC](storage.md#sharing-multi-bucket-and-reclamation) in all four modes (`manual`, `auto`, `compact`, `full`). Cover active roots, pins, `refs/runs/*` heartbeats, backup watermarks, `gc_pricing` economic eviction, orphan grace period, external origins, dry runs, compaction, Git retention and separate NVMe slab S3-FIFO/LRU cache. Race new pins and writes against inventory and restart during deletion.

Repeat failure cases in both deployments. Cover direct uploads, replication, backup restore, R2 budgets, receipts, prefixes, routes, spills, grouped and wide edit masks, historical recovery, FUSE, external scans and zero-copy delivery. Test pack compaction through the CLI, deletion and replay on loopback and real versioned providers, cross-partition closure and restart under load.

## Execution and security

- Isolate workers over common Arrow IPC (`tl-worker`). Share uv packages and `pixi.lock` system prefixes (`~/.cache/tensorlane/sys/`). Build Rust once per target on a `compute = true` host, a matching node or in CI and cache the executable in the store ([`builds/rust/<target>/<key>`](storage.md#transport-and-workers)), so that workers need no local `rustc`. A `compute = false` server never invokes a compiler or `build.rs`.
- Use [one engine interface](architecture.md#layers-and-boundaries) (`tl-engine`) and storage layout locally and remotely. Default local runs to in-process execution (with single-process `tl server` for UI and `tl app`) and cloud runs to stateless `tl-server` replicas plus private VPC peers.
- Fetch metadata only. Read scoped remote ranges lazily via `ObjectRouter` (`origin_idx` in `Commit`, `commits/<commit_hash>.cbor`). Require [dependency snapshots](cli.md#dependencies) when selected. Keep local writes on disk. Offline reads need local data and export rights. Test prefix-isolated `shared/<share_id>/` shares without Git access, revoked access and origin loss during transfer.
- Enforce [self-containment](cli.md#destination-checks). Keep origins read-only, fail evicted inputs with `VersionGone`, rewrite origins and blob references on push and give a sliced pull its own commit.
- Host Git alongside the store. Transfer only the immutable run ref on remote submission and retain it while any live commit or pin requires the revision. Reject dirty provenance and overrides on [protected destinations](cli.md#destination-checks), default `main` and `v*`. Deleting a Git branch preserves data. Deleting a data branch preserves Git history.
- Use the same binary (`tl`) for local runs, CLI commands and `tl server`. Keep `.tensorlane/` lock-free (no `flock` or store sockets; `tl ui` and `tl app` attach over `~/.cache/tensorlane/owners/<store_id>.sock` with clean crash recovery).
- Require [tl server](cli.md#server-and-node) for hosted operation: public HTTPS, auth/tokens, bare Git, multi-bucket S3/R2/GCS registry, org roles, KEK-encrypted secrets/control state, Web UI, `tl app` and optional stateless R2 edge proxy. Keep `tl-server` stateless across N replicas with zero per-row database locks or coordinator state.
- Schedule compute via Ray-style [per-run ownership](storage.md#transport-and-workers): the peer owning a run dispatches tasks directly to VPC peers using live node capabilities (`region`, `labels`, ABI tuple, free CPU/GPU/RAM/disk, warm ops, NVMe warm chunks, `peer_addr`), fusing adjacent light 1→1 ops in-process without coordinator leases. Explicit `[worker.*]` assignments always override `profile` hints; implicit profile workers size from remaining capacity; nodes rank by data locality → warm worker locality → headroom; an optional external autoscaler watches pending queue demand.
- Exercise [peer transfers](storage.md#transport-and-workers) for temporary data, concurrently stored data and actor RPCs. Verify reconnect, `tl-server` relay fallback, spool eviction and replay after producer failure with zero temporary PUTs. Gate committed-input consumers and prevent provisional descendants from publishing on late errors. Test isolation of co-located secrets, shared buffers, signed media and peer handles. Reject host-specific paths before remote source transfer and prevent submitted configuration from weakening protected refs.
- Check every transport tier: in-process zero-copy, `memfd` shared memory, CUDA IPC, TCP/QUIC+mTLS P2P and `tl-server` relay fallback.
- Reuse authenticated TCP/QUIC+mTLS connections across compatible streams without another handshake. Verify independent progress during a stalled dial, a stalled consumer and peer loss. Reject a changed scope or mismatched layout. Check aggregate flow-control credit under concurrent transfers across both directions.
- Test tight ancestor limits, fractional CPUs, process trees, OOM splitting, preservation of successful siblings and memory/disk throttles.
- Queues are bounded and memory budgets are enforced jointly across a peer's runtime and worker processes.
- Stop cancelled work and multipart uploads in under two seconds. Preserve other subscribers and reclaim call-specific `TMPDIR` on crash or cancellation. When untrusted multi-tenant readers require `< 2 s` payload revocation, route through the optional stateless `tl-server` edge proxy (direct R2/S3 credentials rotate on background TTL).
- Check [preflight](cli.md#planning-and-runs) and secret decryption before dispatch. Reject missing secrets in under one second.
- Allow concurrent writers on independent branches without blocking; serialize writes to the same branch atomically via `tl-refs` CAS and optional P2P commit batching (`inbox/` fallback). Test head drift, shared work, active run recovery, pending uploads, GC epoch fences and the 15 s retry plus 5 s in-flight outage budget.
- Verify [join tokens](cli.md#server-and-node) via file and stdin, live scaling and drain. Keep credentials out of `/proc/cmdline` and provisioning and upgrades outside the tool.
- Verify [organization roles, cross-org read-only shares and encrypted secrets](cli.md#administration). Restrict node hosts and environment variables.
- Error hygiene: user-facing errors name the exact table, column, op, or parameter and never leak internal metadata columns, host paths, or Rust debug types; distinct exported exceptions for schema/definition conflicts, `PlanStale`, `VersionGone`, permission denials, planning errors, not-found, and runtime errors.

Exercise hosted Git, protected publication, isolated workers, Rust builds, placement, peer join and scaling, revocation, adaptive sizing and relay loss. Verify bounded queues, OOM recovery, shared work, cancellation deadlines, deployed health checks, encrypted secrets and error redaction.

## Observability and Workbench

- Expose all commands in the [CLI specification](cli.md), preserving selection, output, error and exit semantics. SDK calls and Workbench actions use the same authorized operations. Support `--json` on reads. Submit each logical store operation once.
- Live `status -w` reports known upstream totals separately from prefetched rows (never fabricating unknown live totals), succeeded/cached/pending/failed counts, rolling 5/15-minute throughput, measured ETA, error groups, worker states, upload queue depth/wait, receipt/checkpoint rate/latency/last-progress age, effective CPU/throttling/RAM/disk/cache/network traffic, and emits `STALL DETECTED` after `60s` without a `PackReceipt` or stage progress. Live `status`, `wait` and attached runs subscribe to the run owner's event stream (or read `refs/runs/<run_id>` heartbeats when detached). Display refreshes and additional subscribers issue zero store requests.
- `doctor` verifies local store (`store.toml` / `ObjectRefs`) or `tl server` auth and scoped payload access, `tl-refs` health, protected Git, replication, backup watermark, secret decryption, TLS, cgroup limits, disk headroom, stale commits, and orphaned caches.
- Single unified browser workbench (Git commit history rail + `Code|Graph` center toggle + context-aware right Inspector + collapsible SQL drawer + top-bar Storage/GC and Workers popovers) with zero repeating features across tabs.
- One window switches between projects: hosted ones the caller may read, or local ones found by `tl ui --scan`. Each project opens its own `tl-engine` handle under its route prefix. Open local engines lazily and boundedly, never write a store to list it, and never reveal a project name to a caller without read access.
- `tl ui tabs`, `state`, `show` and `link` let an agent see and control the open tabs of a local window without opening a store. `state` reports the page, run, filters, visible range, selection, open row, query, errors and highlighted text as the person sees them. `show` opens tables, rows, columns, lines, operations, queries, comparisons, HTML pages and every Workbench page, answers only after loading and fails with the reason otherwise. Several people share one window: a command that names nobody while several are connected changes no screen, and a linked person who is offline is never replaced by another. Waiting tabs hold one request per browser and never delay other requests. Bound tabs, queues and page sizes.
- Editor tooling combines Tree-sitter (`editors/tree-sitter-tlane/` with `grammar.js`, `queries/highlights.scm`, and `queries/injections.scm` injecting SQL inside `` sql`...` `` around `${...}` splices) for instant `<1ms` local/browser syntactic highlighting with `tl lsp` (`textDocument/semanticTokens/full` & `delta`, `hover`, diagnostics, `goto-def`, `inlayHints`) over `&dyn Vfs` distinguishing `type`, `table`, `temp` columns, `op`, `actor`, `fn`, `loop`, `tune` keys, imported aliases, and `sqlparser` SQL tokens cleanly across all repo `.tlane` files.
- Interactive compiler controls in editor & Graph: SQL, `Union`, Python, Rust, and `Loop` `OpNode`s render uniformly with inline cached/stale/failed status, `op_hash` pills, SQL/Python/Rust AST diff hover, column-level lineage edges, and inline `[Keep]` and `[Slice N]` actions. Allow only authorized actions on the active head. Disable Keep on SQL, loops, reductions and other unsupported nodes. The engine revalidates the selector. Historical commits are read-only.
- Exercise the UI at 10M, 1B and 50B rows using manifest summaries and lazy file statistics, keyset/`_pos` jump (never blind `OFFSET`), streaming first-50-match filter with cancelable scan progress, global sort guard above 100K rows, branch diffing over unequal subtrees, instant `errors`-table jump, lazy HTTP Range audio/video/image players, and single-row provenance trace.

Exercise the screen commands with two people and several tabs, a project switch, a closed and a duplicated tab, a hidden tab, a browser without shared workers and a server restart. Exercise all commands, hosted observation, diagnostics and live Workbench actions on large data. Verify the 1 ms highlighting budget in Chromium.

## Architecture and testing

- Graph authoring lives exclusively in declarative pipeline files; Python and Rust are strictly leaf operations (plus the client SDKs for Python, JavaScript/TypeScript and Rust, which cover every operation).
- Pipeline files lower directly to the unified content-addressed `OpNode` IR (`Input | Sql | Union | Compute { shape, runtime } | Loop { body }`) with no intermediate mutable-table translation layer.
- Keep one version history in `tl-refs` and immutable manifests/packs in `tl-storage`. Use the [documented formats](storage.md#files-and-reads). Require benchmark evidence for extra storage tiers or custom containers.
- Support [50 billion rows per table](#scale-verification). Keep zero per-row control state. Bound memory by active graph, concurrency, configured caches and in-flight bytes, including maintenance.
- Every bug test fails when its fix is reverted; zero `sleep`-based waits (deadline-driven condition polling only) and zero mocked/stubbed production paths; reusable opt-in load benchmarks compare against equivalent plain scripts with hardware-based targets. Apply the [original speed suite and rollback rules](#performance) to performance changes. Every applicable request and latency limit must pass, including writes.
- Preserve the [optimization firewall](architecture.md#optimization-firewall). No artifact access in the compiler. Use logical `UnitKey` and `ArtifactId` downstream and bounded pages of logical inventory for GC. Keep independent work, status and cancellation responsive during slow I/O. Verify [logical round trips and provider requests](#performance) separately.
- Enforce the [layer rules](crates/README.md#allowed-layer-edges). Keep `tl-core` small with no heavy dependencies, keep `crates/kernel/` free of language and table types, and ensure every crate builds and tests independently.
- Keep `tl-lang`, `tl-plan`, `tl-exec` state machines and GC selection pure (Sans-I/O). Keep `Vfs`, `Objects`, `Refs` and worker transport at their actual I/O boundaries.
- `tl-engine` is the single orchestration door for local CLI, SDK and `tl-server` (except the `tl` launcher and `tl-lsp`). Never accept a client-supplied plan, manifest view or protection set.
- Restrict branch publication and GC sweeps to `tl-engine` using atomic `tl-refs` CAS and epoch fences. Give SQL and execution scoped read/write handles without bypassing `tl-engine`.
- Small, focused modules (`<=400` lines per file, enforced by `scripts/size.py`) under a hard total product line cap (`<=200,000` product lines, tests excluded).
- Local and hosted execution must share operation types, handlers and state machines.
- Authenticate and authorize at the `tl-server` boundary. Call `tl-engine` directly when co-located. Require [zero internal RPCs, forwarding envelopes and codec passes](#service-boundaries).
- Require [deployment parity](#deployment-parity-tests) from milestone 7 onward. Fail the release if either deployment misses a shared case.

Recheck the [package graph](crates/README.md#allowed-layer-edges) on every change. Test format interoperability, the complete SDK, the production scheduler, runtime fault injection and [speed workloads](#performance). Repeat against a deployed server and measure forwarding and requests.

## Performance

Apply the same budgets to both store modes. Include the compute driver in end-to-end timings.

For example, suppose A and B are ready, C needs A and D needs B. With spare capacity, dispatch A and B together. If B finishes first, start D as soon as its input is valid. A slow upload for A can delay C. It must leave B and D free to proceed.

### Scale verification

**Required target, unverified.** Run each case at 50M, 10B and 50B logical rows. Keep graph, concurrency, byte budgets and hardware fixed. Record those limits before testing. Vary artifact count, key skew, fan-out and retained history independently. Include metadata larger than RAM. Use the same [bounded metadata contract](storage.md#bounded-metadata) locally, with hosted `ObjectRefs` + R2 and with `PostgresRefs`.

- **Open, plan and publish.** At fixed selected roots and valid dependencies, require one logical probe, bounded metadata bytes and allocations, zero internal object requests and zero worker dispatches for a full hit through durable publication. Repeat after restart and loss of disposable indexes. Measure page reads inside the provider as well as messages. A probe that enumerates every artifact fails.
- **Change and read.** Exercise a single-cell edit, append, delete, key move, masked refresh, rollback, cold historical read, branch diff and scoped pin. For an indexed row map require work proportional to the affected paths and output. Verify the last row, offsets across 32-bit boundaries, order, duplicate occurrences and every port. Compare global dependencies against a full recomputation.
- **Execute.** Stream a full pass with a key larger than RAM, all-distinct keys, slow projections, an exhausted spool and a failed peer. Bound queued tasks, buffers, receipts and retries. Exercise spill, a large SQL shuffle, live cancellation, checkpoint replay and an oversized materialized list. Reject impossible allocations explicitly. Keep status and independent jobs responsive.
- **Maintain.** Exercise paged GC, pushes, exports, restore and `ObjectRefs`↔`PostgresRefs` migration. Include a generation shared by many roots, an object reachable only through the last partition, a missing page, a mid-scan pin, reupload and a crash between batches. Compare decisions with a reference traversal and global budget order. Require no lost protection, duplicate physical deletion or unbounded candidate list.

Measure peak resident memory per process and total host memory including caches, maximum live work, page and request counts, spill, bytes, throughput and p50/p95 latency. Fail on budget overrun, per-row control state or whole-inventory allocation. Report actual rows processed, physical objects and stored bytes. Keep synthetic metadata tests, sampled payloads and full end-to-end runs separate. Publish no 50B capacity claim until the corresponding workload passes.

### Service boundaries

Count operations at each process boundary. For one authorized store operation, trace one client submission and one invocation of the selected `tl-engine` handler. A failed entry authorization must never reach `tl-engine`. Resource checks inside a selected project can still deny the operation. Record authentication, Git sync, peer traffic, storage requests and retries separately.

Inside the local process or `tl-server`, require **zero internal RPCs and zero serialization passes** between the request handler and `tl-engine`, in either direction. Count codec calls as well as sockets so an in-memory encode/decode round trip also fails. For subscriptions, apply the same check to every event. Keep these counters in test instrumentation.

Run the [same scenarios locally and remotely](#deployment-parity-tests). On a cold run trace task dispatch to its actual peer and completion back to the run owner. On a fully cached run require zero worker dispatches in both deployments. Verify the test detects a deliberately inserted internal serialization pass.

### Measurements by boundary

Use the [layer boundaries](architecture.md#layers-and-boundaries) to place counters. Count logical waits independently of actual provider requests. Parallel GETs can finish in one round trip and still incur many requests.

| Boundary | Record | Expected behavior |
| --- | --- | --- |
| Client and server | Submissions, handler calls, auth, Git, codec calls, stream reconnects | No mandatory plan before run. A watcher adds no store traffic. |
| Repository and compiler | Snapshot time, reused sources and checked compilation time | Invalidate changes to source, dependencies, locks and effective configuration. |
| Planner and engine | Probe batches, task dispatches, dynamic blockers, event latency | One batched probe per planning snapshot. Combine newly available dynamic keys. Never dispatch cached work. |
| Workers and transport | Pool starts, reuse, batch sizes, queue depth, handshakes and peer round trips | Preserve bounded credit and independent progress under load. |
| Storage | Method, bytes, provider retries, serial waits and durable acknowledgements | Combine independent writes within a durability boundary. Measure Git durability and atomic `tl-refs` publication separately from payload requests. |

Scope live state to the authorized project and snapshot. Invalidate affected facts on ref changes, eviction, or failed progress. Recover from durable state before trusting cached facts after restart. Count a historical lookup or restart separately from watching an active run.

### Reference limits

Use the full `fieldgraph` speed suite at `a4964b94474f97b9400ed37a7e6354f3b6b4225f` through the [Tensorlane adapter](../benches/speed/reference.py). The original tests and `crates/fg-testkit/requests.txt` at that revision govern acceptance. Use them as tests only. Preserve every workload, assertion, comparison and limit.

Use the [coverage report](../benches/speed/coverage_report.py) to identify blocked cases. Count `tl-refs` CAS operations, worker dispatches, provider methods and cluster traffic. Report continuous runs, coordinated training ranks and explicit resume as unsupported wherever the original contract cannot be reproduced. Independent `@ranks` partitions do not exercise coordinated training.

Measure added round trips as `(best_150_ms - best_0_ms) / 150 ms`, including Git, synchronization and durable acknowledgement. These maxima include the original 0.5 RTT tolerance. Request limits apply to **every** trial, with zero allowed for omitted methods.

| Local case | Maximum HTTP by method | Maximum RTT |
| --- | --- | ---: |
| `run.warm` | 0 | 0.5 |
| `table.same` | 1 GET | 0.5 |
| `edit.append` | 2 PUT | 1.5 |
| `sql.small` | 2 GET | 1.5 |
| `run.cold` | 3 GET, 3 PUT | 3.5 |

### Python parity

Compare the same two pure functions on one known immutable input. Each stored result fits one ordinary PUT. Use one worker, warm metadata and connections, empty payload caches on cold runs and no extra model, discovery, checkpoint or telemetry objects. Completion returns a result reference. These are **target R2 budgets** for this fixture.

| Execution | GET | PUT |
| --- | ---: | ---: |
| Efficient Python script | 1 | 1 |
| Cold Tensorlane, temporary intermediate | 1 | 1 |
| Cold Tensorlane, two separately stored results | 1 | 2 |
| Fully cached with valid roots, source versions and credentials (0 payload R2 HTTP; 0 metadata locally/`PostgresRefs`/single-peer, `<= 1` conditional GET in multi-peer `ObjectRefs`) | 0 | 0 |
| Download the cached result on a cold client | 1 | 0 |

Require zero HEAD and LIST in this fixture. Count every additional request in broader workloads, including footer ranges, source discovery, index probes, multipart creation, parts, completion, retries, logs and checkpoints. Charge bytes even for co-packed outputs. Compare single PUT and multipart for both buffered and streamed inputs.

1. Run a bare script with the same functions, parameters, layout opportunities, hardware, batching, model loads, overlap, connection reuse and requested outputs. Include in-memory intermediates. Also compare a script with equivalent retained outputs, version publication, recovery and lineage. Report additional guarantees and their cost separately.
2. Alternate paired trials on cold and warm processes, connections and data caches, locally and remotely, against a latency-controlled endpoint and real R2. Match region, hardware, result correctness and the point at which the result is usable. Include submission, authentication, Git, scheduling, transfer, compute, retries, synchronization, telemetry and durable acknowledgement.
3. Report p50 and p95 elapsed time, paired ratios and uncertainty, first output, rows/s, requests by method, serial waits, bytes by path, peak RAM/VRAM, CPU/GPU utilization and cost. Predeclare sample sizes, pairing and exclusions. For each case and baseline estimate the ratio of matching elapsed-time quantiles `T_tl / T_python` using paired bootstrap resampling. Require the upper 95% confidence bound ≤ 1 at both p50 and p95 to claim parity. Report a lower bound above 1 as slower and an interval crossing 1 as inconclusive. Retain the original suite limits. Matching GET and PUT counts alone cannot prove parity.
4. Include tiny functions and large intermediates. Measure whether an extra metadata probe or receipt adds a serial RTT. Measure queueing, copies and shared NIC demand when peer traffic overlaps uploads. Count startup, first batch, drain, barriers and publication even when steady-state throughput matches Python.

### Streaming parity

Compare `total(double(source()))` against the live streaming pipeline, then substitute identical streaming R2 readers and writers. Measure first upstream yield to first downstream consumption and first downstream yield, total time, live bytes, copies, idle time, spill and durable completion. Include freezing mutable yields.

Withhold the second value until the consumer acknowledges the first. Run this test in process, over shared memory and sockets, between peers and via relay. Reusing an object mutated from 11 to 12 must deliver `[11, 12]`. Cover empty input, short tails, 1,023/1,024/1,025 rows, an oversized item, one-frame credit, reversed cogroup pulls, early exit with slow fan-out, peer loss, spool eviction, a late duplicate key and a blocked upload. Require bounded memory, returned credits, one published result and zero temporary PUTs.

### Verification and rollback

1. Collect the baseline and identify every repeated wait and provider request before editing. Include client, owner and worker activity. Count retries, HEAD, LIST, range reads and direct uploads. Keep Git, transport and object-store counts separate.
2. Test one coherent change against the affected original cases and correctness checks. Vary unit count, worker count and watcher count independently. Verify that a larger known batch adds no probe round trips and that concurrent subscriptions add no store traffic.
3. Hold A's upload open behind a test barrier with spare capacity. Require B and D to finish and a status request to return before releasing A. Verify C stays blocked until its input is valid. Repeat with a slow subscriber and check that cancellation still works.
4. Exercise completion during subscription, reconnect, branch drift, GC eviction, crashes after upload, after durable progress, during the publication transaction and after commit before reply, dynamic output and failed checkpoint recovery. Revert each guard in isolation to show its test fails.
5. Roll back any change that still misses an applicable original limit, including writes. Refine the design from the measured cause before trying again. A relative improvement alone fails the gate.
6. Before handoff, run **all** original speed cases, including cluster cases, alongside the [project checks](#verification). Report unsupported, skipped and failed cases explicitly. Only a complete pass qualifies.

Run the adapter from the workspace root with a built launcher. Include blocked and cluster cases in the full gate.

```sh
TL_SPEED_OUT=target/speed/candidate.jsonl uv run --python 3.13 --script benches/speed/reference.py -q
```

## Milestones

The milestones group acceptance tests. Build value contracts with their first consumers.

1. **`tl-core` → `tl-lang`.** Keep the pure `InMemoryVfs` test loop below one second. Cover repository parsing, formatting, generated types, invocation checks and graph lowering.
2. **Planning and source.** Connect `tl-plan`, `tl-repo` and schema-only SQL validation to `tl-cli` and `tl`. Verify pure two-step planning, lineage, snapshots, `plan_hash`, `WorkVolume::Dynamic`, `Repository::at_commit` and `refs/tl/runs/*`. Exercise full-repository check, formatting, LSP semantic tokens and `editors/tree-sitter-tlane/` on real repositories.
3. **Storage kernel & local data path.** Connect `tl-objects`, `tl-refs` (`ObjectRefs` + optional `PostgresRefs`), `tl-storage`, `tl-tables` and `tl-sql`. Deliver immutable `.pk`/`.mpk` CoW B+Trees, Lance v2.1 columns, 52-byte blob descriptors, NVMe slab cache and DataFusion. Verify a protected local `tl sql` read.
4. **Local execution.** Connect `tl-engine`, `tl-exec`, `tl-worker`, `tl-python`, `sdks/python/`, `rs-worker` and `tl-cli`. Exercise Input, SQL, Union, 1→1, Source, `memfd` and `tl plan`, `run`, `retry` and `status`. First prove a two-function path with one read and one write, an unchanged run with zero object requests and a one-cell edit with one affected parent. Measure local [Python parity](#python-parity).
5. **Streaming and reuse.** Verify incremental 1→N, N→1 and N→M calls, all ports, scoped coverage, group indexes, SQL deltas, overlays, checkpoints, loops, actors, value indexes and 4-tier `persist` (`temp`/`auto`/`store`/`disk`) with cost-based auto dropping. Run local [streaming parity](#streaming-parity).
6. **Reclamation.** Connect fenced, paginated, TTL-grace GC in `tl-engine` across `manual`, `auto`, `compact` and `full` modes. Test pins, `refs/runs/*` heartbeats, backup protection, orphan grace, compaction, `gc_pricing` eviction and recovery.
7. **Hosted deployment & P2P mesh.** Connect `tl-mesh` (TCP/QUIC+mTLS P2P + CUDA IPC + per-run ownership) and stateless `tl-server` (auth, Git, KEK secrets, multi-bucket registry, Web UI, `tl app`, optional R2 edge proxy). Test `ObjectRefs` + R2 first, then `PostgresRefs`, `tl fetch`, `push`, `pull`, `tl share`, single-flight Rust builds, `tl auth` and `tl node --join-token-file`. Verify failover, backup restore, migration and both performance suites including real R2, direct peers and relay.
8. **Workbench.** Exercise `ui/` at 10M, 1B and 50B rows with the same authorized reads and operations.

### Deployment parity tests

Use one suite of scenarios and assertions for both deployments. Vary only service setup, access and store selection. Give each case one ID and require a local and a remote result under that ID. Every shared operation must reach the [same engine handlers](architecture.md#layers-and-boundaries). Local CLI and `tl-server` both invoke `tl-engine` directly.

| Milestone | Required evidence |
| --- | --- |
| 4 | Start the shared suite against the built `tl` running `tl-engine` locally. Exercise worker dispatch and completion through `tl-worker`. In a separate transport test, round-trip the same typed requests, replies, errors and events through `tl-client` / `tl-mesh` with non-default fields such as ordered cache rules and an expected plan hash. Verify the receiving handler sees every field. |
| 5–6 | Extend those cases to every compute shape, actors, loops, retries, checkpoints, pins and GC as they land. |
| 7 | Replay the entire shared suite through the built CLI, a real stateless `tl-server` and separately joined VPC peer nodes over TCP/QUIC+mTLS. Use separate filesystems and caches. Make the client checkout inaccessible to both server and peers. Verify the worker ran the pushed snapshot on the assigned peer with scoped storage access. Disconnect the sole worker peer, submit uncached work and verify `tl-server` cannot silently run it locally unless configured to do so. |
| 8 and later changes | Run affected cases in both deployments. Require both results for each shared case before release, including SDK and Workbench operations. Missing, skipped or failing remote cases block release. |

Use the same committed source contents, locks, inputs and equivalent initial store state. Run real Python and Rust operations. Compare selected work, cache decisions, output rows and schemas, anonymous lineage, error categories, exit codes and branch outcomes. Check each run's unique Git commit independently. Compare plan hashes only with identical planner inputs.

Exercise cold and warm runs, ordered `--cache` rules, stale plans, failed-job retry, cancellation during upload, reconnecting a watcher and concurrent branch updates. Assert the same completion and publication guarantees under different event timing. Include a multi-node case that moves an intermediate between machines.

Test deployment policies separately. A remote request with invalid credentials or access to the wrong store must fail before dispatch. Verify protected refs, rejection of laptop-only inputs, scoped transfers and server restart recovery. A disk-backed loopback demo alone cannot establish remote parity.

Apply the [performance and rollback rules](#verification-and-rollback) to each implemented path. Run applicable [scale cases](#scale-verification) alongside physical request checks from milestone 3, independent dispatch from milestone 4, reclamation races from milestone 6 and both deployments from milestone 7.

## Verification

Run the [workspace, editor and Workbench checks](verification.md). Build with `cargo build --workspace --locked`. Check each crate independently, the CLI without default features, assembly and source handoff. For focused checks, pass affected packages to `bash scripts/gate.sh tl-core tl-lang`. Run [worker and SDK tests](#python-worker) separately.

| Benchmark | What to measure |
| --- | --- |
| `cargo bench --locked -p tl-plan --bench planning` | Isolate planning for 500 operations at 50M, 10B and 50B logical rows. Propagate a single edit through three maps and stop at equal output. Exclude graph construction, I/O and execution. |
| `TL_SCALE=1 cargo test --locked -p tl-engine --test scale metrics::persisted_operations -- --nocapture` | At 100,000 rows, compare cached preparation, registration and publication, and one-cell replacement over 101 trials each. Report p50, p95, peak RSS, queries, transactions, pages, requests and bytes. Use [scale verification](#scale-verification) for larger workloads. |

### Peer transport benchmark

Run the peer transport benchmark in `tl-mesh`. Measure real links, loss, worker decoding and durable completion separately.

Delay TLS bytes by 100 ms each way, including authentication. Keep TCP setup local and bandwidth uncapped. On one runtime thread, warm one window then time 512 MiB of 1 MiB frames with 1,024 slots and windows of 32, 128 and 256 MiB. Measure cold admission, authorized stream reuse and first payload arrival separately.

The parallel trial uses four runtime threads, four streams of 256 KiB frames and 8 MiB per stream. Warm each stream, then time 256 MiB total from simultaneous release through the last receive. Alternate one and four sockets twice per run with setup outside the timer. Keep aggregate credit fixed when comparing connection counts.

### Python worker

Use the pinned Rust toolchain, uv and Python 3.11 or later. Rebuild the [worker](../sdks/python/pyproject.toml) after native changes with the same Python ABI. Run the SDK suite separately against the built launcher.

```sh
uv sync --project sdks/python --locked --extra worker
bash scripts/gate.sh tl-python
TL_BIN="$PWD/target/debug/tl" sdks/python/.venv/bin/python -m pytest -q sdks/python/tests/test_sdk.py
```

Require progress between producer and consumer over both sockets and shared memory. Test Arrow ownership, conversion failures, mutable values and bounded frames. Compile worker graphs from source with the repository lock.
