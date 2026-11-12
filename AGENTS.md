Fieldgraph is a streaming dataflow and ML pipeline framework: ordered, versioned tables;
Python and SQL nodes that turn tables into tables; a per-cell cache; SQL over everything.
The runtime is Rust; Python appears only in the client API, the op-key hasher and the
worker that calls user functions. The design is in `docs/design.md`, the frozen end-user
API in `docs/api/fieldgraph.pyi`.

Status: partly implemented. Test mode (`fg.project(store=<dir>)`, everything in one process)
runs editable tables, per-row (1→1) and 1→N ops, sources, views (row-local ones stream,
set-based ones wait, or in a continuous job run again each time the editable tables they
read settle; stored views are kept up to date from version diffs), tables with several writers
(`p.table(name, X)` per writer, named by the table it reads; op writers commit straight into
the table, table writers are copied from their own diffs), external
Iceberg/Delta/Parquet snapshots, the per-cell cache, versions and time travel, zone maps and
`index=` BTREEs, system tables, dynamic batching in the node runtime, async ops, classes
with `init` Values, `@fg.graph`
(fusion is recorded; in test mode every step already runs in one process), unstored
per-row ops, tables kept in other store roots (`store=` a URI), sealed secrets, `fg sql`, retention applied every hour and by `fg gc`, `fg diagram` (`--json`), `fg wait`, `fg ui`, `fg.tables` with `doc=`, `current` on `fg.ops` and `fg.recipes`, `p.drop`, where a per-row call's time goes (`fg.calls`) and where each stage waits (`fg.edges`), stored columns run by a script that does not define them, streaming calls (N→M, N→1, value calls,
per-row ops with a stream; hit, continue, rewind, resume, skipped rows), `by=` and DDP groups
(ranks are threads in test mode; ops load from the job's pickled call sites, as workers do), live editable tables, `follow=True` within one process,
the run rule (a listed table is the whole dataset; upstream steps are read as stored, and one whose
code changed, that holds a `limit=` sample, or that no job computed, fails planning; `limit=` caps every root a run reads),
feedback loops, and actors (`p.actor`: method calls run at once in order on a class
instance or a DDP group, a call log replayed and rewound, recovery through `resume=`, idle
stop, `stop()` and `with`). A local cluster (`fg server`, `fg node`, `fg worker`;
`fg.project(cluster=...)`) runs per-row, 1→N and source ops with Python worker processes
over shared memory, Unix sockets and TCP with TLS, uv envs, placement by host labels,
restarts and re-leases, cluster updates through `fg update` (`docs/features/workers.md`); continuous jobs survive node runtime
and coordinator restarts, and DDP groups restart whole. Shared clusters have tokens, mutual
TLS for nodes, the organization boundary (organization tokens; projects group tables, ops and
jobs inside one organization), SQL over the other projects of the organization
(`project.table`), read-only shares of single tables to other organizations (`fg share`,
`org.project.table`, read on an operator node), worker environments without the node's
cloud credentials, operator nodes that run process workers only under a host policy, host
policies and client-owned stores per organization (`docs/features/auth.md`). Scale-out runs
per-row ops over committed tables, and over a new table a source of the same job fills as
it commits, as partition leases across node runtimes, commits through per-machine commit
logs that the coordinator fences by lease generation, and an empty catalog is rebuilt from those logs
(`docs/features/partitions.md`); `by=` keys hash to 4096 buckets, each one call that moves
with its state. Blobs are packed into `store/blobs.lance`, one fragment per commit.
Scale-out is measured on up to 4 simulated machines on one 6-core host (network, mount and
UTS namespaces with shaped links, `benches/cluster_sim.py`); never on separate hardware,
and never at 10–100 machines. `by=` buckets and DDP ranks run on processes of every node;
the home node runs their stage, feeds their streams and commits their yields. A job's 1→1
ops can run in partition leases that push their rows to the home node's streaming calls and
views before they commit; client queries, uploads and downloads run on a node runtime the
coordinator picks, except queries of catalog-backed system tables only (`fg.jobs`,
`fg.ops`, …), which the coordinator answers. The layout below is
the layout to build; create a directory when its first code lands, and keep this list in
sync with the tree.

## Repository layout

The Rust side is one Cargo workspace rooted at `Cargo.toml`. Members are `crates/*`
(foundation), `features/*` (one crate per feature) and `apps/*` (binaries and bindings).

- `crates/core/` (`fg-core`) - The foundation: ids (`_id`, `_pos`), BLAKE3 hashing, error types, config, logging. No feature logic
- `crates/deps/` (`fg-deps`) - Every third-party crate of `[workspace.dependencies]` but pyo3, re-exported. No feature logic
- `crates/deps-dylib/` (`fg-deps-dylib`) - `fg-deps` as one Rust dylib that debug builds link (outside the workspace members, see "Worktrees and shared caches"); `rpath.rs`, the build script of `fg` and `fg-py`
- `crates/protocol/` (`fg-protocol`) - FGP message types and framing (`Batch`, `Result`, `Yield`, `Return`, …), shared by every process and by non-Rust workers
- `crates/store/` (`fg-store`) - Lance datasets and the object store (S3, R2, GCS, local dir for test mode); blob packs in `blobs.lance` and the disk cache
- `crates/catalog/` (`fg-catalog`) - Coordinator metadata: schema and migrations for Postgres, and SQLite locally
- `crates/testing/` (`fg-testing`) - Test harness: in-process cluster, temp stores, fixtures
- `features/tables/` - Ordered versioned tables: positions, commits, versions, `FOR VERSION AS OF`, editable tables, the reading contract (design §3.3, §8)
- `features/graph/` - Definitions the client sends: ops, views, `@fg.graph`, shapes from signatures, `RecipeConflict`, and their box drawing for `fg diagram` (§2, §3.1, §3.6)
- `features/cache/` - Cell keys, the cache probe merge, `store=`, `refresh=`, `job.pin`, `fg gc` (§4)
- `features/jobs/` - The run rule (live vs job-start versions), job planning, status, progress, logs, cancel, continuous `follow=True` jobs (§3.4); the coordinator process `fg server`: placement and leases
- `features/execution/` - The node runtime's pipeline: read → probe → queue → `Batch` → `Result` → commit; bounded queues, the reorder buffer, per-row commits (§7); its stages (`src/stages/`) include the ones that run streaming calls and DDP groups (`stream.rs`), feedback loops (`loop_rows.rs`) and actors (`actor.rs`, §3.11)
- `features/streaming/` - The parts of streaming calls that do not depend on a running job: the live log a first pass reads, read positions, and the resume rule (hit, continue, rewind, new call) (§3.5, §3.10, §5)
- `features/batching/` - `fg.Batch` dynamic batching: cost-sorted windows, OOM split and retry (§7)
- `features/sql/` - DataFusion over tables and system tables, `p.view`, `p.sql`, `fg sql`, external Iceberg/Delta/Parquet snapshots (§3.7)
- `features/system/` - System tables `fg.jobs`, `fg.calls`, `fg.ops`, `fg.errors`, `fg.logs`, `fg.workers`, `fg.recipes`, `fg.edges`, `fg.projects`, `fg.nodes` (§2)
- `features/workers/` - Worker definitions, uv and `docker://` environments, deployment modes `process`/`docker`/`k3s`, restarts, the node runtime process `fg node` (§3.8, §7)
- `features/transport/` - FGP transports: direct call, shared-memory Arrow arena, Unix socket, TCP with TLS (§6); QUIC is not implemented
- `features/partitions/` - Scale-out: partition leases, per-machine commit logs, `by=` routing, fencing (§7)
- `features/auth/` - Tokens, the organization boundary (`PermissionDenied`), organization and project names, host policies, `fg store set` (§6)
- `features/secrets/` - `fg.secret`, resolved on the worker, never hashed; `fg secret set` values stored sealed
- `features/ui/` - `fg ui`: the pipeline graph as a page on 127.0.0.1, with live counters and throughput estimates
- `apps/fg/` - The `fg` CLI dispatch, a library the `fg` binary and the Python package's `fg` script (`fieldgraph._native.cli`) both run: `server` (coordinator), `node` (node runtime), `worker`, `sql`, `gc`, `diagram`, `ui`, `token`, `store`, `share`, `secret`, `project`, `update`. It composes features; it holds no feature logic
- `apps/py/` - PyO3 extension `fieldgraph._native`: the FGP client, Arrow and shared memory for the Python package, and the `fg` CLI
- `python/` - The `fieldgraph` Python package (built with maturin from `apps/py`)
  - `python/fieldgraph/__init__.pyi` - The end-user API: a byte-for-byte copy of `docs/api/fieldgraph.pyi` (a test checks it)
  - `python/fieldgraph/<feature>/` - The Python side of a feature, under the same name as its crate: `graph/` (building nodes from the API), `cache/` (op keys from reached code and `uv.lock`), `tables/` (Python values <-> Arrow columns), `workers/` (the worker loop calling user functions, generators and classes, and actors' instances; the worker process `python -m fieldgraph.workers`; code bundles), `streaming/` (the actor handle `Actor` and its `Future`)
  - `python/fieldgraph/project.py` - The client: `Project`, `Job`, `Result`, wiring the features to `fieldgraph._native`
  - `python/fieldgraph/cli.py` - The package's `fg` script: runs the `fg` CLI through `fieldgraph._native.cli`
- `tests/` - End-to-end acceptance tests in Python, against test mode (`fg.project(store=<dir>)`) and a local cluster (the tests of design §12)
- `benches/` - Benchmarks behind every performance claim
- `examples/minimal.py` - The minimal program
- `examples/actor/` - Step-API training against an actor, with a CPU stand-in trainer (`train.py --store DIR` or `--cluster ADDR`)
- `examples/tour/` - A tour that runs and checks every feature on one machine, in test mode or on a local cluster (`tour.py test|cluster`)
- `examples/speech/` - The acceptance project: the full speech pipeline, async RL, the framework-free `library/` with its CPU tests, worker `envs/`
- `deploy/k3s/` - Kubernetes manifests: the coordinator Deployment and the node runtime DaemonSet
- `deploy/docker/` - The image of `fg` (coordinator, node and its workers): the CUDA 12 runtime, Python 3.12 and the fieldgraph wheel
- `.github/workflows/release.yml` - Builds the wheel and the image; a `v*` tag publishes them to PyPI and ghcr.io
- `skills/fieldgraph/` - The agent skill: `SKILL.md` (rules, one orient query, a task table, errors and what to do) loads when it triggers; `references/` holds one use case per file (new data, editing an op, pipelines, training, human review, debugging, a slow job, SQL), each a short story and code. `tests/test_sql.py` runs every block of every file
- `docs/` - Design, architecture, API stub, comparisons (see "Docs" below)

## Requirements

These are the owner's requirements. Every design and code change must keep all of them.
A change that breaks one is wrong, however much simpler it makes something else.

Functional:
1. Store metrics.
2. Store checkpoints.
3. Store the history of runs, training and processing: what ran, checkpoint, step,
   config, code (git commit), and what data it read.
4. Serve data with SQL queries.
5. Process data with a smart cache and smart networking (local processing, other
   machines, parallel processing), using any Python function, stateless or stateful.
6. Run jobs: training and data processing.
7. Ultrafast: Rust everywhere it can be.
8. Resilient to failures.
9. Batching, dynamic batching and collating.
10. Smart reprocessing of data, processing more data, and streaming.
11. Training returns outputs of any type while it runs (metrics, checkpoints, …). There
    are no special functions or features for training. Training loads its data as a stream.
12. Scales to 10–100 machines and 50M–1B objects.
13. Data stream first: the full pipeline streams, never step by step.
14. Designed around generalization: no predefined fields (for training or anything
    else) in the library; using existing features is natural.

Design:
15. A stable API. It never changes to fit a use case. A use case that does not fit
    exposes a limit of the generalization, and the fix goes into the model, not the API.
16. Simple: no thousands of APIs, and no artificially added primitives (things like
    `fg.latest`, snapshot or `at` parameters, explode or group nodes).
17. SQL over Python helpers wherever SQL can express it.
18. Simple internals too. Internal complexity causes performance problems and makes
    optimization a nightmare.
19. Every worker is a process speaking one shared protocol. Under it, each connection
    picks the network or a more efficient local transport.
20. Workers are defined in code, not one per GPU or CPU slot.
21. The client never materializes data; `p.get` and an actor's `Future.result` are the
    explicit exceptions.
22. Functions are 1→1, 1→N, N→M and N→1, from their signature.
23. Nodes group into one input → output node.
24. A run computes only what is asked: new audio before finetuning needs the processing
    listed; a changed training config reruns only training; data someone else added is
    not used unless its processing is listed.
25. What is cached is controllable, adding new data keeps the cache valid, and reruns do
    not store N copies.
26. Changes that cannot change results (batch size, placement, unrelated code, the
    environment of unrelated packages) never invalidate the cache. Op versions follow the
    code and package versions automatically; nobody writes a version by hand.
27. Long-lived nodes that talk in both directions (agents), and feedback loops
    (`train_A(A, B)` with `train_B(A, B)`; RL players with a trainer).
28. Libraries of Fieldgraph nodes are ordinary Python packages.
29. Hosted training: a client calls `train_tts()` from their own code while it runs on
    the owner's infrastructure, through one coordinator. Data lives in the client's
    bucket or the owner's.
30. Runs as plain processes, Docker containers or k3s pods, sharing a uv cache.
31. Diagrams in markdown are drawn with boxes, never Mermaid.
32. Acceptance workflows, all with the same API:
    - scrape YouTube search → channels → rate videos → download audio → Parakeet ASR →
      diarize → cut → 3 ASRs → denoise → MOS → style and voice classifiers → LLM prompt
      processing → phonemization → subset → TTS training and evaluation; plus ASR
      features → ASR training → WER/CER evaluation → export;
    - many Hugging Face audio datasets, each converted to the common format and reusing
      the same pipeline with their extra source data;
    - training a model, finetuning it, evaluating it;
    - preparing a dataset with a pipeline, with and without a human in the loop;
    - processing on the training host vs distributed.

## Architecture

Processes, each speaking FGP (Fieldgraph Protocol):

```
┌────────────┐   graphs, status,    ┌──────────────────────┐   leases,   ┌──────────────────────┐
│ client     │   SQL results  <──>  │ coordinator          │  <───────>  │ node runtime         │
│ (Python)   │                      │ `fg server`, Rust    │   commits   │ `fg node`, Rust,     │
│ never holds│                      │ Postgres / SQLite    │             │ one per machine      │
│ table data │                      │ no per-row state     │             └──────────┬───────────┘
└────────────┘                      └──────────────────────┘                        │ FGP over shm,
                                                                                    │ socket or TCP
                       ┌──────────────────────────────────────┐          ┌──────────┴───────────┐
                       │ object store: Lance tables, blobs    │  <────── │ workers (Python or   │
                       │ (S3, R2, GCS, local dir)             │          │ any language)        │
                       └──────────────────────────────────────┘          └──────────────────────┘
```

- **Client** (`python/fieldgraph`): builds graphs from the API, computes op keys from the
  code each op reaches, sends graphs, receives status, logs and `p.sql` results. An
  actor's handle (`p.actor`) sends its calls straight to the node holding rank 0.
- **Coordinator** (`apps/fg server`; `features/graph`, `jobs`, `system`, `auth`,
  `partitions`): projects, recipes, op keys, versions, jobs, calls, leases. Every commit gets
  the next number in one sequence. It stores nothing per row and serves no client data: a
  client's queries, uploads and downloads go to a node runtime it picks; it answers only
  queries of its catalog-backed system tables (`fg.jobs`, `fg.ops`, …) itself. It applies the rows
  that commit-log entries and edits carry into Lance. It relays the data connection
  (queries, uploads, blobs, actor calls) of a client that cannot reach a node runtime,
  passing its bytes on, TLS-encrypted end to end with the node, without reading them.
- **Node runtime** (`apps/fg node`; `features/execution`, `cache`, `batching`,
  `streaming`, `workers`, `transport`): runs each node as a pipeline of bounded queues,
  starts workers in the machine's deployment mode, commits outputs, cache entries and read
  positions to Lance.
- **Workers** (`python/fieldgraph/workers`, or any process speaking FGP): call user
  functions on batches. They talk only to their node runtime; a worker started by hand on
  another machine (`fg worker start --connect fg://`) asks the coordinator once for its
  certificate.
- **Storage** (`crates/store`, `features/tables`): Lance datasets at
  `store/tables/<t>.lance`, blobs by hash, readable by other tools under the reading
  contract.

A row's path: source op → commit → read by the next node → cache probe → misses batched to
a worker → `Result` → commit. Stored outputs buffer on disk; unstored edges are bounded
in-memory queues. Details and diagrams: `docs/architecture.md`.

## Code structure: features

- Code is organized by feature, not by layer. A feature owns everything it needs: its
  crate in `features/<name>/`, its Python in `python/fieldgraph/<name>/`, its tests, and
  its doc section.
- One feature name everywhere: the directory, the crate (`fg-<name>`), the Python
  subpackage, test files, and headings in docs.
- A new feature gets a directory only when it does not belong to an existing one. Prefer
  extending a feature over creating a new one.
- Code shared by two or more features moves down into `crates/`. `crates/` holds no
  feature logic.
- Dependencies point one way: `apps` → `features` → `crates`. A feature may depend on
  another feature; cycles are not allowed (Cargo rejects them anyway), and needing one
  means the code is in the wrong feature.
- A feature's public surface is what its `lib.rs` exports. Keep it small; everything else
  is `pub(crate)`.
- `apps/fg` only wires features together and parses the CLI.

## Cargo

- Edition 2024; the toolchain is pinned in `rust-toolchain.toml`.
- Crate names are `fg-<dir name>`; the binary is `fg`.
- Dependency versions live once in `[workspace.dependencies]`; members write
  `x.workspace = true`. Lints live in `[workspace.lints]`; members write
  `lints.workspace = true`.
- Core dependencies: `lance`, `arrow`, `datafusion`, `object_store`, `blake3`, `tokio`,
  `sqlx`, `pyo3`. Adding a dependency is a last resort: inline trivial utilities, and
  every dependency must have a concrete consumer.
- Library crates use `thiserror`; only `apps/` may use `anyhow`.
- `unsafe` only in `features/transport` (shared memory) and `apps/py` (FFI), each block
  with a `// SAFETY:` comment.

## Building and testing

```sh
cargo build                                            # debug build of the workspace
cargo test --workspace                                 # unit and feature tests
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --check
uv sync --project python                               # builds fieldgraph._native with maturin
uv run --project python pytest tests                   # acceptance tests
uv run --project python pytest -n 4 --dist worksteal tests  # the same, on 4 processes
uv run --project python ruff check . && uv run --project python ruff format --check .
```

- Unit tests sit in the file they test (`#[cfg(test)] mod tests`). Feature integration
  tests go in `features/<name>/tests/<name>.rs`, one file per feature; more of them are
  modules of that file (`tests/<name>/<part>.rs`). End-to-end behavior goes in `tests/`.
- Cargo links one debug binary per test target (up to 350 MB), so test targets are few:
  one per crate with unit tests, plus one per feature integration file. A crate without
  unit tests sets `test = false` on its lib or bin. Every lib sets `doctest = false`: doc
  comments hold no Rust doctests (examples go in ```` ```text ```` fences or in tests).
  There is no workspace-wide test crate: unit tests reach `pub(crate)` items that it
  cannot see.
- Add a test to the existing file for the code you change; create a file only for a new
  feature.
- Acceptance tests run in test mode (`fg.project(store=<tmp dir>)`), the same semantics as
  production, in one process.
- `pytest -n 4 --dist worksteal` (pytest-xdist) spreads the tests over 4 processes, each
  with its own temporary stores and clusters. On a 6-core host it runs `test_workers.py`
  in 95 s instead of 298 s and `test_streaming.py` in 89 s instead of 377 s; the longest
  test, `test_a_slow_first_row_holds_back_delivery_but_not_memory` (about 70–125 s), bounds
  a run. `-n auto` works too, with less margin for the tests that assert timings.
- Tests marked `sim` run on simulated machines (`benches/cluster_sim.py`) and take
  minutes. They are skipped by default; `pytest -m sim tests` runs them.
- The speech example's tests: `cd examples/speech && python -m unittest discover -s tests`.

## Worktrees and shared caches

Parallel work happens in git worktrees. They share every cache that is safe to share and
nothing that is not.

```sh
git worktree add .claude/worktrees/<name> -b claude/<name>
```

- **Cargo downloads** (`~/.cargo/registry`, `~/.cargo/git`) are shared by default. Do not
  set `CARGO_HOME` per worktree.
- **Compiled dependencies** are shared by seeding `target/` (below). Builds run rustc
  without sccache (`rustc-wrapper = ""` in `.cargo/config.toml`; leave `RUSTC_WRAPPER`
  unset): a shared sccache server hung every build, and the seed carries more than it would.
- **Never share `target/`** (no common `CARGO_TARGET_DIR`). Cargo locks the build
  directory, so worktrees building in parallel would wait on each other, and switching
  branches would rebuild.
- **Seed a new worktree's `target/` with hard links to a built one** before its first build:
  `cp -al <built worktree>/target <new>/target && find <new>/target -name '.cargo-*lock'
  -delete && rm -rf <new>/target/debug/incremental <new>/target/debug/.fingerprint/fg[-_]*`
  (1–2 s, no extra disk). Without the last part, cargo trusts the seed's newer timestamps and
  keeps old builds of workspace crates whose sources the worktree already changed. The lock files
  and incremental state must not stay linked: a lock is held per file, so linked locks make
  every worktree wait on every other's build. The new worktree then compiles only
  the workspace crates and relinks `libfg_deps_dylib.so` into a new file, leaving the
  linked one alone (about 63 s for all targets); an empty `target/` compiles all ~680
  dependency crates again (about 14 min).
- **`mold` links** (`.cargo/config.toml`); dependencies build without debug info, and the
  `lance*` crates as in a release build (`Cargo.toml`, `[profile.dev.package.lance*]`).
- **Debug builds link the third-party crates as one dylib.** With `debug_assertions` on,
  `fg-core` links `libfg_deps_dylib.so` (`crates/deps-dylib`), so every binary, test and
  `_native` links it and `libstd.so` instead of its own copy of lance, DataFusion and
  arrow: a debug `fg` is 107 MB beside a 517 MB dylib, and rebuilding it after a change
  to `apps/fg` takes 1.5 s.
  `fg` and `_native` start outside Cargo and find both libraries through the RUNPATH that
  `crates/deps-dylib/rpath.rs` sets. Release builds link statically. A new third-party
  crate goes into `[workspace.dependencies]` and `crates/deps`: `fg-deps` then pins its
  features in every build, so `-p <crate>`, `--workspace` and maturin share one dylib.
- **Python packages** come from the uv cache (`~/.cache/uv`), shared by default. uv
  hard-links from it, so each worktree's `.venv` costs almost no disk. Each worktree has
  its own `.venv` (it holds that worktree's build of `fieldgraph._native`); never share
  one.
- **Worker environments** of a local node are keyed by the hash of their `uv.lock`, so
  all worktrees on a machine share them safely. Keep the default env cache.
- **Models and datasets** use the default Hugging Face cache (`HF_HOME`), shared.
- **Test stores** are temporary directories, never inside the repo and never shared.

## Coding rules

1. **Branch names must start with `claude/`.** This is a requirement for the CI to work.
2. **If you need a paragraph-long comment to justify why the workaround is OK, the code is
   wrong. Fix the code.**
3. After every code comment you write, ask yourself: "Is this information the next Claude
   would spend multiple tool calls trying to understand?" If the answer isn't clearly yes,
   the comment is noise. Delete it.
4. **The API is frozen.** Never add, rename or remove a public name, parameter, CLI
   command or system column without the owner's approval. When approved, change
   `docs/api/fieldgraph.pyi` and `docs/design.md` in the same change.
5. **A use case is never fixed with a new option.** Express it with the existing rules
   (`docs/design.md` §1, §9). If it cannot be, report the limit to the owner.
6. **Results depend only on what was read.** Placement and speed options never enter an
   op key or change an output.
7. **No per-row state in the coordinator.** Every queue is bounded. Nothing loads a whole
   table into memory.
8. **Do each piece of work once, and count the copies.** Arrow batches cross processes
   without copying. Rows never go one by one through Python when a batch works.
9. **The common case pays zero for rare features.** Decide once at setup, not per row.
10. **Make invalid states unrepresentable.** Use enums over bools and pairs of `Option`s,
    and `Option` over sentinels.
11. **Every option does what it claims or fails loudly,** at definition time, before any
    work starts.
12. **No toggles, legacy flags or compatibility shims.** The project has no users yet: a
    rename or a change of behavior happens everywhere at once.
13. **Performance claims need numbers** from `benches/`, before and after, for every
    input class measured.
14. **All changes are tested.** A test for a bug must fail without the fix. Never wait with
    `sleep`: wait for the condition, with a deadline.
15. **Follow the neighboring code:** its naming, idioms and comment density.
16. **Be humble and honest.** Never overstate what you did or what works, in commits, PRs
    or messages. If a test failed or a step was skipped, say so.

## Cleaning up

- Delete dead code, unused parameters, commented-out code and stale TODOs in the same
  change that makes them dead.
- When an approach changes mid-task, remove all of the old one: code, tests, docs and
  comments.
- Scratch files, logs and test outputs live outside the repo. Nothing temporary is
  committed.
- No debug prints or temporary logging left behind.
- No empty directories or placeholder files. A directory exists when its code does.
- Before finishing: `cargo fmt`, `cargo clippy`, `ruff`, the relevant tests, and a
  `git status` with no stray files.

## Docs

`docs/` holds:
- `docs/design.md` - What Fieldgraph does: the model, semantics, cache contract, protocol,
  execution, use cases, limits, build order. The spec that code is checked against.
- `docs/architecture.md` - The same design as box diagrams, and use cases line by line.
- `docs/api/fieldgraph.pyi` - The frozen end-user API, the single source of truth for every
  public name and signature.
- `docs/comparisons/` - Comparisons with other systems.
- `docs/features/<name>.md` - Internals of one feature, only when code comments are not
  enough.

Rules:
- **Write the current design as if it had always been this way.** No "now", "new",
  "previously", "changed", "v2" or history. History lives in git.
- **Sweep the same change for everything describing the old state:** docs, comments,
  this file's layout list, CLI help, error hints, examples and the API stub. A doc that
  contradicts the code is a bug, not a nit.
- **One fact, one place.** Link to it instead of repeating it. Names and signatures come
  from the API stub; `docs/design.md` refers to it.
- **Verify every claim by running it.** Run snippets as written; check option names and
  defaults against the code; check that links resolve.
- **Status is honest.** Mark what is not implemented. No performance claim without a
  measurement.
- **Removed means removed.** A dropped feature disappears from the docs; it is listed in
  `docs/design.md` §10 only if it was deliberately left out.
- **Voice:**
  - short sentences, one point each, with the actor named in active voice
  - present tense
  - lists over long paragraphs
  - concrete numbers
  - no "easy", "simple", "just" or marketing words
- **Diagrams are box drawings** in fenced code blocks, with columns aligned. Never
  Mermaid.
- Every doc opens with a paragraph saying what it covers.
