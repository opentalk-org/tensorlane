# Development

This chapter is for contributors. It covers the repository layout, the toolchain and dev shells, how to build the CLI and the Python extension, the test suites, the gates every change must pass and their current status, the line budgets, the contribution rules from AGENTS.md, the Nix packages, and a catalog of the examples. For the runtime design, see [architecture.md](architecture.md); for first steps as a user, see [getting-started.md](getting-started.md).

## Repository layout

| Path | Contents |
|---|---|
| `crates/` | The Rust workspace: runtime, CLI, Python extension (table below) |
| `python/` | The `fieldgraph` Python package (`python/fieldgraph`: client API and worker), its `pyproject.toml` and `uv.lock`, and Python unit tests (`python/tests`) |
| `tests/` | Python integration tests through the public API |
| `benches/speed/` | Opt-in speed suite |
| `tools/` | Run IDE server and front end (`run_ide*.py`, `ide/`), line-budget checker (`budget.py`), GPU node autoscaler (`autoscaler.py`); see [tools.md](tools.md) |
| `editors/vscode-tlane/` | VS Code extension, with committed `.vsix` packages |
| `editors/tree-sitter-tlane/` | Tree-sitter grammar and queries for `.tlane`/`.trun`/`.tvar`, with its corpus check ([tools.md](tools.md#tree-sitter-grammar)) |
| `editors/nvim/` | Neovim package: filetype, `fg lsp`, Tree-sitter highlighting ([tools.md](tools.md#neovim)) |
| `skills/fieldgraph/` | Agent skill |
| `examples/` | Example pipelines (catalog below) |
| `docs/` | Design documents and the API stub `docs/api/fieldgraph.pyi` |
| `manual/` | This manual |
| `nix/` | `packages.nix`: crane builds of `fg`, the wheel and the Python package, and CI checks |
| `flake.nix`, `flake.lock` | Dev shells, packages, checks |
| `Cargo.toml`, `Cargo.lock` | Workspace, shared dependency versions, lints, profiles |
| `rust-toolchain.toml` | Rust 1.99.1 with `clippy` and `rustfmt` |
| `.cargo/config.toml` | Links x86_64 Linux with `clang` and `mold`; clears `rustc-wrapper` |
| `rustfmt.toml` | `max_width = 110`, `use_small_heuristics = "Max"` |
| `ruff.toml` | Extends `python/pyproject.toml` (line length 110, Python 3.11 target); excludes `docs` and `examples/pipelines` |
| `budget.toml` | Line budgets |
| `AGENTS.md` (`CLAUDE.md` is a symlink) | Contributor and agent rules |
| `target/`, `.dnvr/`, `.direnv/`, `python/.venv/` | Build output and local state, git-ignored |

Crates:

| Crate | Role |
|---|---|
| `fg` | The `fg` CLI binary: client commands, `fg cluster server`, `fg cluster node`, `fg lsp` |
| `fg-py` | `fieldgraph._native`, the PyO3 extension (abi3, Python 3.11+): local runtime, cluster client, worker link, `lsp_query` |
| `fg-embed` | Local mode: coordinator and node in one process; the first opener of a store hosts it (`host.lock`), later openers dial its socket |
| `fg-coordinator` | Planning, leases, commit rounds, edits, jobs, fences, notices, control RPCs, SQL serving, cache admin and GC |
| `fg-node` | Node role: engine and drivers, publish, upload window, worker processes and their environments (uv), budgets, GPUs |
| `fg-store` | Storage I/O: object store, disk cache, Lance group and edge files, external Parquet roots, catalog, compaction, index, SQL, leases, auth, sealing |
| `fg-lane` | `.tlane`/`.trun`/`.tvar` lexer, parser, resolver, Python AST inspector, checker, IR lowering, formatter, language server |
| `fg-link` | Transport: credit-controlled, ordered, exactly-once streams over memory, Unix-socket (memfd) and TCP+TLS carriers |
| `fg-logic` | Pure shared rules: graph IR, op and cell keys, refusals, positions and merges, commit closure, decisions |
| `fg-model` | Pure layouts: ids, positions, keys, file formats, catalog rows, messages, errors, config |
| `fg-deps` | Re-exports every third-party crate of the workspace except `pyo3` and `arrow-pyarrow` |
| `fg-deps-dylib` | Builds `fg-deps` as `libfg_deps_dylib.so` for debug builds; excluded from the workspace members |
| `fg-testkit` | Test helpers (dev-dependency only) and the request-count targets `requests.txt` |

```text
        fg (CLI)                fg-py (fieldgraph._native)
            └──────────┬──────────────┘
                    fg-embed
     ┌─────────────┬───┴──────────┬──────────────┐
fg-coordinator   fg-node        fg-lane          │
     ├──────┬──────┤               │              │
     │  fg-store   │               │              │
     ├──────┴── fg-link            │              │
     └──────────── fg-logic ───────┘              │
                       │                          │
                   fg-model ◄────────── every crate
                       │ debug builds
                fg-deps-dylib ── fg-deps (third-party crates)
```

Code: Cargo.toml, crates/*/Cargo.toml, crates/*/src/lib.rs

## Toolchain and dev shell

The flake defines two dnvr dev shells over the same tools:

| Tool | Version or source |
|---|---|
| Rust | 1.99.1 from `rust-toolchain.toml` through rust-overlay, with `clippy`, `rustfmt`, `rust-src`, `rust-analyzer` |
| Python | 3.13 (`pyproject.toml` accepts 3.11.4 and later) |
| uv, ruff, ty, maturin | nixpkgs |
| clang, mold | nixpkgs, Linux only; required by `.cargo/config.toml` on x86_64 Linux |
| pkg-config, sqlite, nixfmt | nixpkgs |

```sh
nix develop               # default shell: tools plus the Run IDE process
nix develop .#cluster     # same tools plus a local coordinator and one node
```

With direnv, an `.envrc` containing `use flake` loads the default shell on `cd`. The checkout's `.envrc` also sets `nix_direnv_manual_reload`, so the shell is reloaded only when you run `nix-direnv-reload`. `.envrc` is git-ignored.

Both shells set:

| Variable | Value | Why |
|---|---|---|
| `PATH` | `$DNVR_ROOT/target/debug` first | The dev build of `fg`. `fg` is also a bash and zsh builtin, so scripts call it by path |
| `UV_PYTHON`, `UV_PYTHON_DOWNLOADS=never`, `UV_PYTHON_PREFERENCE=only-system` | The shell's Python | uv never downloads a Python |
| `LD_LIBRARY_PATH` | libstdc++ and zlib (Linux) | Wheels such as pyarrow and torch link them, and NixOS keeps them off the default path |
| `FG_IDE_STORE` | `$DNVR_ROOT/.dnvr/fg/store` | Store of the `ide` process |
| `FG_CLUSTER_STORE` | `$DNVR_ROOT/.dnvr/fg/cluster` | Store of the cluster shell's processes |

The `cluster` shell adds `FG_CLUSTER=127.0.0.1:7700` and `FG_CA=$DNVR_ROOT/.dnvr/fg/coordinator/.fieldgraph/server/ca.pem`, so `fg` commands and `fg.project(...)` in that shell talk to the local coordinator.

`dnvr` runs the shell's scripts and processes. Scripts are also on `PATH` under their own names.

| Command | What it does |
|---|---|
| `dnvr build` | `cargo build`, then `uv sync --project python` |
| `dnvr lint` | `cargo fmt --check`, clippy with `-D warnings`, `python3 tools/budget.py`, `ruff check .`, `ruff format --check .`, `editors/tree-sitter-tlane/check-corpus.sh` |
| `dnvr run-tests` | `cargo test`, `uv sync --project python`, `uv run --project python pytest -n 4 tests` |
| `dnvr up [--runner tmux\|rex]` | Starts the shell's processes (tmux by default; rex inside a Rex session) |
| `dnvr down` | Stops them |
| `dnvr restart <process>` | Restarts one process |
| `dnvr ps` | Process status (pid and liveness) |
| `dnvr logs [-f] [-n LINES] [--ansi] <process>` | Process logs |
| `dnvr completions <bash\|zsh\|fish\|nushell>` | Shell completions |

Processes:

| Shell | Process | Runs |
|---|---|---|
| default | `ide` | `python/.venv/bin/python tools/run_ide.py --store $FG_IDE_STORE --project dev --port 8790`; publishes its URL to dnvr state once it answers |
| cluster | `coordinator` | `fg cluster server --store $FG_CLUSTER_STORE` with `HOME=.dnvr/fg/coordinator` (where its CA lives) and `FG_LISTEN=127.0.0.1:7700`; publishes the `clients` and `nodes` addresses it prints |
| cluster | `node` | `fg cluster node --connect $FG_NODES` with `FG_STORE=$FG_CLUSTER_STORE`; `FG_NODES` is `dnvr://coordinator/nodes`, the coordinator's published node address |

The processes need `target/debug/fg` and, for the IDE, `python/.venv`: run `dnvr build` first.

Code: flake.nix, nix/packages.nix, rust-toolchain.toml, .cargo/config.toml

## Building

```sh
cargo build                     # target/debug/fg and every crate
uv sync --project python        # python/.venv with fieldgraph (editable) and fieldgraph._native
```

Never run `cargo` and `uv sync` (or maturin) at the same time; the next section explains why.

**Debug profile.** `[profile.dev]` builds workspace crates at `opt-level = 1` with line tables only, and every dependency at `opt-level = 1` without debug info. All `lance*` crates build at `opt-level = 3` without debug assertions or overflow checks. Lance's debug assertions reject states its release builds handle (lance#10219), and tests should see what ships.

**`libfg_deps_dylib.so`.** In debug builds every binary, test binary and the Python extension share one copy of the third-party crates instead of each linking its own:

- `fg-deps` re-exports the third-party crates. `fg-deps-dylib` builds it with `crate-type = ["dylib"]`.
- `fg-deps-dylib` stays out of the workspace members because Cargo passes `-C prefer-dynamic` only to a dylib that is not a member; without it, `std` is linked twice.
- `fg-model`, `fg-store` and `fg-coordinator` link it with `#[cfg(debug_assertions)] extern crate fg_deps_dylib`.
- The build script `crates/fg-deps-dylib/rpath.rs`, used by `fg` and `fg-py`, sets the RUNPATH of debug binaries to `$ORIGIN`, `target/debug/deps` and the toolchain's library directory, where `libstd-*.so` lives.

Consequences:

- `target/debug/fg` runs only from this checkout with this toolchain. Copying it elsewhere breaks it.
- `python/fieldgraph/_native.abi3.so` loads the shared library from `target/debug/deps`. A `cargo build` running during `uv sync` replaces that library under the extension being built, which is why the two must never overlap.
- `tools/budget.py` fails if `crates/fg-deps/Cargo.toml` misses a third-party workspace dependency.

`fg-coordinator` also names `fg_deps_dylib::fg_deps::…` paths outside `cfg(debug_assertions)` (for example `chains.rs`, `rows.rs`, `values.rs`). Release builds may therefore link the dylib too, without a RUNPATH (unverified).

**Release builds.** `cargo build --release` builds the release profile, which has no overrides (unverified as a working path; see the Nix packages below for the release build CI uses).

**Python extension.** `python/pyproject.toml` uses maturin as its build backend with `manifest-path = ../crates/fg-py/Cargo.toml`, module `fieldgraph._native`, feature `extension-module` and `profile = "dev"`. `uv sync --project python` builds it, installs `fieldgraph` in editable mode into `python/.venv`, and adds the `dev` dependency group: pytest, hypothesis, pytest-xdist, ruff, moto, CPU-only torch, pylance and pandas. Runtime dependencies are pyarrow, numpy, blake3 and cloudpickle.

Code: Cargo.toml, crates/fg-deps/, crates/fg-deps-dylib/, python/pyproject.toml

## Testing

AGENTS.md asks for tests before code: integration tests first, through the public API in `tests/` and across crates in `crates/*/tests/`, then unit tests for each product file.

```sh
cargo test                                         # Rust unit and integration tests
uv run --project python pytest -n 4 tests          # Python integration tests, embed mode
uv run --project python pytest -n 4 tests --modes embed,cluster
uv run --project python pytest python/tests        # Python unit tests (not part of dnvr run-tests)
```

### Rust unit tests

Each product file `src/<file>.rs` keeps its unit tests in `src/tests/<file>.rs`, included with:

```rust
#[cfg(test)]
#[path = "tests/<file>.rs"]
mod tests;
```

There is one `src/tests/` folder per crate (96 product files have one). Golden data lives next to the tests: `crates/fg-logic/src/tests/testdata/keys.jsonl` (op and cell keys) and `crates/fg-model/src/tests/testdata/` (wire formats). The Python unit tests read both, so Rust and Python must agree. `crates/fg/src/tests/cli_help.txt` pins the CLI help text.

### Crate integration tests

| Crate | Tests |
|---|---|
| `fg-coordinator` | `cache_gc_history` (pins, drops, GC and job history), `id_join` (opt-in `_id` merge-join speed check, `--ignored`), `jobs_snapshot_migration` |
| `fg-embed` | `branches_phase3`, `commit`, `fencing`, `follow`, `foreign_worker`, `hosting`, `joins`, `lifecycle`, `loops`, `maintenance`, `oom`, `overlay_phase2`, `refs_phase1`, `requests`, `requests_live`, `requests_ops`, `requests_shapes`, `streams`, `unified_ve`, `ve_contract`, `views` |
| `fg-link` | `carriers`, `tcp` |
| `fg-store` | `value_edge` |

Several `fg-embed` tests (`commit`, `streams`, `oom`, `foreign_worker`, the `requests*` tests) re-execute their own test binary as a worker under the `rust-test` launcher tag, so they need no Python. The `requests*` tests count store requests, catalog transactions and Link messages per action and compare them with the targets in `crates/fg-testkit/requests.txt`.

`fg-testkit` provides:

| Helper | Purpose |
|---|---|
| `FaultStore` | Wraps an `ObjectStore`, logs every request and injects `Unavailable`, `Deny`, `NotFound`, `Block` or `Delay` by operation and path prefix |
| `Counts`, `transactions`, `transaction_pages` | Request and SQLite transaction counts, and the targets of a `requests.txt` row |
| `TempStore` | Temporary store root wrapped in a `FaultStore` |
| `FakeClock`, `eventually` | Controlled time; wait for a condition with a deadline (never `sleep`) |
| `cases!`, `mvp` | Table-driven cases; MVP gating |

### Python tests

`python/tests` holds unit tests of the Python package: codec, argument binding, bundles, the code walker, the worker loop and streams, actor validation and the graph wrapper.

`tests/` holds the integration tests: assets, bytes and blob offload, the lane SDK, pruned job history, the Run IDE and its cache API, and worker parity. `tests/conftest.py` sets them up:

- **Modes.** The `p` fixture is parametrised by `--modes` (default `embed`). In `embed` mode it is `fg.project(name, store=<tmp>)` with `FG_COMMIT_INTERVAL_MS=200`. In `cluster` mode the `Cluster` fixture starts `fg cluster server` on free loopback ports and two nodes, `node-a` and `node-b`, each with its own `HOME` and `FG_HOST`, and `p` connects to it. Markers `embed_only` and `cluster_only` restrict a test to one mode.
- **Isolation.** An autouse fixture gives each test an empty `HOME` and XDG directories and its own `FG_SEAL_KEY_FILE`. It keeps the shared `UV_CACHE_DIR`, puts the `fg` under test first on `PATH`, and clears `FG_TOKEN`, `FG_CA`, `FG_CLUSTER`, `FG_STORE`, `FG_PROJECT` and `FG_NO_REGISTRY`.
- **Binary.** `FG_BIN` overrides `target/debug/fg`.
- **MVP gating.** `@pytest.mark.mvp(n)` skips a test while `n > FG_MVP` (default 5). `soak` marks long tests.
- **Helpers.** `wait_until`, `within`, `run_script`, `start_script`, `requires_gpu`, an `s3` fixture (moto server with request counting) and a `Relay`.
- **Scheduling.** `tests/hygiene_audit.py` orders slow tests first under xdist and audits error texts when the hygiene tests are present. It names test files that are not in the repository (`test_hygiene.py`, `test_tables.py` and others), so that audit never runs today.

### Speed suite

`benches/speed/` is opt-in and not collected by default:

```sh
uv run --project python pytest benches/speed -m speed -p no:cacheprovider
```

It measures what a user waits for against floors taken on the same machine:

- `test_latency`, `test_throughput`, `test_rtt`, `test_incremental`, `test_incremental_many`, `test_shapes`, `test_actor_follow`, `test_ops_overhead`, `test_link`: latency, throughput, round trips, incremental reruns, shapes, actors and follow mode, maintenance cost, Link throughput.
- `test_matrix`: the speed matrix over `shapes.py`.
- `test_soak`: memory and cost of long-lived deployments.

`_kit.py` provides a userspace TCP proxy that adds a 150 ms round trip without root, a local S3 server and the result records. `baselines.py` and `waits.py` hold the plain-script baselines and user functions.

| Variable | Default | Effect |
|---|---|---|
| `FG_SPEED_RESULTS` | `/tmp/fg-speed-results.jsonl` | Result records |
| `FG_SPEED_TSV` | `/tmp/fg-speed.tsv` | `<unix_ts>\t<check>\t<pct>` per check |
| `FG_SPEED_BUILD=release` | unset | Use `target-speed/release/fg` and suffix check names with `_release` |
| `FG_SPEED_SNAP` | repository | Where `test_ops_overhead` runs `cargo test --release` (into `target-speed`) |
| `FG_MATRIX_ROWS`, `FG_MATRIX_BYTES`, `FG_MATRIX_TIMEOUT` | 20000, 0, 45 | Matrix scale, row size, per-run timeout |
| `FG_INCREMENTAL_ROWS`, `FG_INCREMENTAL_CHAIN_ROWS` | 1000000, 200000 | Incremental rerun scale |
| `FG_INCREMENTAL_APPENDS`, `FG_INCREMENTAL_VERSIONS` | 5000, 5000 | Many-appends scale |

The suite's docstrings cite `docs/tests.md`, `docs/requests.md` and `benchmarks.md`, none of which exist in the repository. The request targets now live in `crates/fg-testkit/requests.txt`.

Code: crates/*/src/tests/, crates/*/tests/, crates/fg-testkit/, tests/conftest.py, tests/hygiene_audit.py, python/tests/, benches/speed/

## Gates and current status

Every change must pass these gates (AGENTS.md, `dnvr lint`, `dnvr run-tests`). Status at `f58b4edf`:

| Gate | Command | Status |
|---|---|---|
| Format | `cargo fmt --check` | Not run for this chapter |
| Clippy | `cargo clippy --workspace --all-targets -- -D warnings` | Not run for this chapter |
| Budgets | `python3 tools/budget.py` | Fails (next section) |
| Ruff lint | `uv run --project python ruff check .` | Fails: 9 findings in `examples/ckpt_evolution`, `examples/demo_rl` (including the undefined `pathlib` in `seed.py`), `examples/hf_corpus` and `tools/autoscaler.py` |
| Ruff format | `uv run --project python ruff format --check .` | Fails: 9 files, among them `tools/autoscaler.py`, `tools/run_ide_assets.py`, `tools/run_ide_cache.py`, `tools/run_ide_inspect.py`, `tools/run_ide_recipe.py`, `examples/hf_corpus/*.py`. Ruff 0.17 also formats Python blocks inside Markdown, so `manual/*.md` is checked too |
| Rust tests | `cargo test` | 689 passed, 14 failed (run on 2026-12-15; see [known-issues.md](known-issues.md)) |
| Python tests | `uv run --project python pytest -n 4 tests` | Not run for this chapter |

Workspace lints deny `clippy::all`, `clippy::mod_module_files` (no `mod.rs`) and `unsafe_op_in_unsafe_fn`.

The failing Rust tests:

| Crate | Test |
|---|---|
| `fg-coordinator` (unit) | `edits::tests::create_only_upsert_and_delete_where` |
| `fg-embed` (unit, `lane`) | `external_parquet_zero_copy_streams_diffs_and_guards_writes`, `global_naming_isolates_projects_guards_overwrites_and_supports_unquoted_sql_and_mv`, `prunes_unreachable_imported_tables_and_ops`, `inline_literal_auto_diffs_add_remove_change_and_noop`, `run_lowered_rejects_fallback_stores_and_persists_reaches_and_remote_bundle` |
| `fg-embed` (`maintenance`) | `compaction_never_touches_a_fragment_under_an_open_lease`, `compaction_swaps_files_and_remaps_entries_in_one_txn` |
| `fg-embed` (`requests`, `requests_live`, `requests_ops`, `requests_shapes`) | `local_…`, `live_…`, `ops_…`, `shape_requests_match_requests_md` (they read targets from `crates/fg-testkit/requests.txt`; cause not investigated) |
| `fg-embed` (`ve_contract`) | `gate_4_store_contains_only_ve_prefixes`, `gate_6_zero_swallowed_sqlite_errors_in_product_code` |

Code: AGENTS.md, flake.nix, Cargo.toml

## Line budgets

`budget.toml` sets the budgets and `tools/budget.py` enforces them. The script scans `crates/**/*.rs`, `python/**/*.py`, `tests/**/*.py` and `benches/**/*.py`, skipping `target` and `.venv`; `tools/` and `examples/` are not checked. A file counts as a test when it is named `tests.rs`, `*_tests.rs`, `test_*.py` or `conftest.py`, lies under a `tests/` directory, or lies in `crates/fg-testkit/` or `benches/`. Every line counts, comments and blanks included.

It fails when:

- any scanned file, product or test, exceeds `file_max = 400` lines;
- a product group exceeds its `[product]` budget. Groups are one per crate, `apps` (`fg`, `fg-py`, `fg-embed`, `fg-deps`, `fg-deps-dylib`) and `python` (`python/fieldgraph`);
- product lines exceed `cap = 55000`, or test lines exceed `test_cap = 40000`;
- a test file exceeds its planned size in `docs/tests.md`. That file does not exist, so this check is skipped and only the total applies;
- a `.rs` file contains `#[rustfmt::skip]`, or a `.py` file contains `# fmt: off` or `# fmt: skip`;
- a Python comprehension (list, set, dict or generator) has more than one `for` clause, or contains another comprehension or a walrus (`:=`) anywhere inside it ("write a loop");
- `crates/fg-deps/Cargo.toml` misses a third-party workspace dependency other than `pyo3` and `arrow-pyarrow`.

It warns about product files under 150 lines, except `lib.rs`, `main.rs`, `build.rs`, `__init__.py` and build scripts, so you can merge them by topic. `target = 45000` is only printed.

Current output (exit 1):

| Group | Lines | Budget |
|---|---|---|
| fg-model | 3,524 | 2,900 |
| fg-logic | 3,123 | 2,980 |
| fg-lane | 13,348 | 3,500 |
| fg-link | 1,659 | 2,130 |
| fg-store | 6,714 | 8,930 |
| fg-coordinator | 16,013 | 8,250 |
| fg-node | 18,960 | 14,575 |
| apps | 7,726 | 3,600 |
| python | 3,599 | 3,565 |
| **product** | **74,666** | **55,000 cap** |
| tests | 36,280 | 40,000 |

In addition: 36 files over 400 lines (product, test and bench files), 9 nested comprehensions (`python/fieldgraph/cache.py`, `python/fieldgraph/codec.py`, `tests/test_run_ide.py`, `tests/test_worker_parity.py`), and 17 small-file warnings. AGENTS.md states a 50,000-line hard cap; `budget.toml` says 55,000, and the script uses `budget.toml`.

Code: tools/budget.py, budget.toml

## Contribution rules

AGENTS.md (also `CLAUDE.md`) binds human and agent contributors. In summary:

- **Workflow.** Work in the single checkout on `main` or a `claude/` branch (CI PR branches start with `claude/`); never use git worktrees. Never run `cargo` and `uv sync`/maturin concurrently. Do not set `CARGO_HOME` or `RUSTC_WRAPPER`.
- **Tests first.** Integration tests, then unit tests in `src/tests/<file>.rs`. Every change is tested, and a bug test must fail without its fix. Wait for conditions with a deadline, never with `sleep`.
- **Size.** Files are 150–400 lines, merged by topic, with no `mod.rs`. Product code has a hard cap; an overrun stops work for a simplification.
- **API.** The public Python API, CLI commands and system columns are frozen. Changes need owner approval and an update of `docs/api/fieldgraph.pyi` and `docs/design.md` together. Never fix a use case with a new option; generalise the model.
- **Model.** Results depend only on what was read, and placement or speed options never enter an op key. There is no per-row state in the coordinator, every queue is bounded, and nothing loads a whole table into memory. Arrow batches cross processes without copying. Invalid states are unrepresentable; fail loudly at definition time; no legacy shims. Reuse a library before writing a format or codec.
- **Language.** No custom query language (filtering, joins and aggregation are SQL). No appending columns to a table from outside its definition. Each table is defined once, in one place.
- **Sweep every surface.** A syntax, option or CLI change updates `fg-lane` (parser, checker, language server), `fg-embed`/`fg-node`, the `fg` CLI, `editors/vscode-tlane` (grammar, snippets, hover docs, commands) and `skills/fieldgraph/` in the same change.
- **Honesty.** Never overstate what works. Verify invariants on the real checker and runtime paths, not by a passing `fg check`. Milestones need an independent verifier. Agents end implementation replies with a cited verification list and an assumptions list.
- **Docs and comments.** Docs are concise and present-tense, one fact in one place; stale docs, dead code and dead tests go in the same change. Diagrams use box drawing, never Mermaid. A workaround that needs a paragraph-long comment means the code should be fixed instead.

Code: AGENTS.md

## Nix packages and checks

`nix/packages.nix` builds release artifacts with crane from one shared dependency build (`buildDepsOnly`). The sources are `Cargo.toml`, `Cargo.lock`, `.cargo` and `crates/`; the wheel also includes `python/` without `.venv`, `.so` and `.pyc` files.

| Output | What it is |
|---|---|
| `packages.fg` (also `default`) | `cargo build --release --locked -p fg`, wrapped so `uv` is on `PATH` and workers use a bundled Python with `fieldgraph` unless `FG_PYTHON` or `VIRTUAL_ENV` is set |
| `packages.fieldgraph-wheel` | `maturin build --offline --release --compatibility linux --auditwheel skip` for the shell's Python |
| `packages.fieldgraph` | The wheel as a Python package (pyarrow, numpy, blake3, cloudpickle), with an import check |
| `packages.tree-sitter-tlane` | The Tree-sitter parser library (`tree-sitter.buildGrammar`) |
| `packages.tlane-nvim` | `editors/nvim` with the parser and queries in place |
| `checks.fmt` | `cargoFmt` |
| `checks.clippy` | `cargoClippy --workspace --all-targets -- -D warnings` |
| `checks.fg`, `checks.fieldgraph` | The packages above |
| `checks.tree-sitter-tlane` | `tree-sitter test` and `check-corpus.sh` on the grammar |
| `formatter` | `nixfmt` (`nix fmt`) |

```sh
nix build .#fg
nix flake check
```

Nix builds skip tests, because worker environments need uv and network access; tests run in the dev shell. Systems: `x86_64-linux`, `aarch64-linux`, `aarch64-darwin`. The packages have not yet built successfully end to end (unverified).

Code: flake.nix, nix/packages.nix

## Examples

The examples double as smoke tests of the language and runtime. Every `.trun` passes `fg check`, except `ckpt_evolution`. "Runs as-is" below records a run on a copy of the example with the debug build at `f58b4edf`. The `basics/` and `pipelines/` scripts drive the Python API and create their stores in a temporary directory:

```sh
fg check examples/basics/cache.trun
python/.venv/bin/python examples/basics/cache.py
python/.venv/bin/python examples/pipelines/finance/p1_small_order_proto.py
```

Set `FG_NO_REGISTRY=1` to keep those temporary stores out of `~/.fieldgraph/projects`.

### Top-level examples

| Example | Demonstrates | Runs as-is |
|---|---|---|
| [`start/`](../examples/start/) | The minimal project: an `fg.toml` source alias (`ops:clean.py`), an inline `.tvar` seed, `store = env("FG_STORE", default = "./store")` | Yes: `fg run pipeline.trun`. It is untracked in git, and its default store is `./store` inside the example |
| [`basics/cache`](../examples/basics/) | Op keys come from reached code: an edit recomputes, a revert is a cache hit, `Batch` tuning changes nothing | Yes with `python cache.py`. `fg run cache.trun` fails because only the script inserts the seed rows |
| `basics/failures` | Per-row failures, retries, `fg.errors`, a fix with `keep` and a `refresh` slice | No: `failures.py` stops at line 61 with "No field named half" |
| `basics/shapes` | 1→N, 1→1, a SQL view, an N→1 value | Yes with `python shapes.py`; `fg run` lacks seed rows |
| `basics/train` | A generator training op, typed multi-yield split, `resume=` state, appends continuing from it | Yes with `python train.py`; `fg run train.trun` exits 0 and materializes nothing |
| [`demo_rl/`](../examples/demo_rl/) | Speech data prep, SFT and online GRPO: all four tiers, `fn`, `secret()`, a `by=` resume stream, views, an actor, `loop`, worker pools, tags | No. `seed.py` fails (`pathlib` not imported, line 91). `fg run dev.trun` needs the `HF_TOKEN` secret, then hangs with its `worker` blocks; without them it fails with "_id … written twice" |
| [`hn_corpus/`](../examples/hn_corpus/) | Live Hacker News NLP: async fetches, `concurrency` and `retries` tuning, SQL views, a stream value, `typeddict` codegen | Only `python run.py` with `FG_STORE` set and network access (job ends `partial`). The default store is an S3 bucket. `fg run pipeline.trun` fails with "No field named word_count": the `.trun` has no `vars` line, `dev.tvar` is not a valid seed, and `stories.jsonl` has no `id` |
| [`hf_corpus/`](../examples/hf_corpus/) | 1→N fetches from ten Hugging Face datasets, SQL-filtered branches, LEFT JOIN views, schema evolution over simulated days, a steady-state rerun with no op calls | Needs network: `python simulate_evolution.py`. It deletes and recreates `examples/hf_corpus/store`, ignores `FG_STORE`, rewrites its own `.tlane` and `ops.py` while running, and writes `.hf_cache/` |
| [`ckpt_evolution/`](../examples/ckpt_evolution/) | A PyTorch checkpoint as a `bytes` column; inserting a converter op instead of retraining | No. `pipeline.tlane` imports from `/home/coder/projects/fieldgraph/…`, so `fg check` fails. `run_evolution.py` stops at an assertion (line 171) and rewrites `ops.py` without restoring it |

### `pipelines/`

`examples/pipelines/<domain>/<name>.{tlane,trun,py}`: 36 end-to-end pipelines. Each `.py` defines seed data, runs targets through the Python API and prints measurements. All pass `fg check`, and ruff does not lint them. 34 run as-is with `python <name>.py`. Most scripts run only some of their `.trun` targets and phases: none runs a `follow` target, and many docstrings describe actor, crash and follow phases that `main()` no longer runs.

| Pipeline | Demonstrates | Runs as-is |
|---|---|---|
| `finance/p1_quant_signal_research` | `by="ticker"` resume stream, batched z-scores, async, 1→N signals, join and P&L views, a Sharpe value, `limit` | Yes |
| `finance/p1_small_order_proto` | Order enrichment with three ops: cold and warm runs, a single-use diagnostic op, overwrite, append | Yes |
| `finance/p2_fraud_triage_14ops` | Batched ops, async enrichment, flaky-gateway retries, poison rows in `fg.errors`, 1→N, three views | Yes |
| `finance/p2_montecarlo_stress_test` | 1→N scenario fan-out, CPU-heavy numpy risk, async retries, bad rows | Yes (about 2 minutes) |
| `finance/pipeline1_customs` | HS-code classification with three ops and a duty value | Yes |
| `finance/pipeline1_sql_clearing` | Double-entry clearing with eleven SQL views including a self-join; `.tvar` seeds | Yes with the script; plain `fg run` fails ("No field named t1.buyer_id") |
| `ml/p1_rag_doc_ingestion` | Variable-size documents and blobs, async, 1→N chunking, batched embeddings, indexed views | Yes |
| `ml/p3_feature_dag_100ops` | A wide feature DAG; the `.tlane` holds 40 of the 102 ops the script describes | Yes |
| `ml/p3_ml_notebook_churn` | Notebook-style iteration, a class op with `init=`, train and validation views, evaluation values | Yes |
| `ml/pipeline1_active_learning_loop` | A `loop` feedback cycle, multi-type yields with resume, a tensor field | Yes |
| `ml/pipeline1_adtech_graph_composition` | Per-region `fn` composition, `by=` streams, views | No: "tier1 sql: Schema error: No field named impressions" |
| `ml/pipeline2_checkpoint_blobs_gc` | A checkpointed trainer, tensors and blobs, resume after `SIGKILL` | Yes |
| `ml/pipeline2_multimodal_blobs` | Binary and directory blobs, zip archives | Yes |
| `bio/p1_clinical_pk_screening` | PK screening with three ops, a view, a worker pool | Yes |
| `bio/p1_genomics_100op` | A 107-op annotation DAG with fan-out and fan-in | Yes alone (about 30 s); its 60 s `job.wait` can time out on a loaded machine |
| `bio/p1_genomics_pgx` | Batched ops, a class op with `init=`, async, 1→N, N→1, `by="gene"`, views | Yes |
| `bio/p2_genomic_wes_pipeline` | Binary FASTQ payloads, a multi-writer table, `by="chrom"` resume, `limit`, `keep` and `refresh` | Yes |
| `bio/pipeline3_genomics` | Chained 1→N, async, a window-function view, `keep` and `refresh` | Yes |
| `geospatial_robotics/p2_eo_satellite` | Raster blobs, a class op with `init=`, a co-located group, async, 1→N patches | Yes |
| `geospatial_robotics/p2_satellite_wip` | Variable rasters, cost batching (`max_cost`), retries, OOM split | Yes |
| `geospatial_robotics/p3_aviation_streaming` | `by="airport"` resume, an actor, `loop`, a follow target | Yes (one target) |
| `geospatial_robotics/p3_maritime_routing_and_dispatch` | Async, an `fn` group, cost batching, an actor, a follow worker | Yes (one target) |
| `geospatial_robotics/p3_robotics_fleet` | A multi-writer table from three feeds, an actor, `limit`, `keep`, `refresh`, follow | Yes (one target, 300 rows) |
| `geospatial_robotics/pipeline2_earth_obs` | Two co-located groups, cost batching, blobs | Yes |
| `data_ops/p1_iot_telemetry_20k` | 20,000 rows, batched FFT, async, `by="device_id"` resume, `keep` | Yes; its log shows thousands of cascading `TypeError` rows |
| `data_ops/p2_resilient_crawler_etl` | Flaky fetches, timeouts, OOM batch-split recovery, `refresh` | Yes |
| `data_ops/p3_live_ticket_triage` | `by="team"` stream, a follow target, overwrite | Yes (non-follow target) |
| `data_ops/p3_multisource_logs_merge` | Three sources merged by multiple writers, wide payloads | Yes |
| `data_ops/pipeline1_kg_crud_evolution` | A knowledge-graph indexer under CRUD churn | Yes (first phase) |
| `data_ops/pipeline2_supply_chain_chaos` | Skewed batches, crashes, a tight worker pool | Yes; writes to `/tmp` |
| `runtime/p2_incident_actors_workflow` | A stateful actor, a dedup stream, `limit` then a full run | Yes |
| `runtime/pipeline2_live_follow` | A follow-mode clearing pipeline with a `.tvar` | Yes; runs only the finite catch-up target |
| `runtime/pipeline3_actors_concurrency` | Five actors, concurrent jobs | Yes |
| `runtime/pipeline3_async_chaos` | Async retries and timeouts, `keep` and `refresh` | Yes |
| `runtime/pipeline3_multiprocess_ops` | Cold restarts and worker lifecycle | Yes |
| `runtime/pipeline3_reducers_keep_refresh_actor` | Value reducers, `limit`, partial failures, `keep`, `refresh`, an actor | Yes (5 of 12 targets); writes to `/tmp` |

`examples/README.md` lists only `basics/`, `demo_rl/` and `pipelines/`. Its per-domain lists leave out three pipelines (`p3_ml_notebook_churn`, `p2_satellite_wip`, `p2_incident_actors_workflow`). It calls the order-enrichment prototype an "order-book proto" and the 40-op feature DAG a "100-op" one.

Code: examples/, examples/README.md
