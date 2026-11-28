Fieldgraph is a streaming dataflow and ML pipeline framework: ordered, versioned Lance tables; Python and SQL nodes that turn tables into tables; a per-cell cache; SQL over everything. The runtime is Rust; Python appears only in the client API, op-key hashing, and workers.

Read [docs/design.md](docs/design.md), [docs/architecture.md](docs/architecture.md), and the frozen API stub [docs/api/fieldgraph.pyi](docs/api/fieldgraph.pyi).

## Repository Layout

The active v2 workspace is rooted at `next/Cargo.toml` (with shared dependency dylib crates at `crates/deps` and `crates/deps-dylib`):

- `next/crates/core/` (`fg-core`) — ids, BLAKE3 keys, errors, config, memory budgets, `fg update`
- `next/crates/protocol/` (`fg-protocol`) — FGP framing, pipes, shared-memory/Unix/TCP-TLS transport, WAN/loopback TCP liveness
- `next/crates/graph/` (`fg-graph`) — graph specs, shapes, `RecipeConflict`, streaming resume rules
- `next/crates/store/` (`fg-store`) — Lance tables, object store (`BlockCache`, multipart `StorePut`), catalog (Postgres/SQLite), auth, op caches, DataFusion SQL, system tables, size-tiered indexes, GC, partitions
- `next/crates/coordinator/` (`fg-coordinator`) — `fg server`: planning, leases, commit sequencing, background compaction/indexing/GC, secrets
- `next/crates/node/` (`fg-node`) — `fg node`: stage pipelines, `ExpandOp`, `Batch` dynamic batching, worker pool (`process`/`docker`/`k3s`), `NodePublisher`
- `next/apps/fg/` — `fg` CLI binary (`fg-next`) dispatching `server`, `node`, `worker`, `sql`, `graph`, `wait`, `gc`, `token`, `store`, `share`, `secret`, `project`, `update`
- `next/apps/py/` + `next/python/` — PyO3 extension `fieldgraph._native` and Python package (`__init__.pyi` mirrors `docs/api/fieldgraph.pyi`)
- `next/tests/` — end-to-end acceptance tests (test mode `[tm]` and local cluster `[lc]`)
- `skills/fieldgraph/` — agent skill (`SKILL.md` + `references/`; code blocks tested by `test_sql.py`)
- `deploy/`, `examples/`, `benches/`, `docs/`

Dependencies point strictly one way: `apps` -> `coordinator`, `node` -> `store` -> `graph` -> `protocol` -> `core`. `node` never depends on `coordinator` or vice versa.

## Core Requirements

1. Store metrics, checkpoints, and complete run history (code, config, inputs, outputs).
2. Serve data with SQL (`DataFusion`) over tables and system tables.
3. Smart per-cell cache and smart networking across local and remote nodes for stateless or stateful Python functions (1→1, 1→N, N→M, N→1, actors, feedback loops).
4. Ultrafast (Rust everywhere possible), resilient to failures, dynamic batching with OOM split/retry, end-to-end streaming, scaling to 10–100 machines and 50M–1B objects.
5. Stable, minimal, general API (`docs/api/fieldgraph.pyi`): no predefined training schemas, no artificial primitives, SQL over Python helpers, client never materializes full tables (except `p.get` and `Future.result`).
6. Automatic op keys from reached code and package versions; placement/batching options never invalidate cache.
7. Runs as plain processes, Docker containers, or k3s pods sharing a uv cache.
8. Markdown diagrams use box drawings, never Mermaid.

## Building and Testing

```sh
cd next
cargo build
cargo test -p fg-protocol -p fg-store -p fg-node -p fg-coordinator
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --check
uv sync --project python                                   # builds fieldgraph._native (never run concurrently with cargo!)
uv run --project python pytest -n 4 --dist worksteal tests # acceptance tests
uv run --project python ruff check . && uv run --project python ruff format --check .
```

- **Never use git worktrees.** Work in the single checkout on `main` or a `claude/` branch.
- **Never run `cargo` and `uv sync`/maturin concurrently.**
- **Do not set `CARGO_HOME` or `RUSTC_WRAPPER`.** Debug builds link third-party crates via `libfg_deps_dylib.so` with `mold`.
- When running `[lc]` pytest tests on a host with `~/.fieldgraph/credentials`, override `HOME=/tmp/fg-test-home XDG_CACHE_HOME=~/.cache UV_CACHE_DIR=~/.cache/uv` so local clusters do not pick up production tokens.
- Keep unit tests in `#[cfg(test)] mod tests` beside the code; acceptance tests go in `next/tests/`.

## Coding Rules

1. **Branch names for CI PRs start with `claude/`.**
2. **If a workaround needs a paragraph-long comment, fix the code instead.** Keep comments only when they save multiple tool calls of investigation.
3. **The API is frozen.** Never add, rename, or remove a public name, parameter, CLI command, or system column without owner approval; when approved, update `docs/api/fieldgraph.pyi` and `docs/design.md` together.
4. **Never fix a use case with a new option.** Generalize the model instead.
5. **Results depend only on what was read.** Placement and speed options never enter an op key.
6. **No per-row state in the coordinator.** Every queue is bounded. Nothing loads a whole table into memory.
7. **Do each piece of work once, and count copies.** Arrow batches cross processes without copying; prefer batches over row-by-row Python.
8. **Make invalid states unrepresentable** (enums over bools/nested Options). Fail loudly at definition time. No legacy shims.
9. **Test every change.** A bug test must fail without the fix. Never wait with `sleep` — wait for the condition with a deadline.
10. **Be humble and honest.** Never overstate what works or skip reporting failures.
11. **Keep docs concise and present-tense.** One fact in one place; delete dead code, dead tests, and stale docs in the same change.
