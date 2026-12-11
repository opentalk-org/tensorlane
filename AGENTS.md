Fieldgraph is a streaming dataflow and ML pipeline framework: ordered, versioned Lance tables; Python and SQL nodes that turn tables into tables; a per-cell cache; SQL over everything. The runtime is Rust; Python appears only in the client API, op-key hashing, and workers.

Read [docs/design.md](docs/design.md), [docs/architecture.md](docs/architecture.md), and the frozen API stub [docs/api/fieldgraph.pyi](docs/api/fieldgraph.pyi).

## Repository Layout

The runtime is being rewritten from scratch at the repository root, MVP by MVP ([docs/plan.md](docs/plan.md)). The old code is outside the repository and is not a reference. Only `docs/` defines behaviour:

- `docs/api/fieldgraph.pyi`: the frozen API; `docs/contract/`: required behaviour; `docs/design.md`, `docs/architecture.md`, `docs/invariants.md`: requirements.
- `docs/core-model.md`: target design, crate layout and line budgets. `docs/plan.md`: MVP order and rules.
- `docs/reduction/`: inventories of the old code, redesign proposals and reviews (history, not requirements).

## Core Requirements

1. Store metrics, checkpoints, and complete run history (code, config, inputs, outputs).
2. Serve data with SQL (`DataFusion`) over tables and system tables.
3. Smart per-cell cache and smart networking across local and remote nodes for stateless or stateful Python functions (1→1, 1→N, N→M, N→1, actors, feedback loops).
4. Ultrafast (Rust everywhere possible), resilient to failures, dynamic batching with OOM split/retry, end-to-end streaming, scaling to 10–100 machines and 50M–1B objects.
5. Stable, minimal, general API (`docs/api/fieldgraph.pyi`): no predefined training schemas, no artificial primitives, SQL over Python helpers, client never materializes full tables (except `p.get` and `Future.result`).
6. Automatic op keys from reached code and package versions; placement/batching options never invalidate cache.
7. Workers are plain processes; Docker and k3s only package `fg node`. Processes share a uv cache.
8. Markdown diagrams use box drawings, never Mermaid.

## Building and Testing

```sh
cargo build
cargo test                                       # unit (--lib) and Rust integration (--tests)
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --check
python3 tools/budget.py                          # line budgets: budget.toml and docs/tests.md
uv sync --project python                         # builds fieldgraph._native (never concurrently with cargo)
uv run --project python pytest -n 4 tests        # Python integration
uv run --project python ruff check . && uv run --project python ruff format --check .
```

Layout: `crates/fg-*` (see docs/core-model.md §1.1), `crates/fg-testkit` (test helpers), `python/fieldgraph` (client and worker), `tests/` (Python integration), `benches/speed/` (opt-in speed suite).

- **Never use git worktrees.** Work in the single checkout on `main` or a `claude/` branch.
- **Never run `cargo` and `uv sync`/maturin concurrently.**
- **Do not set `CARGO_HOME` or `RUSTC_WRAPPER`.**
- **TDD with integration and unit tests**, always before the code: integration tests for the whole MVP first (`tests/` through the public API, `crates/*/tests/` across crates), then unit tests (`src/tests/<file>.rs` for each product file) before each module. See [docs/plan.md](docs/plan.md).
- **Hard cap: 50,000 product lines** (tests excluded), max 400 lines per file. An overrun stops work for a simplification; the cap never rises.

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
12. **Reuse a library before writing a format or codec** (Arrow, `arrow-row` in memory only, Lance, `sqlx`, `serde`). Hand-write one only when no library meets the speed or layout need, and say why in the module doc.
13. **Files are 150–400 lines: merge small modules by topic; one `src/tests/` folder per crate; no `mod.rs`.**
14. **Verify invariants end-to-end; never rationalize loopholes.** A passing `fg check` or test suite does not prove a rule is enforced — check the actual checker/runtime path for bypasses (e.g., auto-scraping hand-written Python types, legacy fallbacks) before claiming an invariant holds or explaining away existing code as intended.
15. **Sweep every surface on language/CLI changes.** Any syntax, option, or CLI change must update `fg-lane` (parser/checker/LSP), `fg-embed`/`fg-node`, `fg` CLI, `editors/vscode-tlane` (grammar/snippets/hover docs/commands), and `skills/fieldgraph/` in the same change.
16. **End every implementation response with a numbered cited verification list and a numbered assumptions list.** For each implemented item, write one numbered line citing the user's request/agreement and confirming you checked and verified it was implemented (`1. "<user prompt/agreement>" - I checked and verified it was implemented: ...`), followed at the end by:
    ```text
    I guessed and assumed:
    1. <assumption 1 (single line)>
    2. <assumption 2 (single line)>
    ```
17. **Mandatory pre-report verification & zero silent skips on milestones.** Never report a milestone complete until an independent full-read verifier (checked with random verbatim line quotes verified against disk) returns 0 FAIL / 0 PARTIAL on all milestone items. Never skip a checklist item into `I guessed and assumed` — if it conflicts with an existing test, stop and report the conflict. After any manual `/compact` or automatic context compaction, re-read the active plan and spec from disk before writing code.
18. **Language design non-negotiables (`.tlane`).** Never invent custom query languages or query DSL helpers (all filtering, coalescing, joining, and aggregation use SQL). Never allow appending columns/partitions to a table from outside its definition. Every table is defined once in one place — never shatter a table's definition across multiple files.
