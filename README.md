# Tensorlane

Tensorlane has 20 Rust libraries and a standalone [native Python worker extension](docs/crates/README.md#tl-python). The compiler and planner work over supplied snapshots. The project assembly and coordinator connect them to typed interfaces for the remaining runtime components. The [local CLI](docs/cli.md#repository-tools) runs `tl check`, `tl fmt` and `tl lsp`.

Start with the [storage and data flow design](docs/storage.md), [current library API](docs/api.md), [target crate ownership](docs/crates/README.md) or [26 command paths](docs/cli.md#commands). The [assembly code](crates/tl-cli/src/lib.rs) wires a project and a node. The [coordinator](crates/tl-coord/src/owner.rs) owns the shared preparation path for plan and run.

The compiler imports only [core](crates/tl-core/src/lib.rs), [source](crates/tl-source/src/lib.rs) and [graph](crates/tl-graph/src/lib.rs) within the workspace. [Run identities](crates/tl-run/src/lib.rs), [logical work](crates/tl-work/src/lib.rs) and [jobs](crates/tl-job/src/lib.rs) live in separate libraries. The [catalog contract](crates/tl-catalog/src/lib.rs) supplies shared manifest, reference and query types plus read-only access to planning metadata. The store consumes logical probes and receipts without importing the planner, scheduler messages or retention policy. SQL and execution each receive scoped operations and Arrow streams.

## Define a pipeline

```tlane
from "ops.py" import price, summarize
external orders: { key id: str, user: str, amount: float }
let priced = orders extend { total = price(orders.amount) }
let summaries = summarize(priced.total group by priced.user, @batch=64)
```

Write edits to `orders`. The derived table `priced` retains its rows and adds `total`. Each call to `summarize` gets 64 totals for one user, with a shorter final window if needed. Each result includes `user`. Use [`@batch<=64`](docs/language.md#batch-independent-rows) to process independent rows together. Choose `group all` or `group by` for one row domain and `cogroup all` or `cogroup by` for independent domains. See the [language guide](docs/language.md) for SQL, unions and typed output ports.

## Compile a repository

Use `Frontend::compile` for planning and `Frontend::check` to collect diagnostics and warnings. Bind the SQL validator once per project.

```rust
let mut frontend = tl_lang::Frontend::new(tl_sql::validate_view);
let compiled = frontend.compile(&snapshot)?;
let request = tl_plan::PlanRequest::bind(
    compiled, &["orders.tlane:summaries".into()], "main".into(), None, None,
)?;
let preview = owner.plan(&caller, &request).await?;
```

The example assumes the pipeline is in `orders.tlane`. [`Compilation`](docs/api.md#tl-graph) contains `graph` and `names`. [`PlanRequest::bind`](docs/api.md#tl-plan) consumes them and keeps the selected ports and graph. For a cache program that compares revisions, pass its text and `Some((&archived_compilation, &base.snapshot()))` as the last two arguments. [`Coordinator::plan`](docs/api.md#tl-coord) reads the catalog and returns a summary.

Every SQL view goes through the validator, including direct projections and literals. It receives a normalized SELECT and input schemas. DataFusion checks the query against those schemas without scanning rows. Editors use `compiled.names` from the same compilation as the planner.

Each compilation reads one authoritative VFS listing and loads each required source once. A reused frontend caches parsed Python and Rust syntax for unchanged bytes at the same path. Every call resolves imports and checks the current configuration and locks.

## Inspect library contracts

Open a crate’s `src/lib.rs` for its public types, callable signatures and I/O boundaries. Run `uv run scripts/api.py` to refresh [the index](docs/api.md) from those declarations and the individual Cargo manifests. The generator runs independently of the workspace build.

## Build and verify

Build the repository tools and run their focused tests.

```sh
cargo build --locked -p tl
cargo test --locked -p tl
cargo test --locked -p tl-lang --lib --test check
cargo test --locked -p tl-exec --test loop_stop
```

Run `target/debug/tl check` from a pipeline Git checkout using the binary’s absolute path. Use `tl fmt --check` to check layout separately. The [standalone worker and grammar checks](docs/requirements.md#python-worker) have separate prerequisites.

```sh
cargo build --workspace --locked
bash scripts/verify.sh
```

For focused checks, run `bash scripts/gate.sh tl-core tl-plan` or `cargo test -p tl-cli --test assembly`.

The [Python worker](docs/runtime.md#native-python-worker) builds separately. The worker extra installs PyArrow and compiles `tl-python` with maturin. The SDK alone needs neither package. Run the focused checks from the repository root. The grammar check requires the development dependencies in `ui/`.

```sh
uv sync --project py --locked --extra worker
bash scripts/gate.sh tl-python
node ui/tests/grammar.js
```

## Guides

| Task | Start here |
| --- | --- |
| Write a pipeline | [Language](docs/language.md) · [Grammar](docs/grammar.ebnf) |
| Define operation inputs and outputs | [Invocation matrix](docs/language.md#pick-the-scope) · [Output bindings](docs/language.md#choose-the-output) |
| Explore workloads | [50 proposed pipelines](docs/reference-pipelines.md) |
| Configure a project or check command coverage | [CLI](docs/cli.md) · [Configuration](docs/cli.md#configuration) |
| Follow an edit or cache hit | [Audio pipeline](docs/storage.md#one-audio-pipeline) · [Storage layout](docs/storage.md#layout) · [Live streams](docs/runtime.md#live-streams) · [Recovery](docs/storage.md#recovery-and-migration) |
| Trace the implementation | [Architecture](docs/architecture.md) · [Crate boundaries](docs/crates/README.md) · [Runtime contracts](docs/runtime.md) |
| Check design and release criteria | [Requirements and evidence](docs/requirements.md) · [Performance](docs/requirements.md#performance) · [50B-row target](docs/requirements.md#scale-verification) · [Milestones](docs/requirements.md#milestones) |

The CLI, deployment and storage guides describe the target system. The durable storage providers and end-to-end scheduler remain to be built. Full integration tests require a compatible `tl` binary.
