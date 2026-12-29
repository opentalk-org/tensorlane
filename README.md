# Tensorlane

Tensorlane is a declarative, incremental, distributed computation engine. Pipelines are written in `.tlane` files; typed Python or Rust functions run as leaf operations.

Start with the [rewrite plan](NEXT.md), [architecture](docs/architecture.md), [storage and data plane](docs/storage.md), [crate boundaries](docs/crates/README.md), [library API index](docs/api.md), or [CLI specification](docs/cli.md#commands).

## Define a pipeline

```tlane
from "ops.py" import price, summarize
external orders: { key id: str, user: str, amount: float }
let priced = orders extend { total = price(orders.amount) }
let summaries = summarize(priced.total group by priced.user, @batch=64)
```

Write edits to `orders`. The derived table `priced` retains its rows and adds `total`. Each call to `summarize` gets 64 totals for one user, with a shorter final window if needed. Each result includes `user`. Use [`@batch<=64`](docs/language.md#windows-physical-batching-and-ranks) to process independent rows together. Choose `group all` or `group by` for one row domain and `cogroup all` or `cogroup by` for independent domains. See the [language guide](docs/language.md) for SQL, unions, loops, actors, and typed output ports.

## SDKs

The clients are in [`sdks/`](sdks/README.md).

| SDK | For | Code and guide |
| --- | --- | --- |
| Python client | Query, edit, run and share a project | [`sdks/python/tensorlane/sdk/`](sdks/python/tensorlane/sdk/) · [guide](sdks/python/README.md) |
| JavaScript and TypeScript client | The same in browsers and Node, and as `/tl.js` in custom Workbench views | [`sdks/js/`](sdks/js/) · [guide](sdks/js/README.md) |
| Rust client | The same with typed rows | [`sdks/rust/`](sdks/rust/) · [guide](sdks/rust/README.md) |
| Python worker | Write operations in Python | [`sdks/python/tensorlane/`](sdks/python/tensorlane/) · [language guide](docs/language.md) |
| Rust worker | Write operations in Rust | [`crates/worker/rs-worker/`](crates/worker/rs-worker/) · [operator records](docs/crates/README.md#rust-operator-records-rs-worker-rs-worker-derive) |

The three clients have the same calls:

```python
import tensorlane as tl
db = tl.connect("https://tl.company.com/demo", token="tl_…")
rows = db.sql("SELECT * FROM metrics").all()
```

```js
import { connect } from 'tensorlane'
const db = connect('https://tl.company.com/demo', { token: 'tl_…' })
const rows = await db.sql('SELECT * FROM metrics').all()
```

```rust
#[derive(serde::Deserialize)] struct Metric { score: f64 }
let db = tl_client::connect("https://tl.company.com/demo").token("tl_…").open().await?;
let rows = db.sql("SELECT * FROM metrics").all::<Metric>().await?;
```

An operation is an annotated function that a `.tlane` file imports, `from "ops.py" import price` or `from "ops.rs" import price`:

```python
def price(amount: float) -> float:
    return amount * 1.2
```

```rust
pub fn price(amount: f64) -> f64 {
    amount * 1.2
}
```

## Compile a repository

Use `Frontend::compile` for planning and `Frontend::check` to collect diagnostics and warnings. Bind the SQL validator once per project.

```rust
let mut frontend = tl_lang::Frontend::new(tl_sql::validate_view);
let compiled = frontend.compile(&snapshot)?;
```

Every SQL view goes through the schema-only validator, including direct projections and literals. DataFusion checks the query against those schemas without scanning rows. Editors (`tl lsp`) use `compiled.names` from the same compilation as the planner.

## Inspect library contracts

Open a crate's `src/lib.rs` for its public types, callable signatures, and I/O boundaries. Run `uv run scripts/api.py` to refresh [the API index](docs/api.md).

## Build and verify

```sh
cargo build --locked -p tl
cargo test --locked -p tl
cargo test --locked -p tl-lang --lib --test check
cargo test --locked -p tl-exec --test loop_stop
```

Run full workspace verification:

```sh
cargo build --workspace --locked
bash scripts/verify.sh
```

For focused checks, run `bash scripts/gate.sh tl-core tl-plan`.

The [Python worker](docs/crates/README.md#tl-python) builds separately with maturin (the SDK alone needs neither PyArrow nor `tl-python`). The grammar check requires the development dependencies in `ui/`:

```sh
uv sync --project sdks/python --locked --extra worker
bash scripts/gate.sh tl-python
node ui/tests/grammar.js
```

## Guides

| Task | Start here |
| --- | --- |
| Write a pipeline | [Language guide](docs/language.md) · [Grammar](docs/grammar.ebnf) |
| Define operation inputs and outputs | [Grouping & batching](docs/language.md#grouping-and-cogrouping) · [Multiple outputs](docs/language.md#multiple-outputs-tuples-and-unions) |
| Configure a project, R2, or CLI commands | [CLI](docs/cli.md) · [Configuration](docs/cli.md#configuration) · [Persistence](docs/language.md#persistence-temp-auto-store-and-disk) |
| Understand storage, caching & P2P | [Storage & data plane](docs/storage.md) · [Layout](docs/storage.md#layout) · [Publication](docs/storage.md#publication) · [Recovery](docs/storage.md#recovery-and-migration) |
| Trace the architecture & rewrite | [Architecture](docs/architecture.md) · [Crate boundaries](docs/crates/README.md) · [Rewrite plan](NEXT.md) |
| Check acceptance criteria & workloads | [Requirements](docs/requirements.md) · [Performance](docs/requirements.md#performance) · [50B-row target](docs/requirements.md#scale-verification) · [Verification & 50 workloads](docs/verification.md) |
