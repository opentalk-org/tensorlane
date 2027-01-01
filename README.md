<div align="center">

<h1>Tensorlane</h1>

<p><strong>Incremental data and ML pipelines that never recompute what did not change.</strong></p>

<p>
  <a href="#quickstart">Quickstart</a> ·
  <a href="docs/language.md">Language</a> ·
  <a href="docs/cli.md">CLI</a> ·
  <a href="docs/architecture.md">Architecture</a> ·
  <a href="sdks/README.md">SDKs</a>
</p>

</div>

Write pipelines as typed tables, SQL queries, and plain Python or Rust functions. Tensorlane tracks dependencies per column and value, caches every output automatically, and runs the same code on your laptop or across a cluster.

## Highlights

- **Recompute only what changed:** edit one row, column, or function and only downstream results rerun. Cached steps skip storage reads altogether.
- **Git-like versioning for data:** every run commits an immutable snapshot with branches, tags, time-travel SQL, run diffs, and `--try N` previews on a small slice.
- **No database or coordinator to run:** works on local disk or directly on S3, R2, or GCS with no separate server to manage.
- **Laptop to cluster, same code:** develop locally with one binary and scale out to remote workers without rewriting your pipeline.
- **Workbench and editors included:** inspect graphs, rows, lineage, and diffs in `tl ui`, serve lightweight web apps with `tl app`, and get full IDE support via `tl lsp`.

## Quickstart

Install the CLI (includes the built-in Workbench UI and automatic Python worker setup):

```sh
curl -LsSf https://raw.githubusercontent.com/opentalk-org/tensorlane/main/scripts/install.sh | sh
```

Check your environment, create a project, run it, and open the Workbench:

```sh
tl doctor
tl init demo && cd demo
tl run pipeline.tlane
tl ui
```

<details>
<summary>Build from source</summary>

```sh
cargo build --locked -p tl
uv sync --locked --project sdks/python --extra worker
```

</details>

## SDKs and editors

Query tables, write external inputs, and trigger runs from your own apps and scripts:

```sh
uv add tensorlane          # Python (or: pip install tensorlane)
npm install tensorlane     # JavaScript / TypeScript
cargo add tl-client        # Rust
```

```python
import tensorlane as tl

db = tl.connect(".")
rows = db.sql('SELECT * FROM "pipeline.tlane:doubled" LIMIT 10').all()
db.run("pipeline.tlane").wait()
```

- [Python SDK](sdks/python/README.md) · [JavaScript / TypeScript SDK](sdks/js/README.md) · [Rust SDK](sdks/rust/README.md) · [VS Code, Neovim, and Zed](editors/README.md)

## Documentation

| Guide | What it covers |
| --- | --- |
| [Language](docs/language.md) | Tables, types, Python and Rust ops, SQL, batching, loops, actors |
| [CLI](docs/cli.md) | Running pipelines, `--try`, SQL queries, branches, cloud buckets, `tl ui`, `tl app` |
| [Architecture](docs/architecture.md) | How planning, distributed execution, and peer-to-peer transfers work |
| [Storage](docs/storage.md) | Snapshots, caching, object storage layout, sharing, and garbage collection |
| [SDKs](sdks/README.md) | Python, JavaScript/TypeScript, and Rust clients |
| [Benchmarks](benches/parity/DESIGN.md) | Measuring `tl run` against hand-written Python scripts over object storage |

## Contributing

```sh
cargo build --workspace --locked
bash scripts/verify.sh
```

See [crate layout](docs/crates/README.md) and [verification](docs/verification.md) for codebase structure and tests.
