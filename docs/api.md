# Tensorlane library API

Compare the imports below with the [dependency rules](crates/README.md#allowed-layer-edges). Run `uv run scripts/api.py` to refresh the graph or add `--full` to print the call paths and signatures.

## Crate dependencies

Arrows point to direct production dependencies, including optional imports.

```mermaid
flowchart LR
    rs-worker --> rs-worker-derive
    tl-api --> tl-core & tl-run
    tl-app --> tl-api & tl-core
    tl-client --> tl-api & tl-core & tl-run
    tl-columns --> tl-core & tl-graph & tl-run
    tl-graph --> tl-core
    tl-lang --> tl-core & tl-graph & tl-leaf & tl-source & tl-syntax
    tl-leaf --> tl-core & tl-graph & tl-source
    tl-lsp --> tl-core & tl-graph & tl-lang & tl-leaf & tl-source & tl-syntax
    tl-python
    tl-repo --> tl-core & tl-run & tl-source
    tl-run --> tl-core
    tl-source --> tl-core
    tl-syntax --> tl-core & tl-graph
```

| Library | Responsibility |
| --- | --- |
| <a id="rs-worker"></a>[rs-worker](../crates/worker/rs-worker/src/lib.rs) | Field conversion and value types for generated Rust operator records. |
| <a id="rs-worker-derive"></a>[rs-worker-derive](../crates/worker/rs-worker-derive/src/lib.rs) | Derive ordered field conversion for generated Rust records. |
| <a id="tl-api"></a>[tl-api](../crates/base/tl-api/src/lib.rs) | Typed arguments and responses shared by clients and project handlers. |
| <a id="tl-app"></a>[tl-app](../crates/app/tl-app/src/lib.rs) | Starts and stops the programs of `tl app run`. Each reaches its project through the same API as everyone else, with a token of its own. |
| <a id="tl-client"></a>[tl-client](../crates/app/tl-client/src/lib.rs) | Rust HTTP client for Tensorlane. ```no_run # #[derive(serde::Deserialize)] struct Metric { score: f64 } # async fn example() -> tl_client::Result<()> { let db = tl_client::connect("https://tl.company.com/demo_rl").token("tl_…").open().await?; let mut rows = db.sql("SELECT * FROM metrics").at("exp/labels").rows::<Metric>().await?; while let Some(row) = rows.next().await {     println!("{}", row?.score); } let mut run = db.run("nightly").branch("exp/labels").start().await?; run.wait().await?; # Ok(()) } ``` |
| <a id="tl-columns"></a>[tl-columns](../crates/base/tl-columns/src/lib.rs) | Pure Arrow column code: Lance encoding, type validation, blob descriptors, row identity and JSON decoding. |
| <a id="tl-core"></a>[tl-core](../crates/base/tl-core/src/lib.rs) | Shared errors, hashing, ordered collections and repository path checks. Pure functions and values. Path checks never open files. |
| <a id="tl-graph"></a>[tl-graph](../crates/base/tl-graph/src/lib.rs) | Checked computations, schemas, anonymous identities and source names. Data only. Compilation keeps the serializable graph separate from local names. |
| <a id="tl-lang"></a>[tl-lang](../crates/lang/tl-lang/src/lib.rs) | Compile a repository snapshot into a Compilation or return diagnostics. Reads the supplied Vfs and calls a schema validator. No direct filesystem, network or store access. |
| <a id="tl-leaf"></a>[tl-leaf](../crates/lang/tl-leaf/src/lib.rs) | Static op inspection. All source bytes, including locked dependencies, come from the VFS. |
| <a id="tl-lsp"></a>[tl-lsp](../crates/lang/tl-lsp/src/lib.rs) | Editor handlers over a caller-supplied snapshot, including unsaved buffers. The caller owns protocol framing, invalidation and cancellation. |
| <a id="tl-python"></a>[tl-python](../crates/worker/tl-python/src/lib.rs) | Native Python worker bindings. Convert typed projections and results at the Python boundary and deliver bounded Arrow batches. |
| <a id="tl-repo"></a>[tl-repo](../crates/base/tl-repo/src/lib.rs) | Repository snapshots, per-run commits, dependency pins and transfers. Repository providers perform Git reads, writes and network transfers. |
| <a id="tl-run"></a>[tl-run](../crates/base/tl-run/src/lib.rs) | Store, caller and run identities, Git provenance, inventory and retention data. Values and validation only. No Git or store access. |
| <a id="tl-source"></a>[tl-source](../crates/base/tl-source/src/lib.rs) | Read-only snapshot access for compilers and repository adapters. Vfs lists paths and reads bytes inside one supplied repository snapshot. |
| <a id="tl-syntax"></a>[tl-syntax](../crates/lang/tl-syntax/src/lib.rs) | Tensorlane concrete syntax. The parser also records layout boundaries for the formatter. Embedded SQL keeps the original literal and comment spelling. |
