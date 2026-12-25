# Tensorlane library API

Compare the imports below with the [dependency rules](crates/README.md#target-imports). Run `uv run scripts/api.py` to refresh the graph or add `--full` to print the call paths and signatures.

## Crate dependencies

Arrows point to direct production dependencies, including optional imports.

```mermaid
flowchart LR
    rs-worker --> rs-worker-derive
    tl-api --> tl-core & tl-run
    tl-assign --> tl-catalog & tl-columns & tl-core & tl-db & tl-graph & tl-history & tl-owner & tl-pack & tl-run & tl-storage & tl-stream & tl-table & tl-work
    tl-catalog --> tl-core & tl-graph & tl-run & tl-work
    tl-cli --> tl-api & tl-core & tl-lang & tl-lsp & tl-net & tl-repo & tl-run & tl-source & tl-sql & tl-syntax
    tl-collect --> tl-catalog & tl-core & tl-db & tl-graph & tl-history & tl-owner & tl-pack & tl-run & tl-storage & tl-table & tl-work
    tl-columns --> tl-core & tl-graph & tl-run
    tl-coord --> tl-api & tl-catalog & tl-core & tl-gc & tl-graph & tl-job & tl-lang & tl-leaf & tl-lsp & tl-pack & tl-plan & tl-repo & tl-run & tl-sql & tl-store & tl-stream & tl-work
    tl-db --> tl-core & tl-run
    tl-exec --> tl-core & tl-graph & tl-run & tl-work
    tl-gc --> tl-core & tl-run
    tl-graph --> tl-core
    tl-history --> tl-catalog & tl-columns & tl-core & tl-db & tl-graph & tl-owner & tl-pack & tl-run & tl-storage & tl-stream & tl-table & tl-work
    tl-job --> tl-core & tl-graph & tl-run & tl-work
    tl-lang --> tl-core & tl-graph & tl-leaf & tl-source & tl-syntax
    tl-leaf --> tl-core & tl-graph & tl-source
    tl-lsp --> tl-core & tl-graph & tl-lang & tl-leaf & tl-source & tl-syntax
    tl-net --> tl-core
    tl-node --> tl-columns & tl-core & tl-exec & tl-graph & tl-job & tl-net & tl-pack & tl-repo & tl-run & tl-source & tl-sql & tl-stream & tl-work
    tl-owner --> tl-catalog & tl-core & tl-db & tl-graph & tl-pack & tl-run & tl-storage & tl-work
    tl-pack --> tl-catalog & tl-columns & tl-core & tl-graph & tl-run & tl-storage & tl-work
    tl-plan --> tl-catalog & tl-core & tl-graph & tl-run & tl-work
    tl-python
    tl-repo --> tl-core & tl-run & tl-source
    tl-run --> tl-core
    tl-server --> tl-api & tl-columns & tl-coord & tl-core & tl-job & tl-net & tl-pack & tl-run & tl-storage & tl-store & tl-stream
    tl-source --> tl-core
    tl-sql --> tl-api & tl-core & tl-graph & tl-run & tl-work
    tl-storage --> tl-core
    tl-store --> tl-assign & tl-catalog & tl-collect & tl-core & tl-db & tl-graph & tl-history & tl-owner & tl-pack & tl-run & tl-storage & tl-table & tl-work
    tl-stream --> tl-catalog & tl-columns & tl-core & tl-graph & tl-pack & tl-run & tl-work
    tl-syntax --> tl-core & tl-graph
    tl-table --> tl-catalog & tl-columns & tl-core & tl-db & tl-graph & tl-owner & tl-pack & tl-run & tl-storage & tl-stream & tl-work
    tl-work --> tl-core & tl-graph & tl-run
```

| Library | Responsibility |
| --- | --- |
| <a id="rs-worker"></a>[rs-worker](../crates/rs-worker/src/lib.rs) | Field conversion and value types for generated Rust operator records. |
| <a id="rs-worker-derive"></a>[rs-worker-derive](../crates/rs-worker-derive/src/lib.rs) | Derive ordered field conversion for generated Rust records. |
| <a id="tl-api"></a>[tl-api](../crates/tl-api/src/lib.rs) | Typed arguments and responses shared by clients and project handlers. |
| <a id="tl-assign"></a>[tl-assign](../crates/tl-assign/src/lib.rs) | Work the owner grants on its tables: job assignments, their joined readers and writers, hosted edits, table transfers and actor services. Every grant is checked against the fence, lease and epoch. |
| <a id="tl-catalog"></a>[tl-catalog](../crates/tl-catalog/src/lib.rs) | Immutable, logical facts exchanged between the planner and store. |
| <a id="tl-cli"></a>[tl-cli](../crates/tl-cli/src/lib.rs) | Typed command inputs, repository tools, client sessions and presentation. |
| <a id="tl-collect"></a>[tl-collect](../crates/tl-collect/src/lib.rs) | Retention, withdrawal of outputs, compaction, deletion of retired packs, storage accounting and the removal of a whole store. |
| <a id="tl-columns"></a>[tl-columns](../crates/tl-columns/src/lib.rs) | Pure Arrow column code: Lance encoding, type validation, blob descriptors, row identity and JSON decoding. |
| <a id="tl-coord"></a>[tl-coord](../crates/tl-coord/src/lib.rs) | One store owner for local and hosted projects. Previews and runs share preparation. Reads catalog metadata, checks provider scope and dispatches jobs. Scheduler decisions are pure. |
| <a id="tl-core"></a>[tl-core](../crates/tl-core/src/lib.rs) | Shared errors, hashing, ordered collections and repository path checks. Pure functions and values. Path checks never open files. |
| <a id="tl-db"></a>[tl-db](../crates/tl-db/src/lib.rs) | The catalog database: SQLite and PostgreSQL backends behind one transactional key-value contract. |
| <a id="tl-exec"></a>[tl-exec](../crates/tl-exec/src/lib.rs) | Pure execution transitions and a driver for one borrowed task. The driver receives scoped streams, worker calls, a SQL view and progress reporting. |
| <a id="tl-gc"></a>[tl-gc](../crates/tl-gc/src/lib.rs) | Decide which logical objects to retain using inventory, active runs and supplied time. Pure policy. The store performs deletion under exclusive access. |
| <a id="tl-graph"></a>[tl-graph](../crates/tl-graph/src/lib.rs) | Checked computations, schemas, anonymous identities and source names. Data only. Compilation keeps the serializable graph separate from local names. |
| <a id="tl-history"></a>[tl-history](../crates/tl-history/src/lib.rs) | Published history of one store: commits and their entries, execution certificates, actor checkpoints, pending changes and authorized reads of a snapshot. |
| <a id="tl-job"></a>[tl-job](../crates/tl-job/src/lib.rs) | Worker assignments, capacity, leases and ordered progress events. Validates supplied values without contacting workers or storage. |
| <a id="tl-lang"></a>[tl-lang](../crates/tl-lang/src/lib.rs) | Compile a repository snapshot into a Compilation or return diagnostics. Reads the supplied Vfs and calls a schema validator. No direct filesystem, network or store access. |
| <a id="tl-leaf"></a>[tl-leaf](../crates/tl-leaf/src/lib.rs) | Static op inspection. All source bytes, including locked dependencies, come from the VFS. |
| <a id="tl-lsp"></a>[tl-lsp](../crates/tl-lsp/src/lib.rs) | Editor handlers over a caller-supplied snapshot, including unsaved buffers. The caller owns protocol framing, invalidation and cancellation. |
| <a id="tl-net"></a>[tl-net](../crates/tl-net/src/lib.rs) | Peer connections, tickets and bounded frame transport. Transport implementations connect peers and exchange frames. |
| <a id="tl-node"></a>[tl-node](../crates/tl-node/src/lib.rs) | Validate assignments and bind compute hosts, worker pools and event reporting. Pool, host and event interfaces grant session, peer and progress access. |
| <a id="tl-owner"></a>[tl-owner](../crates/tl-owner/src/lib.rs) | Exclusive ownership of one store: the fenced catalog database, payload objects and their links, content-addressed pages, blobs, the value index and administration. Only the storage crates may depend on it. |
| <a id="tl-pack"></a>[tl-pack](../crates/tl-pack/src/lib.rs) | The payload data plane: physical locations, scoped read and write grants, query grants and their decoding, shared extent reads, and the worker's residency index and blob client. No catalog access. |
| <a id="tl-plan"></a>[tl-plan](../crates/tl-plan/src/lib.rs) | Bind names, derive metadata probes and turn the supplied facts into an execution plan. Pure computation over snapshots. The owner performs the catalog reads. |
| <a id="tl-python"></a>[tl-python](../crates/tl-python/src/lib.rs) | Native Python worker bindings. Convert typed projections and results at the Python boundary and deliver bounded Arrow batches. |
| <a id="tl-repo"></a>[tl-repo](../crates/tl-repo/src/lib.rs) | Repository snapshots, per-run commits, dependency pins and transfers. Repository providers perform Git reads, writes and network transfers. |
| <a id="tl-run"></a>[tl-run](../crates/tl-run/src/lib.rs) | Store, caller and run identities, Git provenance, inventory and retention data. Values and validation only. No Git or store access. |
| <a id="tl-server"></a>[tl-server](../crates/tl-server/src/lib.rs) | Authorize sessions and select the owning project. Host interfaces scope repository reads, uploads and recovery. No worker execution. |
| <a id="tl-source"></a>[tl-source](../crates/tl-source/src/lib.rs) | Read-only snapshot access for compilers and repository adapters. Vfs lists paths and reads bytes inside one supplied repository snapshot. |
| <a id="tl-sql"></a>[tl-sql](../crates/tl-sql/src/lib.rs) | Validate SQL from schemas or evaluate a query over supplied streams. Logical validation is pure. Query providers read through a scan callback or ordered inputs. |
| <a id="tl-storage"></a>[tl-storage](../crates/tl-storage/src/lib.rs) | Physical object reads, conditional writes, multipart uploads and deletion. Storage providers own connections, retries and object I/O. |
| <a id="tl-store"></a>[tl-store](../crates/tl-store/src/lib.rs) | The store of one project: planning lookups, publication, references and recovery over the storage crates. Every other crate reaches storage through this one. |
| <a id="tl-stream"></a>[tl-stream](../crates/tl-stream/src/lib.rs) | The runtime of one joined assignment and the plain data it exchanges with its owner: inputs, output blocks, edits, live feeds, actor checkpoints and cost pilots. No catalog access. |
| <a id="tl-syntax"></a>[tl-syntax](../crates/tl-syntax/src/lib.rs) | Tensorlane concrete syntax. The parser also records layout boundaries for the formatter. Embedded SQL keeps the original literal and comment spelling. |
| <a id="tl-table"></a>[tl-table](../crates/tl-table/src/lib.rs) | Tables of one store: immutable roots, the blocks and indexes behind them, and the readers, writers, patches and signed scan grants over them. |
| <a id="tl-work"></a>[tl-work](../crates/tl-work/src/lib.rs) | Logical units, stage descriptions and receipts. Data only. No storage or worker handles. |
