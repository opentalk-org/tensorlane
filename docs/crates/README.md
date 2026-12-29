# Crate Boundaries

Tensorlane enforces strict downward layering across six crate folders via [scripts/dag.py](../../scripts/dag.py). Inside `engine/`, sibling crates never import each other—only `tl-engine` wires them together.

## Layer Layout

```text
crates/
├── base/        tl-core, tl-source, tl-run, tl-graph, tl-api, tl-repo, tl-columns, tl-types
├── lang/        tl-syntax, tl-leaf, tl-lang, tl-lsp
├── kernel/      tl-objects, tl-refs, tl-storage
├── engine/      tl-tables, tl-plan, tl-sql, tl-exec, tl-mesh, tl-engine
├── worker/      tl-worker, tl-python (standalone workspace), rs-worker, rs-worker-derive
└── app/         tl-app, tl-cli, tl-server, tl-gateway, tl
sdks/rust/       tl-client (layer app/)
```

## Allowed Layer Edges

| Layer | Allowed Workspace Imports | Notes |
| --- | --- | --- |
| `base/` | `base/` (acyclic: `tl-core` has 0 deps) | Plain shared types, Git repo, Lance/Arrow columns, wire DTOs (`tl-api`), `tl-graph`. |
| `lang/` | `base/` | Compiler and LSP (`tl-syntax`, `tl-leaf`, `tl-lang`, `tl-lsp`). Pure / Sans-I/O over `&dyn Vfs`. |
| `kernel/` | `base/`, `tl-objects` | Domain-agnostic storage kernel (`tl-refs` -> `tl-objects`, `tl-storage` -> `tl-objects`; `tl-refs` and `tl-storage` never import each other). `tl-storage` accepts an injected `PeerFetcher` trait rather than importing `tl-mesh`. |
| `engine/` | `kernel/`, `lang/`, `base/` | Siblings (`tl-tables`, `tl-plan`, `tl-sql`, `tl-exec`, `tl-mesh`) never import each other; only `tl-engine` connects them. `tl-sql` may import `tl-syntax`. |
| `worker/` | `engine/{tl-tables, tl-sql, tl-exec, tl-mesh}`, `kernel/`, `base/` | `tl-worker` forbids `tl-plan` and `tl-engine`. `tl-python`, `rs-worker`, and `rs-worker-derive` keep zero `tl-*` deps. |
| `app/` | `engine/`, `lang/`, `worker/`, `base/` | `tl-server` imports only `tl-engine` and `base/`. `tl-gateway` imports only `tl-engine`, `tl-sql`, and `base/`. `tl` is the top-level binary wiring `app/`, `worker/`, and `tl-engine`. |

## Key Components

### Language and editor (`lang/`)

`tl-syntax` parses and formats `.tlane` files including SQL templates. `tl-leaf` inspects Python and Rust sources for checked signatures, reachable dependencies, and code hashes. `tl-lang` compiles a repository snapshot using both libraries plus a supplied SQL schema validator; `tl-lsp` serves editor features from the same compilation.

### Storage kernel (`kernel/`)

`tl-objects` handles immutable object I/O (`LocalObjects`, HTTP/2 `S3Objects`, multi-bucket `ObjectRouter`). `tl-refs` handles atomic CAS pointers and disposable KV acceleration (`ObjectRefs` default, optional 3-table `PostgresRefs`). `tl-storage` implements packed `.pk` extents, the refcounted NVMe slab cache, and the single generic CoW B+Tree over `.mpk` pages. See [docs/storage.md](../storage.md).

### Rust operator records (`rs-worker`, `rs-worker-derive`)

Share generated field order, types, and nullability with leaf functions. Building a user operation never depends on `engine/` or `kernel/`.

### `tl-python`

Standalone maturin workspace inside `crates/worker/tl-python` (excluded from root `Cargo.toml`). Python supplies user functions and value conversion; Rust owns scheduling, accounting, and transport. Installing the client SDK alone requires neither PyArrow nor `tl-python`.

## Migration and Proof

See [NEXT.md](../../NEXT.md) for the full 40-crate disposition (kept crates, `old/` reference quarantine, and phased cutover). Refresh [the API index](../api.md) with `uv run scripts/api.py` after public changes.
