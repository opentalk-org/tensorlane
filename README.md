# Tensorlane

This Rust workspace builds 20 libraries. The compiler and planner work over supplied snapshots. The project assembly and coordinator connect them to typed interfaces for the remaining runtime components. There is no runnable `tl` binary yet.

Start with the [crate map and run trace](docs/contracts.md). The [assembly code](crates/tl-cli/src/lib.rs) wires a project and a node. The [coordinator](crates/tl-coord/src/owner.rs) owns the shared preparation path for plan and run.

The compiler imports only [core](crates/tl-core/src/lib.rs), [source](crates/tl-source/src/lib.rs) and [graph](crates/tl-graph/src/lib.rs) within the workspace. [Run identities](crates/tl-run/src/lib.rs), [logical work](crates/tl-work/src/lib.rs) and [jobs](crates/tl-job/src/lib.rs) live in separate libraries. The [catalog contract](crates/tl-catalog/src/lib.rs) supplies shared manifest, reference and query types plus read-only access to planning metadata. The store consumes logical probes and receipts without importing the planner, scheduler messages or retention policy. SQL and execution each receive scoped operations and Arrow streams.

## Compile a repository

`tl_lang::compile(&snapshot)` returns a typed graph and source map. It supports direct SQL projections and literals. For complex expressions, bind a schema validator once with `tl_lang::Frontend::new(sql)` and call `frontend.compile(&snapshot)`. The SQL engine is still a provider contract. Use `tl_lang::analyze` for editor previews with provisional types.

Each compilation reads one authoritative VFS listing and loads each required source once. A reused frontend caches parsed Python and Rust syntax for unchanged bytes at the same path. Every call resolves imports and checks the current configuration and locks.

## Build and verify

Use the pinned Rust toolchain and Python 3 from the repository root.

```sh
cargo build --workspace --locked
bash scripts/verify.sh
```

For focused checks, run `bash scripts/gate.sh tl-core tl-plan` or `cargo test -p tl-cli --test assembly`. The [shared examples](contracts/README.md) let each crate test its side of a handoff independently.

## Guides

- [Language](docs/language.md) and [example project](docs/example/)
- [Requirements](docs/requirements.md) and [project milestones](docs/project.md)
- [Architecture](docs/architecture.md), [engineering lessons](docs/lessons.md) and [performance requirements](docs/performance.md)

The design documents describe the full system. The [audit tables](docs/audit/) record historical evidence for the earlier workspace. Python, editor, UI and benchmark sources remain separate. Their integration tests require a compatible `tl` binary.
