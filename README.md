# Tensorlane

This checkout contains three Rust libraries.

| Package | Responsibility | Workspace dependencies |
| --- | --- | --- |
| `tl-core` | Shared types, identities and interfaces | None |
| `tl-lang` | Compile a repository snapshot into a typed graph and source map | `tl-core` |
| `tl-plan` | Derive the required keys and build an execution plan from supplied facts | `tl-core` |

The workspace builds libraries only. The CLI, execution runtime and Rust worker SDK are absent. The Python, editor, UI and benchmark sources remain separate. Their integration tests require a compatible `tl` binary.

## Compiling a repository

`tl_lang::compile` checks direct SQL projections and literals. Complex queries require a `SqlLogicalValidator` through `compile_with` or `Frontend`. For editor features, `tl_lang::analyze` returns a `Preview` with provisional SQL types. The SQL engine is outside this workspace.

Each compilation reads one authoritative VFS listing and loads each required source once. For repeated checks in the same project, keep a `tl_lang::SourceCache` and call `cache.compile(&vfs, validator)`. It reuses Python and Rust syntax only for unchanged bytes at the same path. Every call resolves imports and checks the current configuration and locks.

## Build and verify

Use the pinned Rust toolchain and Python 3 from the repository root.

```sh
cargo build --workspace --locked
bash scripts/verify.sh
```

For a focused check, pass package names to `bash scripts/gate.sh tl-core tl-plan`.

## Guides

- [Language](docs/language.md) and [example project](docs/example/)
- [Requirements](docs/requirements.md) and [project milestones](docs/project.md)
- [Architecture](docs/architecture.md), [engineering lessons](docs/lessons.md) and [performance requirements](docs/performance.md)

The design documents describe the full system. The [audit tables](docs/audit/) record historical evidence for the earlier workspace.
