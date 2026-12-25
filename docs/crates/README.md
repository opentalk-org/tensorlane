# Dependency boundaries

A library import permits naming a type. A scoped handle grants authority over a resource. Check both boundaries. A client cannot import the store. Only `tl-table`, `tl-history`, `tl-assign`, `tl-collect` and `tl-store` import `tl-owner`, which opens fenced transactions. Every other crate uses `tl-store`. A worker may write its assigned output but cannot publish a branch or reclaim objects.

## Target imports

Allowed direct production imports omit the `tl-` prefix. Compare with the [generated dependency map](../api.md#crate-dependencies).

| Package | Direct workspace imports |
| --- | --- |
| [tl-core](../../crates/tl-core/Cargo.toml) | — |
| [tl-source](../../crates/tl-source/Cargo.toml) | `core` |
| [tl-graph](../../crates/tl-graph/Cargo.toml) | `core` |
| [tl-run](../../crates/tl-run/Cargo.toml) | `core` |
| [tl-api](../../crates/tl-api/Cargo.toml) | `core`, `run` |
| [tl-work](../../crates/tl-work/Cargo.toml) | `core`, `graph`, `run` |
| [tl-catalog](../../crates/tl-catalog/Cargo.toml) | `core`, `graph`, `run`, `work` |
| [tl-job](../../crates/tl-job/Cargo.toml) | `core`, `api`, `graph`, `run`, `work` |
| [tl-syntax](../../crates/tl-syntax/Cargo.toml) | `core`, `graph` |
| [tl-leaf](../../crates/tl-leaf/Cargo.toml) | `core`, `source`, `graph` |
| [tl-lang](../../crates/tl-lang/Cargo.toml) | `core`, `source`, `graph`, `syntax`, `leaf` |
| [tl-lsp](../../crates/tl-lsp/Cargo.toml) | `core`, `source`, `graph`, `syntax`, `leaf`, `lang` |
| [tl-plan](../../crates/tl-plan/Cargo.toml) | `core`, `graph`, `run`, `work`, `catalog` |
| [tl-gc](../../crates/tl-gc/Cargo.toml) | `core`, `run`, `catalog` |
| [tl-python](../../crates/tl-python/Cargo.toml) | — |
| [tl-exec](../../crates/tl-exec/Cargo.toml) | `core`, `graph`, `run`, `work` |
| [tl-sql](../../crates/tl-sql/Cargo.toml) | `core`, `api`, `graph`, `run`, `work` |
| [tl-repo](../../crates/tl-repo/Cargo.toml) | `core`, `source`, `run` |
| [tl-storage](../../crates/tl-storage/Cargo.toml) | `core` |
| [tl-db](../../crates/tl-db/Cargo.toml) | `core`, `run` |
| [tl-columns](../../crates/tl-columns/Cargo.toml) | `core`, `graph`, `run` |
| [tl-pack](../../crates/tl-pack/Cargo.toml) | `core`, `graph`, `run`, `work`, `catalog`, `storage`, `columns` |
| [tl-stream](../../crates/tl-stream/Cargo.toml) | `core`, `graph`, `run`, `work`, `catalog`, `columns`, `pack` |
| [tl-owner](../../crates/tl-owner/Cargo.toml) | `core`, `graph`, `run`, `work`, `catalog`, `storage`, `db`, `pack` |
| [tl-table](../../crates/tl-table/Cargo.toml) | `core`, `graph`, `run`, `work`, `catalog`, `storage`, `db`, `columns`, `pack`, `stream`, `owner` |
| [tl-history](../../crates/tl-history/Cargo.toml) | `core`, `graph`, `run`, `work`, `catalog`, `storage`, `db`, `columns`, `pack`, `stream`, `owner`, `table` |
| [tl-assign](../../crates/tl-assign/Cargo.toml) | `core`, `graph`, `run`, `work`, `catalog`, `storage`, `db`, `columns`, `pack`, `stream`, `owner`, `table`, `history` |
| [tl-collect](../../crates/tl-collect/Cargo.toml) | `core`, `graph`, `run`, `work`, `catalog`, `storage`, `db`, `pack`, `owner`, `table`, `history` |
| [tl-store](../../crates/tl-store/Cargo.toml) | `core`, `graph`, `run`, `work`, `catalog`, `storage`, `db`, `pack`, `owner`, `table`, `history`, `assign`, `collect` |
| [tl-net](../../crates/tl-net/Cargo.toml) | `core` |
| [tl-coord](../../crates/tl-coord/Cargo.toml) | `core`, `api`, `source`, `graph`, `run`, `work`, `catalog`, `job`, `repo`, `lang`, `leaf`, `lsp`, `plan`, `store`, `pack`, `stream`, `sql`, `gc` |
| [tl-node](../../crates/tl-node/Cargo.toml) | `core`, `source`, `graph`, `run`, `work`, `job`, `repo`, `pack`, `stream`, `columns`, `sql`, `exec`, `net` |
| [tl-server](../../crates/tl-server/Cargo.toml) | `core`, `api`, `run`, `job`, `repo`, `storage`, `store`, `pack`, `stream`, `columns`, `net`, `coord` |
| [tl-cli](../../crates/tl-cli/Cargo.toml) | `core`, `api`, `run`, `source`, `repo`, `lang`, `syntax`, `lsp`, `sql`, `net` |
| [tl](../../crates/tl/Cargo.toml) | `cli`, `server`, `node` |

## Language and editor

`tl-syntax` parses and formats Tensorlane text, including SQL templates. `tl-leaf` inspects Python and Rust sources to produce checked signatures, reachable dependencies and code hashes. Neither needs the other.

`tl-lang` compiles a repository snapshot using both libraries and a supplied SQL schema validator. `tl-graph` owns the resulting graph and source map. `tl-lsp` uses compiler observations for editor requests. Only a successful compilation supplies an executable graph. The CLI and server adapters own transport and sessions.

## Rust operator records

Share generated field order, types and nullability with leaf functions. Keep the operator SDK independent of the engine so that building a user operation never requires the coordinator.

## tl-python

Keep the native extension inside the worker. Python supplies user functions and value conversion. Rust owns scheduling, accounting and transport. Installing the client alone should not require the worker runtime.

## Migration and proof

Move a responsibility with its callers and tests. Preserve the [import checks](../../scripts/dag.py) until callers move. Apply the [milestone criteria](../requirements.md#milestones) on both local and hosted paths. Refresh [the API map](../api.md) after public changes.
