# TensorLane: the .tlane language

This branch holds only the language's design, through its examples, and a dev shell. The previous implementation (compiler, runtime, CLI, editors, manual) is on branch `where-is-flake`; everything here is being rewritten from scratch.

## The language

A `.tlane` file declares tables and how each column is computed; Python functions do the heavy work and SQL the relational work. Results are cached Nix-style: every result is identified by the code that computes it, its constants and its input values, so a rerun computes only what changed.

- Every binding uses `=`. The old storage tiers (`~=`, `$=`, `$~=`) and the `.trun`/`.tvar` files are gone from the language.
- `type Name { field: type }` declares record types; `type A = B | C` unions.
- Root tables come from a type (`let t = Type`), an inline schema (`{ key id: str }`), literal rows (`[ { … }, … ]`) or files (`jsonl("…")`); `{ from … }` derives rows from another table, a union `[...a, ...b]`, SQL or a 1→N op (`from[key = …] op(…)`).
- `<table> extend { col = op(t.a) }` adds computed columns to any table: `Order extend { … }`, `seed_docs extend { … }`, `` sql`…` extend { … } ``, `{ from[key = "id"] op(…) } extend { … }`.
- `` sql`… ${table} …` `` is a SQL view; `stream(t)` feeds a whole table to an N→1 or N→M op (with `resume` for checkpoints); `run[Metric]` splits an op's outputs by type.
- `from "ops/x.py" import (…)` imports Python ops, `from "ops/dsp/src/lib.rs" import …` Rust ops, `from pkg "lib.ops" import …` packaged ones; `op x = Class(args)` declares a stateful op; `fn` macros, `loop`, `actor` and `tune` complete the language.
- An op's Python signature decides its shape (1→1, batched `list[T] -> list[U]`, 1→N generator, stream); each op file declares its packages in a PEP 723 header.

## Layout

- `examples/`: the reference `.tlane` project the parser must handle: `tl.toml`, `pipeline.tlane`, `types.tlane`, `review.tlane`, `reports.tlane`, `models/`, `ops/` (Python and a Rust `dsp` crate) and `data/`.
- `flake.nix`: `nix develop` gives the latest stable Rust (from the locked rust-overlay), Python 3.13, uv, ruff, ty, tree-sitter and Node.

## Rules

- Markdown diagrams use box drawings, never Mermaid.
- Keep docs concise and present-tense; one fact in one place.
