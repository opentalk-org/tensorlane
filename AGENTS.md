# TensorLane: the .tlane language

This branch holds only the language's design, through its examples, and a dev shell. The previous implementation (compiler, runtime, CLI, editors, manual) is on branch `where-is-flake`; everything here is being rewritten from scratch.

## The language

The spec is `docs/`: `grammar.ebnf` (syntax), `language.md` (reference) and `lang.md` (guide), copied from branch `fieldgraph-v3-test`. Use only constructs they allow.

- `let` binds a table, optionally prefixed `temp`, `store` or `disk` (default `auto`); `external t: Type` declares a table filled from outside.
- `type Name { key id: str, note: str? }` declares records; `type A = B | C` unions.
- Tables come from literal rows, `jsonl("…")`, `parquet("…")`, spreads `[...a, ...b]`, `` sql`… ${t} …` `` or op calls; `extend { col = f(t.a) }`, `pick { a as b }` and `omit { c }` reshape them.
- A call runs once per row; `group all`, `group by t.k`, `cogroup by a.k == b.k` and `@batch=N` pass groups or windows; `@batch<=N`, `@ranks=N`, `@key="f"` and `@order="ready"` tune execution; `broadcast(t)` and `latest(t)` feed side inputs.
- Multi-output calls bind tuples `let (a, b) = f(…)` or typed unions `let (m: Metric, c: Ckpt) = f(…)`.
- `from "ops/x.py" import (…)`, `from "ops/dsp/src/lib.rs" import …` and `from pkg "lib.ops" import …` import ops; `op x = Class(args)`, `actor`, `fn`, `loop(max_iters = N) until … { … }`, `t@ref` and `tune target { … }` complete the language.
- An op's signature decides its shape: `T` is one row, a returned `list[T]` or `Iterator[T]` expands into rows (not allowed in `extend`), tuples are ports, unions route records, and grouped inputs are `list` or `Iterator`.

## Layout

- `docs/`: the language spec.
- `examples/`: the reference project the parser must handle; it passes `tl check` from `fieldgraph-v3-test`. It holds `tl.toml`, `pipeline.tlane`, `types.tlane`, `review.tlane`, `reports.tlane`, `models/`, `ops/` (Python and a Rust `dsp` crate in a root Cargo workspace), a uv project with a local `my_audio_lib` package (stubbed by `my_audio_lib/ops.pyi`) and `data/`.
- `flake.nix`: `nix develop` gives the latest stable Rust (from the locked rust-overlay), Python 3.13, uv, ruff, ty, tree-sitter and Node.

## Rules

- Markdown diagrams use box drawings, never Mermaid.
- Keep docs concise and present-tense; one fact in one place.
