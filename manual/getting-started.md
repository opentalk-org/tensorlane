# Getting started

This chapter takes you from a fresh checkout to a running pipeline: the dev shell, the build, a first project, and how to look at what a run did. Every command here was run on this build; where the result differs from the design, the chapter says so.

## The dev shell

The repository's `flake.nix` provides everything: Rust 1.99.1 (read from `rust-toolchain.toml`) with clippy, rustfmt and rust-analyzer, clang and mold (required by `.cargo/config.toml`), Python 3.13, uv, ruff, ty and maturin, plus sqlite and nixfmt.

```sh
nix develop            # the default shell
nix develop .#cluster  # the same tools plus a local coordinator and node (see cluster.md)
```

With direnv, put `use flake` in `.envrc` instead. The shell prints its commands on entry:

| Command | What it does |
|---|---|
| `build` | `cargo build`, then `uv sync --project python` (builds the `fieldgraph._native` extension into `python/.venv`) |
| `lint` | `cargo fmt --check`, clippy with `-D warnings`, `tools/budget.py`, ruff check and format |
| `run-tests` | `cargo test`, `uv sync`, then the Python integration tests |
| `dnvr up` | starts the shell's processes: the Run IDE in the default shell, a coordinator and a node in the cluster shell |

uv is pinned to the shell's Python (`UV_PYTHON`, no downloads), and the shell puts libstdc++ and zlib on `LD_LIBRARY_PATH` so wheels such as pyarrow and torch load on NixOS.

Code: flake.nix, nix/packages.nix

## Build

```sh
build
```

The first build takes about 20 minutes on four cores; later builds are incremental. It produces `target/debug/fg` (the dev shell puts `target/debug` first on `PATH`) and `python/.venv` with the `fieldgraph` package.

`fg` is also a bash and zsh builtin (job control), and builtins win over `PATH`, so a plain `fg run` resumes a background job instead. Turn the builtin off once per shell, after which every `fg` command in this manual works as written:

```sh
enable -n fg    # bash
disable fg      # zsh
```

Otherwise call the binary as `env fg …` or by its path. `command fg` doesn't help in bash, because `command` still prefers builtins.

If Python workers fail to start with `version 'GLIBC_2.43' not found`, `python/.venv` was built by a different toolchain than the native library. Recreate it inside the dev shell:

```sh
rm -rf python/.venv && build
```

## A first project

A project is a folder; it can live anywhere. This one normalizes two transcripts.

```text
calls/
├── fg.toml
├── pipeline.tlane
├── pipeline.trun
├── dev.tvar
└── ops/clean.py
```

`fg.toml` names where Python code lives:

```toml
[sources]
ops = "./ops"
```

`ops/clean.py` is a plain typed function:

```python
def normalize(text: str) -> str:
    return " ".join(text.lower().split())
```

`pipeline.tlane` declares a root table and a computed table:

```tlane
from python("ops:clean.py") import (
  normalize,
)

type Call {
  id: str
  text: str
}

let calls $= Call

let cleaned $= {
  from calls
  norm $= normalize(cleaned.text)
}
```

`dev.tvar` seeds the root table:

```tlane
calls = [
  { id: "c1", text: "  Hello THERE  " },
  { id: "c2", text: "Thursday   at nine WORKS" },
]
```

`pipeline.trun` names the project, its store and a run target:

```tlane
import ./pipeline.tlane
vars ./dev.tvar

project("calls", store = env("FG_STORE", default = "./store"))

run prep(cleaned, description = "Normalize call transcripts")
```

One store holds one project, so give every project its own store path.

## Check, run, query

```sh
fg check pipeline.trun
fg run pipeline.trun::prep -m "first run"
fg sql pipeline.trun "SELECT _id, text, norm FROM cleaned"
```

```text
_id                      text                      norm
calls.pipeline.calls/c1    Hello THERE             hello there
calls.pipeline.calls/c2  Thursday   at nine WORKS  thursday at nine works
```

With a `.trun` argument, `fg sql` resolves the store from the `project(...)` clause and accepts short table names; the full name is `<project>.<file>.<table>` (`calls.pipeline.cleaned`). A seeded row's `_id` is the root table's name plus the seed's `id`.

`-m` (or `--description`) is recorded with the job; give every run a description that makes sense months later.

Code: crates/fg/src/lane_run.rs, crates/fg-embed/src/lane.rs

## Look at what happened

Commands that take a job need the store and the project; inside a project folder it's convenient to export them:

```sh
export FG_STORE=$PWD/store FG_PROJECT=calls
```

| Question | Command |
|---|---|
| What runs exist? | `fg log` |
| Is everything in sync? | `fg status pipeline.trun` |
| What would a run recompute? | `fg plan pipeline.trun::prep` |
| Why is a table stale? | `fg explain pipeline.trun::cleaned` |
| What failed in a job? | `fg job errors job-1025` |
| What did each step read and write? | `fg job graph job-1025` |
| Anything else | `fg sql pipeline.trun "SELECT … FROM fg.jobs / fg.calls / fg.errors / fg.logs"` |

Whatever an op prints lands in `fg.logs`:

```sh
fg sql pipeline.trun "SELECT job, op, line FROM fg.logs ORDER BY time"
```

`fg.errors` holds each failed call with its full traceback, `fg.calls` holds one row per call with timings and peak memory, and `fg.jobs` holds each run with the exact `.tlane`, `.trun` and `.tvar` it executed. [sql.md](sql.md) lists every system table and column.

## Iterate

Edit `ops/clean.py` and run again: the op's key changes, so `norm` is recomputed and the new job records the new code. By design, an unchanged rerun is all cache hits. On this build, computed cells are only reused within one hosting process: two `fg run` invocations execute the ops again, while two `run_lane` calls in one Python process reuse them (see [known-issues.md](known-issues.md)). The results are the same either way; only the time differs.

To try something without touching `main`, run on a branch:

```sh
fg run pipeline.trun::prep --branch exp/strip -m "strip punctuation"
fg branch                      # exp/strip and main, each with its head job
```

Branch-qualified names such as `"exp/strip".cleaned` resolve in SQL, but on this build they expose only the source columns (`id`, `text`), not computed ones like `norm`, so comparing computed columns across branches doesn't work yet. Background compaction jobs also advance `main`; see [known-issues.md](known-issues.md).

## Browse it

The Run IDE shows runs, code, lineage, data and errors in a browser:

```sh
python/.venv/bin/python tools/run_ide.py --store ~/calls/store --project calls --port 8790
```

In the dev shell, `dnvr up` starts it as a process on port 8790 against `.dnvr/fg/store` (set `FG_IDE_STORE` and `FG_IDE_PROJECT` before `dnvr up` to point it elsewhere). See [tools.md](tools.md).

## Next

- Write real ops: batching, GPU classes, generators, dependencies: [ops.md](ops.md)
- The full language: [language.md](language.md) and [trun.md](trun.md)
- Every command: [cli.md](cli.md)
- More machines: [cluster.md](cluster.md)
