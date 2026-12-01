# Build plan

The runtime is written from scratch at the repository root, MVP by MVP, against the target design in [core-model.md](core-model.md). Behaviour is defined by [api/fieldgraph.pyi](api/fieldgraph.pyi) and [contract/](contract/README.md).

## Rules

- **Hard cap: 50,000 product lines** (Rust, Python, CLI; tests excluded). The plan targets 45,000. A budget overrun stops work for a simplification; the cap never rises.
- **Tests are planned before any code** in [tests.md](tests.md): every test is named with what it proves, every test file has a line budget, and the hard test cap is 40,000 lines.
- **Max 400 lines per file.** Every file has a budget before it is written.
- **TDD, two levels, tests always before code:**
  - **Integration tests** (`tests/`, Python through the public API, and Rust tests across crates in `crates/*/tests/`): written first for the whole MVP, from `docs/contract/conformance.md`, the contract and the use cases. They define when the MVP is done.
  - **Unit tests** (`src/tests/<file>.rs` for each product file, pytest for pure Python modules): written before each module's code, for its rules and edge cases (positions, keys, decisions, merges, formats, fencing). Pure crates (`fg-model`, `fg-logic`) are covered almost entirely by unit tests.
  - Red, then green, then simplify. Every bug fix starts with a failing test at the lowest level that shows it.
  - Tests never wait with `sleep`; they wait for a condition with a deadline.
- Each MVP is built against the full target design, so later MVPs add code and never rebuild earlier code.
- **Hot paths are Rust from the first line.** Code that runs per row, per batch or per byte (hashing, encoding, framing, copying) is Rust; Python only converts user objects and calls user functions. Every package brief and every review checks placement, not just correctness.
- **Speed is measured from MVP 1, continuously.** `per_row_overhead_vs_plain_script` and `shared_memory_link_reaches_memcpy_floor` run in embed mode from MVP 1, and the lead's 5-minute report prints their latest ratio; a drop below 75% of the floor stops new features until it is fixed.
- An MVP is done when its tests pass, it is within its cumulative budget, and (from MVP 2) its speed checks reach 75–80% of the hardware/network floor, also at 150 ms links.

## MVPs

| MVP | What works at the end | Cumulative budget |
|---|---|---:|
| 1. Local core | `fg.project` local; `p.table` literal, `append`, `update`, `delete`; 1→1 ops; `p.run`, `p.sql`, `p.get`; op keys; cells stored once and the cache index; coverage; commit rounds; SQLite catalog; Python worker processes over the shared-memory link. Coordinator and node run in one process with the same code as a cluster. | ~13k |
| 2. Cluster | `fg server` and `fg node` over TCP/TLS; leases, fencing, node loss; ordered merge across nodes; R2/S3; blobs and range reads; table ownership and tokens; Postgres catalog; basic `fg` CLI. First 150 ms speed checks. | ~23k |
| 3. All op shapes | 1→N chunked; sources; streams with resume, rewind, continue and `_cursor`; `Table.of` and `.result`; `Batch` and OOM split; retries and failed rows; `keep=`, `refresh=`, `limit=`; row-local and set-based views; live joins; edits during runs; multi-writer tables | ~33k |
| 4. Continuous | `follow=True`; loops; `by=`; `count=N` groups; actors | ~39k |
| 5. Operations | GC, compaction, indexes; catalog snapshots and coordinator lease; all system tables; progress, status, top; preflight; `profile=` sizing; memory monitor; per-call temp dirs; `p.diagram`; join tokens and SSH-managed nodes; optional FUSE; `cancel` (`Job.cancel`, `fg cancel`), `fg retry`, `fg doctor`, `fg cache gc`, `fg worker scale` and live scaling, `fg cluster rm`, `gpu_seconds` | ~45k |

Releases resume when MVP 5 is done (a new release workflow is written then).

## Owner decisions on features the docs did not name (2026-11-30)

- **No runtime fusion.** Every op runs as its own op in its own processes. A user fuses two functions by writing one op that calls both. `p.worker(ops=[...])` (or a graph listed on a worker) sets resources and environment only. Ops on one machine pass batches through shared memory, and CUDA tensors through CUDA IPC, without copies. The pyi `fg.graph` docstring changes with this (core-model §6).
- **GPU handles stay.** NumPy arrays and torch tensors (CPU and CUDA) pass between ops without copies; CUDA tensors move between processes on one machine through CUDA IPC (`fg-node` `gpu`, core-model §5). CPU handoff lands in MVP 1; CUDA IPC lands in MVP 5 with `gpu_seconds`.
- **Workers are language-neutral.** Python is the only worker now, but the worker protocol (Link messages, Arrow batches, op-key inputs, seeds, checkpoints) does not assume Python. Python lives only in the code walker, the codec and the worker loop.
- **Per-call random seeds stay.** Each call gets a seed derived from its cache key, and a chain reseeds at each link, so reruns and restarts draw the same numbers (core-model §5).
