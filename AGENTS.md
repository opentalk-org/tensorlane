# Tensorlane

Tensorlane is a declarative, incremental, distributed computation engine.
Its primary goals are performance, simplicity, correctness and generality.
Minimize the overhead of its guarantees relative to optimized, hand-written Python.

## Source of truth

- Read every file under `docs/` line by line before changing any implementation.
- NEVER modify, create, delete or move anything under `docs/` without explicit approval.
- Apply these constraints during implementation and review. See [requirements](docs/requirements.md) for acceptance tests and coverage.
- Never weaken requirements to accommodate an implementation. Report contradictions, gaps and architectural uncertainty.

## Repository structure

- `crates/` holds Rust crates in six downward layers (`base/`, `lang/`, `kernel/`, `engine/`, `worker/`, `app/`), and the standalone `crates/worker/tl-python` extension. See [docs/crates/README.md](docs/crates/README.md).
- `old/` holds quarantined legacy crates excluded from `Cargo.toml` for read-only reference during the rewrite — never import from, compile, or edit `old/`.
- `sdks/` holds the client SDKs: `sdks/python/` with the Python worker adapter and tests, `sdks/js/` for JavaScript/TypeScript, which the Workbench also serves to custom views as `/tl.js`, and `sdks/rust/` (crate `tl-client`, in layer `app/`). `ui/` contains the Workbench. `editors/` contains editor integrations and the language grammar.
- `pipelines/` holds real workloads. `benches/` holds performance benchmarks. `scripts/` contains verification and development tools.

## Code quality

- Limit handwritten source files to 400 lines (enforced by `scripts/size.py`) and directories to 20 direct files.
- Split by responsibility. Never split arbitrarily to satisfy limits.
- Prefer the smallest correct implementation. Simplify code where possible — do not just append. When you encounter broken, tangled, or bad code in scope, rewrite it cleanly instead of patching around it.
- Remove obsolete code, unused dependencies and unnecessary abstractions. Avoid speculative generalization, premature frameworks, unnecessary traits, duplicate implementations, compatibility layers and legacy fallbacks.
- Use descriptive names, explicit types and straightforward control flow. Explain non-obvious decisions and invariants in comments.
- Keep public APIs minimal and implementation details private. Prefer immutable data and pure functions where practical.
- No production TODOs, placeholders, fake implementations or silent fallbacks. Handle errors explicitly and preserve actionable context.

## Architecture

- Minimize architectural complexity. Respect crate boundaries and dependency direction.
- Keep planning and scheduling decisions pure. Isolate I/O. Keep domain logic independent of storage and transport.
- Use one implementation with identical execution semantics locally and remotely.
- Keep `tl-server` thin and stateless (HTTPS, auth, Workbench UI, `tl app`, optional R2 edge proxy). Execute work via per-run ownership and direct peer-to-peer data transfer without a stateful central coordinator.
- Co-located components communicate directly without internal RPC or serialization.
- Scope permissions by prefix/share boundary, isolate workers and enforce authorization at every trust boundary. Never expose secrets.
- Use one storage kernel (`tl-objects`, `tl-refs`, `tl-storage`) for all language features. Do not build language-specific storage engines.
- Preserve existing language semantics. Never invent syntax without approval.

## Performance

- Match or beat equivalent optimized Python scripts including R2 transfers. Preserve [Fieldgraph performance and request budgets](docs/requirements.md#performance).
- Fully cached execution makes zero payload requests to R2 or other internal object storage (and zero metadata HTTP locally, single-peer, or with `PostgresRefs`; at most one conditional `refs/heads/*` GET in multi-peer `ObjectRefs`). Keep cache checks extremely cheap.
- Avoid unnecessary intermediate uploads, downloads, allocations, copies, hashing, serialization and synchronization.
- Keep runtime mechanics in Rust and Python overhead minimal. Prefer vectorized operations, contiguous data and zero-copy transfers.
- Never make per-row control-plane RPCs or database writes. Batch metadata and coalesce payload reads. A row may require a separate request for its own remote object.
- Design for up to 200 ms round-trip latency per remote link, including peer ↔ peer, peer ↔ run owner, client ↔ `tl-server` and storage access.
- Count and minimize serial round trips to first output and durable completion.
- Measure performance-sensitive changes. Never assume an optimization works.

## Scalability

- Support [50 billion rows per table](docs/requirements.md#scale-verification) with metadata larger than RAM.
- Bound memory, queues, concurrency and in-flight work during planning, execution, publication and garbage collection.
- Avoid mandatory per-row database records. Keep incremental work proportional to affected data wherever possible.
- Support massive individual values and highly skewed groups.

## Caching

- Track data and functions with value edges. Track dependencies and invalidation at column granularity.
- Reuse equal values across rows and runs automatically when measured cost justifies it. Keep acceleration indexes disposable and reconstructible.
- Base runtime decisions on compute cost, size, latency and expected reuse. Honor explicit overrides, cache policies and durability requirements.
- Keep cache correctness independent of physical layout. Recompute whenever validity is uncertain.

## Execution

- Exploit all available parallelism. Independent work must never block on unrelated work.
- Overlap computation, transfer and persistence with bounded backpressure. Choose the cheapest compatible transport.
- Use direct references in process, shared memory across processes, CUDA IPC where compatible and direct peer-to-peer transfers across machines.
- Deliver values immediately between iterators. Materialize only where semantics require a barrier.

## Correctness

- Support every valid language invocation and output shape. Preserve value and function identity, ordering, multiplicity and provenance.
- Physical batching, worker placement and storage layout must preserve semantics.
- Handle concurrent mutations, retries, partial emissions, crashes and checkpoint recovery safely.
- Never treat incomplete results as cache hits or publish them as successful.

## Storage and durability

- Keep payloads, manifests, and commit history immutable. Make ref updates atomic via CAS, and keep publication and fenced TTL garbage collection crash-safe.
- Support historical reads, multi-bucket `origin` references, and materialized chosen-data shares (`shared/<share_id>/`).
- Default to zero-database object-storage CAS (`ObjectRefs`) locally and on R2/S3/GCS; support optional 3-table `PostgresRefs` (zero coordinator) for high-QPS multi-writer branches without rewriting payloads.
- See [docs/storage.md](docs/storage.md) and [NEXT.md](NEXT.md) for the target architecture and crate boundaries.

## Verification

- Add regression tests for every bug fix. Test behavior, edge cases, failures and invariants. Prefer real implementations over mocks.
- Run relevant focused tests, formatting, linting and architecture checks (`scripts/size.py`, `scripts/dag.py`, `scripts/docs_check.py`, `scripts/gate.sh`). Run full verification before declaring a substantial change complete.
- Never disable, weaken or delete tests to obtain a passing result. Report failed, skipped, blocked and unverified checks explicitly.

## Working rules

- Stay within scope. Preserve concurrent work and existing uncommitted changes.
- Never restore previously removed files without explicit approval.
- Never commit, push or perform destructive Git operations without approval.
- Add dependencies only with concrete justification. Fix root causes and avoid workarounds that conceal architectural problems.
- Keep explanations concise and distinguish implemented behavior from proposals.

## Agent workflow

- Implementation and review pipeline: **Opus 5.6 (medium)** implements → **Astra 6.3 (medium)** reviews → **Neon (medium)** reviews again (always auditing for correctness, security, overengineering, and simplification).
- Pipeline work aggressively: as soon as an implementation step finishes, kick off its review while immediately assigning the next independent work to Opus instead of waiting idle.
- Do not artificially cap at one agent per model/role: run multiple agents of the same type in parallel (e.g., 2+ Astra 6.3 reviews or multiple Opus 5.6 implementers on unrelated crates/worktrees) whenever pipelining or independent tasks allow.
- Write code fixes in batches first, then compile and run targeted tests once at the end rather than running slow/full suites between individual edits.
