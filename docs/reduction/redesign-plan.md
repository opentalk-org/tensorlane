# Redesign: planning + graph + client layer

Read-only proposal, 2026-11-30. Nothing was built or run. Sources: the code, `reduction/coordinator-graph.md` §2.2–2.6, §3 and §5, `reduction/node-protocol-python.md` (Python part), `docs/api/fieldgraph.pyi` and `docs/contract/*.md`.
**Baseline (this scope):** 29,057 lines by `wc -l`. Without `#[cfg(test)]` tails that is **26,911**:
- coordinator `plan`, `streaming`, `jobs`, `host`, `server`, `nodes`, `placement`: 12,357
- `fg-graph`: 4,611
- `apps/`: 4,207
- `python/fieldgraph` without `workers/worker.py`: 5,736

**Proposal:** about **15.1k non-test lines** (tests extra), every file ≤400 lines. That includes ≈200 new batched catalog lines in fg-store. The optional cuts in §9 bring that to about 13.5k, at the costs listed there. I did not tune per-file numbers to reach 13k. Rows marked *(inv)* use the inventory's estimates, because I did not read those files closely enough to redesign them.

API, CLI commands, system columns and every `PlanError` text stay byte-identical. Op-key hashing stays in Python.

## 1. Why the layer is large today

Four structural causes. Deduplication alone fixes none of them.

1. **Two graph models.** Python builds its own node objects (`refs.py` `CallNode`/`ViewNode`/`OfNode`/`GraphNode`). `spec.py` `Builder` (515 lines) then translates them into the `GraphSpec` dict. Anonymous naming, named twins and op locations are worked out during that translation. Rust re-indexes the result (`index.rs`, `loops.rs`), and the coordinator re-derives facts such as worker counts and writer keys a second time (inventory §3 #13).
2. **Planning interleaves I/O and decisions.** It does this across about 20 passes:
   - `plan_at` awaits catalog reads inside loops. For example, it reads two counters per op one after another (`plan.rs` ≈320).
   - Hits, resume, view restore, incremental views, orphans and coverage each re-derive the "skipped" set: `uncovered`, `coverage_of`, `skipped_hits`, plus the hit predicate repeated 11 times.
   - `streaming.rs` implements the resume decision twice: once for a single call (S3/S4) and once per `by=` bucket (S5).
3. **Refusals live in three places.**
   - The `PlanError` enum, plus a hand-written `Display` of about 280 lines.
   - Pure checks in `checks.rs`.
   - I/O checks in `plan.rs`: `check_upstream` 324, `uncomputed_and_readers` 112, and the `kept_keys` refusals.
4. **Four hand-written RPC surfaces for one method set:**
   - about 40 `#[pymethods]` in `apps/py/client.rs`
   - the `host.rs` `call_as` match
   - the `server.rs` `client_call` match
   - `apps/fg/backend.rs`, with a second Local/Cluster split and a `LocalCatalog`. The CLI repeats the same split per command.

## 2. R1: one graph IR, built at bind time

`fg_protocol::GraphSpec` (`NodeSpec`, `TableSpec`, `ArgValue`, `Shape`) becomes the only graph model in both languages.

- **Python creates IR at bind time.** `Op.__call__`, `p.view`, `t.of` and `fg.graph` each append an IR node dict to the project graph the moment they run. The dict carries the `key_base` and `key_rest` computed in Python.
- **Handles hold ids only.** `Table`, `Column` and `Value` hold node and table ids plus field paths.
- **`spec()` becomes a filter.** It is the subgraph reachable from the targets plus the worker list. It no longer translates anything.
- **Naming and twins.** The anonymous name stays `_t_<op>_<key_base[:12]>`, as in today's `spec.py` 27. Named twins are not equal by `key_base` alone: per-row bases leave out the table. Twins are dropped in the Rust `GraphIndex` by a structural hash: op key + `key_base` + shape + `row_table` + argument refs (today's `_same_call`).
- **Stays in Python:**
  - Shape detection: the return type (Column/Table/Value) is fixed at bind time. It becomes the 4×2 table from `definitions.md`.
  - Every `TypeError`, `KeyError` and `AttributeError` check that `errors.md` assigns to Python entry points.
  - Definition-time `ValueError`s (coding rule 8).
- **Moves to Rust:** the writer type conflict check, through the existing `_native.type_conflict`.
- **Fact derived once:** the per-op environment that keys need (worker envs → packages) is computed one time.

**Stored-column recovery** (`project.py` 775–888) stays in Python, because it re-hashes reached code. Two things go, because the owner reimports all data:
- the pre-Wave-2 fallback
- the "node is a string" branch

| New file | Est. | Replaces |
|---|---:|---|
| `fieldgraph/ir.py`: IR node dicts, table registry, reachable `spec()`, anonymous names | 300 | `graph/spec.py` 515; `refs.py` node classes ≈130 |
| `fieldgraph/refs.py`: Table/Column/Value/Writer dunders | 200 | `graph/refs.py` rest ≈216 |
| `fieldgraph/ops.py`: Op, Batch, secret, `graph()`, shape table, option checks, templates | 380 | `graph/ops.py` 637 |
| `fieldgraph/project.py` 300 + `tables.py` 100: Project methods as `_native.call(...)` | 400 | `project.py` 1,047 (split) |
| `fieldgraph/jobs.py`: Job, Result, Actor, Future, stored-column recovery | 300 | `project.py` rest; `streaming/__init__.py` 193 |
| `cache/keys.py` 380 + `cache/packages.py` 300: walker/normalizer; lock, commit and `_Records` stamps | 680 | `cache/keys.py` 1,185 *(inv: 650)* |
| `tables/codec.py` 350 + `tables/hints.py` 200 | 550 | `tables/codec.py` 935 *(inv)* |
| `tables/tensors.py` | 350 | 558 *(inv)* |
| `workers/bundle.py`, `__init__`, `cli` | 230 | 319 *(inv)* |
| **Python total** | **3,390** | **5,736** |

## 3. R2: planning as phased facts, then one pure decision pass

`plan.rs` (3,526) and `coordinator/streaming.rs` (1,471) become three steps.

1. **Fetch facts in a fixed number of batched rounds.** Each round sends one batched request per store or catalog, in parallel:
   - **F1:** table heads for all graph tables, plus one catalog snapshot. The snapshot holds counters (tombstones, refresh), recipes, writer sources, drops, stored op keys, `keep` mappings, declared code and store ids. Refresh slices are evaluated in the same round.
   - **F2:** `fixed_table_state` (content version, recorded ids) for unlisted fixed inputs. Keys depend on it.
   - **F3:** keys are computed as pure code. Then one batched `calls_by_keys` lookup covers call keys, `key_base`s, `by=` buckets, loop keys and view keys. It also returns the latest call per key and the running-call claims.
   - **F4:** only for calls whose previous call exists under another key, or that continue:
     - diffs, batched per (table, old_v)
     - committed yields and cursors
     - `max_call_pos` for Of tables
     - the last yield of the resume type, for killed runs
   - **Record:** one catalog transaction.
   - **Sequential round trips per `p.run`:** today `plan_at` makes O(ops + tables + value nodes) of them; this design makes at most 4 plus the record. That fits the approved request-count plan.
2. **Decide (pure, in `fg-graph`).** Nodes are visited in topological order. Each listed call, loop or stored view gets one `Decision`: `Hit{call|version}`, `Continue{cursor}`, `Rewind{point, replaces}`, `New{replaces}` or `Covered{fragments}`.
   - A stored view is a call: restore is `Hit` and incremental is `Continue`.
   - A loop is one call under its loop key.
   - A `by=` op applies the same rule to each bucket's slice of the batched facts.
   - Per-row ops get `Covered` from fragment coverage.
   - `skipped` is computed once from the decisions. That deletes the three skip-set passes, orphans as a separate query, and the 11 copies of the hit predicate.
3. **Emit today's `JobPlan` and `LeaseSpec` mechanically from the decisions.** The node interface does not change in phase 1.
   - Hit calls get their `fg.calls` rows from the same record path as run calls, so `finish_hit_only` (J6, counted in `jobs.rs` §8) goes.
   - Orphans (1→N children last written by another job) become an F3 fact computed once per job and emitted into today's lease fields. Folding them into `replaces` is phase 2 only, because a per-row expand has no `CallPlan`.
   - `LeaseShared` (heads, caches, credentials, orphans) is built once per job, not once per lease.

| New file | Est. | Replaces |
|---|---:|---|
| `graph/decide.rs`: `Decision` and `decide(node, facts)`; bucket and loop application | 400 | `resume.rs` 99; S3–S5 and S7 rule logic; L7–L9 rules; `uncovered`/`coverage_of`/`skipped_hits` |
| `graph/cursor.rs`: `CallCursor` and `resume_point`, kept | 150 | `cursor.rs` 166 |
| `coordinator/facts.rs` + `facts_calls.rs`: F1–F4 | 650 | L6, L11, L13 I/O helpers; S2, S6; `restorable_view_version`; `orphans`; `fixed_table_state`; `evaluate_slices` |
| `coordinator/plan.rs`: facts → keys → decide → rules → `JobPlan` | 300 | `plan_as`/`plan_at` 485 |
| `coordinator/record.rs`: `record_plan` and job start, shared with `recover_jobs` | 250 | L10 173; post-plan setup duplicated in `server.rs` 680–719 |
| `coordinator/lease.rs`: lease spec from per-job shared state | 300 | L3 480 |
| `store/catalog/batch.rs` (new): `calls_by_keys`, `counters`, snapshot (Postgres + SQLite); today only per-key `find_call`/`latest_call`/`counter` exist (`db.rs` 320–428) | 200 | — |
| **Planning total** | **2,250** | plan 3,526 + streaming 1,471 + cursor/resume 265 = **5,262** |

## 4. R3: refusals as a declarative table

- **Errors file.** `PlanError` gets a `thiserror` `#[error("…")]` on each variant, so the text sits next to its fields and the 280-line `Display` disappears. `Stale` keeps a small custom formatter for its list. A golden test pins every variant's text byte for byte.
- **Rules file.** It holds `RULES: &[(&str, fn(&Ctx, &mut Vec<PlanError>))]`, where `Ctx` = IR index + facts + selection. The I/O refusals become pure rules, because F1–F4 already fetched their facts:
  - `check_upstream` (stale, version refs)
  - uncomputed inputs and incomplete samples
  - the five `keep=` refusals
  - `refresh` not run
  - `SetBased`
  - costs and workers
  - `PolicyRejects`, `StoreUnseen` and `PackageNotLocked`, which the coordinator pushes onto the same list
- **One output path.** All rules run, and `submit` fails with the joined texts, as today.

| New file | Est. | Replaces |
|---|---:|---|
| `graph/refusals/errors.rs` | 180 | `checks.rs` 23–360 (338) |
| `graph/refusals/rules.rs` + `rules_io.rs` | 600 | `checks.rs` 362–1107 (746); `check_upstream` 324; `uncomputed_and_readers` 112; `kept_keys` 85 + `stored_op_key` 24 |

## 5. R4: graph index, selection and keys computed once

- **`graph/ir.rs` (400)** merges `index.rs` lookups with `loops.rs` reads, deps and SCCs.
  - View column reads come from `ViewFacts`, which the coordinator computes with the real SQL parser (`fg_store::sql`). The hand scanner `selects_all` (≈140) goes. `graph` cannot depend on `store`, so the facts are handed in.
- **`graph/select.rs` (250)** holds the run rule (`listed`, live tables, editable reads), `stage_sets`, and expanding explicit targets. It replaces `plan.rs`'s copy of the explicit-target block and the six active-stage sets.
- **`graph/keys.rs` (380)** owns `ranks`, `worker_count` and the writers key. The coordinator's copies go (inventory §3 #13).

| | Now | Est. |
|---|---:|---:|
| `index.rs` 725 + `loops.rs` 389 → `ir.rs` + `select.rs` | 1,114 | 650 |
| `keys.rs` | 523 | 380 |

## 6. R5: one RPC surface from one schema

- **New `fg_protocol::rpc.rs` (200).** `enum Rpc` is serde-tagged by method, with typed args, and covers every client method:
  - `declare`, `define_view`, edits, `sync_literal`, `submit`
  - `status`, `wait`, `cancel`, `pin`, `progress`
  - `sql`, `diagram`, `gc`, `drop`
  - renames, recipes, secrets, store, blobs, `job_graph`/`job_code`, `register_worker`

  It also defines the reply types.
- **Dispatch.** `host::dispatch(access, Rpc, body)` is the one match. `server.rs` `client_call` forwards to it and keeps only what needs the server: auth, fleet, store admin, relay, tickets.
- **New `coordinator/client.rs` (250).** `Conn { Local(Arc<ProjectHost>), Cluster(Arc<Peer>) }` with `call(Rpc, body)`, a streaming `sql`, and a blob put. Both apps use it.
- **PyO3.** One generic `call(method, args_json, body)` plus `sql` and blob paths. The ≈40 typed pymethods and `runtime.rs`'s `LocalRoute` duplicate go.
- **`fg` CLI.** The clap tree is kept, because it is contract-fixed. Each command becomes `conn.call(Rpc::…)` plus a printer. `backend.rs` (`Backend` trait, `LocalCatalog`) goes.

| File | Now | Est. |
|---|---:|---:|
| `protocol/rpc.rs` (new, counted) | 0 | 200 |
| `coordinator/client.rs` (new, counted) | 0 | 250 |
| `apps/py`: `client.rs` + `runtime.rs` → `native.rs` | 1,316 | 300 |
| `apps/py`: `actor.rs`, `link.rs`, `arrow_ffi.rs`, `workers.rs`, `lib.rs` | 1,374 | 1,110 |
| `apps/fg`: `lib.rs` + `backend.rs` → `cli.rs` 350 + `cmds.rs` 350 | 1,517 | 700 |

## 7. R6: diagram without layout (owner decision)

The diagram returns:
- **boxes:** IR call, view, Of and table nodes, with title, kind, shape label, worker, doc, status and marker
- **edges:** IR inputs
- **groups:** `Graph` nodes
- **previews:** two rows per table through one batched SQL read

History merge across jobs (`fg graph`) is a union of boxes by key, with the newest job winning. The flow, label, placement-text and `Sample` machinery goes.

| | Now | Est. |
|---|---:|---:|
| `graph/diagram.rs` 920 + `host.rs` glue (1516–1600, 2046–2362 ≈400) | 1,320 | 280 |

## 8. Rest of the coordinator in scope

These rows are mostly *(inv)*. The redesigns above touch them only through R2 and R5.

| File | Now | Est. | How |
|---|---:|---:|---|
| `jobs.rs` | 1,086 | 550 | J6 gone (R2); progress/outcome kept; one input-tag writer *(inv 620)* |
| `host.rs` (incl. ≈400 diagram glue, which goes to R6) → `host.rs` 350, `rpc` dispatch 200, `edits.rs` 2×200, `store_ops.rs` 350 | 2,362 | 1,300 | One dispatch (R5); one blob-ingest path; index upkeep shared with the publisher *(inv)* |
| `server.rs` | 2,230 | 1,350 | Client dispatch forwarded (R5); `recover_jobs` uses `record.rs`; transport, publish pipe, uplink and relay kept *(inv 1,620)* |
| `nodes.rs` | 1,017 | 700 | *(inv 750, low confidence)* |
| `placement.rs` | 665 | 450 | Hit predicate from `Decision` *(inv 500)* |
| `graph/streaming/live.rs` (LiveLog) | 650 | 450 | Mechanism kept. It runs on the node: move it to `fg-node` (counted here) |

## 9. Total and optional cuts

| Group | Now (non-test) | Proposed |
|---|---:|---:|
| Python client (R1) | 5,736 | 3,390 |
| Planning (R2) incl. `decide`/`cursor` (+200 new store lines) | 5,262 | 2,250 |
| Refusals (R3): `checks.rs` (plan.rs refusal lines sit in the row above) | 1,107 | 780 |
| IR/select/keys (R4) + graph `lib.rs`/`streaming.rs` | 1,669 | 1,030 |
| RPC + apps (R5) | 4,207 | 2,560 |
| Diagram (R6): `diagram.rs` (host glue sits in `host.rs` below) | 920 | 280 |
| Coordinator rest + LiveLog (§8): 1,086 + 2,362 + 2,230 + 1,017 + 665 + 650 | 8,010 | 4,800 |
| **Total** | **26,911** | **≈15,100** |

**Optional cuts toward 13k** (≈1.6k together):

1. **Phase 2: per-node decisions inside the IR.** `JobPlan` becomes the IR plus one `Decision` per node. That drops the `listed`, `live_tables`, `fixed`, `calls`, `loops`, `view_keys`, `incremental_views` and `replay_views` maps.
   - Saves −300 here and more in fg-node.
   - Cost: the node interface changes, so it needs node-side work and a review.
2. **Codec on `pa.array` inference plus a tag layer.** Saves −250.
   - Cost: loses the exact typed round trip listed in `codec.py` 1–60.
3. **CLI commands generated from the `Rpc` table** (variant + printer). Saves −250.
   - Cost: hand-written help text and per-command error wording. The CLI contract must still match.
4. **One handler for the server's node RPCs and the test-mode `ControlPlane`.** Saves −300.
   - Cost: a test-mode regression risk in owner-lock and orphan-fail.
5. **Fleet state (`nodes.rs`) as catalog rows behind the generic system-table provider.** Saves −250.
   - Cost: low confidence; it touches liveness.
6. **Drop stored-column recovery's staleness re-hash** and let the planner refuse instead. Saves −80.
   - Cost: a later error that names less.

Not recommended: op keys from a module source hash (−450); it violates Req 6.

## 10. Must keep: where each item lives after the redesign

| Item (inventory §4, cache/streaming contracts) | New home |
|---|---|
| `replaces` obsolete-tail rule (once, not 5 sites) | `decide.rs` `New`/`Rewind` |
| Killed-run checkpoint recovery: last resume-type yield + same-key identity check | F4 fetch + `decide.rs` |
| Arrival-order passes always rewind to 0; multi-pass → new call | `decide.rs` via `CallCursor` (`cursor.rs`) |
| Of-table cap `max_call_pos` | F4 + `decide.rs` |
| Batched diff per (table, old_v) for `by=` | F4 (`facts_calls.rs`) |
| `RunningCalls` claim: a later same-key job waits, then replans | F3 claim + `plan.rs` retry loop |
| Orphans / 1→N obsolete children | Folded into `replaces`; computed once per job, not per lease |
| `SetBased` refusal; set-based consumers of endless live outputs | `rules.rs` |
| `FollowNeedsComplete`, `LoopWaits`, `LoopOwnStream`, `ReadTwice`, `EditableUnread` | `rules.rs` (texts pinned) |
| Stale and uncomputed checks; incomplete samples; sample provenance (`limit`) | `rules_io.rs` over F1–F3 facts; provenance in `record.rs` |
| `keep=` refusals and the persisted kept-key mapping | `rules_io.rs` + F1 + `record.rs` |
| `refresh` sequence vs `refresh={op: view}` slices (string `_id`s) | F1 slice evaluation + `decide.rs` (per-row slice vs whole) |
| Per-parent `keep`/slice for 1→N (cache.md, not built yet) | `decide.rs` applies the per-row rule per parent; adds ≈80 when built |
| Drops since a restored view version; unread-column-only commits | F3 view lookup + `decide.rs` `Hit{version}` |
| Fixed versions recorded in `fg.jobs.inputs`; tags of inputs | `record.rs`; `jobs.rs` tag writer |
| Fragment coverage (unchanged fragments are not read) | `decide.rs` `Covered` |
| `fg.codes`/`limited`: one source of truth | `record.rs` writes the catalog; recovery reads properties |
| All `PlanError` texts; exception classes per `errors.md` | `errors.rs` golden test; Python keeps its own classes |
| Definition-time failure (rule 8); shape at bind time | `ops.py` |
| Op-key bytes and deterministic seeding | `keys.py`: reset acceptable (owner: no old data); seeding is worker-side, untouched |

## 11. Risks

1. **Op keys move with the IR change.** `key_base`/`key_rest` text may change, which invalidates caches. That is acceptable under "no old data", but `keep=` mappings recorded before the change become void.
2. **Decision-pass equivalence.** The three skip-set passes and the S3/S5 paths hold edge cases that are only known from tests: killed runs, Of caps, unread-column commits.
   - Mitigation: before deleting `plan.rs`, run the old and new planners side by side over the existing `[tm]` acceptance graphs and diff the `JobPlan`s.
3. **Phased facts may over-fetch.** F1 reads every graph table's head, even unlisted ones.
   - F1 and F3 must stay single batched requests. A per-key loop would bring back today's sequential cost at 150 ms.
   - F4 must touch only resumed calls, so that work scales with change.
4. **The generic RPC loses typed per-method PyO3 signatures.** Argument errors surface as `Protocol` errors unless `Rpc` deserialization failures map to `TypeError` in the Python wrapper.
5. **Refusal ordering.** Joined texts must keep today's order. `RULES` order defines it, and the golden test pins it.
6. **Estimates are ±25%.** Rows marked *(inv)* rest on signature-level reading. `nodes.rs`, `placement.rs` and most of `server.rs` were not redesigned. Files estimated at 380–400 (`ops.py`, `keys.py`, `ir.rs`, `decide.rs`, `keys.rs`) split in two if they grow, e.g. `decide.rs` → `decide.rs` + `decide_by.rs`.
