VERDICT: REJECT

# Review 12 of the rewrite plan (2026-11-25)

I read the plan as the README orders it: README owner decisions first, then spec.md, then signatures-*.md, then sources. I checked numbers and cited sources myself and ran nothing. I classed each issue by the README's four blocking kinds:

1. data loss, corruption or a broken invariant;
2. a gate miss beyond tolerance;
3. a dropped or changed public feature;
4. a decision the coder must invent.

## Blocking issues

### B1. Workers in other languages lose their declared code version

**What.** The feature "Workers in other languages" is documented in `docs/features/workers.md`. It works like this:

- A process speaking FGP (for example `crates/node/examples/rust_worker.rs`) declares in its `Hello` the code version of each op it serves (`code`).
- The node records that declaration with the coordinator when the process connects.
- Planning keys the op by the recorded version.
- Only processes declaring that version run the op's batches. When none is connected, the op's rows fail with a `WorkerError` naming the op and the version, rather than waiting or running the Python stub.
- A process that connects after the job was planned never serves that job.

The plan keeps the two ends of this mechanism but deletes the middle. A coder cannot build the feature from the plan without inventing the missing message field, the missing state and the missing rule.

**Where and evidence.**

- **What is kept:**
  - `Hello` still carries `code: BTreeMap<String, String>` (signatures-base.md:396-399).
  - The store keeps `CatalogTx::declare_code(project, worker, code)` (signatures-store.md:1927) and `Catalog::declared_code(project)` (signatures-store.md:1843).
  - The catalog keeps its `declared` table (spec.md:1540, signatures-store.md:1779).
  - The coordinator's planner reads that table: `plan.rs` `declared(graph)`, "Codes of hand-started workers from catalog `declared`" (signatures-runtime.md:399-400).
- **No one writes the declared version:**
  - The node's `fg.workers` row is "kept: N/node/processes.rs:633-663 (no `code` field)" (signatures-runtime.md:2050).
  - The node → coordinator method `worker` maps only to `ProjectHost::register_worker(&self, w: &WorkerRow)` (signatures-runtime.md:1040, :274-275).
  - `WorkerRow` has no code field (signatures-store.md:2007-2009).
  - No signature file calls `declare_code`. I grepped all four plan files; the only hits are its definition.
  - Today the coordinator's `worker` arm calls `host.catalog.declare_code(&row.name, &parse(code)?)` before `register_worker` (crates/coordinator/src/server/calls.rs:316-323).
- **No rule routes by version:**
  - pool.rs deletes `code_version` (`N/pool.rs:903`) and `check_declared` (`N/pool.rs:426`) (signatures-runtime.md:2086-2092; also :2241, :3232, :3290; spec.md:2227).
  - Today `check_declared` refuses to run an op on a process unless a connected process declares the version the job keys it by (crates/node/src/pool.rs:426-439).
  - The kept `Declared { ops }` only says which ops a process names. An empty list serves every op of its worker (signatures-runtime.md:1990-1994).
- **Contradiction:**
  - `Declared` drops `code` because "code versions [are] left with `JobPlan.declared`" (signatures-runtime.md:1990).
  - spec.md:837 deletes `JobPlan.declared` ("Deleted: `codes`, `declared`, `partition`, …"), and so does signatures-base.md:841.
  - interfaces.md:2688 still maps "other languages" to processes.rs and pool.rs, so the plan meant to keep the feature.
- **Tests that break:**
  - `test_a_worker_in_another_language_serves_an_op` (tests/test_workers.py:1640). It asserts the job's `op_key` differs from the stub's. With nothing written to `declared`, the op is always keyed by the stub, so the assertion fails.
  - `test_a_worker_connecting_during_a_job_never_serves_it` (:1701).
  - `test_rows_fail_when_the_worker_their_key_names_goes_away` (:1849).
  - `test_the_declared_code_keys_an_op_whether_or_not_its_process_is_connected` (:1884).

**Which kinds.**

- **Kind 3:** a dropped public feature, documented in docs/features.
- **Kind 4:** a contradiction (`JobPlan.declared` is cited, but deleted). The coder must also invent a message field (`code` on the node's `worker` request) and a routing rule.
- **Kind 1, as a consequence:** without the version check, a process of another language that names the op can compute cells that are then stored under a key naming different code. Test :1701 asserts that this never happens: the cells of a stub-keyed job hold only the stub's results. The plan as written has no rule that prevents it.

**Fix (smallest).**

1. The node's `worker` request carries the process's `Hello.code`. The handler calls `CatalogTx::declare_code` before `register_worker`, as today. This means either a `code` argument on the `worker` method or a field in its args (signatures-runtime.md:1040, :2050, :274).
2. Put the op → declared-version map the planner computes (`plan.rs` `declared`) into the lease. This could be a `LeaseSpec` field, or `JobPlan.declared` restored in spec.md:837 and signatures-base.md:841. Either way, the node then knows the version each op is keyed by.
3. Restore `check_declared` in pool.rs:
   - An op with a declared version runs only on a connected process of this project whose `Declared` names that op at that version.
   - With no such process, the op fails with `Error::Worker("op <op>: no connected process declares code version <v>, the version this job keys it by")`, as today.
   - Extend `Declared` with `code: BTreeMap<String, String>` again.

## Non-blocking issues

1. **codec.py's new native kinds contradict spec.**
   - Part F `tables/codec.py` (signatures-runtime.md, codec section) adds `COMPLEX`, `RANGE` and `ATIME` kinds, so `1j`, `range(…)` and aware `time` stop pickling.
   - spec.md §12 (line 2610) keeps "codec common types, pickle fallback | kept rules of `py/tables/codec.py`". spec.md:2658 keeps `test_unknown_objects_and_mixed_columns_still_pickle`, which asserts `[1j]` and `[range(3)]` carry `codec.PICKLE` (tests/test_tables.py:657-663).
   - docs/features/tables.md documents that `complex`, `range` and aware `time` pickle.
   - spec outranks the signature files, so a coder following precedence adds no new kinds. That is why I do not count it as blocking.
   - Fix: delete `COMPLEX`, `RANGE`, `ATIME` and the "+ the three kinds" clauses from the codec.py section, and coverage row 4b's "codec kinds" (coverage.md:675, interfaces.md:2877). If the owner wants native kinds, that changes a documented storage format and a kept test, so it needs an explicit README decision.
2. **Stale Needs line for `ipc_bytes`.** The part E Needs list says `ipc_bytes(&RecordBatch) -> Result<Bytes>` must be added to part D's actor.rs (signatures-runtime.md:8145). Part C already re-exports `fg_protocol::ipc_bytes` (:2727), and base defines it returning `Result<Vec<u8>>` (signatures-base.md:888). Fix: drop the line and use `Vec<u8>` (or `Bytes::from`) at the callers.
3. **`on_shrink` is missing a parameter.** `NodeHost::on_shrink(&self, job, generation, give)` omits `set`. Its doc calls `NodeRuntime::shrink(job, generation, set, give)` (signatures-runtime.md:2810), and `Message::Shrink` carries `set`. Fix: add `set: &str`.
4. **The `join` reply has fields `Joined` does not read.** nodes.rs `join` describes its reply with `adopted`/`cancelled` and says Part B's `Joined` reads it, but `Joined` says "the reply carries no lease lists". serde ignores the extra fields, so this is harmless. Align the two texts.
5. **Seq dedup runs before the generation check.** `Publisher::submit` runs seq dedup before `check_generation`, so a resend from a generation that has since ended is answered from the dedup record instead of `Fenced`. This is consistent with spec 6.5–6.6 as a refinement, since the answer is the original ack. State the order in spec 6.5.
6. **Message trace loses Assign fields.** signatures-base §2.8 drops the "per-field trace printer (40 lines)" and keeps only `trace_hello`. docs/features/transport.md says "`Hello` and `Assign` lines also carry their fields", and spec §10 keeps the trace (`FG_LOG=fgp=trace`). Keep an Assign field line, or update transport.md at the swap.
7. **Test-mode transport name changes.** Test mode's `fg.workers.transport` becomes `inprocess` (was `direct`), and transport.md's "test mode opens no FGP connection" no longer holds. interfaces.md:2688 says the docs are updated at the swap. These are internals, not a dropped feature.
8. **Gates with ⚑ margins: I recomputed every allowance; no row exceeds its allowance.** Each allowance is gate × 1.2, rounded up to the next whole RTT of the row's link (150 ms at C).
   - **LJ052, delete after idle, at C:** gate 800, so 960, rounded up to 1,050. I recomputed the plan's sum from its steps: ½ 75 + deletion PUT 150 + manifest (1 + 4) 750 + ½ 75 = 1,050. It is exactly at the allowance, which counts as met. There is no headroom, so any added step on this path misses.
   - **LJ016 at D:** I recomputed it from spec.md:164's steps: submit 75 + lease 75 + input read 170 + 2 hops at ½ RTT each 150 + publish 75 + data 20 + manifest ∥ tag 20 + reply 75 = 660. This matches the note. The table gives no D gate for it.
   - **Rows where I recomputed the allowance but took the plan's figure from spec's step notes:**

     | Row | Gate | Allowance | Plan figure |
     |---|---|---|---|
     | LJ055, at C | 400 | 480 → 600 | cold 450 |
     | LJ055, at D | 427 | 512 → 600 | 490 |
     | LJ057, at C | 400 | 600 | 450 |
     | LJ057, at D | 427 | 600 | 470 |
     | LJ058 after idle, at C | 507 | 608 → 750 | 675 |
     | LJ059, at C and D | 200 | 240 → 300 | 150 |
     | Per hop, at C and D | 100 | 120 → 150 | 75 |
     | LJ012, at C | 600 | 720 → 750 | cold page 600 |
     | LJ048, at C | 500 | 600 | 450 |
     | LJ060, at C | 400 | 600 | 450 |
     | 1,000 new rows done, after idle, at C | 1,500 | 1,800 | ≤ 1,650 |
     | Rerun, at B | 53 | 63.6 → 80 | 61 |
     | LJ016, at A / B | – | 2.4 / 240 | ≤ 2.25 / 231 |

     The CPU and moto parts of the rows at A and B are unmeasured. That is not a blocking kind.
9. **Line budgets are over.** signatures-runtime's totals are Python +34% and `_native` +33% (Rust total +12%), each with reasons. This is not a blocking kind. The owner should accept spec §8/§9's raised numbers, as the file reports.
10. **Remaining open item.** The part F Needs list says part B must still add `JobPool::in_process` (signatures-runtime.md:8202-8205). Part B already defines it (:2143) and `ThreadWorkers` (:2133). Update the line.

## What I checked and found consistent (no issue)

- **`__init__.pyi` against part F.** Every public name, signature and default in the stub has a defining item in part F, with the stub's text: `project`, `op`, `graph`, `Batch`, `secret`, `Project.*`, `Column`, `Table.*`, `Value`, `Op`, `Job.*`, `Actor`, `Future`, `Result`, and the three exceptions.
- **The `fg` CLI.** Part E's clap `Command` matches today's `apps/fg/src/lib.rs:20-245` subcommand by subcommand and flag by flag: server, node (`--connect`, `--runtime`, `--policy`, `--memory`, `--check`), worker start/stop, project rm, secret set/rm, sql, gc, graph, wait, ui, token create/revoke, share, store set/unset, update.
- **Environment variables.** spec §10 lists every variable that docs/features/workers.md, secrets.md, auth.md, cache.md, partitions.md and sql.md name, including `FG_HANDOFF_MS`, `FG_PARTITIONS`, `FG_STORE_SESSION_SECONDS`, `FG_SECRET_KEY_FILE`, `FG_SHM_DIR` and `FG_SQL_FORMAT`.
- **`fg update` across versions.** A `Hello` protocol mismatch gets one `Error` and then serves only `update` (spec.md:774), so nodes on an older version can still update.
- **Client upload path.** `UploadChunk.files: Vec<UploadFile{hash, len}>` exists in base (signatures-base.md:1290-1294), so spec 5.59's file list has a wire field. `Upload::new` exists (:1300).
- **System records.** `NodePublisher::record` exists (signatures-runtime.md:4771) for `report_errors` and `report_logs`.

## What I read

**In full:**

- plan/README.md
- plan/spec.md (2,703 lines)
- plan/signatures-runtime.md (lines 1–8254, all of it, in parts)
- python/fieldgraph/__init__.pyi (471 lines)
- docs/features/: auth.md, batching.md, cache.md, execution.md, graph.md, partitions.md, secrets.md, sql.md, tables.md, transport.md, ui.md, workers.md

**In part, by grep and targeted reads:**

- plan/signatures-base.md: Hello, `ipc_bytes`, `UploadChunk`/`UploadFile`, `Upload`, conn.rs trace, `JobPlan` deletions at :841, `BlobGone`.
- plan/signatures-store.md: `WorkerRow`, `upsert_worker`, `declare_code`, `declared_code`, catalog tables, `BlobGone`.
- plan/interfaces.md:2680-2710 (feature map) and :2877; plan/coverage.md:675, :888.
- Today's code and tests:
  - apps/fg/src/lib.rs:20-250
  - crates/coordinator/src/server/calls.rs:300-330
  - crates/node/src/pool.rs:426-450
  - tests/test_workers.py:1617-1730
  - tests/test_tables.py:657-690

I did not read any other plan/review-*.md or plan/history.md.
