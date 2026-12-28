# Check, run and recover

From the project Git root, check `tl --help` and subcommand help. If absent from PATH, locate the matching build. In the Tensorlane source checkout, `cargo build --locked -p tl` builds `target/debug/tl`. Never invent flags or emulate a missing runtime. Compilation checks types and SQL schemas without running the leaves.

## Validate changes

Run `tl fmt --check` and `tl check --locked`. The compiler checks every visible pipeline. Use `tl check --locked --deny-warnings --json` for strict diagnostics. Review global lists, unordered limits, mutable globals and worker caches before tuning. Use `tl fmt path.tlane` for intended edits and `tl check --codegen` after schema changes. Use `tl check --update-lock` only for intentional pin changes. It may use the network. Run `--locked` separately. Review generated files and applicable `tl.lock`, `uv.lock` (plus PEP 723 `# /// script` headers) and `Cargo.lock`. Commit them with source when authorized. Keep secrets and `tl.local.toml` private.

## Run one target

Example for `asr.tlane` with existing data. Confirm the store, branch, access and cost. A hosted preview can transfer Git objects. Use a clean tree without local overrides for protected destinations. Run each command separately with values from the previous steps.

```sh
tl branch --store "$store"
tl log --store "$store" --branch main -n 3
tl plan asr.tlane:scored --store "$store" --branch exp/asr --from "$base" --locked
tl run asr.tlane:scored --store "$store" --branch exp/asr --from "$base" --locked --plan "$hash" -m "Evaluate pinned ASR" --detach
tl status "$run" --store "$store" --branch exp/asr --errors
tl wait "$run" --store "$store" --branch exp/asr
```

- `base` is the retained data seed. `exp/asr` is the destination. Record its prior head separately. Inspect cached, new, stale and partial work. Check reasons, row bounds, cost and egress. Treat unknown estimates as unknown. Pass the full preview hash with identical targets, inputs and cache rules. Replan on `PlanStale`.
- Capture the returned run ID. `wait` exits 0 on success, 1 on failure or cancellation, 2 on timeout, 3 on partial completion. On timeout or disconnect, follow the original run before resubmitting. Only success can advance the data branch (a warm full hit under `ObjectRefs` on R2 keeps the unchanged head commit with zero commit PUTs).
- Inspect errors before retrying. For transient failures `tl retry "$run" --only-errors --store "$store" --branch exp/asr` uses archived source and locks. Wait on the new linked ID. Unresolved errors block publication to the destination. For edited code submit a new run. Reconcile uncertain external effects first.

## Control reuse

Prefer normal invalidation. To override, inspect the starting data and pass the same ordered `--cache` string to plan and run. Separate rules with `;`.

- `--try N` (e.g. `tl run asr.tlane:scored --try 50`) tests changed code on the first `N` rows on a `try/<branch>` branch without touching the main branch.
- `--cache 'REFRESH asr.tlane:scored.hypothesis WHERE id = 42'` forces that invocation and all sibling outputs. Other stale work can still run. For a strict one-clip test after a model change, filter upstream in an isolated experiment.
- `UNREFRESH asr.tlane:scored.hypothesis WHERE id = 42` restores the original result. Start from the commit containing the override. Predicates see the visible starting snapshot.
- `KEEP ops/asr.py:transcribe` persists reuse across a compatible change. Require explicit intent and evidence that old outputs remain valid. `UNKEEP ops/asr.py:transcribe` removes the alias. Never use KEEP to hide a bug fix or delete caches to fix a miss.

## Verify the published version

Each admitted run, even a full cache hit, captures source at `refs/tl/runs/<run_id>` without moving Git HEAD. There is no separate `tl commit`. Match the successful run to its data commit using `tl log`. Check the changed row at both immutable versions if the target already existed.

```sh
tl log --store "$store" --branch exp/asr -n 3
tl diff "$base..$result" --store "$store"
tl sql 'SELECT id, hypothesis, wer FROM "asr.tlane:scored" FOR VERSION AS OF '\''<commit>'\'' WHERE id = 42' --store "$store"
```

Replace `<commit>` with each commit in turn. Protect important versions with `tl pin "$result" --store "$store"` when authorized. Verify seed and origin retention too. `fetch` tracks metadata, `pull` materializes offline data, and `tl share` materializes a prefix-isolated read-only view under `shared/<share_id>/`.

Record the command with secrets redacted, cache rules, run ID, captured Git SHA, seed and result commits, origin versions, model and input digests, environment, hardware and deterministic settings. For exact replay restore captured source and locks separately from `--from`. Recompute in isolation against frozen inputs without reusing computed outputs. Compare ordered values, identities, port counts and artifact digests. Disclose any nondeterminism. A cache hit alone cannot prove reproducibility.
