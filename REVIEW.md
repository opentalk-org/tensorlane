# Review findings

Open findings from the independent review of every commit on 2026-12-01 up to `23534960`. A finding closes when its fix is committed and the named test shows the fixed behaviour. Owners are agent names from the lead's request files.

| # | Severity | Finding | Owner | Status |
|---|---|---|---|---|
| 1 | blocker | `local_requests_match_requests_md` (`crates/fg-embed/tests/requests.rs`, `fg_testkit::Counts::over`) fails only above target, but `docs/tests.md:1242` asks for exact counts. A row that silently skips work passes. Restore exact equality; a count below target means the documented target moves down with its reason, or the product skipped work. | REQ | open |
| 2 | major | `crates/fg-store/tests/gc_memory.rs` runs 1M keys, where a naive whole-set sweep (16–32 MB) still fits its 48 MiB bound. Its plan line was shrunk from 10M to match. Restore 10M keys, or a size where a whole-set sweep exceeds the bound. | R | open |
| 3 | major | Property tests (`tests/test_properties.py`, `tests/programs.py:228`) halved their examples and fixed the seed (`derandomize=True`), while the plan says "any random sequence". Restore the planned example counts, use random seeds that print on failure, and run long cases in long slots. | R | open |
| 4 | major | `stale_inflight_cell_after_update_is_never_visible` (`crates/fg-embed/tests/commit.rs:174`) accepts two outcomes. `execution.md:17` fixes unlisted `t`, so the assertion is `y[1].is_none()`. | REQ | open |
| 5 | major | The view driver keeps every written row's `_id`/`_pos` in an unspilled `Vec` for the lease's life (`fg-node/src/stored.rs` `placed`, `zset.rs:365`), unbounded under `follow` (CLAUDE.md rule 6). Bound it, or spill it like `written`. Then re-check `shape.by` P5's stated reason (finding 9). | N-chain | open |
| 6 | major | Known-red tests pass by early return or a module `pytestmark = mvp(3..5)` when `FG_MVP` defaults to 1, so the documented `cargo test` and `pytest` commands skip MVP 3–5. All five MVPs are now the target, so the default is 5, and no `#[ignore]`-style escape remains. | R | open |
| 7 | major | `examples_and_skill_snippets_run_as_written` reads untracked `examples/` and `skills/fieldgraph/`, so a clean checkout checks nothing. Commit both (after a privacy read), and fail when the set is empty. | M4 | open |
| 8 | major | The error-text audit in `tests/test_hygiene.py` (`ERROR_TESTS`) narrowed from every exception in the suites to tests whose names match a word list. Restore the planned scope. | R | open |
| 9 | major | `shape.by` P5 and contract #41 were changed to fit each other on the grounds that re-addressing rows needs forbidden per-row state, which finding 5 contradicts. Re-decide after finding 5. | REQ | open |
| 10 | major | Link benchmark (`benches/speed/test_link.py`): data shrank from 64 to 16 MiB, the floor's definition changed four times, the "≥80% of the old `Pipe` figure" check is missing, and "1% loss" is 0.5% each way. Restore the planned check in the speed pass. | lead | open |
| 11 | minor | Planned but not written: `live_requests_match_requests_md`, `ops_requests_match_requests_md`, `relet_feed_follows_notices_to_the_old_high_water`. | REQ, N-chain | open |
| 12 | minor | `a_writer_far_ahead_of_a_held_read_holds_only_its_edge_credit` (`fg-node/src/tests/feed.rs:224`) passes no credit, so it doesn't check what it names. | N-chain | open |
| 13 | minor | `rerun_is_all_hits` ignores all of `_catalog/`, while the request tests count `_catalog/edits/`. | R | open |
| 14 | minor | `blob.cold` in `tests/test_requests.py` counts only `/blobs/` paths. | REQ | open |
| 15 | minor | A test leaked the untracked `relative/dir/tables/1` at the repo root, and `nothing_leaks_after_any_test` missed it. Find the test, and make the leak check see the repo root. | R | open |
| 16 | minor | `fg-node/src/env.rs:355-368` still parses a node-policy `"env"` list that `fg-store/src/auth.rs` no longer has. Delete the dead code. | F | open |
