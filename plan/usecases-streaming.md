# Use cases: streaming and long-running computation

Area: streaming calls (N→M, N→1, row + stream), `_cursor`, continue / rewind / new call, later
passes, DDP groups, `by=`, `resume=` generators, trainers (S3), feedback loops (S5), `follow=True`,
actors, two-live `_parent` joins, `UNION ALL` and several writers, `limit=` in streams, ordered
readers, stream end vs commit order (`redesign.md` rule 4), and node loss in each.

Every request sequence is derived from the target design: `redesign-requests.md` §6c (caps),
§6d (named steps A–R), §6e (in-flight rule), §6f (`Pipe`), and `redesign-step4.md` §3 (hand-off)
and §4 (publish and commit). Nothing here was run.

## Conventions used in every case

**Sources.** `RR §x` = `redesign-requests.md`; `S4 §x` = `redesign-step4.md`; `RD §x` =
`redesign.md`; `design §x` = `docs/design.md`; `FRI n` = item n of
`~/fieldgraph-handoff/fast-rewrite-invariants.md` (the numbering `redesign-step4.md` uses when it
says "invariant 23/39/47"); `REQ:n` = line n of `invariants.md` (the owner's requirement list);
`C-ACT-0nn` = `~/fieldgraph-handoff/acceptance_checklist.actors.md`. Memory notes are named by file
(`performance-target-80pct`, `plan-ahead-for-scale`, `no-patch-stacking`, ...). Code lines are on
`main` as read on 2026-11-25; where `redesign-step4.md` cites a line that has moved since dcd2dfa9,
the current line is given.

**Links and times.** cc = client↔coordinator, cn = coordinator↔node, nn = node↔node, ns =
node↔store, cs = coordinator↔store, kn = client↔node (actor data connection).
- U0.2 / U20 / U150: every link has that RTT r. ½ = one-way message (r/2), 1 = request with
  reply (r).
- M = 150/170/20 (cn 150, ns 170, cs 20 ms). The README fixes no nn, cc or kn RTT for M;
  this file takes **150 ms for nn, cc and kn** (unverified: owner to confirm; `RR §6d` also uses
  0.075 s for submit at M). So at M: ½ on cc/cn/nn/kn = 0.075 s, 1 on ns = 0.17 s, 1 on cs =
  0.02 s.
- **W** = weighted sequential steps in units of r. For U topologies path time = W × r:
  U0.2 = W × 0.2 ms, U20 = W × 20 ms, U150 = W × 0.15 s. M is computed per link.

**Named blocks** (each from `RR §6d`; reused below so each case lists only what differs):

| Block | Steps | W | M |
|---|---|---|---|
| H (head) | 1. submit cc ½; 2. lease cn ½ (leases to several nodes in parallel are one step) | 1 | 0.150 |
| G (input read ≤ 64 KB, not on the node) | 1 ns GET (input fragment ∥ unindexed tail ∥ page) | 1 | 0.170 |
| G2 (input > 64 KB) | tail GET, then pages ranged GETs in parallel | 2 | 0.340 |
| E (end) | publish cn ½; wave 1 data ∥ txn cs 1; wave 2 manifests ∥ output tags cs 1; job_done cc ½ | 3 | 0.190 |
| Bw (blob wave) | `blobs.lance` manifest before the rows naming the blob (FRI 47), +1 cs | 1 | 0.020 |
| Dw (dependent waves) | wave 3 data ∥ txn, wave 4 manifest ∥ tags, after the parts they depend on (`S4 §4.3`), +2 cs | 2 | 0.040 |
| A (nothing new) | submit ½; tag PUTs 1 cs; job_done ½ | 2 | 0.170 |

**Counting rules** (`RR §6c`): a message with its reply counts once; a one-way message counts
½ r of request time. Store commit of one table in one cycle = 3 requests (inline file if any,
txn, manifest); `blobs.lance` = 3 per cycle with new packs; tags = T_out on the path + T_in after
the reply. Shm frames between node and workers are not network requests and are not counted.
Postgres beside the coordinator is local and not counted. Every cap assumes `RR §5` O5 (the
commit listing answered from memory); without it every commit adds 1 LIST and 1 step per wave.
Progress is one ½ message per node per second (`RR §6c`), never on the path.

**Test-mode note.** Test mode has no coordinator; the runtime calls the same group commit
(`S4 §4.2`). Request counts below are for a cluster; in test mode the same steps run in process.

**Test rules for every new test named below** (memory `no-long-test-runs`, `no-full-suite`):
`timeout 120` on the command, the new test plus 2–3 affected files only, no sleeps (condition
waits with deadlines).

---

## 1. Streaming calls on one node

### US001. N→M trainer over a stored table yields metrics and checkpoints
- User does: `emo = p.view("emo", "SELECT * FROM common WHERE emotion IS NOT NULL")`;
  `train = fg.op(library.train_voice, stream=["examples"])`;
  `voice = p.table("voice_train", train(emo))`; `p.run(voice).wait()`. `emo` is unlisted, so
  it is read at its committed version (design §3.4). The trainer yields `Metric` every step and
  one `Checkpoint` (a 100 KB file) at the end; D = 5 s.
- Expected: status `succeeded`; `voice_train` has the yields in yield order, each with `_call`
  and `_cursor` naming the version of `emo` read; `p.sql("SELECT step, loss FROM voice_train
  WHERE loss IS NOT NULL")` lists every metric; `fg.calls` has one row for the call, `cursor`
  set; `fg.jobs.inputs` records `emo`'s version.
- Data moves: store → node (input fragment, 1 GET); node → worker over shm (batches); worker →
  node over shm (yields; the checkpoint as a file path, `put_blob`); node → coordinator (publish:
  yields and the 100 KB pack inline); coordinator → store (pack, commits).
- Requests, step by step: H (submit cc ½, lease cn ½); G (input GET ns 1); training over shm;
  publish cn ½; wave 1 cs 1: pack PUT ∥ `blobs.lance` rows ∥ txn ∥ `voice_train` data ∥ txn ∥
  `fg.calls` data ∥ txn; wave 2 cs 1: `blobs.lance` manifest ∥ `fg.calls` manifest; wave 3 cs 1:
  `voice_train` manifest ∥ its tag (Bw: it names the pack); job_done cc ½. The cursor names a
  version committed before the job, so it depends on nothing in the job: no Dw.
- Counts: messages 2 (submit, wait) + 1 lease + 1 publish + 5 progress = 9; store 1 GET + 1 pack
  + 3 `blobs.lance` + 3 `voice_train` + 3 `fg.calls` + 2 tags = 13. Request time U150: store
  13 × 0.15 = 1.95 s + messages 9 × 0.075 = 0.675 s = 2.63 s. Sequential steps 8, W = 6: U0.2
  1.2 ms, U20 0.12 s, U150 0.90 s, M 0.15 + 0.17 + 0.075 + 3 × 0.02 + 0.075 = 0.53 s, each +
  training time.
- Invariants / owner rules: REQ:1–2 (metrics and checkpoints by the general framework), REQ:11;
  FRI 20, 39, 47; memory `performance-target-80pct`.
- Today's code: yields go through the per-node commit log, one log in flight
  (`crates/node/src/commit_log.rs`, `S4 §2` row "Commit log"), and the job end costs about 60
  round trips (`redesign-baseline.md`, "Where the time goes").
- Target module: stage driver (N→M variant), publish buffer, group commit (`RR §7`).
- Covered by test: `tests/test_streaming.py::test_trainer_yields_metrics_and_returns`,
  `::test_n_to_m_gives_a_table`. Request count: none: new test needed:
  `test_trainer_end_makes_at_most_13_store_requests` (StoreProxy, `tests/conftest.py:118`).

### US002. N→1 call over a stored table gives a Value
- User does: `total = count_words(p.table("docs").text)` with `def count_words(xs:
  Iterable[str]) -> int`; `p.run(total)`; `p.get(total)`.
- Expected: `p.get` returns the int; a second `p.run(total)` is a hit (US004); the value is
  kept with its call record whether or not it is named (design §4 "Which ops store").
- Data moves: store → node (input); shm; node → coordinator (publish: the call's value record
  inline, `fg.calls` row); coordinator → store.
- Requests, step by step: H; G; compute; E. The value record is inline in the end publish and
  commits in wave 1–2 with `fg.calls`.
- Counts: messages 2 + 1 + 1 + ⌈D⌉; store 1 GET + 3 (value record's table, unverified: which
  table holds a call value in the rewrite; today it is the call's record) + 3 `fg.calls` + 1
  tag T_in (T_out 0 or 1) = 8–9. Sequential steps 7, W = 5: U150 0.75 s, M 0.15 + 0.17 + 0.19 =
  0.51 s, + compute.
- Invariants / owner rules: REQ:16 (many to one); FRI 39.
- Today's code: `crates/node/src/execution/stages/stream.rs` runs N→1 as a streaming call
  without yields; job end as in US001.
- Target module: stage driver (N→1 variant), group commit.
- Covered by test: `tests/test_streaming.py::test_n_to_1_gives_a_value`.

### US003. N→1 over rows produced in the same job reads the ended live log
- User does: `segs = cut(audio)` (1→N, in the job); `stats = summarize(segs.duration)` (N→1);
  `p.run(p.table("segs", segs), stats)`.
- Expected: `stats` equals the value a separate run over committed `segs` gives; it is computed
  once the 1→N stream ends, never from a half-committed table.
- Data moves: the N→1 call reads `segs` from the in-job LiveLog (memory or spill), 0 network;
  its value is a dependent part: it names the `segs` positions it covered (`S4 §4.3`).
- Requests, step by step: H; G; 1→N and N→1 over shm and in process; publish cn ½; wave 1 cs 1
  (`segs` data ∥ txn, `fg.calls`); wave 2 cs 1 (manifests); Dw: wave 3 value record data ∥ txn
  (1), wave 4 manifest ∥ tags (1); job_done ½ (`RR §6d` L).
- Counts: store 1 GET + 3 `segs` + 3 value + 3 `fg.calls` + 2–3 tags ≈ 12–13; messages
  4 + ⌈D⌉. Sequential steps 9, W = 7: U150 1.05 s; M 0.15 + 0.17 + 0.19 + 0.04 = 0.55 s.
- Invariants / owner rules: RD rule 3 (a set-based step waits for the end of its input stream),
  rule 4 (durability ordered); FRI 2, 6.
- Today's code: set-based readers wait for `done`, then read the latest committed version
  (`wait_done`, `crates/node/src/execution/runtime.rs:210`; `S4 §2` row "Set-based readers").
- Target module: stage driver; ordered-part tracker in the coordinator (`S4 §4.3`).
- Covered by test: none: new test needed:
  `test_n_to_1_over_a_stream_produced_in_the_job_reads_no_committed_version` (StoreProxy shows
  no read of `segs` after the job starts).

### US004. Rerun of a finished streaming call is a hit
- User does: US001's script again, nothing changed.
- Expected: nothing runs, no worker starts (RD rule 7); `fg.calls` has one row with `rows_in` 0,
  `rows_cached` 1, `rows_out` the yields it replays (design §3.4 "Calls"); a new job tag on
  `voice_train`.
- Data moves: none. Coverage and call keys in coordinator memory (RD rule 9).
- Requests, step by step: A: submit cc ½; tag PUT cs 1 per output; job_done cc ½. Input tags
  after the reply.
- Counts: messages 2; store T_out 1 + T_in 1 = 2. W = 2: U150 0.30 s, M 0.075 + 0.02 + 0.075 =
  0.17 s.
- Invariants / owner rules: memory `performance-target-80pct` (rerun gate 2 RTT, `RD §4`).
- Today's code: planning opens tables and tags them (`S4 §2` last rows); about 41 round trips
  (`redesign-baseline.md` case 2).
- Target module: coordinator planning from memory.
- Covered by test: `tests/test_streaming.py::test_rerun_is_a_hit_and_a_new_row_is_a_new_call`;
  request count: none: new test needed: `test_a_hit_streaming_call_makes_no_lance_open` (step 4
  §8.6 use case).

### US005. Continue: a `resume=` call reads only the rows added since
- User does: `dedup = fg.op(Dedup, resume="state")` over the editable table `clips` (read
  once, never ends: design §3.5 "Who continues"); run 1; `clips.append(1000 rows)`; run 2.
- Expected: run 2 calls the generator with `state` = its last yielded `State` and the stream
  starting at the cursor of that yield; it reads only the 1,000 new rows; its readers in the job
  get the kept yields, then the new ones (`test_readers_of_a_call_that_continues_get_the_yields_it_keeps`).
- Data moves: store → node: only the fragment(s) holding the new rows (coverage); the last
  `State` yield read from the yields table (committed, node → store GET, or node disk cache).
- Requests, step by step: H; G (new fragment ∥ last `resume=` yield, parallel; `call.rs:292`
  `last_resume`); compute; E.
- Counts: store 1–2 GET + 3 yields + 3 `fg.calls` + 2 tags = 9–10; messages 4 + ⌈D⌉. W = 5:
  U150 0.75 s, M 0.51 s.
- Invariants / owner rules: FRI 4, 12; RD rule 4.
- Today's code: the continue check rebuilds both prefixes through `CallFeed` and compares them
  (`crates/node/src/execution/stages/stream.rs:1000–1030`), reading the old version's rows up to
  the cursor: work grows with rows read before, not with rows added. Target: coverage per
  fragment says which fragments changed (RD rule 9), so only a changed fragment before the
  cursor is compared.
- Target module: stage driver `resume=` part (0.6k, `RR §7`).
- Covered by test: `tests/test_streaming.py::test_continue_reads_only_new_rows`.

### US006. Rewind: a row the call read was updated
- User does: after US005's run 2, `clips.update("c17", text="fixed")` (c17 was read before the
  last two `State` yields); run 3.
- Expected: the call restores the last `State` yield whose cursor is before c17, its yields
  after it are deleted (one `Delete` in the same publish, before the new yields: FRI 14), then
  it continues; the result equals a fresh run over the edited table
  (`test_rewind_after_an_edit_matches_a_fresh_run`).
- Data moves: store → node: the changed fragment and the rows from the rewind point; yields
  table rows before the rewind point stay.
- Requests, step by step: H; G (changed fragment ∥ resume yields); compute from the rewind
  point; publish cn ½ (parts: `Delete` of yields after the point, `Append` of new yields);
  wave 1 cs 1 (deletion file ∥ data ∥ txn: the `Delete` and the `Append` are two transaction
  kinds of one table, `S4 §4.2` "at most 3 Lance commits per cycle"); wave 2; job_done.
  unverified: whether Lance can commit the `Delete` and the `Append` of one table in one wave
  or needs them one after the other (one more cs step: +1 r). Settled by reading the
  lance-table conflict rules for two transactions on one head.
  Superseded by interfaces.md §5.3 steps 2 and 4: the cycle's `Append` and `Delete` on one
  table are two transactions committed in sequence (Append first), each data ∥ txn, then
  manifest, so k transactions take 2k cs steps; the "one wave" reading is gone.
- Counts: store 1–2 GET + 3 (Delete) + 3 (Append) + 3 `fg.calls` + 2 tags = 12–13; W = 7 (the
  Delete's txn and manifest after the Append's: +2 cs over E): U150 1.05 s, M 0.51 + 0.04 =
  0.55 s.
- Invariants / owner rules: FRI 14, 4; design §4 validity rule 3.
- Today's code: `drop_after` (`crates/node/src/execution/stages/stream/call.rs:332`) deletes the
  later yields; the rewind check is `stream.rs:1000–1030`.
- Target module: stage driver `resume=` part; group commit kinds.
- Covered by test: `tests/test_streaming.py::test_rewind_after_an_edit_matches_a_fresh_run`.

### US007. A multi-pass trainer given new rows starts a new call
- User does: an epoch trainer (`for epoch in range(3): for x in examples: ...`) over an editable
  table; run 1; append rows; run 2.
- Expected: run 2 is a new call that retrains on all rows (design §3.5: the model depends on the
  data, not on when it arrived); run 1's yields stay readable with `FOR VERSION AS OF '<job 1>'`.
- Data moves: all input fragments read (G2 if > 64 KB); every later pass from the spilled live
  log (US009), 0 network.
- Requests, step by step: H; G2; 3 passes over shm; E.
- Counts: store input F × (1 + ⌈f/8 MiB⌉) + 3 + 3 + 2; W = 6: U150 0.90 s, M 0.15 + 0.34 +
  0.19 = 0.68 s.
- Invariants / owner rules: design §3.5; FRI 19.
- Today's code: `stream.rs` call key and continue rules; later passes read committed rows
  (`feed.rs:356–361`).
- Target module: stage driver.
- Covered by test: `tests/test_streaming.py::test_multi_pass_functions_make_a_new_call`.

### US008. Without `resume=`, new rows make a new call
- User does: a single-pass generator without `resume=`; run 1; append; run 2.
- Expected: a new call over all rows; old yields replaced in the new version (one writer, same
  table); nothing continues.
- Data moves, requests, counts: as US007 with one pass.
- Invariants / owner rules: design §3.5 table, last row.
- Today's code: `stream.rs` (start decision around `:740–760`).
- Target module: stage driver.
- Covered by test: `tests/test_streaming.py::test_without_resume_new_rows_make_a_new_call`.

### US009. Epochs over an input produced in the job see the same rows each pass
- User does: `feats = f0_features(emo.audio)` (per-row, listed); a 3-epoch trainer over
  `feats`; `p.run(voice)`.
- Expected: pass 2 and 3 see exactly pass 1's rows in `_pos` order, whatever the commit timing;
  `FOR VERSION AS OF '<call>'` returns those rows.
- Data moves: pass 1 reads the LiveLog as rows arrive (in process / shm); passes 2–3 read the
  ended, spilled LiveLog on the trainer's node (0 network). The LiveLog stays open until the
  last pass ends (`S4 §3.3`).
- Requests, step by step: H; G; feats and trainer over shm; publish ½; wave 1 (feats cells,
  `fg.calls`); wave 2; Dw (yields name `feats` positions: they commit after them); job_done ½.
- Counts: store 1 GET + 3 feats + 3 cache `f0_features` + 3 yields + 3 `fg.calls` + tags 2–3 ≈
  15–16; W = 7: U150 1.05 s, M 0.55 s.
- Invariants / owner rules: RD rule 3 bullet 2; FRI 19.
- Today's code: a later pass waits for `done` and reads `latest_version` (`feed.rs:356–361`),
  without waiting for the producer's flush: a live bug (`S4 §2`), so pass 2 can miss rows.
- Target module: stage driver; LiveLog kept to the last pass.
- Covered by test: `tests/test_streaming.py::test_each_iter_is_a_new_pass_in_table_order` (stored
  input only). Two-live case: none: new test needed:
  `test_a_2_epoch_trainer_over_rows_made_in_its_job_sees_the_same_rows_each_pass` (`S4 §8.4`).

### US010. A later pass after the spill dropped committed segments reads them from the store
- User does: US009 with the node disk budget below the size of `feats` (`fg node` budget, RD
  §5 G).
- Expected: same rows as US009; the job does not fail on disk; `fg.edges` shows no wait on disk
  for the trainer.
- Data moves: segments whose rows are committed leave the spill; pass 2 reads them from the
  committed fragments at the version the coordinator named as covering their `_pos` range
  (`S4 §3.3`), node ← store; the rest from the spill.
- Requests, step by step (per dropped segment, beside the trainer's compute if read ahead
  through the `Pipe`, `RR §6f`): covering-version notice cn ½ (pushed after each commit, `S4
  §4.3`); fragment GETs ns 1 (2 if > 64 KB). On the path only for the first dropped segment of a
  pass: +1 (or 2) ns.
- Counts: per pass, F_dropped × (1 + ⌈f/8 MiB⌉) GETs; notices: one per commit cycle. Path:
  W(US009) + 1 at the start of each later pass: U150 +0.15 s per pass, M +0.17 s.
- Invariants / owner rules: memory `local-node-disk-cache`; RD §5 G; FRI 19.
- Today's code: `LiveLog` spills but never drops committed segments
  (`crates/graph/src/streaming/live.rs:1–12`).
- Target module: LiveLog with committed-segment eviction; covering-version push.
- Covered by test: none: new test needed:
  `test_a_later_pass_reads_evicted_segments_from_their_committed_fragments` (tiny
  `FG_DISK_CACHE`).

### US011. A validation stream read in full before each checkpoint, and after a resume
- User does: `def train(examples: Iterable[Ex], validation: Iterable[Ex], state: State) ->
  Iterator[Metric | State]`, `resume="state"`; validation read in full at each checkpoint;
  the worker process is killed after the 3rd `State`.
- Expected: the next attempt starts `examples` at the 3rd `State`'s cursor and starts a new pass
  of `validation` (design §5: a stream read to its end before that yield, with no new rows,
  starts its next pass).
- Data moves: both streams from the store (stored inputs) or LiveLog (in job); the resume value
  from the node's buffer (US014: the node lives).
- Requests, step by step: attempt 1 as US001; after the kill: the 3rd `State` from the node's
  buffer; validation pass restarts from the LiveLog or the node's disk cache; compute. Commits
  beside the path.
- Counts: +0 network per restart; +1 ns GET only if validation's fragments were evicted.
- Invariants / owner rules: design §5; FRI 4.
- Today's code: `last_resume` (`call.rs:292–328`) and `resume_from` (`stream.rs:746–755`).
- Target module: stage driver `resume=` part.
- Covered by test:
  `tests/test_streaming.py::test_a_stream_read_in_full_before_the_last_checkpoint_is_read_again_after_resuming`.

### US012. A per-row op with a stream parameter reads the stream in full per row
- User does: `def score(x: Clip, refs: Iterable[Ref]) -> float`; `clips["s"] = score(clips.audio,
  p.table("refs"))` where `refs` is produced in the same job.
- Expected: each row's call sees every `refs` row; cells keyed by the identity of `refs` (RD
  rule 1); rows wait until the `refs` stream ends (design §3.4: a per-row op with a stream
  parameter waits for complete input).
- Data moves: `refs` from the ended LiveLog per row (in process); clips rows over shm.
- Requests, step by step: H; G; refs producer; per-row calls; E; the cells name `refs`'
  identity, not positions: no Dw.
- Counts: as US001 without blobs: store 1 + 3 + 3 (cache `score`) + 3 + 2; W = 5: U150 0.75 s.
- Invariants / owner rules: RD rule 1 (stream input identities in keys).
- Today's code: `feed.rs` reads a full pass per row; the later-pass read of `latest_version`
  (`feed.rs:356–361`) applies to each row after the first.
- Target module: stage driver (row + stream variant).
- Covered by test: `tests/test_streaming.py::test_row_plus_stream_reads_the_stream_in_full_per_row`.

### US013. A row that fails every attempt is recorded and skipped
- User does: a streaming call that raises on row r17 every time; `retries=3`.
- Expected: r17 is one `fg.errors` row with `attempts` 3, the call skips it and goes on; job
  `partial`; ordered readers waited at most `retries × (timeout + backoff)` (design §3.3).
- Data moves: as US001; `fg.errors` row inline in the same publish as the yields (`S4 §4.5`
  "Failed rows").
- Requests, step by step: as US001; `fg.errors` joins wave 1–2 (no extra step).
- Counts: +3 store (`fg.errors`); W unchanged.
- Invariants / owner rules: FRI 26, 38.
- Today's code: `call.rs` `attempt` (`:397`).
- Target module: stage driver; status from `rows_outcome` after the last wave (`S4 §4.5`).
- Covered by test: `tests/test_streaming.py::test_a_row_failing_every_attempt_is_recorded_and_skipped`;
  failing at no row: `::test_a_streaming_call_failing_at_every_row_fails_its_job`.

### US014. Failure with `resume=` inside a job continues from its last yield, without a commit
- User does: a trainer with `resume="state"`; its worker process dies after 4 `State` yields,
  2 of which were committed (yields 3–4 still in the node's publish buffer); the node lives.
- Expected: the next attempt restores the 4th `State` (its last yield, design §3.5 "Failure"),
  re-reads from that yield's cursor, and goes on; yields after the 4th `State` (metrics yielded
  before the crash) are dropped before the new ones (FRI 14); the result equals an uninterrupted
  run for a deterministic trainer (C-STRM-008).
- Data moves: none over the network: the node still holds yields 3–4 and the LiveLog positions
  their cursors name. Only a lost node falls back to the last committed yield (US084, US085).
- Requests, step by step: 0 network steps for the restart. The node drops the buffered yields
  after the 4th `State` (never published) and restarts the attempt over shm. If some were
  already published but not committed, the next publish carries a `Delete` for them that the
  coordinator orders after them (same table queue, `S4 §4.2`).
- Counts: +0 requests if the buffer still held them; +3 (a `Delete` kind) otherwise. Path +0.
- Invariants / owner rules: design §3.5, §5; RD rule 4 (durability ordered, readers not); FRI
  14, 17; C-STRM-008.
- Today's code: `last_resume` flushes the sink first (`crates/node/src/execution/stages/stream/call.rs:301–303`),
  so every in-job retry waits for a commit of the call's table on the path (today a commit-log
  round, `RR §2`; in the target a publish plus 2 waves, 3.5 r, and with in-job inputs also their
  waves); it then reads committed yields (`call.rs:304–327`). Target: the retry takes its last
  yield from the node's buffer; no flush. Behaviour visible to the user is the same; the work
  and path wait are not. Listed in §14.
- Target module: stage driver `resume=` part; publish buffer (drop parts of a failed attempt
  after its last `resume=` yield).
- Covered by test: `tests/test_streaming.py::test_failure_with_resume_continues_from_the_last_checkpoint`
  (asserts `start 30`: the last yielded checkpoint), `::test_a_restarted_trainer_keeps_only_its_last_attempts_yields`.
  No flush on retry: none: new test needed: `test_a_resume_retry_on_a_live_node_makes_no_commit_first`
  (`FG_COMMIT_INTERVAL_MS=600000`; the retry starts before any commit of the yields table).

### US015. Failure without `resume=` restarts the call and replaces its yields
- User does: a generator without `resume=` whose process dies mid-call.
- Expected: the call starts again from its first row; the table holds only the last attempt's
  yields (`test_a_first_run_whose_trainer_restarts_keeps_only_the_last_attempts_yields`).
- Data moves: as US014.
- Requests, step by step: the failed attempt's published yields get a `Delete` part in the next
  publish; the new attempt's yields an `Append`; both in the end cycle (US006 note on two kinds).
- Counts: +3 store for the `Delete` if anything was published; W as US001 + 2 (the `Delete`
  is a second transaction after the `Append`, interfaces.md §5.3 step 2; US006).
- Invariants / owner rules: FRI 14.
- Today's code: `drop_after` (`call.rs:332`).
- Target module: stage driver; group commit kinds.
- Covered by test: `tests/test_streaming.py::test_failure_without_resume_restarts_and_replaces_yields`.

### US016. `FOR VERSION AS OF '<call>'` returns exactly the rows the call read
- User does: after US009, `p.sql("SELECT count(*) FROM feats FOR VERSION AS OF '<call id>'")`.
- Expected: exactly the rows up to the call's final cursor; a running call's id is an error
  (design §3.3).
- Data moves: SQL reads committed fragments at the cursor's version.
- Requests, step by step: the call's final cursor names (table, version) where version is the
  covering version the coordinator pushed (`S4 §4.3`): the node writes a cursor-bearing file only
  once it knows it, or puts the yield inline and the coordinator fills the version. In the job:
  covering-version notice cn ½, beside the path; at the end the last yields are inline, so no
  wait (`S4 §7.6`).
- Counts: notices: one per commit cycle a waiting ordered part needs (`RR §6c`); path +0.
- Invariants / owner rules: FRI 4, 5; RD rule 4.
- Today's code: first-pass cursors are 0 (`feed.rs:351–355`, `S4 §4.3`); the call-level cursor
  takes `latest_version` (`feed.rs:219–226`), which may name a version without some rows read or
  with rows not read.
- Target module: ordered-part tracker; cursor fill-in in the coordinator.
- Covered by test: `tests/test_streaming.py::test_version_as_of_a_call_is_what_it_read` (stored
  input). In-job input: none: new test needed:
  `test_version_as_of_a_call_over_rows_made_in_its_job_is_what_it_read`.

### US017. Two concurrent first runs of the same streaming call leave one run's yields
- User does: two clients start the same `p.run(voice)` within a second, nothing cached.
- Expected: both jobs end; `voice_train` holds the yields of one run only (FRI 16), never a mix.
- Data moves: as US001, twice.
- Requests, step by step: the coordinator plans both from memory; the second job's plan finds
  the call `Running` in the first job (catalog) and waits for it, then hits (step A). unverified:
  `redesign-step4.md` states no rule for this; FRI 16 records the narrow design's wait-die. Must be
  settled before coding: proposed rule "a job planning a call another running job runs waits
  for that call's end, then plans again", which costs the second job 0 extra requests (a pushed
  call-end event).
- Counts: second job = A (W = 2) after the first ends.
- Invariants / owner rules: FRI 16, 35.
- Today's code: unverified (no test found by grep for concurrent first runs of one call).
- Target module: coordinator planning.
- Covered by test: none: new test needed: `test_two_first_runs_of_one_call_keep_one_runs_yields`.

## 2. Trainers across nodes (S3)

### US018. S3: trainer on m2 reads feature cells computed on m1 in the same job
- User does: `emo["f0"] = f0_features(emo.audio)` (worker on m1);
  `voice = p.table("voice_train", train(emo))` (GPU worker on m2); `p.run(voice)`.
- Expected: training starts with the first `f0` batch (no wait for the `f0` commit); yields
  commit after the `f0` cells they cover; `succeeded`.
- Data moves: store → m1 (emo fragment); m1 → m2 push stream with credit (rows with `f0`);
  m2 → store: checkpoint file PUT beside the path; m1 and m2 → coordinator: publishes.
- Requests, step by step (`RR §6d` J): 1. submit cc ½; 2. leases m1 ∥ m2 cn ½; 3. input GET
  ns 1 on m1; 4. first batch push m1 → m2 nn ½ (credit pre-granted); training; 5. last checkpoint
  part PUT ns 1; 6. complete multipart ns 1 (only if > 16 MiB); 7. publishes m1 ∥ m2 cn ½;
  8. wave 1 cs 1 (`f0` data ∥ txn, pack rows ∥ txn); 9. wave 2 cs 1; 10. wave 3 cs 1 (yields data
  ∥ txn after `f0`); 11. wave 4 cs 1 (yields manifest ∥ tags); 12. job_done cc ½.
- Counts: messages 2 + 2 leases + push batches + ⌈b/1 MiB⌉ acks + 1 end + 2 publishes + per
  checkpoint 1 publish + 2⌈D⌉ progress; store 1 GET + checkpoint PUTs (1 if ≤ 16 MiB else 2 +
  ⌈S/16 MiB⌉) + `blobs.lance` 3 + `f0` column 3 + cache `f0_features` 3 + yields 3 + `fg.calls` 3
  + tags 2. W = 9.5 (12 steps): U150 1.43 s, M 0.075 + 0.075 + 0.17 + 0.075 + 0.17 + 0.17 + 0.075 +
  4 × 0.02 + 0.075 = 0.97 s, + training.
- Invariants / owner rules: REQ:11, 13 (stream the full pipeline); RD rule 3; FRI 20, 47.
- Today's code: m1 commits `f0`, m2 reads the committed version (lease nodes poll every 200 ms,
  `crates/node/src/execution/stages/table.rs:1376`, `TAIL_POLL` `:1762`); push from a lease to
  home is stop-and-wait (`crates/node/src/execution/split.rs:342`).
- Target module: node host edges (push stream with credit), `Pipe` (`RR §6f`).
- Covered by test: `tests/test_partitions.py::test_per_row_rows_stream_from_every_node_into_a_consumer_in_order`
  (shape only). Request shape: none: new test needed (sim):
  `test_sim_a_trainer_on_m2_starts_on_the_first_f0_batch_from_m1`.

### US019. A trainer writes 2 GB checkpoints while it trains
- User does: US018 with a 2 GB checkpoint every 10 minutes, 5 checkpoints.
- Expected: training never waits for a checkpoint upload; each checkpoint row is visible in SQL
  after its blob commits; `p.get` of the last one returns a local path.
- Data moves: worker writes the file on m2; the node passes the path (rename or hard link, not
  a copy: `RR §6b`); m2 → store multipart PUT, parts in parallel while the worker still writes;
  m2 → coordinator: publish naming the pack; a reader on another node fetches it peer to peer.
- Requests, step by step: per checkpoint, beside the path: part PUTs ns, complete ns 1, publish
  cn ½, `blobs.lance` wave (rows ∥ txn, manifest) cs 2, yields wave cs 2. On the path only for
  the last checkpoint: last part PUT ns 1, complete ns 1 (`RR §6d` H steps 4–5).
- Counts: per checkpoint 2 + ⌈2 GB/16 MiB⌉ = 130 PUTs (`RR §6c` formula; 10 × 2 GB = 1,300 in
  `RR §6c`), 1 publish, 3 + 3 commits. Time: bandwidth-bound: 2 GB at 10 Gbit/s ≈ 1.7 s per
  checkpoint beside the path; with the bandwidth-delay rule (memory
  `performance-target-80pct`: 170 ms × 1.25 GB/s ≈ 212 MB in flight ≈ 13 parts of 16 MiB in
  parallel). Path adds W = 2 for the last one: U150 0.30 s, M 0.34 s.
- Invariants / owner rules: FRI 47; RD §5 G (pinned blobs waiting for commit).
- Today's code: `put_blob` copies into the node cache (`RR §6b` "Big files" risk).
- Target module: blobs and disk cache; `Pipe` for multipart PUTs.
- Covered by test: none: new test needed:
  `test_a_trainer_checkpoint_upload_never_blocks_its_next_step` (worker writes a 64 MiB file;
  StoreProxy delays PUTs 2 s; the next metric arrives before the PUT ends).

### US020. Live metrics of a 2-hour trainer show within one commit interval
- User does: US018 running for 2 h; another client polls `SELECT step, loss FROM voice_train`.
- Expected: a metric yielded at time t is in SQL by t + `commit_interval` (10 s) + one commit
  (FRI 20), also while no checkpoint is yielded.
- Data moves: m2 publishes yields every interval (inline, < 256 KB); their cursors name `f0`
  rows: dependent parts, committed after the covering `f0` parts.
- Requests, step by step per interval (beside the path): publish m2 cn ½; m1's `f0` publish
  cn ½ (same interval); wave 1–2 cs 2 for `f0`; Dw for yields cs 2.
- Counts: per interval: 2 publishes, `f0` 3 + cache 3 + yields 3 + `fg.calls` 3 = 12 store
  requests; 720 intervals in 2 h = 8,640 commit requests, ≤ `RR §6c` c bound. Visibility
  delay at U150: 10 s + ½ + 4 × 1 r = 10.68 s; M: 10 + 0.075 + 4 × 0.02 = 10.16 s.
- Invariants / owner rules: REQ:11; FRI 20.
- Today's code: commit log per node per interval (`commit_log.rs`), one in flight.
- Target module: publish buffer (interval trigger), ordered-part tracker.
- Covered by test: none: new test needed (sim, `FG_COMMIT_INTERVAL_MS=500`):
  `test_trainer_metrics_show_in_sql_within_an_interval_while_it_runs`.

### US021. Trainer throughput across nodes at 150 ms keeps the GPU fed
- User does: US018 with 1M rows of 4 KB features, trainer 20,000 rows/s.
- Expected: trainer rate ≥ 75% of its in-process rate at U0.2, U20 and U150 (`RR §6e`, `S4 §8.5`).
- Data moves: m1 → m2 push stream; window 2 × bandwidth × RTT, at least 64 MiB
  (`STORED_WINDOW`, `crates/core/src/memory.rs:22`); the m2 edge spills instead of blocking.
- Requests, step by step: 0 per batch on the path; cumulative credit acks nn ≤ one per MiB.
- Counts: data 4 GB → 4,096 acks (`RR §6c` push formula). Needed in flight at U150: 20,000 ×
  4 KB × 0.15 = 12 MB < 64 MiB window: the op rate is the limit (`RR §6e` check: min(op rate,
  d × B / L)).
- Invariants / owner rules: memory `performance-target-80pct`; RD rule 10.
- Today's code: one batch in flight, reply = ack (`split.rs:342`); measured 1.7 r per 4,096-row
  batch (`redesign-baseline.md` case 5).
- Target module: `Pipe` (node → node edges).
- Covered by test: none: new test needed (sim, `S4 §8.5` shape):
  `test_sim_a_stream_into_a_trainer_on_another_node_keeps_75_percent_at_150ms`.

### US022. Cancel a running trainer, then rerun: it continues
- User does: US018 with `resume="state"`; `job.cancel()` after 3 checkpoints; `p.run(voice)`.
- Expected: the cancel flag is durable at once (`jobs.json`) and the status shows `running`
  until the job ends `cancelled` (no `cancelling` status: interfaces.md §4.7 `jobs`, §5.7);
  committed yields stay; the
  rerun continues from the last committed `State` and computes only the rest (`S4 §4.5`).
- Data moves: final publishes from m1 and m2.
- Requests, step by step (`RR §6d` Q): 1. cancel cc ½; 2. `Cancel` push cn ½ to m1 ∥ m2;
  3. final publishes cn ½; 4. wave 1 cs 1; 5. wave 2 ∥ tags cs 1 (Dw for the yields: +2);
  6. reply cc ½.
- Counts: messages 1 + 2 + 2; store X × 2 + tags (no txn file, interfaces.md §5.3). W = 4 + 2 = 6: U150 0.90 s, M 0.075 × 3 +
  4 × 0.02 + 0.075 = 0.38 s.
- Invariants / owner rules: FRI 38.
- Today's code: cancel flag polled every 200 ms (`runtime.rs:300–315`, `S4 §2`).
- Target module: coordinator cancel; publish buffer.
- Covered by test: `tests/test_workers.py::test_cancel_stops_a_streaming_call_mid_step`; rerun
  continues: none: new test needed: `test_a_cancelled_resume_trainer_continues_on_the_next_run`.

## 3. DDP groups (`count` without `by`)

### US023. A DDP group of 4 ranks on one node
- User does: `p.worker("train", ops=[train], gpu=1, count=4)`; `p.run(voice)` over 1,003 rows.
- Expected: one call with 4 ranks; rank r gets rows r, r+4, ...; each rank gets 250 rows per
  pass and the last 3 rows go to no rank (design §3.5, `drop_last`); rank 0's yields are the
  call's; one cursor covers the group; ranks get `RANK`, `WORLD_SIZE`, `LOCAL_RANK`,
  `MASTER_ADDR`, `MASTER_PORT` (`docs/features/workers.md:343–345`).
- Data moves: input read once on the node; the stage deals rows to 4 processes over shm
  (`Select::Rank`, `crates/node/src/execution/stages/feed.rs:74–77`, `:578–580`); only complete
  groups (`feed.rs:456–465`).
- Requests, step by step: H (one lease places all 4 ranks at once, RD rule 7); G; training over
  shm; E (rank 0's yields). No extra step for the group.
- Counts: as US001 (W = 5 without a checkpoint blob, 6 with): U150 0.75–0.90 s.
- Invariants / owner rules: design §3.5 "Parallel streaming"; RD rule 7 (group placed at once).
- Today's code: `feed.rs` as cited.
- Target module: stage driver DDP part (0.6k, `RR §7`).
- Covered by test: `tests/test_streaming.py::test_count_without_by_is_one_ddp_call`;
  `tests/test_workers.py::test_by_partitions_and_ddp_ranks_run_on_their_own_processes`.

### US024. A DDP group spanning two machines
- User does: `count=4`, `hosts=` matching m2 and m3, 2 GPUs each; input `feats` produced on m1
  in the same job.
- Expected: all 4 ranks start together (or the job waits with a reason in `fg.workers.reason`);
  `MASTER_ADDR` is rank 0's node; gloo/NCCL all-reduce works; output equals the 1-node run
  (count is the same, so the key is the same).
- Data moves: m1 → m2 and m1 → m3 push streams, each carrying only its ranks' rows (m1's stage
  deals by raw position, so each row crosses one nn link once, `RR §6b` "Bytes"); rank 0 on m2
  publishes the yields. If the input is stored instead, each rank node reads the fragments
  itself (each fragment holds rows of every rank): k nodes × input bytes from the store, each
  node link once. unverified: `redesign-step4.md` §3.1 says "DDP ranks on theirs" without
  saying who reads a stored input; the choice must be written into the stage driver before
  coding (proposed: the node holding the input lease deals and pushes, so the store is read once).
- Requests, step by step: H (leases m1 ∥ m2 ∥ m3 in one step); G on m1; first push nn ½ (both
  edges in parallel); training; E with Dw (yields depend on `feats`).
- Counts: messages 2 + 3 leases + 2 edges × (batches + ⌈b_e/1 MiB⌉ acks + 1 end) + publishes
  (m1, m2) + 3⌈D⌉ progress; store as US018 without checkpoints. W = 1 + 1 + ½ + 3 + 2 = 7.5:
  U150 1.13 s, M 0.15 + 0.17 + 0.075 + 0.19 + 0.04 = 0.63 s.
- Invariants / owner rules: memory `plan-ahead-for-scale` (100 machines).
- Today's code: the home node runs the stage and sends rows to remote ranks
  (`docs/features/partitions.md:309–311`).
- Target module: placement (`crates/coordinator/src/server/placement.rs:28` `deal`), node host
  edges.
- Covered by test: `tests/test_partitions.py::test_sim_a_ddp_group_spans_two_machines`;
  `tests/test_actors.py::test_a_ddp_actor_over_two_nodes` (actor form).

### US025. A rank dies: the whole group restarts from its last yield
- User does: US023 with `resume="state"`; `kill -9` rank 2 after the 3rd `State`.
- Expected: every rank's process is killed and the group starts again, rank 0 from its last
  `State` yield (held in the node's buffer, US014; the last committed one only after a node
  loss, US026); all 4 pids change in `fg.workers`; the output equals an uninterrupted run for a
  deterministic trainer (`docs/features/workers.md:427–428`; C-STRM-018).
- Data moves: no network for the restart on one node; the resume value from the node's buffer
  (US014).
- Requests, step by step: 0 extra network steps; restart over shm.
- Counts: +0 requests; path + process start + `__init__`.
- Invariants / owner rules: design §3.5; FRI 14.
- Today's code: `call.rs:550` ("A rank's process died: the group restarts from its last
  yield"), `:624`.
- Target module: stage driver DDP part.
- Covered by test: `tests/test_workers.py::test_ddp_group_runs_gloo_and_restarts_whole_when_a_rank_dies`.

### US026. A machine holding two ranks is lost
- User does: US024; m3 (ranks 2, 3) loses power.
- Expected: after `FG_REJOIN_GRACE_MS` the group is placed again on live nodes (or waits with a
  reason if none can hold it) and restarts whole from the last committed `State`; rank 0's
  uncommitted yields are dropped; the job ends `succeeded`.
- Data moves: m1 re-pushes the rows from the restart cursor to the new placement (the m1
  LiveLog still holds them; if evicted, US010).
- Requests, step by step (`RR §6d` R): 1. grace; 2. re-lease to the new node cn ½ (new
  generation); 3. the new node needs no store read if m1 pushes the rows; first push nn ½;
  training continues. Old-generation publishes from m3 are refused (`check_generation`,
  `crates/coordinator/src/server/leases.rs:790`).
- Counts: +1 lease, +1 edge; W = grace + 1 r: U150 grace + 0.15 s.
- Invariants / owner rules: FRI 34; RD rule 12 (waits have a reason).
- Today's code: lost machine → coordinator places the workers again under the same generation
  (`docs/features/partitions.md:311–316`).
- Target module: coordinator node loss; placement.
- Covered by test: `tests/test_partitions.py::test_sim_a_ddp_group_restarts_whole_when_a_machine_dies`.

### US027. `count` is part of a DDP op's key; `keep=` refuses it
- User does: US023 with `count=4`, then `count=8`; then `p.run(voice, keep=[train])` after a code
  edit.
- Expected: `count=8` is a new call (design §4 "Options": `count` outside `by` is a group size);
  `keep=[train]` fails at planning: "a DDP group op cannot be kept" (stub `run` doc).
- Data moves: none for the planning error.
- Requests, step by step: count change: a new call, as US001. keep error: submit cc ½, error
  reply cc ½: W = 1.
- Counts: error: 1 message; 0 store.
- Invariants / owner rules: memory `keep-approved`; RD rule 2.
- Today's code: `count` reaches the call plan as `ranks` (`crates/protocol/src/graph.rs:612–613`).
  The `keep=` refusal for a DDP op: unverified: no code found by grepping "kept"/"ddp" in
  `crates/coordinator/src` and `python/fieldgraph`; settle by reading the `keep=` planning path
  (`fg.ops.keeps`) before coding. C-STRM-019.
- Target module: graph keys.
- Covered by test: `tests/test_streaming.py::test_group_size_is_part_of_the_op_key`; keep error:
  none: new test needed: `test_keep_on_a_ddp_group_op_fails_at_planning`.

### US028. A DDP pass with fewer rows than ranks gives every rank no rows
- User does: `count=4` over 3 rows.
- Expected: every rank, rank 0 included, gets no rows (design §3.5); the call ends with no
  yields unless it yields without input; status `succeeded`.
- Data moves, requests, counts: as US023.
- Invariants / owner rules: design §3.5.
- Today's code: `feed.rs:367–372` (`n / ranks * ranks`).
- Target module: stage driver DDP part.
- Covered by test: none: new test needed: `test_a_ddp_pass_with_fewer_rows_than_ranks_gives_no_rank_a_row`.

## 4. `by=` partitioning

### US029. `by=` routes each key to one call, in table order per key
- User does: `quota = fg.op(Quota, by="speaker", resume="state")`; worker `count=4`;
  `p.run(p.table("kept", quota(clips)))`.
- Expected: each speaker's rows go to one bucket call (4,096 buckets, bucket b on process
  b mod 4, design §7 "`by=` routing"), in table order; per-key state keyed by `k` (design §3.1).
- Data moves: input read once; the stage routes rows by key hash to processes over shm; with
  workers on several nodes, one stage per node fed by credit (`S4 §3.1`).
- Requests, step by step: H; G; compute; E. Outputs of several buckets interleave by bucket:
  the output table's `_pos` comes from each bucket's reserved range (`S4 §3.3`).
- Counts: as US001 without blobs.
- Invariants / owner rules: FRI 10, 12; design §3.1.
- Today's code: `stream.rs:458` `buckets`.
- Target module: stage driver (`by` variant).
- Covered by test: `tests/test_streaming.py::test_by_routes_each_key_to_one_call`,
  `::test_a_hot_by_key_is_one_process`, `tests/test_workers.py::test_by_keys_do_not_depend_on_count`.

### US030. `by=` continues after new rows: only buckets with new rows run
- User does: US029; append 10 rows of 2 speakers; rerun.
- Expected: only the buckets of those 2 speakers run, from their last `State`; others keep their
  output and run nothing (design §7); result equals a fresh run.
- Data moves: new fragment GET; the 2 buckets' last `State` yields (GET or disk cache).
- Requests, step by step: H; G (new fragment ∥ resume yields); compute; E.
- Counts: as US005.
- Invariants / owner rules: RD rule 9 (work follows change).
- Today's code: `stream.rs:1077` `bucket_sums`, `same_bucket_rows` (`stream.rs:989–993`).
- Target module: stage driver.
- Covered by test: `tests/test_streaming.py::test_by_quota_continues_and_matches_a_fresh_run`,
  `::test_buckets_that_read_past_their_last_yield_keep_their_output`.

### US031. A delete rewinds only its bucket
- User does: US029; `clips.delete("c5")`; rerun.
- Expected: only c5's bucket rewinds to its last `State` before c5; the other buckets read
  nothing again.
- Data moves: the changed fragment; that bucket's rows from the rewind point.
- Requests, step by step: as US006 for one bucket.
- Counts: as US006.
- Invariants / owner rules: design §4 validity rule 3.
- Today's code: `stream.rs:1000–1030` per bucket.
- Target module: stage driver.
- Covered by test: `tests/test_streaming.py::test_a_delete_rewinds_only_its_bucket_and_the_others_read_nothing_again`.

### US032. A `by=` process dies: its buckets move with their state
- User does: US029; kill process 2 mid-job.
- Expected: its buckets' next attempt runs on the next process from their last yield; no other
  bucket restarts (`docs/features/workers.md:448–449`).
- Data moves, requests: 0 network on one node.
- Counts: +0.
- Invariants / owner rules: design §7.
- Today's code: `workers.md:446–450`; `call.rs` attempt.
- Target module: stage driver.
- Covered by test: `tests/test_workers.py::test_by_buckets_move_with_their_state_when_a_process_dies`.

### US033. `by=` buckets across machines; one machine dies
- User does: US029 with the worker on m1, m2, m3; m3 is lost.
- Expected: m3's buckets resume from their last committed yield on m1/m2; the job ends
  `succeeded`; rows of other buckets are not recomputed.
- Data moves: the input-lease node pushes each bucket's rows to the node running it (by hash,
  `S4 §3.1`); after the loss it pushes the moved buckets' rows from their cursors.
- Requests, step by step: grace; re-placement cn ½; push nn ½; resume yield GET ns 1 (the new
  node does not hold it).
- Counts: W = grace + 2 r: U150 grace + 0.30 s; M grace + 0.075 + 0.075 + 0.17 = grace + 0.32 s.
- Invariants / owner rules: FRI 34.
- Today's code: `docs/features/partitions.md:309–316`.
- Target module: coordinator node loss; node host edges.
- Covered by test: `tests/test_partitions.py::test_sim_by_buckets_run_on_every_machine_and_move_when_one_dies`.

### US034. Changing `count` of a `by=` worker recomputes nothing
- User does: US029 with `count=4`, then `count=8`.
- Expected: all buckets hit (design §7: count with `by` is placement, it "moves buckets and
  recomputes nothing"). The frozen checklist C-STRM-012 says the opposite ("recomputes it from
  scratch"); design §7 is newer and fixed buckets make it possible, so this case follows design
  §7 and C-STRM-012 must be updated (§14).
- Data moves: none (coverage and call keys in memory).
- Requests, step by step: A. Counts: as US004.
- Invariants / owner rules: RD rule 2 (placement not in keys); C-STRM-011, C-STRM-012.
- Today's code: `BY_BUCKETS` = 4096 fixed (`crates/protocol/src/graph.rs:601–602`); bucket b on
  process b mod count (`graph.rs:614–615`).
- Target module: graph keys.
- Covered by test: `tests/test_workers.py::test_by_keys_do_not_depend_on_count`.

### US035. Readers of a `by=` output read it in table order
- User does: an ordered reader (a streaming call) over US029's `kept`.
- Expected: it reads `kept` in `_pos` order, the same on every reread, also after compaction.
- Data moves: in the job: the reader takes bucket outputs writer by writer in rank order (each
  bucket's reserved range), spilling later ranges until earlier ones end (`S4 §3.3`); over a
  committed version: `_pos` order.
- Requests, step by step: as the producer job; no extra step.
- Counts: +0.
- Invariants / owner rules: FRI 10, 12.
- Today's code: overlapping fragments of `by=` outputs (backlog "Still overlapping",
  `correctness-backlog.md:269–271`).
- Target module: file writer (one file per (fragment, op)); ordered reader.
- Covered by test: `tests/test_streaming.py::test_readers_of_a_by_output_read_it_in_table_order`,
  `::test_a_compacted_by_output_reads_in_table_order`,
  `::test_a_resumed_stream_over_a_grown_by_output_reads_every_row_once`.

## 5. `resume=` generators (sources) and their restarts

### US036. A source with `resume=` that fails continues from its last page
- User does: `crawl = fg.op(Crawler, resume="page")` (no table input: a source);
  `p.run(p.table("pages", crawl()))`; the HTTP call raises on page 40 once.
- Expected: the next attempt starts with `page` = the last yielded `Page`; no page twice in the
  table.
- Data moves: worker → node (yields); node → coordinator publish.
- Requests, step by step: H; no input read; compute; E. The resume value is in the node's
  publish buffer or committed (US014 rule).
- Counts: messages 4 + ⌈D⌉; store yields 3 + `fg.calls` 3 + tag 1 = 7. W = 4: U150 0.60 s,
  M 0.15 + 0.19 = 0.34 s.
- Invariants / owner rules: design §5.
- Today's code: `call.rs:292` `last_resume`.
- Target module: stage driver `resume=` part.
- Covered by test: `tests/test_streaming.py::test_a_failed_source_with_resume_continues_from_its_last_page`.

### US037. A poller in a follow job resumes after a node kill
- User does: `p.run(p.table("files", poll_dir()), follow=True)` (never ends, `resume=`);
  `kill -9 fg node`; a supervisor restarts it.
- Expected: the job survives; the poller resumes from its last committed yield; files that
  appeared during the outage are yielded once.
- Data moves: none until the node returns; then the yields table's last resume value.
- Requests, step by step: node rejoins (cn 1, `crates/coordinator/src/server/nodes.rs:6`
  `join`); within the grace it keeps its job under its generation, else (`R`) re-lease cn ½;
  resume value GET ns 1 (the restarted node's disk cache may hold it).
- Counts: W after rejoin = 1–2 r: U150 0.15–0.30 s.
- Invariants / owner rules: RD rule 12 (a follow job belongs to the cluster).
- Today's code: `stream.rs:746–755` (a call `Running` in a re-lease resumes from its last
  committed yield).
- Target module: coordinator node loss; stage driver.
- Covered by test: `tests/test_workers.py::test_a_poller_yields_new_files_and_resumes_after_a_node_kill`,
  `::test_continuous_dedup_resumes_from_its_last_yield_after_a_node_kill` (known failing with
  `VersionGone`, `correctness-backlog.md:97`; must pass after the rewrite).

## 6. Feedback loops (S5, design §3.10)

### US038. An RL loop runs as one node and ends when the trainer returns
- User does: S5 (`RD §2`): `ckpt = p.table("g2p_ckpt")`; `cands = p.table("candidates",
  propose(words.word, ckpt))`; `cands["loss"] = align_loss(...)`;
  `p.table("g2p_ckpt", rl_update(cands))`; `p.run(ckpt)`; one node; `rl_update` returns after
  `steps`.
- Expected: the loop is one node with one key (design §3.10); `propose` reads checkpoints live;
  when `rl_update` returns, `propose` (never returns) is cancelled; `succeeded`; `fg.calls` has
  one `loop` row.
- Data moves: all in process / shm: checkpoint rows through the LiveLog (`loop_rows.rs:42–67`);
  checkpoint file as a path; candidates back to `rl_update` through its LiveLog. Commits beside.
- Requests, step by step: H; G (words); rounds over shm (0 network); E with Bw and Dw (yields
  carry cursors over `candidates`; checkpoint rows name blobs).
- Counts: per round 0 network; commits per interval (`RR §6c` c). End W = 1 + 1 + 3 + 1 + 2 = 8:
  U150 1.20 s, M 0.15 + 0.17 + 0.19 + 0.02 + 0.04 = 0.57 s.
- Invariants / owner rules: REQ:16 and AGENTS.md req. 27 (long-lived nodes and feedback loops,
  `RD §1`).
- Today's code: `crates/node/src/execution/stages/loop_rows.rs:42–67`; `runtime.rs:69` loop logs.
- Target module: feedback loops (0.6k, `RR §7`).
- Covered by test: `tests/test_loops.py::test_rl_loop_runs_as_one_node_and_ends_when_the_trainer_returns`.

### US039. A loop round across two nodes: `rl_update` on m2, `propose` on m1
- User does: US038 with `rl_update` on a GPU worker on m2 and `propose` on m1.
- Expected: each round, `propose` reads the newest checkpoint as soon as m2 yields it.
- Data moves: checkpoint row m2 → m1 push; checkpoint blob m1 ← m2 peer fetch; candidates and
  rewards m1 → m2 push. Commits beside the path.
- Requests, step by step per round (`RR §6d` K): 1. checkpoint row push nn ½; 2. checkpoint
  fetch m1 ← m2 nn 1 (request, then stream); generator computes; 3. candidates push nn ½.
- Counts: per round 3 messages + ⌈S/1 MiB⌉ acks for an S-byte checkpoint; W = 2 per round:
  U150 0.30 s, M 0.30 s (nn assumed 150), + S / bandwidth (100 MB at 10 Gbit/s ≈ 0.08 s) +
  compute.
- Invariants / owner rules: memory `performance-target-80pct`; RD rule 10.
- Today's code: loop readers read the LiveLog on one node; across nodes the loop runs whole on
  its home node (unverified: `docs/features/partitions.md:40–41` lists loops as not split; read
  placement of loop ops on two hosts).
- Target module: node host edges; blobs peer fetch.
- Covered by test: none: new test needed (sim): `test_sim_a_loop_round_across_two_nodes_makes_three_transfers`.

### US040. Listing any node of a loop runs it; a rerun is a hit
- User does: `p.run(cands)` then `p.run(ckpt)`, nothing changed.
- Expected: the first runs the whole loop; the second is a hit (one `loop` row, `rows_cached`
  1). Nothing inside is cached on its own (design §3.10 "Cache").
- Data moves: none on the hit (loop key in coordinator memory).
- Requests, step by step: second run: A. Counts: as US004.
- Invariants / owner rules: design §3.10; C-LOOP-003, C-LOOP-004, C-LOOP-008, C-LOOP-009.
- Today's code: `loop_key` (`crates/coordinator/src/streaming.rs:274–275`, used at `:637`); a
  pass-through view adds nothing to the key (`streaming.rs:316`).
- Target module: graph keys; coordinator planning.
- Covered by test: `tests/test_loops.py::test_listing_any_node_of_the_loop_runs_it_and_a_rerun_is_a_hit`,
  `::test_nothing_inside_a_loop_is_cached_on_its_own`,
  `::test_a_loop_closed_through_sql_by_name_has_the_same_key`.

### US041. A killed loop resumes the trainer from its checkpoint
- User does: US038 with `rl_update` `resume="state"`; the client's job is cancelled or the node
  killed in round 5; `p.run(ckpt)`.
- Expected: committed rows stay; `rl_update` resumes from its last committed checkpoint and
  read position, re-reading rows committed after it; `propose` (no `resume=`) restarts
  (design §3.10 "Resume"). A generator's cells are keyed by the checkpoint identity they read,
  so a restart may recompute them but never mislabels them (`S4 §3.3`).
- Data moves: the trainer's resume value and its unread `candidates` rows from the store
  (committed fragments after its cursor).
- Requests, step by step: H; G (resume yield ∥ candidates fragments after the cursor; G2 if
  > 64 KB); rounds as US038/US039.
- Counts: +1–2 ns on the path: U150 +0.15–0.30 s.
- Invariants / owner rules: FRI 18, 4.
- Today's code: `call.rs:292–328`; loop resume via `stream.rs:746–755`.
- Target module: feedback loops; stage driver `resume=` part.
- Covered by test: `tests/test_loops.py::test_a_killed_loop_resumes_the_trainer_from_a_checkpoint`.

### US042. A node that waits for complete input inside a loop is rejected
- User does: an N→1 `summary(cands.loss)` inside the loop.
- Expected: planning error before anything runs, naming the node (design §3.10 "Rejected when
  planned"; C-LOOP-012).
- Data moves: none (planning only).
- Requests, step by step: submit cc ½; error cc ½. Counts: W = 1, 0 store.
- Today's code: `crates/coordinator/src/streaming.rs:556` ("is inside a feedback loop and would
  wait forever").
- Target module: coordinator planning.
- Covered by test: `tests/test_loops.py::test_waits_inside_a_loop_are_rejected`,
  `::test_a_per_row_op_reading_its_own_table_live_is_rejected`.

### US043. An edit to a live table inside a loop rewinds the call that read past it
- User does: the loop reads an editable table `blocklist` live (listed); during round 3,
  `blocklist.update("w9", ...)` for a row `propose` read in round 1.
- Expected: the LiveLog rewrites the row at its `_pos` and bumps its epoch; `propose`, which
  read past it, rewinds to its last `resume=` yield before it (from the start without
  `resume=`); its later yields are deleted and readers in the job get the deletes
  (`docs/features/execution.md:121–131`). Other calls in the worker process keep running.
- Data moves: the edit commits through the coordinator (`RR §6d` O); the coordinator pushes
  "blocklist is at W" to the loop's node (`P`); the node reads the changed rows.
- Requests, step by step: O (client ½, file ∥ txn cs 1, manifest cs 1, reply ½); P notice cn ½;
  changed fragment GET ns 1; rewind over shm.
- Counts: edit 1 message + 3 store; notice 1; GET 1. W from the edit to the rewind start =
  ½ + 2 + ½ + 1 = 4 (the reply to the editing client is beside the notice): U150 0.60 s, M
  0.075 + 0.04 + 0.075 + 0.17 = 0.36 s.
- Invariants / owner rules: design §3.5 rewind; FRI 14, 18.
- Today's code: `live.rs:9–12`; `call.rs:494–521` (epoch watch); follow diff on a 200 ms poll
  (`table.rs:1376`, `follow_edits` `:1389`).
- Target module: feedback loops; follow notice.
- Covered by test: `tests/test_streaming.py::test_a_follow_job_rewinds_when_a_row_it_read_is_edited`
  (follow form), `::test_a_rewind_leaves_other_calls_in_the_worker_process_running`. Loop form:
  none: new test needed: `test_an_edit_inside_a_loop_rewinds_only_the_call_that_read_it`.

### US044. A loop node is lost in round 2
- User does: US039 (sim); m1 (`propose`) is killed in round 2 (`S4 §8.3` use case).
- Expected: after the grace, `propose` restarts on a live node (no `resume=`: from the start,
  reading the newest checkpoint); `rl_update` on m2 keeps running; candidates from m1's last
  uncommitted batch are dropped by position at m2's inbox if re-produced (`split.rs:134–138`
  `sent`); `rl_update`'s cursor never names a candidate that is not committed (FRI 6).
- Data moves: the new node fetches the newest checkpoint from m2 (peer).
- Requests, step by step: R (grace, re-lease cn ½, reads ns 1); checkpoint fetch nn 1; rounds go
  on as US039.
- Counts: W = grace + 2.5 r: U150 grace + 0.38 s.
- Invariants / owner rules: FRI 18, 34; RD rule 4.
- Today's code: the loop runs on its home node; a lost home re-leases the whole job
  (`docs/features/partitions.md:317`).
- Target module: coordinator node loss; feedback loops.
- Covered by test: none: new test needed (sim): `test_sim_a_loop_with_a_node_killed_in_round_2_finishes`.

### US045. Co-training: two trainers read each other's yields
- User does: `test_loops.py::test_co_training_two_trainers_read_each_other` shape: trainer A
  reads B's checkpoints, B reads A's, each with `resume=`.
- Expected: both finish; each yield's cursor names only committed rows of the other.
- Data moves: in process / shm (one node) or two push streams (two nodes).
- Requests, step by step: as US038. Dependent parts: A's yields depend on B's rows, B's on A's
  earlier rows. Within one publish both may be pending: A-part (needs B ≤ p) and B-part (needs
  A ≤ q < A-part's first row). The coordinator must split each table's parts by `_pos` range
  so the chain resolves: A ≤ q, then B ≤ p, then the rest of A: up to 3 waves where `S4 §4.3`
  says the depth is "a constant per graph". unverified: in a loop the chain depth inside one
  publish depends on how many alternations it holds, so it is bounded by the alternations per
  commit interval, not by the graph. Rule needed before coding: dependent parts in a loop wait
  for the previous cycle's commits only (each cycle commits the prefix whose dependencies are
  committed), so the depth is 1 per cycle and at the job end at most 2 extra waves.
  Superseded by interfaces.md §5.4 "Cycles" (K-US7): the coordinator takes a cycle of mutually
  waiting parts of one publish together into one wave, so the wave count of a loop is per
  publish, and a wait over 3 × `commit_interval` without progress is reported in `fg.errors`.
- Counts: end W = US038 + 0–2.
- Invariants / owner rules: RD rule 4; FRI 6.
- Today's code: loop readers read the LiveLog; durability ordering not enforced
  (`S4 §4.5`: "what earlier designs lacked").
- Target module: ordered-part tracker.
- Covered by test: `tests/test_loops.py::test_co_training_two_trainers_read_each_other` (results);
  ordering: none: new test needed: `test_co_trainers_cursors_name_only_committed_rows_after_a_crash`.

## 7. `follow=True` continuous jobs

### US046. An outside append flows into a follow job
- User does: `p.run(p.table("tags", tag(reviews.text)), follow=True)`; another client calls
  `reviews.append([row])`.
- Expected: the new row's `tags` cell is computed and committed; the job keeps running until
  `job.cancel()`.
- Data moves: client → coordinator (the row inline); coordinator → store (edit commit);
  coordinator → node notice "reviews is at W"; node ← store (the new fragment); shm.
- Requests, step by step (`RR §6d` O then P): 1. append cc ½; 2. data file ∥ txn cs 1;
  3. manifest cs 1; 4. reply cc ½ (to the editing client); 5. notice cn ½ (beside 4);
  6. new fragment GET ns 1 (a fragment ≤ 64 KB; the notice may carry rows under 256 KB inline,
  unverified: `S4 §3.3` names only the version); compute; 7. next publish at the interval or at
  once if a reader outside the job waits (`RR §6c` P3).
- Counts: edit: 1 message + 3 store; notice 1; read 1; the job's next cycle 3 × X. W from the
  append to the cell's computation start = ½ + 2 + ½ + 1 = 4: U150 0.60 s, M 0.075 + 0.04 +
  0.075 + 0.17 = 0.36 s.
  Superseded by redesign-requests.md §6d P / §3b P13: the notice carries the new rows inline
  when under 256 KB (no step-6 GET), so append → computation start is ½ + 2 + ½ = 3 r: U150
  0.45 s, M 0.19 s; the stage publishes when its input queue empties (idle flush), not at the
  interval: append → durable cell 5.5 r, U150 0.825 s, M 0.305 s (§6g LJ044).
- Invariants / owner rules: FRI 18; RD rule 10 (pushed, never polled).
- Today's code: `follow_edits` (`crates/node/src/execution/stages/table.rs:1389`) on a 200 ms
  poll (`TAIL_POLL`, `:1762`; `S4 §2`).
- Target module: `follow=True` (0.5k, `RR §7`); coordinator notice push.
- Covered by test: `tests/test_streaming.py::test_follow_job_reads_a_listed_editable_table_live`,
  `::test_follow_job_reads_an_unlisted_editable_table_live`. Notice instead of poll: none: new
  test needed (sim): `test_sim_a_follow_job_sees_an_append_without_polling` (request log shows
  no node → store read before the notice).

### US047. An outside update of a row a `resume=` call read rewinds it
- User does: a follow job with a dedup call (`resume=`) over `reviews`; `reviews.update("r3",
  ...)`.
- Expected: the call rewinds to its last yield before r3 and continues; its later yields are
  deleted; result equals a fresh run.
- Data moves, requests: US046 steps 1–6, then the LiveLog rewrite and rewind over shm (US043).
- Counts: as US046.
- Invariants / owner rules: design §3.5; FRI 14.
- Today's code: `live.rs:9–12`; `call.rs:494–521`.
- Target module: `follow=True`; stage driver.
- Covered by test: `tests/test_streaming.py::test_a_follow_job_rewinds_when_a_row_it_read_is_edited`,
  `::test_a_follow_job_rewinds_only_the_bucket_whose_row_was_edited`.

### US048. A followed set-based view runs at each settled version
- User does: `p.view("per_lang", "SELECT lang, count(*) FROM reviews GROUP BY lang")` stored;
  `reviews["tags"] = tag(reviews.text)`; `p.run(reviews, p.table("per_lang"), follow=True)`;
  edits arrive.
- Expected: the view runs again each time `reviews` settles: every edit seen has its cells
  computed and committed (design §3.7); versions that settle while it runs are taken together
  by its next run; downstream gets deletes and updates by `_id` (RD rule 5).
- Data moves: each stage forwards a *settled(W)* marker after the last row derived from W
  (`S4 §3.3`); the view runs over the in-job rows (DataFusion over the ended live stream) when
  every input passed the same marker; its output is a dependent part naming the input
  positions it covered.
- Requests, step by step after an edit: US046 1–6; compute `tags`; settled marker (in process);
  view run (in process); publish cn ½; wave 1–2 for `tags`; Dw for `per_lang`.
- Counts: edit 4 + notice + read + per settle 3 (`tags`) + 3 (cache) + 3 (`per_lang`) + 3
  `fg.calls`; W from the append to the view's commit = 4 + ½ + 2 + 2 = 8.5: U150 1.28 s, M
  0.36 + 0.075 + 0.04 + 0.04 = 0.52 s.
  Superseded by redesign-requests.md §6g LJ045 (with the inline notice and idle flush of US046's
  note): append → the view's durable output U150 0.975 s, M 0.325 s.
- Invariants / owner rules: FRI 22, 23, 24.
- Today's code: flush, then `latest_version`, plus a 200 ms poll (`table.rs:1465–1480`
  `settle`; `S4 §2` row "Follow settle").
- Target module: `follow=True`; set-based views (DataFusion over the live stream).
- Covered by test: `tests/test_streaming.py::test_follow_job_keeps_a_group_by_over_an_unlisted_editable_table_up_to_date`,
  `::test_follow_job_keeps_a_join_with_live_fixes_up_to_date`. Marker instead of flush: none:
  new test needed: `test_a_followed_group_by_view_runs_at_a_settled_marker_without_reading_latest`
  (`S4 §8.4`).

### US049. A row appended while the view settles never shows without its cells
- User does: US048; an append lands while the view runs.
- Expected: the view's version never holds a `reviews` row whose `tags` cell is missing; the row
  shows in the next run (FRI 23).
- Data moves: the marker for W+1 is forwarded only after `tags` passed the row.
- Requests, step by step: as US048, once per settle.
- Counts: as US048.
- Invariants / owner rules: FRI 23.
- Today's code: settle checks the catalog records a job for every data version since the last
  edit (`correctness-backlog.md:289`, item 2).
- Target module: `follow=True` markers.
- Covered by test: `tests/test_streaming.py::test_follow_job_never_shows_a_row_appended_while_it_settles_without_its_cells`.

### US050. A follow job survives a coordinator restart
- User does: US046 running; `fg server` restarts.
- Expected: the job keeps running; edits during the outage wait; after the restart edits flow
  in; no row twice; nodes buffer publishes within the disk budget and resend them; a resent
  committed seq is acknowledged, not committed twice (`S4 §4.5`).
- Data moves: the coordinator reads `jobs.json`, each table's head once and the last (node,
  table, seq) and committed `_pos` ranges from transaction properties.
- Requests, step by step after the restart: per table head GET cs 1 and its transaction
  properties GET cs 1 (in parallel over tables: 2 steps); node rejoin cn 1; resent publishes
  cn ½; commits as usual.
- Counts: 2 × tables store reads + 1 rejoin per node; W after the coordinator starts = 2 r (cs)
  + 1.5 r (cn): U150 0.53 s, M 0.04 + 0.225 = 0.27 s.
- Invariants / owner rules: FRI 34, 36; RD rule 12.
- Today's code: `crates/coordinator/src/server.rs:400–422` (rejoin window); nodes keep running.
- Target module: coordinator restart; publish identity (job, generation, node, table, seq).
- Covered by test: `tests/test_workers.py::test_continuous_job_survives_a_coordinator_restart`,
  `tests/test_partitions.py::test_sim_a_follow_job_survives_a_coordinator_restart`.

### US051. A follow job survives the loss of its node
- User does: US046 on m1; m1 is lost.
- Expected: after the grace the job is leased to m2; the stages restart from committed state
  (coverage skips committed cells; streaming calls from committed cursors); edits not yet
  committed by the job are processed once.
- Data moves: m2 reads `reviews`' fragments it needs (uncovered) from the store.
- Requests, step by step: R: grace; lease cn ½; reads ns 1–2; continues.
- Counts: W = grace + 1.5–2.5 r.
- Invariants / owner rules: FRI 34.
- Today's code: `docs/features/workers.md:400–405`.
- Target module: coordinator node loss.
- Covered by test: `tests/test_workers.py::test_continuous_job_survives_a_node_restart`.

### US052. A never-ending clock source drives downstream once per tick
- User does: `p.run(p.table("ticks", clock(every="1m")), p.table("report", summarize_tick(...)),
  follow=True)`.
- Expected: each tick runs everything listed downstream once (design §3.4 "Continuous jobs").
  The same holds for a feedback loop in a continuous job: it runs until `cancel()`, even after
  its trainer returns (design §3.10 "End"; C-LOOP-007).
- Data moves: in process / shm per tick; one publish per tick if a reader outside the job waits,
  else per interval.
- Requests, step by step per tick: compute; publish cn ½; waves cs 2.
- Counts: per tick 1 publish + 3 × X store requests; per-tick visibility W = 2.5: U150 0.38 s,
  M 0.075 + 0.04 = 0.115 s.
- Invariants / owner rules: design §3.4; C-LOOP-007.
- Today's code: source params of a streaming stage (`crates/node/src/execution/stages/stream.rs:395`
  `sources`); the clock test helper `tests/test_jobs.py:461`.
- Target module: `follow=True`.
- Covered by test: `tests/test_jobs.py::test_a_never_ending_source_runs_downstream_once_per_tick`.

### US053. A follow job rejects a node that waits for complete input downstream
- User does: an N→1 call over a followed table in `follow=True`.
- Expected: planning error naming the node and the live table, saying to run it in a batch run
  (design §3.4).
- Data moves: none (planning only).
- Requests, step by step: submit ½; error ½. Counts: W = 1.
- Today's code: `crates/coordinator/src/streaming.rs:471`, message at `:581` ("waits for
  complete input downstream of a followed node ... run it in a batch run").
- Target module: coordinator planning.
- Covered by test: `tests/test_streaming.py::test_continuous_job_rejects_waits_downstream`,
  `::test_continuous_jobs_reject_each_kind_of_wait`,
  `::test_continuous_jobs_reject_a_set_based_view_over_an_op_output`,
  `::test_continuous_jobs_take_a_set_based_view_over_fixed_inputs`.

### US054. Views over system tables stream in a continuous job
- User does: `p.view("alerts", "SELECT * FROM fg.errors WHERE op = 'tag'")` listed in a follow
  job.
- Expected: new `fg.errors` rows reach `alerts` as they commit (design §3.7 "Inputs").
- Data moves: `fg.*` rows commit with their data (`S4 §4.4`); the coordinator pushes "fg.errors
  is at W" to nodes reading it (P).
- Requests, step by step: P (notice cn ½), read ns 1, view in process, publish.
- Counts: as US046 after the commit.
- Invariants / owner rules: design §3.7.
- Today's code: follow system poll (`S4 §9` "`follow_system` poll").
- Target module: `follow=True`; coordinator notice.
- Covered by test: `tests/test_sql.py::test_views_over_system_tables_stream_in_continuous_jobs`.

## 8. Actors (`p.actor`, design §3.11)

### US055. The first call starts the actor
- User does: `lora = fg.op(LoRATrainer, init={...}, resume="state")`; `p.worker("lora",
  ops=[lora], gpu=1)`; `t = p.actor("lora", lora)`; `t.forward_backward(b).result()`.
- Expected: `p.actor` starts nothing (C-ACT-002); the first call starts the actor's job (named
  `lora` in `fg.jobs`) and its worker; the reply returns.
- Data moves: client → coordinator `actor_open`; coordinator → node lease; client → node call
  over the data connection (TLS); node ↔ worker shm.
- Requests, step by step: 1. `actor_open` cc 1 (the coordinator plans, picks the node and
  replies with its address and a data ticket; `crates/coordinator/src/server/actors.rs:22–62`);
  2. lease cn ½, in parallel with the reply; 3. connect kn (TCP + TLS: 2 r, unverified: TLS 1.3
  and no resumption assumed; 0 if a data connection to that node is open); 4. call kn ½;
  worker start + `__init__` (overlaps steps 2–3 when the lease arrives first); 5. reply kn ½.
- Counts: messages: open 1, lease 1, connect 2, call 1; store 0 on the path (call log commits
  behind). W = 1 + 2 + 1 = 4: U150 0.60 s + worker start, M 0.15 + 0.30 + 0.15 = 0.60 s
  (cc and kn at 150 assumed).
- Invariants / owner rules: RD rule 11 (boot); C-ACT-002.
- Today's code: `actor_open` waits for the home node's address with a 50 ms poll
  (`server/actors.rs:39–61`), against RD rule 10 (push, never poll): the reply should go as soon
  as placement picks the node.
- Target module: actors (1.0k, `RR §7`); coordinator.
- Covered by test: `tests/test_actors.py::test_p_actor_starts_nothing`,
  `::test_calls_go_straight_to_the_node`.

### US056. An actor call without `resume=` type in its reply
- User does: `loss = t.optim_step(lr=1e-4).result()` on a running actor.
- Expected: the reply returns at once; the call-log row (`method`, `args`, `reply`) commits
  later, within `commit_interval` (C-ACT-040).
- Data moves: client → node (call), node → worker shm, node → client (reply); the log row goes
  in the next publish, beside.
- Requests, step by step (`RR §6d` M): 1. call kn ½; compute; 2. reply kn ½.
- Counts: 1 message; store per cycle: call log 3 + `fg.calls` 3 = 6 (`RR §6c`). W = 1: U150
  0.15 s, M 0.15 s (kn assumed 150), U0.2 0.2 ms.
- Invariants / owner rules: C-ACT-040, C-ACT-063 (< 1 ms round trip on a LAN).
- Today's code: `apps/py/src/client.rs:809` (`actor_call`), `crates/node/src/node/actors.rs:75`;
  `flush_behind` (`crates/node/src/execution/stages/actor.rs:538`) becomes the next publish.
- Target module: actors; publish buffer.
- Covered by test: `tests/test_actors.py::test_calls_run_before_their_rows_commit`,
  `::test_a_call_returns_a_future_at_once`.

### US057. A reply of the `resume=` type returns only after its row commits
- User does: `state = t.save().result()` (returns `State`, the `resume=` type).
- Expected: the Future resolves after the log row is committed; another client sees the row in
  SQL at once (C-ACT-026).
- Data moves: node → coordinator publish (log row and `State` inline if < 256 KB, else the node
  PUTs the file first); coordinator → store.
- Requests, step by step (`RR §6d` N): 1. call kn ½; 2. publish cn ½; 3. wave 1 cs 1;
  4. wave 2 cs 1; 5. ack cn ½; 6. reply kn ½. With a `State` file > 256 KB: + node PUT ns 1
  (and Bw).
- Counts: messages 3; store call log 3 + `fg.calls` 3 (+ `blobs.lance` 3 + pack). W = 4 (small
  state): U150 0.60 s, M 0.075 × 4 + 0.04 = 0.34 s; large state +1 ns +1 cs: U150 0.90 s, M 0.53 s.
  `RR §6d` N gives 0.45 s for the same 6 steps; ½+½+1+1+½+½ = 4 r = 0.60 s at 150 ms, so that
  figure is an addition error (`RR §4` says 0.53 s; neither matches).
- Invariants / owner rules: FRI 21.
- Today's code: flush before `answer` (`actor.rs:761–779`).
- Target module: actors; publish with ack.
- Covered by test: `tests/test_actors.py::test_a_resume_reply_commits_before_it_returns`.

### US058. A rerun script replays logged calls without running them
- User does: run the same 100-call script again in a new process.
- Expected: every call hits: the logged reply returns, nothing runs (C-ACT-020); the actor's
  worker need not start for hits (RD rule 7: no uncovered work, no worker).
- Data moves: the call log rows for the replay: where from? unverified: today the node serves
  replies from the log it reads at its committed version. Target: the node reads the log once
  (ns, G or G2) and answers each call by comparing hash(method, args) with row k.
- Requests, step by step: US055 1–3; log GET ns 1 (in parallel with the connect); per call kn
  ½ + ½, pipelined (64 in flight, C-ACT-013): the 100 replies take ⌈100/64⌉ round trips at most.
- Counts: 100 calls → W = 1 + 2 + 2 = 5 (open, connect with the log read beside it, 2 windows of
  64 calls): U150 0.75 s. unverified: whether a replay could run without a lease (the client compares
  against the log itself through SQL); that would cut the lease and worker start but needs an
  owner decision (the "one driver" check is on the node, design §3.11).
- Invariants / owner rules: design §3.11 "Replay".
- Today's code: `actor.rs:952` `at`, `:905` `row`.
- Target module: actors.
- Covered by test: `tests/test_actors.py::test_a_rerun_with_the_same_calls_is_all_hits`,
  `::test_methods_with_replies_of_different_types_replay`.

### US059. A diverging call rewinds the log
- User does: rerun with call 70 changed (`save()` at call 50).
- Expected: rows from 70 on are dropped (a new version of `lora`; the old readable with
  `FOR VERSION AS OF`), the instance restores the `State` of call 50, catches up 51..69, runs
  70; the log equals a fresh run of the new calls (C-ACT-022).
- Data moves: the `State` at 50 (inline value or blob) from the store; catch-up over shm.
- Requests, step by step: as US058 to call 69 (hits); call 70: `State` GET ns 1 (G; G2 or blob
  fetch for a large state); catch-up compute; the `Delete` of rows ≥ 70 and new rows go in the
  next publish (US006 two kinds).
- Counts: +1–2 ns; +3 store for the `Delete`.
- Invariants / owner rules: FRI 14.
- Today's code: `actor.rs:709` `rewind`, `:1028` `resume_before`.
- Target module: actors.
- Covered by test: `tests/test_actors.py::test_a_different_call_rewinds`,
  `::test_a_changed_init_is_a_rewind_at_row_zero`, `::test_catch_up_keeps_logged_replies`,
  `::test_an_agent_tool_loop_replays_and_rewinds_to_its_snapshot`.

### US060. Idle stop, then the next call restarts from the last `resume=` value
- User does: `p.actor("lora", lora, idle="2s")`; calls; 2 s without a call; another call.
- Expected: the job ends and the processes exit (GPU freed); the next call starts a new job that
  restores the last `State`, catches up the logged calls after it, then runs (C-ACT-050).
- Data moves: as US055 plus the `State` read and the log rows after it.
- Requests, step by step: stop: final publish cn ½, waves cs 2, job end (beside the user). Next
  call: US055 steps; `State` ∥ log tail GET ns 1; catch-up over shm; call; reply.
- Counts: restart W = 4 (the `State` read, ½ + 1 after the lease, ends before the connect's
  2 r): U150 0.60 s + worker start + catch-up.
- Invariants / owner rules: RD rule 7 (actors keep processes until `idle`).
- Today's code: `actor.rs:443–447` idle timer.
- Target module: actors.
- Covered by test: `tests/test_actors.py::test_idle_stops_and_the_next_call_restarts`,
  `::test_idle_none_and_the_worker_idle_time_keep_the_actor`, `::test_idle_is_in_no_key`,
  `::test_stop_answers_the_calls_sent_before`, `::test_with_calls_stop`,
  `::test_stop_ends_the_job_and_its_processes`.

### US061. A DDP actor over two nodes
- User does: `count=4`, `hosts=` matching m1 and m2; calls `forward_backward(batch)`.
- Expected: every call runs on every rank in the same order; rank 0's return is the reply
  (C-ACT-030, C-ACT-032).
- Data moves: client → m1 (rank 0's node); m1 → m2 forwards the call nn; ranks' all-reduce over
  their own NCCL/gloo connection (not Fieldgraph's); reply from rank 0.
- Requests, step by step: call kn ½; forward m1 → m2 nn ½ (beside rank 0's start; rank 0's
  reply waits for the all-reduce, so on the path); reply kn ½.
- Counts: per call 2 messages; W = 1.5: U150 0.23 s + compute.
- Invariants / owner rules: design §3.11 "DDP groups".
- Today's code: `actor.rs:166–237` (`CallRows` read per rank).
- Target module: actors; node host edges.
- Covered by test: `tests/test_actors.py::test_a_ddp_actor_runs_every_call_on_every_rank`,
  `::test_a_ddp_actor_over_two_nodes`, `::test_a_dead_rank_restarts_the_whole_group`.

### US062. Retries and timeouts of actor calls
- User does: `retries=2`, a method that kills its process every time; `timeout=1` and a method
  that sleeps 5 s once.
- Expected: the killing method runs exactly 2 times, then its Future raises and catch-up skips
  it (C-ACT-043); the slow method's attempt ends at 1 s, the actor restarts, the retry
  succeeds (C-ACT-044).
- Data moves: restart over shm; resume value from the node's buffer or the store.
- Requests, step by step: 0 network per restart if the resume value is on the node; else +1 ns.
- Counts: +0–1 per attempt.
- Invariants / owner rules: design §3.11 "Durability window and resend".
- Today's code: `actor.rs:786` `failed_attempt`, `:1016` `check_deaths`.
- Target module: actors.
- Covered by test: `tests/test_actors.py::test_retries_are_attempts_per_call`,
  `::test_a_call_past_its_timeout_is_retried`, `::test_a_method_that_raises_keeps_the_state`.

### US063. A killed actor process: the client resends, no duplicate rows
- User does: 1,000 queued calls, `save()` every 100; `kill -9` the rank process at call ~550.
- Expected: all 1,000 Futures resolve; the log has `_id` 0..999 once; the final total equals an
  uninterrupted run (C-ACT-041).
- Data moves: the node restarts the process, restores the last committed `State`, catches up the
  committed log; the client resends its kept calls (those since the last commit, ≤ 64 MB,
  `apps/py/src/actor.rs:22` `KEPT_BYTES`).
- Requests, step by step: restart over shm; "restarted" notice kn ½; resends kn ½ each,
  pipelined; replies kn ½.
- Counts: resends ≤ calls since the last commit; W = 1.5 + catch-up.
- Invariants / owner rules: FRI 34 (exactly once).
- Today's code: `apps/py/src/actor.rs:183–233` (restart counter, `RESTARTS` = 8 at `:25`).
- Target module: actors.
- Covered by test: `tests/test_actors.py::test_a_killed_process_resends_without_duplicates`.

### US064. The actor's node is lost
- User does: as US063, killing `fg node` (sim: the machine is lost).
- Expected: the coordinator starts the actor again on another node; it restores from the last
  committed `State` and catches up; the client reopens (up to 180 s, `apps/py/src/actor.rs:28`
  `REOPEN`) and resends; the user sees latency, not an error, unless 8 restarts in a row or
  180 s unreachable.
- Data moves: the new node reads the `State` and the log tail from the store.
- Requests, step by step: grace; re-lease cn ½; client `actor_open` again cc 1 (it learns the
  new address; the re-lease cn ½ goes beside the reply); connect kn 2; `State` ∥ log GET ns 1
  (beside the connect); resend kn ½; reply kn ½.
- Counts: W = grace + 1 + 2 + 1 = grace + 4: U150 grace + 0.60 s.
- Invariants / owner rules: RD rule 12.
- Today's code: `apps/py/src/actor.rs:183–233`; coordinator re-lease (`server/nodes.rs:227`
  `node_left`).
- Target module: actors; coordinator node loss.
- Covered by test: `tests/test_actors.py::test_a_killed_node_restarts_the_actor`.

### US065. The client dies; the client and the node die together
- User does: a client sends 100 calls, gets the replies, is killed; separately, client and node
  are killed together.
- Expected: first case: within a deadline the log has 100 rows (the node commits what ran,
  C-ACT-046). Second case: the durability window is lost; rerunning the script replays the
  committed calls and computes the rest (design §3.11).
- Data moves: the node's next publish (interval or stop).
- Requests, step by step: publish cn ½, waves cs 2 (beside; the job keeps running until idle).
- Counts: 1 publish + 6 store.
- Invariants / owner rules: RD rule 12 (a dead client never orphans a cluster job).
- Today's code: `actor.rs` serve loop (`:378`).
- Target module: actors.
- Covered by test: `tests/test_actors.py::test_a_client_that_dies_leaves_its_calls_committed`.

### US066. A client that cannot reach the node is relayed by the coordinator
- User does: the node's data port is not routable for the client.
- Expected: the same replies through the coordinator's relay (C-ACT-047).
- Data moves: client → coordinator → node and back.
- Requests, step by step: call cc ½ + cn ½; reply cn ½ + cc ½. W = 2 per call: U150 0.30 s,
  M 0.30 s.
- Counts: 2 hops per message.
- Invariants / owner rules: design §6 "Client data".
- Today's code: `crates/coordinator/src/server.rs:723` (`relay`, by project and ticket); the
  node side `crates/node/src/node/peers.rs:288` (`relayed_job`), `:306` (`relay`).
- Target module: actors; protocol.
- Covered by test: `tests/test_actors.py::test_a_client_that_cannot_reach_the_node_is_relayed`,
  `::test_a_client_that_reaches_the_node_never_relays`.

### US067. Bounded calls in flight and bounded kept bytes
- User does: 100k calls with 1 KB args, interval 600 s; a method blocking on a file with 65
  queued calls.
- Expected: the 65th call blocks until one is answered (C-ACT-013); a call blocks once about
  64 MB are uncommitted (C-ACT-045); client memory stays bounded.
- Data moves, requests: none extra.
- Counts: ≤ 64 calls in flight per handle: steady rate ≤ 64 / RTT calls/s on the kn link (at
  U150: 427 calls/s for empty calls). unverified: whether 64 meets the 75% gate at 150 ms for
  calls of cost c: rate = min(1/c, 64/r); for c < 2.3 ms the window is the limit, so the gate
  holds only when the client's own loop waits on `.result()`, as step APIs do.
- Invariants / owner rules: memory `performance-target-80pct` (flag above).
- Today's code: `apps/py/src/actor.rs:22` (`KEPT_BYTES`), the 64-call queue.
- Target module: actors (client handle).
- Covered by test: `tests/test_actors.py::test_at_most_64_unanswered_calls`,
  `::test_kept_calls_are_bounded`, `::test_a_client_holds_bounded_memory_over_many_calls`.

### US068. One driver, and cancel of the actor job
- User does: a second client calls the actor while the first is connected; then
  `p.job(<actor job>).cancel()` with 10 slow calls queued.
- Expected: the second client's call fails naming the first client (C-ACT-014); cancel fails
  the calls in flight; status `cancelled` (C-ACT-056).
- Requests, step by step: cancel: Q (`RR §6d`) plus failed replies kn ½.
- Counts: as US022's cancel.
- Today's code: `node/actors.rs:141` (driver check).
- Target module: actors.
- Covered by test: `tests/test_actors.py::test_one_handle_drives_an_actor`,
  `::test_cancel_fails_the_calls_in_flight`.

## 9. `_parent` joins with two live sides

### US069. An inner `_parent` join of a 1→N output with its parent's live cells
- User does: S1: `segs = cut(...)` (1→N), `videos["rating"] = rate(...)` in the same job; a view
  `SELECT s._id, s.text, v.rating FROM segs s JOIN videos v ON s._parent = v._id`.
- Expected: the view streams (design §3.7: of two live inputs, inner joins on `_parent = _id`
  stream); every child row has its parent's `rating` as computed in this job; no row is
  emitted before its parent's cell exists.
- Data moves: the join stage keeps an index by `_id` of the parent columns it reads, fed by the
  parent's live stream including cell batches; a child batch probes it; a child whose parent
  columns are not all there waits in the stage (spilled if needed) (`S4 §3.3`). All in
  process.
- Requests, step by step: 0 network per batch; the view's output commits with the other parts
  (row-local view: no Dw).
- Counts: +3 store per cycle for the view's table.
- Invariants / owner rules: RD rule 3 bullet 1; FRI 2, 6.
- Today's code: the join flushes the parent sink and rereads its latest commit for every batch
  (`S4 §2`, `view.rs:1658–1669` at dcd2dfa9), and the `against_committed` scan
  (`crates/node/src/execution/stages/view.rs:1606`).
- Target module: views (live `_id` index, ≈ 120 lines, `S4 §9`).
- Covered by test: `tests/test_sql.py::test_parent_joins_between_live_inputs_stream`. No reread
  per batch: none: new test needed: `test_a_two_live_parent_join_reads_no_committed_version`
  (`S4 §8.4`).

### US070. A LEFT `_parent` join with two live sides
- User does: as US069 with `LEFT JOIN` from parents to children.
- Expected: parents without children appear once, with NULL child columns; no duplicate `_id`
  (C3, `correctness-backlog.md:10`).
- Data moves: two designs disagree. `docs/design.md` §3.7 and the C3 fix (713c688) make an
  outer `_parent` join of live inputs set-based: it waits for both inputs to end (Dw at the end).
  `redesign-step4.md` §3.3 streams it: a parent entry is dropped when its 1→N call has ended
  and its children have passed, and a left join then emits childless parents. The second
  streams and is correct only if the 1→N call's end per parent is known in the stage
  (1→N children are written together per parent, design §7 "Cache probe").
  unverified: which rule the rewrite takes; settle by an owner decision in the design text
  before coding. This file assumes `S4 §3.3` (streaming) because it is the newer target.
- Requests, step by step: streaming: 0 extra steps; set-based: + Dw at the end (+2 cs).
- Counts: set-based adds W = 2: U150 +0.30 s, M +0.04 s.
- Invariants / owner rules: FRI 6, 7.
- Today's code: `classify.rs` marks it set-based (C3 fix).
- Target module: views.
- Covered by test: `tests/test_sql.py::test_a_left_join_on_parent_keeps_parents_without_children`;
  streaming form: none: new test needed: `test_a_left_parent_join_emits_a_childless_parent_once_its_call_ends`.

## 10. `UNION ALL`, several writers, ordered readers

### US071. An N→1 call over a `UNION ALL` of two live inputs gives the same value whatever the timing
- User does: `u = p.view("u", "SELECT 'a:'||_id AS _id, x FROM a UNION ALL SELECT 'b:'||_id
  AS _id, x FROM b")`; `first_k = take_first(u.x)` (order-dependent N→1); `a` and `b` produced
  in the same job on two nodes.
- Expected: `first_k` equals the value over the committed `u` in `_pos` order, every run, so one
  key has one value (RD §8 "`_pos` order stays writer order"). Today design §3.3 says `UNION ALL`
  interleaves in commit order; RD rule 4 replaces that with "by writer, in the order writers were
  added, then each writer's own order".
- Data moves: the ordered reader reads input by input in rank order; rows of the second input
  wait in the spill until the first ends (`S4 §3.3`); per-row readers take arrival order.
- Requests, step by step: H (leases both nodes); G ∥ G; push streams to the reader's node nn ½;
  E with Dw (the value names positions of both inputs).
- Counts: W = 1 + 1 + ½ + 3 + 2 = 7.5: U150 1.13 s, M 0.63 s.
- Invariants / owner rules: FRI 10, 12; RD rule 4.
- Today's code: the LiveLog's `ReadOrder::Arrival` fallback
  (`crates/graph/src/streaming/live.rs:315`, `:363`) makes the ordered reader depend on timing,
  and a continue then rewinds to 0 (`stream.rs:984–987`). Both are deleted.
- Target module: ordered reader in the stage driver.
- Covered by test: `tests/test_sql.py::test_union_all_of_live_inputs_takes_their_commit_order`
  (asserts today's commit-order rule: must change to writer order). New: none: new test needed:
  `test_an_n_to_1_over_a_union_of_two_live_inputs_is_the_same_whatever_their_timing` (`S4 §8.4`
  S2 form).

### US072. S2: two writers into `common` on two nodes
- User does: S2 (`RD §2`): `p.table("common", to_common(hf_x))`, `p.table("common",
  to_common(hf_y))`; `to_common` runs where its input is (m1, m2).
- Expected: `common` holds both writers' rows, `_id` `"hf_x:<id>"`, `_source`, `_pos` = `[rank] ++`
  writer `_pos`; adding a third dataset reruns only its rows; one `Append` per cycle takes both
  nodes' fragments.
- Data moves: no node → node data; each node publishes its own fragments.
- Requests, step by step (`RR §6d` I): submit ½; leases ½; input reads ∥ 1 (2 if > 64 KB);
  publishes ∥ ½ (the coordinator waits for both); wave 1 cs 1; wave 2 ∥ tags cs 1; job_done ½.
- Counts: messages 2 + 2 + 2 + progress; store per cycle `common` 3 + 2 caches × 3 + `fg.calls`
  3 + tags. W = 5: U150 0.75 s, M 0.51 s (6 and 0.68 s with G2).
- Invariants / owner rules: FRI 30; writers design (`~/fieldgraph-handoff/writers-design.md`).
- Today's code: scale-out split only for single-writer tables (`writers-design.md:161`).
- Target module: several writers (0.4k, `RR §7`); group commit.
- Covered by test: `tests/test_tables.py::test_a_table_takes_rows_from_every_table_its_writers_read`,
  `::test_writers_from_two_scripts_keep_each_other_and_their_order`. Two nodes: none: new test
  needed (sim, `S4 §8.1`): `test_sim_s2_adds_a_third_dataset_while_compaction_runs`.

### US073. An ordered reader over several writers waits for writer k, visibly
- User does: US072 plus a streaming call over `common` in the same job; `hf_x` (rank 1) is slow.
- Expected: the call reads all of `hf_x:`'s rows first; `hf_y:`'s rows wait in the spill; the
  wait shows in `fg.edges` (RD rule 12); once committed they leave the spill and are read back
  from their fragments; a full budget pauses writer k+1 with a reason (`S4 §3.3`).
- Data moves: spill on the reader's node; possibly read back from committed fragments (US010).
- Requests, step by step: as US072 plus the reader's dependent wave.
- Counts: +F_evicted GETs.
- Invariants / owner rules: RD rule 12; FRI 12.
- Today's code: `live.rs` arrival order (above).
- Target module: ordered reader; LiveLog spill.
- Covered by test: `tests/test_streaming.py::test_a_stream_over_writers_produced_in_its_job_continues_over_every_row_once`.
  Visible wait: none: new test needed: `test_fg_edges_shows_an_ordered_reader_waiting_for_an_earlier_writer`.

### US074. A never-ending writer ranked ahead of a finite one under an ordered reader is rejected
- User does: writer 1 is a follow source (never ends), writer 2 a finite table; an ordered
  reader over the table; `follow=True`.
- Expected: planning error naming both writers (`S4 §3.3`).
- Data moves: none (planning only).
- Requests, step by step: submit ½, error ½. Counts: W = 1.
- Today's code: no such check: today the ordered reader falls back to arrival order
  (`crates/graph/src/streaming/live.rs:315`), so the endless writer never blocks it.
- Target module: coordinator planning.
- Covered by test: none: new test needed: `test_an_endless_writer_before_a_finite_one_under_an_ordered_reader_fails_planning`.

### US075. A row added to an earlier writer rewinds a resumed reader to it
- User does: a `resume=` reader over `common`; run; append a row to writer 1's input (its
  rows sort before writer 2's); rerun.
- Expected: the reader rewinds to its last yield before that row's `_pos` and continues; result
  equals a fresh run.
- Data moves, requests, counts: as US006.
- Invariants / owner rules: FRI 30, 14.
- Today's code: `stream.rs:1000–1030`.
- Target module: stage driver `resume=` part.
- Covered by test: `tests/test_tables.py::test_a_row_added_to_an_earlier_writer_rewinds_a_resumed_reader_to_it`.

### US076. Per-row readers over several writers take arrival order
- User does: `common["mos"] = mos(common.clean)` in US072's job.
- Expected: `mos` starts on the first row of either writer; no wait for writer order (`S4
  §3.3`: per-row readers take arrival order); cells land on their row whatever the order.
- Data moves: each writer's rows go to the `mos` stage on their node (in process); cells go to
  the fragment's lease holder (here the same node).
- Requests, step by step: none extra; first row at H + G + op.
- Counts: as US072.
- Invariants / owner rules: RD rule 11 (first rows dispatched before the rest is listed, also
  for tables with several writers).
- Today's code: the LiveLog records arrival order once a row comes before an earlier-pushed
  position (`crates/graph/src/streaming/live.rs:363`); per-row stages read it as it arrives
  (`docs/design.md` §3.3 "Writers": arrival order unless a reader reads in order).
- Target module: stage driver.
- Covered by test: `tests/test_tables.py::test_an_op_writer_streams_into_a_follow_job`.

## 11. `limit=` samples in streams

### US077. `limit=` gives every pass and every DDP rank the same capped rows
- User does: `p.run(voice, limit=10)` with a 3-epoch trainer over an editable table of 50 rows;
  then with `count=4`.
- Expected: each pass reads the same first 10 rows in `_pos` order; DDP rounds the capped count
  to complete groups (8 rows, 2 per rank) (`correctness-backlog.md:304`); a run without `limit`
  that reads the sample's step fails when planned, naming the run that completes it.
- Data moves: as US007 for 10 rows.
- Requests, step by step: H; G; E.
- Counts: as US001.
- Invariants / owner rules: FRI 15; design §3.9.
- Today's code: `JobPlan::cap` (`crates/protocol/src/graph.rs:673`); `feed.rs:369–370`, `:396`.
- Target module: `limit=` (0.2k, `RR §7`).
- Covered by test: `tests/test_jobs.py::test_limit_caps_the_streams_a_run_reads`,
  `::test_limit_takes_the_same_rows_in_a_stage_a_stream_and_sql`,
  `::test_a_run_without_limit_never_reads_what_a_limited_run_left`.

### US078. N→1, N→M and row+stream cells under `limit=` have another key per limit
- User does: `p.run(stats, limit=10)`, `p.run(stats, limit=20)`, `p.run(stats)`.
- Expected: three different call keys; the full run computes; per-row cells computed under
  `limit=10` are hits of later runs (design §3.9).
- Requests, step by step: each run as US002.
- Counts: as US002.
- Invariants / owner rules: design §3.9.
- Today's code: limited identities include the limit (`correctness-backlog.md:114`, `:305`).
- Target module: graph keys.
- Covered by test: `tests/test_jobs.py::test_a_cell_over_a_capped_stream_is_keyed_by_the_limit`,
  `::test_limit_caps_sources_and_full_run_reuses`.

## 12. Stream end vs commit order (rule 4) and crashes

### US079. A call's end is recorded after its outputs and its inputs' covering parts commit
- User does: US009 (trainer over `feats` made in the job); the coordinator crashes after
  committing `feats`' wave 1 and before the yields' wave.
- Expected: no `Succeeded` record for the call exists; on restart `last_resume` reads only
  committed yields, which name only committed inputs (`S4 §4.3`); the job continues and the
  call resumes; `FOR VERSION AS OF '<call>'` later returns exactly the rows read.
- Data moves: the node resends its unacknowledged publishes after reconnect.
- Requests, step by step: the end sequence is publish ½, `feats` waves (2), yields waves (Dw, 2),
  catalog `Succeeded` (local), job_done ½. A crash between them leaves the yields part
  unacknowledged; the node resends it (identity (job, generation, node, table, seq)); the
  restarted coordinator commits it in order.
- Counts: as US009 plus one resend.
- Invariants / owner rules: FRI 17, 34, 39; RD rule 4.
- Today's code: `Succeeded` written by the node's flow; durability not ordered (`S4 §4.5`).
- Target module: ordered-part tracker; catalog transaction.
- Covered by test: none: new test needed (sim, `S4 §8.3`):
  `test_sim_a_coordinator_killed_between_waves_never_records_a_call_end_before_its_rows`.

### US080. A resent publish of a committed seq is acknowledged, not committed twice
- User does: a network blip drops the ack of a publish whose commit succeeded.
- Expected: the node resends; the coordinator sees (job, generation, node, table, seq) in the
  table's transaction properties and acks; no duplicate rows (FRI 34).
- Requests, step by step: resend cn ½; ack cn ½ (no store request: the coordinator holds the
  last seq per (node, table) in memory, rebuilt from transaction properties after a restart).
- Counts: 1 message pair; 0 store.
- Invariants / owner rules: FRI 33, 34.
- Today's code: commit log ids (`commit_log.rs`).
- Target module: publish and group commit (0.6k).
- Covered by test: none: new test needed: `test_a_resent_publish_after_a_lost_ack_adds_no_row`
  (fault injection in the coordinator link).

### US081. A yield's cursor names a version holding the rows it read, before that version is known
- User does: a trainer on m2 yields a large `Metric` batch (> 256 KB, a file) whose cursor covers
  `feats` rows not yet committed.
- Expected: the node writes the cursor-bearing file only once the covering version is known;
  nothing is guessed or refused (`S4 §4.3`).
- Data moves: covering-version notice coordinator → m2; m2 PUTs the file, then publishes.
- Requests, step by step: `feats` publish (m1) ½; waves cs 2; notice cn ½; file PUT ns 1;
  publish ½; yields waves cs 2. On the path at the job end: + notice ½ + PUT 1 over the inline
  case.
- Counts: +1 notice, +1 PUT; W +1.5: U150 +0.23 s, M +0.245 s.
- Invariants / owner rules: FRI 5.
- Today's code: `feed.rs:219–226` (`latest_version` for a missing version).
- Target module: ordered-part tracker; publish buffer.
- Covered by test: none: new test needed: `test_a_large_yield_part_waits_for_its_covering_version`.

## 13. Node loss during streaming

### US082. A producer node is lost; a non-`resume=` trainer on another node keeps running
- User does: US018 (sim); m1 (producing `f0`) is killed mid-job; the trainer on m2 has no
  `resume=` (`S4 §8.1` use case).
- Expected: after the grace m1's fragments are leased again under new generations; only m1's
  stages restart, from committed state (coverage skips committed cells); re-produced rows keep
  their `_id` and `_pos`; m2's inbox drops positions at or before the last one it passed on
  (`split.rs:134–138` `sent`); the trainer never restarts; `succeeded`; no committed cell
  computed again (`fg.calls.rows_cached`).
- Data moves: the new lease holder reads the uncovered fragments from the store and pushes to m2.
- Requests, step by step (`RR §6d` R): grace; re-lease cn ½; reads ns 1–2; push nn ½.
- Counts: +1 lease, + reads of the lost fragments; m1's old-generation publishes refused (0
  commits). W = grace + 2–3: U150 grace + 0.30–0.45 s.
- Invariants / owner rules: FRI 34, 42; RD rule 4.
- Today's code: `docs/features/workers.md:400–405`; re-lease `server/nodes.rs:227–243`.
- Target module: coordinator node loss; node host inboxes.
- Covered by test: `tests/test_partitions.py::test_a_killed_producer_leaves_the_consumer_no_duplicates_or_gaps`,
  `::test_sim_a_lost_machine_leases_move_and_rows_commit_once`,
  `tests/test_workers.py::test_rows_committed_before_a_node_dies_are_not_computed_again`.

### US083. A re-produced 1→N call yields other children after a node loss
- User does: a scraper (1→N, non-deterministic) on m1 feeds a trainer on m2; m1 is lost after
  the trainer consumed some children of parent P that were not committed.
- Expected: the new holder re-runs P; m2's inbox compares the re-produced child `_id` set of P
  with the set it passed on; on a mismatch it restarts only the readers that consumed the old
  set (`resume=` readers rewind to their last committed yield) (`S4 §4.5`); row sets and cursors
  stay exact.
- Data moves: as US082.
- Requests, step by step: as US082; the reader restart is over shm (0 network) or + a resume
  GET ns 1.
- Counts: as US082, +0–1.
- Invariants / owner rules: FRI 13; RD rule 4.
- Today's code: none (the home merge drops resent positions only, `split.rs:256`).
- Target module: node host inboxes (child-set compare).
- Covered by test: none: new test needed (sim):
  `test_sim_a_rerun_scraper_with_other_children_restarts_only_its_readers`.

### US084. A `resume=` trainer consumed the lost node's uncommitted rows
- User does: US082 with the trainer at `resume="state"`; its last two `State` yields covered
  `f0` rows from m1 that were never committed.
- Expected: those yields were never committed (they depend on m1's rows: `S4 §4.3`); the trainer
  rewinds to its last committed `State` and re-reads from its cursor (`call.rs:332–394`); the
  re-produced rows arrive from the new holder.
- Data moves: as US082; the trainer's state restore on m2.
- Requests, step by step: as US082; the coordinator's refusal of m1's old-generation publish
  releases the dependent yields part as "will never commit" (unverified: `S4 §4.3` says dependent
  parts wait in the coordinator's queue; what tells the queue to drop a part whose dependency
  can no longer commit must be written: proposed: the re-lease voids every dependent part
  naming the lost generation's ranges, and m2 is told to rewind).
- Counts: +1 message (rewind notice cn ½).
- Invariants / owner rules: FRI 6, 14; RD rule 4.
- Today's code: rewind `call.rs:332–394`.
- Target module: ordered-part tracker; coordinator node loss.
- Covered by test: none: new test needed (sim, `S4 §8.3`):
  `test_sim_a_resume_trainer_rewinds_when_its_input_node_dies_before_commit`.

### US085. The trainer's own node is lost
- User does: US018 with `resume="state"`; m2 (trainer, spilled epoch log) is lost in epoch 2.
- Expected: after the grace the trainer restarts on another GPU node from its last committed
  `State`; epoch 2 reads the rows from the committed `f0` fragments (the spill was on m2) at the
  version that covers its range; the result equals an uninterrupted deterministic run.
- Data moves: new node ← store: `State` (blob, multipart GETs in parallel) and the epoch's
  fragments; m1 need not recompute (its cells are committed).
- Requests, step by step: grace; re-lease cn ½; `State` blob GETs ns (1 + ⌈S/8 MiB⌉, parallel,
  bandwidth-bound) ∥ fragment GETs (G2); training.
- Counts: W = grace + ½ + 2 + S/bandwidth: U150 grace + 0.38 s + S/bandwidth.
- Invariants / owner rules: FRI 19, 34; memory `performance-target-80pct` (bandwidth-bound
  restore).
- Today's code: `stream.rs:746–755` (resume after a re-lease).
- Target module: coordinator node loss; stage driver; blobs.
- Covered by test: `tests/test_workers.py::test_killed_node_is_replaced_without_duplicates` (per-row
  form). Trainer form: none: new test needed (sim):
  `test_sim_a_trainer_node_lost_in_epoch_2_resumes_and_matches`.

### US086. An N→1 call on m2 keeps running when the producer m1 is lost
- User does: US071's `take_first` on m2 over rows from m1; m1 lost mid-stream.
- Expected: the N→1 call keeps running; re-produced rows with positions it already took are
  dropped by the inbox; its value equals an uninterrupted run (`S4 §4.5`: "N→1 calls and DDP
  groups included").
- Data moves, requests, counts: as US082.
- Invariants / owner rules: FRI 42.
- Today's code: the home node merge (`split.rs:155` `merge`).
- Target module: node host inboxes.
- Covered by test: none: new test needed (sim): `test_sim_an_n_to_1_call_survives_its_producers_node`.

### US087. A paused node comes back after its fragments were leased again
- User does: m1 is paused (SIGSTOP) past the grace, then resumes and publishes.
- Expected: its publishes carry the old generation and are refused whole; nothing it computed
  after the re-lease commits; its stages stop on the next coordinator message (fencing).
- Requests, step by step: publish cn ½; refusal cn ½; cancel to m1's stages cn ½.
- Counts: 3 messages; 0 store.
- Invariants / owner rules: FRI 34.
- Today's code: `check_generation` (`crates/coordinator/src/server/leases.rs:790`).
- Target module: coordinator fencing per publish (`S4 §4.2`).
- Covered by test: `tests/test_partitions.py::test_a_paused_node_is_fenced_and_its_late_commits_refused`,
  `::test_sim_a_cut_off_or_stopped_machine_is_fenced`.

### US088. A two-live `_parent` join loses the node producing the parents' cells
- User does: US069 with `rate` (parent cells) on m1 and the join stage on m2; m1 is lost while
  some children wait in the join stage for their parents' `rating`.
- Expected: the job ends `succeeded`; every joined row has its parent's `rating` as committed;
  no child is emitted twice or without its parent; waiting children keep waiting (with a reason
  in `fg.edges`) until the new holder delivers the cells.
- Data moves: after the re-lease the new holder of m1's fragments reads the parents (uncovered
  cells only) and pushes the re-produced cells to m2 by `_id`.
- Requests, step by step: R (grace; re-lease cn ½; reads ns 1–2); push nn ½ to m2; join probes
  in process; view rows in the next publish.
- Counts: +1 lease, + reads of the lost fragments, +1 edge; W = grace + 2–3: U150 grace +
  0.30–0.45 s.
- Proposed rule (not in `S4 §3.3`): the join's `_id` index keeps entries already received (a
  parent cell is keyed by content, RD rule 1, so a re-produced value of a deterministic op is
  equal); a re-produced entry for an `_id` already present replaces it only if it differs, and
  then the view emits an update for the children it already joined (the view is row-local,
  maintained per row by key, RD rule 5). Entries of the lost generation are never dropped
  just for being old. unverified until written into `S4 §3.3`; listed in §14.
- Invariants / owner rules: FRI 6, 34; RD rules 3, 5.
- Today's code: the join rereads the parent's latest commit per batch (`view.rs:1606`
  `against_committed`), so it sees only committed parents; a lost node's uncommitted parents
  are simply not there yet.
- Target module: views (live `_id` index); node host inboxes.
- Covered by test: none: new test needed (sim):
  `test_sim_a_two_live_parent_join_survives_the_parent_producers_node`.

### US089. An ordered reader over several writers loses writer k's node
- User does: US073 (ordered streaming call over `common`, writer `hf_x` rank 1 on m1, writer
  `hf_y` rank 2 on m2, reader on m2); m1 is lost while the reader is in writer 1's rows and
  writer 2's rows sit in the reader's spill.
- Expected: the reader does not move to writer 2 until writer 1 ends; after the re-lease it gets
  writer 1's rows from its last passed position on; positions it already passed are dropped
  (`split.rs:134–138` `sent`); the result equals a run without the loss.
- Data moves: the new holder of writer 1's fragments re-produces from committed state and
  pushes to m2; writer 2's spill stays (or is read back from committed fragments, US010).
- Requests, step by step: R (grace; re-lease cn ½; reads ns 1–2); push nn ½; the reader goes on.
- Counts: as US088.
- Invariants / owner rules: FRI 10, 12, 42; RD rule 4 (order by writer).
- Today's code: arrival-order fallback (`live.rs:315`) lets the reader take writer 2's rows
  while writer 1 is gone, and a continue then rewinds to 0 (`stream.rs:984–987`).
- Target module: ordered reader; node host inboxes.
- Covered by test: none: new test needed (sim):
  `test_sim_an_ordered_reader_over_writers_waits_for_a_re_leased_earlier_writer`.

### US090. A followed set-based view while the node computing its input's cells is lost mid-settle
- User does: US048 (`per_lang` GROUP BY over `reviews`, `tags` computed on m1, the view on m2);
  an edit W arrives; m1 is lost after computing some of W's `tags` cells and before forwarding
  settled(W).
- Expected: `per_lang` never commits a version over W with a `reviews` row whose `tags` cell is
  missing (FRI 23); after the re-lease, W settles and the view runs once over it.
- Data moves: the new holder reads the fragments the edit touched, computes the cells coverage
  says are missing, and forwards settled(W) to m2.
- Requests, step by step: R (grace; re-lease cn ½; reads ns 1); compute; settled(W) push nn ½;
  view run in process; publish cn ½; waves cs 2 (`tags`, cache); Dw (view). W after the grace
  = ½ + 1 + ½ + ½ + 2 + 2 = 6.5: U150 grace + 0.98 s, M grace + 0.075 + 0.17 + 0.075 + 0.075 +
  0.04 + 0.04 = grace + 0.48 s.
- Proposed rule (not in `S4 §3.3`): a settled(W) marker is per (stage, lease generation); the
  view waits for settled(W) from every current generation of each input stage, and a re-lease
  voids the lost generation's markers, so the new holder must forward its own. unverified until
  written into `S4 §3.3`; listed in §14.
- Invariants / owner rules: FRI 23, 34.
- Today's code: settle checks the catalog records a job for every data version since the last
  edit (`correctness-backlog.md:289`); `settle` at `table.rs:1465`.
- Target module: `follow=True` markers; coordinator node loss.
- Covered by test: none: new test needed (sim):
  `test_sim_a_followed_view_never_settles_on_cells_a_lost_node_did_not_compute`.

### US091. A blocking gate: an N→1 check that raises stops the trainer
- User does: `ok = gate(clips.mos)` (N→1, raises when too few rows pass); `train(clips,
  gate=ok)` reads the Value; `p.run(model)`.
- Expected: when the gate raises, the trainer never starts; the job fails naming the gate in
  `fg.errors`; when it passes, the trainer gets the Value in memory (`~/fieldgraph-handoff/use-cases.md`
  B25).
- Data moves: the gate reads its stream in full (LiveLog or stored); its Value goes to the
  trainer in memory on the same node, or nn ½ to the trainer's node.
- Requests, step by step: H; G; gate compute; (nn ½ if on another node); trainer; E with Dw (the
  trainer's yields depend on the gate's call end).
- Counts: W = 1 + 1 + 3 + 2 (+½): U150 1.05 (1.13) s.
- Invariants / owner rules: design §3.2 (`Value` live if its call is listed); RD rule 4.
- Today's code: the Value of a call in the same job waits for the call (stub `Table.result`).
- Target module: stage driver (N→1 and Value hand-off).
- Covered by test: `tests/test_streaming.py::test_a_failing_gate_stops_the_trainer`.

### US092. A batch plan streams into training
- User does: `plan = p.view("plan", "SELECT ... ORDER BY shard, _id", store=False)` (set-based
  because of `ORDER BY`); `batches = collate(decode(fetch(plan.url)))`; `train(batches)`
  (`use-cases.md` B9).
- Expected: the plan view runs once its input is complete, then fetch → decode → collate →
  trainer stream batch by batch; results equal the stored-plan variant.
- Data moves: plan from DataFusion over the input (stored: the store; in-job: the ended LiveLog);
  fetch reads blobs ahead through the `Pipe` (`RR §6e` "Blobs named by rows"); shm to workers.
- Requests, step by step: H; G; plan (local); blob GETs pipelined beside the path except the
  first (1 ns, or a peer fetch nn 1); training; E.
- Counts: blob GETs per blob (1 + ⌈size/8 MiB⌉), bytes in flight ≥ bandwidth × ns RTT; W = 1 +
  1 + 1 + 3 = 6: U150 0.90 s, M 0.15 + 0.17 + 0.17 + 0.19 = 0.68 s, + training.
- Invariants / owner rules: memory `performance-target-80pct` (the GPU fed at 150 ms).
- Today's code: blobs fetched when the worker asks (`Fetch` per blob, `RR §6e`).
- Target module: `Pipe` (blob fetch), stage driver.
- Covered by test: `tests/test_streaming.py::test_a_batch_plan_streams_into_training_stored_or_recomputed`,
  `tests/test_workers.py::test_a_stream_fetches_the_blobs_of_rows_ahead_of_its_reader`.

## Acceptance checklist coverage

Each streaming and loop item of `~/fieldgraph-handoff/acceptance_checklist.frozen.md` (§6
C-STRM, §12 C-LOOP) and the actor addendum, with the case that carries it:

| Items | Cases |
|---|---|
| C-STRM-001, 002, 003 (hit, call key, all hits) | US004, US040 |
| C-STRM-004, 005 (continue, rewind) | US005, US006 |
| C-STRM-006, 007 (new call, epoch trainers retrain) | US007, US008 |
| C-STRM-008, 009, 010 (failure with and without `resume=`, a failing row) | US014, US015, US013 |
| C-STRM-011, 012, 022 (`by=` processes, `count` change, dedup and quotas) | US029, US034, US030, US031 |
| C-STRM-013 to 019 (DDP: one call, env vars, dealing, rank 0, one cursor, restart, key) | US023, US028, US025, US027 |
| C-STRM-020, 021 (table order, a live pass ends with its producer) | US035, US071, US009 |
| C-LOOP-001, 002, 005, 006 (declare and close, live reads, end) | US038, US039 |
| C-LOOP-003, 004, 008, 009 (SQL-closed loop, listing, one key, nothing cached inside) | US040 |
| C-LOOP-007 (loop in a continuous job) | US052 |
| C-LOOP-010, 011 (resume, recorded timing) | US041, US044, US016 |
| C-LOOP-012, 013 (rejected waits, co-training) | US042, US045 |
| C-LOOP-014 (agent and tool loop) | US038 shape with a per-row tool reading live (`tests/test_loops.py::test_an_agent_talks_to_a_tool_through_a_loop`) |
| C-ACT-001 to 064 | US055 to US068 (each case names its C-ACT ids or tests) |
| `use-cases.md` B9, B10, B12, B14–B16, B21–B25 | US092, US029–US031, US038–US045, US052, US037, US054, US055–US068, US091 |

## 14. Open items found while writing these cases

| # | Case | What is not settled | How to settle before coding |
|---|---|---|---|
| 1 | US006, US015, US059 | Whether a `Delete` and an `Append` of one table commit in one wave or in sequence (+1 r) | read lance-table conflict rules for two transactions on one head. Superseded by interfaces.md §5.3 step 2: two transactions in sequence, 2 cs steps each (+2 r, not +1) |
| 2 | US017 | Rule for two concurrent first runs of one call (FRI 16) | write it into `S4 §4.3` (proposed: the later job waits for the call's end, then plans again). Superseded by interfaces.md §2.5 `RunningCalls`, §5.1: decided as proposed |
| 3 | US024 | Who reads a stored input for DDP ranks on several nodes | write into the stage driver design (proposed: the input-lease node deals and pushes). Superseded by interfaces.md §9.1: `streaming.rs` deals stored inputs of a DDP op to ranks by `_pos` range at planning |
| 4 | US045 | Depth of dependent waves inside a loop with mutual cursors | proposed: dependent parts in a loop wait for the previous cycle's commits only. Superseded by interfaces.md §5.4 "Cycles" (K-US7): a cycle of mutually waiting parts of one publish commits together in one wave; the wave count is per publish |
| 5 | US055 | `actor_open` polls every 50 ms for the home address | reply as soon as placement picks the node (RD rule 10) |
| 6 | US058 | Whether a pure replay needs a lease and a worker | owner decision (one-driver check lives on the node) |
| 7 | US067 | 64 calls in flight cap cheap calls at 64 / r per second | measure in step 8.7; raise the window if a step API needs it. Superseded by redesign-requests.md §3b P15, §6f: unanswered calls per handle = the `Pipe` window, ≥ 2 × rate × RTT, no fixed 64 |
| 8 | US070 | LEFT `_parent` join of two live sides: set-based (design §3.7, C3) or streaming (`S4 §3.3`) | one rule in design §3.7 and `S4 §3.3` |
| 9 | US071 | `docs/design.md` §3.3 still says `UNION ALL` interleaves in commit order; RD rule 4 says writer order | change design §3.3 and `test_union_all_of_live_inputs_takes_their_commit_order` with the rewrite |
| 10 | US084 | What drops a dependent part whose dependency belongs to a refused generation | proposed: the re-lease voids parts naming the lost generation's ranges and tells their readers to rewind. Superseded by interfaces.md §5.3 step 1: parts of a moved generation are dropped at take and their dependent parts voided with a rewind notice to their node |
| 11 | US057 | `RR §6d` N says 0.45 s for 6 steps that add to 4 r = 0.60 s at 150 ms; `RR §4` says 0.53 s | correct `redesign-requests.md` §6d N and §4. Done: §6d N now says 6 steps, 0.60 s |
| 12 | US014, US025 | Today a `resume=` retry flushes the call's table first (`call.rs:301–303`), a commit on the path per retry; this file resumes from the last yield in the node's buffer while the node lives | confirm with the owner that a retry on a live node need not wait for durability (results equal; work and wait differ) |
| 13 | US034 | C-STRM-012 says a `by=` `count` change recomputes from scratch; design §7 says it recomputes nothing | update C-STRM-012 to design §7 |
| 14 | US088 | What the two-live `_parent` join index does with entries of a lost generation | write the proposed rule into `S4 §3.3` |
| 15 | US090 | Who emits settled(W) after a re-lease | write the proposed rule (marker per stage and generation) into `S4 §3.3` |
| 16 | all M cases | nn, cc and kn RTT at the 150/170/20 topology | owner to confirm (this file assumes 150 ms) |

## Consistency pass 2026-11-25

Aligned with interfaces.md and redesign-requests.md (README "Which file wins"):

- US006, US015, open item 1: an `Append` and a `Delete` of one table in one cycle are two
  transactions in sequence, +2 cs steps (interfaces §5.3); US006 W 5/6 → 7, U150 1.05 s,
  M 0.55 s.
- US022: no `cancelling` status; the durable cancel flag shows `running` until `cancelled`
  (interfaces §4.7, §5.7).
- US045, open item 4: loop cycles of mutually waiting parts commit in one wave (interfaces §5.4).
- US046, US048: notice carries rows under 256 KB inline and the follow stage uses the idle
  flush; times from requests §6d P, §6g LJ044/LJ045.
- Open items 2, 3, 7, 10, 11: marked decided (interfaces §2.5 `RunningCalls`, §9.1 DDP dealing,
  requests P15, interfaces §5.3 step 1, requests §6d N).
- Commit-log mentions are all "Today's code" and stay.

