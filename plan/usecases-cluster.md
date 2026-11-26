# Use cases: cluster and operations

Area: test mode against a cluster, `fg server` / `fg node` start and boot, node loss and
rejoin, coordinator restart, network cuts, cancel, placement and workers, envs, code
bundles, auth, secrets, many projects and clients, 100 machines, the job queue, `fg wait`,
`job.logs`, `job.progress`, `fg ui`, `fg graph`, full disks, OOM, dying clients, version skew.

Each case follows `plan/README.md`. The request steps come from the target design:
`redesign-requests.md` §6c (caps), §6d (named steps A–R), §6e–§6f (throughput, `Pipe`) and
`redesign-step4.md` §4.5 (crash, partial, cancel) and §6 (boot). Nothing here was run.

## Notation and fixed numbers used below

- Topologies. **T1**: 150 ms on every link (½ = 0.075 s, 1 = 0.15 s). **T2**:
  node↔coordinator 150, node↔store 170, coordinator↔store 20 ms (`redesign-requests.md:18–19`).
  T2 does not name client↔coordinator, client↔node or node↔node; this file takes them as
  150 ms (assumption, the same as §6d's client legs).
- **G** = `FG_REJOIN_GRACE_MS`, default 10 s (`crates/coordinator/src/server.rs:321–329`).
- **DEAD** = 10 s: a TCP peer that stops answering counts as dropped after 10 s
  (`crates/protocol/src/transport/liveness.rs:14`, `DEAD_PEER`).
- **Dial** = TCP connect (1) + TLS handshake (1) + `Hello` with its reply (1) = 3 steps.
  unverified: that the TLS handshake is one round trip (TLS 1.3); settle by reading the
  rustls config in `crates/protocol/src/transport/net.rs`. With TLS 1.2 a dial is 4 steps.
- **Boot path C** (§6d C): submit ½, lease ½, input GET 1, publish ½, wave 1 (data ∥ txn) 1,
  wave 2 (manifests ∥ tag) 1, job_done ½ = 5 RTT. T1: 0.75 s. T2: 0.075 + 0.075 + 0.17 +
  0.075 + 0.02 + 0.02 + 0.075 = 0.51 s. Requests: 5 messages, 13–15 store (§6c).
- **Cancel path Q** (§6d Q): cancel ½, Cancel push ½, final publishes ½, wave 1 (1), wave 2
  ∥ tags (1), reply ½ = 4 RTT. T1: 0.60 s. T2: 0.075 × 4 + 0.02 × 2 = 0.34 s. (The §4 table
  of `redesign-requests.md:161` shows 0.45 s: it leaves out the client's two legs.)
- **Node-loss path R** (§6d R): G, re-lease ½, fragment reads 1 (2 if over 64 KB). T1:
  G + 0.225 s. T2: G + 0.075 + 0.17 = G + 0.245 s.
- Invariant numbers are those of `~/fieldgraph-handoff/fast-rewrite-invariants.md` (the
  list `redesign-step4.md` cites as "invariant 39", "47"). `invariants.md` holds the owner's
  requirements 1–20, cited as "req. N"; `AGENTS.md` requirements 21–32 and coding rules as
  "AGENTS req. N" / "AGENTS rule N".
- "Today" lines are on `main` at 6dc8ef1e unless said otherwise.

---

## A. Test mode and the cluster

### UC001. The same script gives the same tables in test mode and on a cluster
- User does: `p = fg.project("t", store=dir)`; `t = p.table("nums", rows)`; `t["d"] =
  fg.op(double)(t.x)`; `p.run(t.d).wait()`; `p.sql("SELECT _id, _pos, x, d FROM nums ORDER BY
  _id")`. Then the same with `fg.project("t", cluster="fg://host:7333")`.
- Expected: both jobs `succeeded`; equal Arrow tables, `_pos` included; a second run is all
  hits in both (`fg.calls.rows_cached` = rows).
- Data moves: test mode: in process (direct call), local store files. Cluster: client →
  coordinator (submit), node → store (input read), node ↔ worker over shm, node →
  coordinator (publish), coordinator → store (commit).
- Requests, step by step: test mode: no network; the runtime calls the same group commit
  the coordinator runs (`redesign-step4.md` §4.2, "Test mode has no coordinator",
  `commit.rs:325–378`). Cluster: path C, 7 named steps.
- Counts: test mode: 0 network requests, 0 s. Cluster: 5 messages + 13–15 store
  requests; 7 steps; T1 0.75 s, T2 0.51 s, plus op time.
- Invariants / owner rules: 27 (placement never changes a result); design §3.9 (test mode,
  same semantics); AGENTS rule 6.
- Today's code: test mode calls `apps/py/src/workers.rs` directly; every `p`-fixture test
  runs in both modes (`tests/conftest.py:22`, `FG_TEST_MODES`). Nothing wrong found.
- Target module: group commit (shared by coordinator and test mode); stage driver.
- Covered by test: `tests/test_workers.py::test_cluster_runs_like_test_mode`; every
  `p`-fixture test (tm, lc); `tests/test_partitions.py::test_sim_four_machines_give_the_tables_test_mode_gives`.

### UC002. Another process reads a running test-mode job's progress and records
- User does: process A runs `p.run(...)` in test mode on `store=dir`; process B opens
  `fg.project("t", store=dir)` and calls `p.job(id).progress()` and `p.sql("SELECT * FROM
  fg.calls WHERE job = ?")`.
- Expected: B sees the same per-op counters as A; after A's `wait()` returns, B sees every
  `fg.calls`, `fg.errors`, `fg.logs` row (invariant 39).
- Data moves: A writes the catalog and Lance files on the local disk; B reads them.
- Requests, step by step: none on a network. A's group commit runs every
  `FG_COMMIT_INTERVAL_MS` (200 ms in test mode, `docs/features/workers.md:99`) and writes
  counters at each commit (`docs/features/ui.md:286–288`).
- Counts: 0 requests; B sees counters at most 200 ms old.
- Invariants / owner rules: 39.
- Today's code: counters written at each commit (`docs/features/ui.md:286`). Nothing wrong found.
- Target module: group commit, catalog.
- Covered by test: `tests/test_jobs.py::test_progress_of_a_job_reads_the_same_from_another_process`.

### UC003. `fg server` starts for the first time
- User does: `FG_STATE_DIR=~/.fieldgraph/server fg server --store s3://bucket/fg`.
- Expected: it creates the cluster CA (`tls/ca.pem`), finds no `jobs.json`, listens on
  `FG_LISTEN` (`0.0.0.0:7333`); with no token made yet it serves loopback clients without
  credentials and answers any other client `PermissionDenied` (`docs/features/auth.md:10–12`).
- Data moves: none until a client or node dials.
- Requests, step by step: none at start. A first client: 1. TCP (1), 2. TLS (1), 3. `Hello`
  and reply (1), client ↔ coordinator.
- Counts: 0 store requests at start (the store is opened per project, later); the first
  dial is 3 steps: T1 and T2 0.45 s.
- Invariants / owner rules: req. 18 (fast boot); memory note `cluster-frozen-build` (run the
  server from a frozen kit).
- Today's code: `crates/coordinator/src/server.rs:403–430` (`Authority::load_or_create`,
  `jobs.json`, version file). Nothing wrong found.
- Target module: coordinator (jobs, nodes, auth).
- Covered by test: none for the refusal of a remote client without tokens: new test needed:
  `test_a_cluster_without_tokens_refuses_a_client_from_another_machine` (sim, 2 machines).

### UC004. `fg node` joins the cluster
- User does: `FG_TOKEN=<node token> FG_HOST_LABELS=gpu,eu fg node --connect
  fg://coord:7333 --memory 64GB`. The systemd unit runs `fg node --check` first.
- Expected: a machine missing a C compiler, `Python.h`, the 65536 open-file limit or nvrtc
  prints one `missing:` line each and exits 1, and does not join. Otherwise `fg.nodes`
  shows a row with host, labels, CPU, GPU, memory, budget, `alive = true`, version.
- Data moves: node → coordinator: `Hello` with token, resources, GPU list; coordinator →
  node: certificate, node id; node writes `identity.json`.
- Requests, step by step: 1. dial node → coordinator (3 steps); 2. coordinator pushes the
  page lookups of each project's newest cache-index segments (½, beside the path,
  `redesign-step4.md` §6); 3. any queued job is leased (½, UC071).
- Counts: 1 `Hello` + 1 reply; 3 steps; T1 and T2 0.45 s to `alive`.
- Invariants / owner rules: `redesign.md` §5 H (missing deps, systemd restart).
- Today's code: registration `crates/coordinator/src/server/nodes.rs:20–80`; `--check`
  `apps/fg/src/lib.rs`, units in `deploy/systemd/`. Nothing wrong found.
- Target module: coordinator (nodes); node host.
- Covered by test: `tests/test_workers.py::test_fg_node_check_lists_what_the_machine_lacks`;
  `tests/test_auth.py::test_a_node_token_serves_one_project_with_its_labels`.

### UC005. A restarted node keeps its id and holds no job
- User does: `systemctl --user restart fg-node` on a node that ran a job.
- Expected: the node joins under the id in `FG_NODE_DIR/identity.json`; the leases it held
  went back to the queue when it left (after G, UC007/UC008); the job ends `succeeded`
  with every row once.
- Data moves: as UC004; the re-leased fragments are read from the store by whichever node
  takes them.
- Requests, step by step: 1. node dial (3); 2. path R for the leases it held (G, ½, 1).
- Counts: 3 steps to rejoin; the job's extra path is R: T1 G + 0.225 s, T2 G + 0.245 s.
- Invariants / owner rules: 34 (exactly once under re-lease).
- Today's code: id reuse `nodes.rs:38–52` (`previous` id when it names the host and no
  connected node holds it). Leases go back at once on disconnect, without G (`server.rs:716`
  → `nodes.rs:227–247`): see UC007.
- Target module: coordinator (nodes, leases).
- Covered by test: `tests/test_partitions.py::test_a_restarted_node_keeps_its_id_and_its_job_computes_every_row`.

### UC006. Boot: `p.run` to the first row on a warm node, warm and cold worker
- User does: `p.run(t.d)` after appending 1 row; the node ran a job of the project 1
  minute ago (warm worker), then the same after `FG_WORKER_IDLE_MS` passed (cold worker).
- Expected: first row computed after 1.75–3.75 RTT + op (`redesign-step4.md` §7.1); a cold
  worker's start overlaps the input read and shows in `fg.workers.reason`; `fg.workers`
  shows the same pid for the warm case and one new `started` for the cold one.
- Data moves: client → coordinator (submit with hashes from the client's disk cache,
  call-site pickle inline); coordinator → node (lease with the leased fragments' manifest);
  node → store (fragment GET); node → worker (shm).
- Requests, step by step: 1. submit, client → coordinator (½); 2. plan in memory, one
  catalog transaction (0); 3. lease push, coordinator → node (½); 4. fragment GET ∥ cache
  tail GET ∥ warm worker or cold start, node → store (1; 2 if the fragment is over 64 KB);
  5. index page GET if not on disk (0–1); 6. first batch over shm (0 network).
- Counts: 2 messages + 1–3 GET; 2–3 sequential RTT-equivalents (1.75–3.75 r with the
  sim's half-RTT client leg); T1 0.30–0.60 s + op; T2 0.075 + 0.075 + 0.17 (+0.17) =
  0.32–0.49 s + op. A cold start adds Python start and imports only where they exceed step 4
  (unverified: their time; `redesign-requests.md` O1 measured 1.1 s between lease and first
  batch with no request).
- Invariants / owner rules: req. 18 ("fast boot up"); memory `performance-target-80pct`
  (boot almost instant).
- Today's code: about 39 sequential round trips to the first row (`redesign-baseline.md:33`);
  `python -c` per env check (`crates/node/src/env.rs:68–70`); O1 open.
- Target module: client disk cache, coordinator planning from memory, node lease handling.
- Covered by test: `tests/test_workers.py::test_the_next_job_reuses_the_processes_and_idle_ones_close`
  (same pid); timing: `benches/redesign_baseline.py` case 1 (step 8.7). New test needed for
  the overlap: `test_a_cold_worker_start_shows_its_reason_and_overlaps_the_input_read`.

---

## B. Node loss, rejoin and grace

### UC007. A node's link to the coordinator drops for 3 s, shorter than G
- User does: nothing; a job runs on m1, m2, m3; m2's connection to the coordinator drops
  and comes back after 3 s (switch restart).
- Expected: m2 keeps its fragment leases under the same generation; its unacknowledged
  publishes are resent and committed once; no fragment is computed twice; the job ends
  `succeeded`; `fg.nodes` shows m2 `alive` again.
- Data moves: m2 keeps computing and spilling its publishes within the disk budget; after
  the redial it resends them to the coordinator.
- Requests, step by step: 1. m2 redials with backoff ≤ 2 s (`node/coordinator.rs:130–131`);
  2. dial (3 steps); 3. rejoin `Hello` reports (job, generation, fragment set); 4. resend of
  unacked publishes, m2 → coordinator (½); 5. commit waves (2).
- Counts: messages 1 `Hello` + resent publishes (≤ those sent during the cut + 1);
  path after the link returns: ≤ 2 s backoff + 3 + ½ + 2 = 5.5 RTT: T1 0.825 s, T2 0.45 +
  0.075 + 0.04 = 0.565 s. Store requests: none extra (resends of committed seqs are acked,
  not committed).
- Invariants / owner rules: 34; req. 8 (resilient).
- Today's code: **wrong**: the coordinator calls `node_left` as soon as the connection ends
  (`crates/coordinator/src/server.rs:715–717`), which requeues the node's partition leases
  at once (`server/nodes.rs:233–247`) and clears its home jobs (`:263–269`). On rejoin, a
  job leased elsewhere gets a `Cancel` (`nodes.rs:76–79`). A 3 s blip reruns m2's work.
  G applies only after a coordinator restart (`server.rs:428`, `nodes.rs:311`).
- Target module: coordinator (nodes, leases): node loss starts G, as `redesign-step4.md`
  §4.5 states.
- Covered by test: none: new test needed:
  `test_sim_a_short_link_drop_keeps_the_nodes_leases` (sim, `Machine.cut` then `heal`
  within G; assert `fg.calls.rows_cached` and no second `started` in `fg.calls` for m2's fragments).

### UC008. A node is killed (kill -9) while it computes per-row cells of its fragments
- User does: `p.run(t.d)` over 2,000 rows on 4 nodes; `kill -9` the node runtime on m4.
- Expected: after G, m4's fragments are leased again under new generations; m4's
  uncommitted cells are computed again, committed cells are not (`fg.calls.rows_cached`);
  the job ends `succeeded`; every `_id` once; the table equals test mode's.
- Data moves: the new holder reads m4's fragments from the store (or a peer's disk
  cache); its cells go into its own fragment files.
- Requests, step by step: 0. the kernel closes m4's sockets: the coordinator sees the drop
  at once; 1. G; 2. re-lease, coordinator → m1 (½); 3. fragment GETs, m1 → store (1, 2
  if over 64 KB); then G-path steps of §6d (publish ½, waves 2, job_done ½).
- Counts: re-leases ≤ n − 1 = 3 messages; reads per fragment 1 + ⌈f / 8 MiB⌉ when over
  64 KB; m4's late publishes (if any) refused, 0 commits. Added path: T1 G + 0.225 s
  (10.225 s at the default), T2 G + 0.245 s (+0.17 s if over 64 KB).
- Invariants / owner rules: 2, 10, 34, 46 (a slow op's crash repeats only rows in flight).
- Today's code: re-lease at once, no G (`nodes.rs:233–247`); generation check
  `server/leases.rs:790`. Right result, but see UC007.
- Target module: coordinator (leases, fencing); stage driver restart from committed state.
- Covered by test: `tests/test_workers.py::test_killed_node_is_replaced_without_duplicates`,
  `::test_rows_committed_before_a_node_dies_are_not_computed_again`;
  `tests/test_partitions.py::test_sim_a_lost_machine_leases_move_and_rows_commit_once[kill]`.

### UC009. A node loses power (no FIN, no RST)
- User does: as UC008, but m4 drops off the network first.
- Expected: as UC008.
- Data moves: as UC008.
- Requests, step by step: 0. nothing tells the coordinator; keepalive or
  `TCP_USER_TIMEOUT` declares m4 dead after DEAD; 1. G; 2–3 as UC008.
- Counts: added path T1 DEAD + G + 0.225 = 20.225 s at the defaults; T2 20.245 s.
- Invariants / owner rules: 34; req. 8.
- Today's code: `liveness.rs:14` (`DEAD_PEER` 10 s). Nothing wrong found beyond UC007.
- Target module: protocol (liveness); coordinator (leases).
- Covered by test: `tests/test_partitions.py::test_sim_a_lost_machine_leases_move_and_rows_commit_once[power_cut]`.

### UC010. The node running a 1→N call (a scraper) is killed mid-call
- User does: `videos = p.table("videos", scrape(channels.url))`; `videos["r"] =
  rate(videos.title)`; `p.run(videos)`; kill the node running `scrape` after it yielded some
  children of a parent.
- Expected: the parent's call runs again on another node; it may yield another child set
  (the site changed). The inbox of each reader compares the new child `_id` set of that
  parent with the set it already passed on; on a mismatch only the readers that consumed
  the old set restart. The committed table holds exactly the new children of that parent,
  in one version (invariant 13); `_pos` unchanged for kept children.
- Data moves: the re-run call's children stream over the edge (node → node push) to
  `rate`'s node; that node publishes its cells itself (interfaces.md §4.2 "Who writes").
- Requests, step by step: path R (G, ½, 1), then the call's input row read (included in R
  step 3), user code, push of the children (½ per hop), then publish ½, waves 2, job_done ½.
- Counts: added path T1 G + 0.225 s + call time; T2 G + 0.245 s + call time; + 1 CS on the
  cycle that replaces the old children when their fragment is not in the coordinator's block
  cache (`DeleteRows::Pos` with the first new children, interfaces.md §4.2 "1→N children").
  Messages: 1 re-lease + push batches.
- Invariants / owner rules: 13, 10, 14 (a rewind removes dropped yields before anyone
  reads them).
- Today's code: **wrong** for a split job: when the home node of a split job is lost, the
  job fails `NodeLost` (`crates/coordinator/src/server/nodes.rs:248–287`). A 1→N stage runs
  on the home node (`docs/features/partitions.md`), so this kill fails the job.
- Target module: stage driver (re-produced child sets, `redesign-step4.md` §4.5); coordinator
  (no `NodeLost` failure).
- Covered by test: none: new test needed:
  `test_sim_a_1_to_n_call_killed_mid_call_leaves_exactly_its_new_children`.

### UC011. The node running a source (a poller) is killed
- User does: `files = p.table("files", poll(dir))` with `resume=`; `p.run(files,
  follow=True)`; kill the node.
- Expected: after G the source call resumes on another node from its last committed yield
  of the `resume=` type; no file is yielded twice in the committed table; no gap.
- Data moves: the resumed call reads its `resume=` value from the catalog record and the
  committed yields table (store GET of one fragment).
- Requests, step by step: path R: G, re-lease ½, the committed last yield GET (1); then
  yields stream as before.
- Counts: added path T1 G + 0.225 s, T2 G + 0.245 s.
- Invariants / owner rules: 14, 18, 43.
- Today's code: resume from committed cursors `stream.rs:746–755` (per `redesign-step4.md`
  §4.5). Nothing wrong found.
- Target module: stage driver (streaming calls); ordered parts.
- Covered by test: `tests/test_workers.py::test_a_poller_yields_new_files_and_resumes_after_a_node_kill`;
  `tests/test_partitions.py::test_a_lease_node_lost_while_tailing_a_source_leaves_no_gaps`.

### UC012. The node running a `resume=` trainer (N→M) is killed after some yields
- User does: S3: `voice = p.table("voice_train", train(emo))` with `resume=` on the
  checkpoint type; `p.run(voice)`; kill the trainer's node after 3 checkpoints.
- Expected: the trainer resumes from the last committed checkpoint; `SELECT * FROM emo FOR
  VERSION AS OF '<call>'` returns exactly the rows that call read; metrics after the resume
  point are re-yielded once (the dropped yields are deleted before any reader sees them).
- Data moves: checkpoint files were PUT by the trainer's node beside the path; the
  restarted call reads its last `resume=` value (blob from a peer or the store) and its
  inputs from the committed fragments that the checkpoint's cursor covers.
- Requests, step by step: path R (G, ½, 1); 4. checkpoint blob fetch from store
  (1 + ⌈S / 8 MiB⌉ ranged parts in parallel = 1 step + bytes / bandwidth); 5. input stream
  resumes. Ordered parts: each yield's part commits after the input rows its cursor covers
  (dependent wave, `redesign-step4.md` §4.3).
- Counts: added path T1 G + 0.375 s + checkpoint bytes / bandwidth; T2 G + 0.075 + 0.17 +
  0.17 = G + 0.415 s + bytes / bandwidth.
- Invariants / owner rules: 4, 5, 14, 17, 20.
- Today's code: `last_resume` `call.rs:292–328`, rewind `call.rs:332–394` (per
  `redesign-step4.md` §4.3, §4.5). The existing test
  `test_continuous_dedup_resumes_from_its_last_yield_after_a_node_kill` fails with
  `VersionGone` on main (`~/fieldgraph-handoff/correctness-backlog.md:97`): an open bug.
- Target module: ordered parts tracker (coordinator); stage driver (`resume=`).
- Covered by test: new test needed (step 8.3 use case):
  `test_sim_a_resume_trainer_on_a_killed_node_resumes_from_its_last_committed_yield`; fix and
  keep `tests/test_workers.py::test_continuous_dedup_resumes_from_its_last_yield_after_a_node_kill`.

### UC013. An upstream node is killed; a trainer without `resume=` on another node keeps running
- User does: S3 with the trainer on m2 (GPU) and `f0_features` on m1; kill m1.
- Expected: the trainer on m2 is not restarted; m1's fragments are leased to m3; m3
  re-produces m1's uncommitted rows with the same `_id` and `_pos`; m2's inbox drops
  positions at or before the last one it passed on; the trainer reads each row once; the
  job ends `succeeded` (`redesign-step4.md` §8 step 1 use case).
- Data moves: m3 reads m1's fragments from the store; push stream m3 → m2 (node → node).
- Requests, step by step: path R (G, ½, 1); 4. m3 opens a push stream to m2 (dial 3 steps,
  unless already connected); 5. pushes (½ per batch, credit window, no reply per batch).
- Counts: added path T1 G + 0.225 s + 0.45 s for a new dial = G + 0.675 s; T2 G + 0.245 +
  0.45 = G + 0.695 s (node↔node taken as 150 ms).
- Invariants / owner rules: 10, 12, 42.
- Today's code: dedupe of resent positions `split.rs:134–138` (`sent`, per
  `redesign-step4.md` §4.5); push is stop-and-wait (`split.rs:342–347`, same source).
- Target module: edges (push stream with credit, `Pipe` §6f); coordinator (leases).
- Covered by test: none: new test needed:
  `test_sim_an_upstream_node_killed_leaves_a_trainer_on_another_node_running`.

### UC014. A machine of a DDP group dies
- User does: `p.worker("trainer", ops=[train], gpu=1, count=4)` over 2 machines; kill one.
- Expected: every rank's process is killed, the group starts again on the processes still
  placed (re-placed after G), rank 0 from its last `resume=` yield; job `succeeded`.
- Data moves: ranks talk over gloo/NCCL among themselves (not Fieldgraph traffic); rank 0's
  yields go through its node.
- Requests, step by step: path R; then `Cancel` of the other ranks' calls (½, in parallel
  with the re-lease); restart all ranks (worker start, outside the network count).
- Counts: added path T1 G + 0.225 s + group start; T2 G + 0.245 s + group start.
- Invariants / owner rules: 14; design §3.5.
- Today's code: `docs/features/workers.md:427–429` (a dead rank ends the group's attempt).
  Nothing wrong found.
- Target module: stage driver (DDP groups).
- Covered by test: `tests/test_partitions.py::test_sim_a_ddp_group_restarts_whole_when_a_machine_dies`;
  `tests/test_workers.py::test_ddp_group_runs_gloo_and_restarts_whole_when_a_rank_dies`.

### UC015. A machine holding `by=` buckets dies
- User does: `dedup = fg.op(dedup_fn, by="speaker")`, worker `count=6` on 3 machines; kill one.
- Expected: its buckets move to processes on other machines with their state from their
  last yield; no key's rows are lost or doubled.
- Data moves: rows of the moved buckets are routed (by hash) to the new processes over
  node → node pushes.
- Requests, step by step: path R; then the moved buckets' last yields are read (1).
- Counts: T1 G + 0.375 s; T2 G + 0.415 s.
- Invariants / owner rules: 27 (changing `count` is placement).
- Today's code: design §7 `by=` routing (`docs/design.md`, "`by=` routing"). Nothing wrong found.
- Target module: stage driver (`by=`), coordinator (placement).
- Covered by test: `tests/test_partitions.py::test_sim_by_buckets_run_on_every_machine_and_move_when_one_dies`;
  `tests/test_workers.py::test_by_buckets_move_with_their_state_when_a_process_dies`.

### UC016. The node running an N→1 call (or a set-based view) is killed
- User does: `stats = p.value(summary(common))` (an N→1 call over a table computed in the
  job) plus a stored GROUP BY view; kill the node running them.
- Expected: after G the call and the view restart on another node; they read the input's
  committed fragments plus the rest re-produced; the value is the same as without the kill
  for a deterministic op (its key is its input identity); the job ends `succeeded`.
- Data moves: committed input fragments from the store; uncommitted rows re-produced by
  their (re-leased) producers and pushed to the new node.
- Requests, step by step: path R; reads of the committed input fragments, ranged GETs in
  parallel (1–2); the producers' re-pushes (½ per hop).
- Counts: added path T1 G + 0.225–0.375 s + compute; T2 G + 0.245–0.415 s + compute.
- Invariants / owner rules: 6, 22, 23.
- Today's code: **wrong**: these stages run on the home node of a split job, and losing it
  fails the job `NodeLost` (`server/nodes.rs:248–287`).
- Target module: stage driver (set-based steps over the ended live log, `redesign-step4.md`
  §3.3); coordinator (no `NodeLost`).
- Covered by test: none: new test needed:
  `test_sim_the_node_running_an_n_to_1_call_dies_and_the_job_succeeds`.

### UC017. The node of an actor is killed between calls
- User does: `env = p.actor("env", Env)`; `env.step(a).result()` ×10; kill the node; one
  more call.
- Expected: the actor restarts on another node from its last `resume=` value and replays the
  logged calls after it; the next call's reply is what it would have been; a `resume=` reply
  that was answered survives (it was committed before its Future resolved, invariant 21).
- Data moves: client ↔ node over the data connection; the call log is published beside.
- Requests, step by step: the call fails on the dead connection; the client asks the
  coordinator for the actor's new node (1, client ↔ coordinator); dial the node (3); call
  (½) and reply (½). The restart: path R.
- Counts: client sees G + 0.225 + 0.15 + 0.45 + 0.15 = G + 0.975 s plus replay at T1.
- Invariants / owner rules: 21; design §3.11.
- Today's code: `tests/test_actors.py:672`. Nothing wrong found.
- Target module: stage driver (actors).
- Covered by test: `tests/test_actors.py::test_a_killed_node_restarts_the_actor`; step 8.3:
  new test `test_an_actor_resume_reply_survives_a_node_kill`.

### UC018. A `follow=True` job's node restarts
- User does: `p.run(view, follow=True)`; restart the node runtime; append rows.
- Expected: the job keeps running on the cluster; the appended rows are computed once.
- Data moves: edits commit through the coordinator, which pushes "T is at W" to the job's
  nodes (`redesign-step4.md` §3.3).
- Requests, step by step: path R; then per edit path P (§6d P: edit 4 steps + notice ½).
- Counts: per edit 5 steps, 3.5 RTT: T1 0.525 s, T2 0.075 + 0.02 + 0.02 + 0.075 + 0.075 = 0.265 s
  (edit request and reply on client ↔ coordinator; commit on coordinator ↔ store).
- Invariants / owner rules: 18 (follow readers never skip rows or hang).
- Today's code: 200 ms follow poll `table.rs:1131–1162` (per `redesign-step4.md` §2).
- Target module: coordinator (edit push), stage driver (settle markers).
- Covered by test: `tests/test_workers.py::test_continuous_job_survives_a_node_restart`.

### UC019. A node dies right after its last publish, before the ack
- User does: a one-node job; the node is killed after it sent its final publish.
- Expected: the coordinator commits the publish (the last publish is the lease's "done",
  `redesign-step4.md` §4.4), ends the job `succeeded` without waiting G and without a
  re-lease; a later rerun computes nothing.
- Data moves: the publish's parts were already PUT or inline.
- Requests, step by step: 1. publish (½, already sent); 2. wave 1 (1); 3. wave 2 ∥ tags
  (1); 4. job_done (½). No re-lease.
- Counts: as path C after its step 4: 2.5 RTT, T1 0.375 s, T2 0.115 s after the publish arrives.
- Invariants / owner rules: 34, 39.
- Today's code: the node's `finished` message ends the job; a lost connection before it
  requeues the job (`nodes.rs:263–269`). unverified: whether a node killed after its last
  commit log but before `finished` reruns the job today.
- Target module: coordinator (publish, job end).
- Covered by test: none: new test needed:
  `test_a_node_killed_right_after_its_last_publish_ends_the_job_without_a_re_lease`.

### UC020. A stopped (SIGSTOP) node comes back late
- User does: `kill -STOP` the node runtime of m4 during a job; `kill -CONT` 60 s later.
- Expected: m4's leases are given to other nodes; m4's late publishes carry an old
  generation and are refused whole; its workers are stopped by the `Cancel` the coordinator
  sends when m4 reports the job; the job ends `succeeded`.
- Data moves: none from m4 is committed.
- Requests, step by step: detection: a stopped process's kernel still answers TCP, so
  liveness does not fire (`docs/features/workers.md:382–383`). Target rule (decision of this
  file): a node that sends no progress message for G while it holds a lease counts as lost
  (progress is once per second, §6c). Then path R. On `CONT`: publishes refused (0
  commits), `Cancel` (½).
- Counts: added path T1 G + 1 s (last progress) + 0.225 s; T2 G + 1.245 s.
- Invariants / owner rules: 34; 35 (a job ends loudly; nothing hangs).
- Today's code: hand-off after `FG_HANDOFF_MS` for partition leases
  (`tests/test_partitions.py:1507–1524`); an unsplit job's home node held by SIGSTOP is not
  detected (unverified: read the lease clock in `server/leases.rs`).
- Target module: coordinator (lease liveness from progress).
- Covered by test: `tests/test_partitions.py::test_a_paused_node_is_fenced_and_its_late_commits_refused`;
  `::test_sim_a_cut_off_or_stopped_machine_is_fenced[sigstop]`.

---

## C. Coordinator restart

### UC021. The coordinator restarts while a one-node job runs
- User does: `systemctl --user restart fg-server` while `p.run(t.d)` computes on m1.
- Expected: m1 keeps computing; its calls to the coordinator wait; it redials and rejoins
  under its id; the restarted coordinator adopts the job (same generation); publishes sent
  during the outage are resent and committed once; the job ends `succeeded`; `job.wait()`
  in the client returns normally (its `wait` is resent after the redial, UC027).
- Data moves: m1 buffers publishes (files already PUT, inline parts in memory or spilled)
  within the disk budget.
- Requests, step by step: after the coordinator process is up: 1. load `jobs.json`
  (local); 2. read each table's head and its recent transaction properties (last (node,
  table, seq) and committed `_pos` ranges), coordinator → store, all tables in parallel
  (1, then 1); 3. m1 redials after ≤ 2 s backoff (dial, 3); 4. rejoin `Hello` with (job,
  generation); 5. resend of unacked publishes (½); 6. waves (2).
- Counts: per table 1 manifest GET + ≤ 1 transaction GET; per node 1 `Hello`; resends ≤
  publishes since the last ack. Path from coordinator start to the first resumed commit:
  2 + 3 + ½ + 2 = 7.5 RTT plus ≤ 2 s backoff: T1 1.125 s, T2 0.04 + 0.45 + 0.075 + 0.04 =
  0.605 s. Lease clocks pause meanwhile.
- Invariants / owner rules: 34, 36; req. 8.
- Today's code: `jobs.json` reload `server.rs:403–414`; adoption `nodes.rs:52–73`; backoff
  `node/coordinator.rs:130–131`. Heads are not read from transaction properties today
  (commit logs instead, `docs/features/partitions.md`).
- Target module: coordinator (restart: heads and seqs from transaction properties,
  `redesign-step4.md` §4.5).
- Covered by test: `tests/test_workers.py::test_continuous_job_survives_a_coordinator_restart`;
  `tests/test_partitions.py::test_sim_a_follow_job_survives_a_coordinator_restart`,
  `::test_lease_clocks_pause_while_the_coordinator_is_stopped`.

### UC022. The coordinator restarts while a job runs on three nodes
- User does: as UC021, the job's fragments leased to m1, m2, m3.
- Expected: each node reports (job, generation, fragment set) in its rejoin `Hello`; the
  coordinator adopts all three leases; nothing is leased again; the job ends `succeeded`.
- Data moves: as UC021, per node.
- Requests, step by step: as UC021; the three redials run in parallel (one step).
- Counts: as UC021: 3 `Hello`s in parallel; T1 1.125 s, T2 0.605 s + ≤ 2 s backoff.
- Invariants / owner rules: 34, 51 (a node gets back the fragments it ran).
- Today's code: **wrong (slow)**: the restarted coordinator does not know partition leases,
  so it leases the job again and it runs whole on one node (`docs/features/workers.md:417–420`).
- Target module: coordinator (fragment-set leases in the rejoin report).
- Covered by test: `tests/test_partitions.py::test_a_partitioned_job_is_leased_again_after_a_coordinator_restart`
  asserts today's behaviour and must be rewritten; new test needed:
  `test_sim_a_job_on_three_nodes_keeps_its_leases_across_a_coordinator_restart`.

### UC023. The coordinator dies after a commit, before it acks the publish
- User does: nothing; the coordinator crashes between the manifest PUT of a publish's
  commit and the ack.
- Expected: after the restart the node resends the publish; the coordinator finds its (job,
  generation, node, table, seq) in the version's transaction properties and acks it without
  committing it again; no row twice.
- Data moves: none new.
- Requests, step by step: UC021 steps 1–5; the resend is acked from the recovered seq (0
  store requests for it).
- Counts: as UC021; 0 extra commits.
- Invariants / owner rules: 33, 34.
- Today's code: the commit log seals and the rebuild path (`docs/features/partitions.md`,
  "Rebuilding the catalog"); bug 24 (a resend built twice) in
  `~/fieldgraph-handoff/correctness-backlog.md:344`.
- Target module: group commit (publish identity in transaction properties).
- Covered by test: none: new test needed:
  `test_a_publish_committed_before_a_coordinator_crash_is_acked_not_committed_again`
  (needs a test hook to stop the coordinator between the manifest PUT and the ack;
  unverified that such a hook exists).

### UC024. No node claims a job within G after a coordinator restart
- User does: the coordinator restarts; m1 (which ran job J) stays down for 30 s.
- Expected: after G, J is leased again under a new generation to m2; when m1 rejoins and
  reports J at the old generation, it gets a `Cancel` and stops at once; its report of the
  end changes nothing.
- Data moves: m2 reads J's uncovered fragments.
- Requests, step by step: G; lease to m2 (½); reads (1); on m1's rejoin: `Cancel` (½).
- Counts: T1 G + 0.225 s; T2 G + 0.245 s to the restart of work.
- Invariants / owner rules: 34, 35.
- Today's code: `server.rs:476–480` (lease waiting jobs after G); `nodes.rs:76–79` (cancel
  ended or re-leased jobs on rejoin).
- Target module: coordinator.
- Covered by test: `tests/test_workers.py::test_a_node_rejoining_with_a_job_that_ended_meanwhile_stops_it`;
  the "leased again elsewhere" branch is untested (`correctness-backlog.md:306`): new test
  needed: `test_a_node_rejoining_with_a_job_leased_again_elsewhere_stops_it`.

### UC025. `jobs.json` is lost and a job the catalog shows running is cancelled
- User does: the state dir is wiped; `fg.jobs` still shows J `running`; `job.cancel()`.
- Expected: J ends `cancelled`; `fg wait J` exits 1.
- Data moves: none.
- Requests, step by step: cancel (½); catalog commit (local); reply (½).
- Counts: 1 RTT client ↔ coordinator: T1 and T2 0.15 s.
- Invariants / owner rules: 38 (cancel is durable), 35.
- Today's code: `crates/coordinator/src/server/calls.rs:531–541` (a job the coordinator does
  not hold is finished `cancelled`).
- Target module: coordinator.
- Covered by test: `tests/test_workers.py::test_cancel_ends_a_job_the_coordinator_state_lost`.

### UC026. Rows that failed before a coordinator restart keep the job `partial`
- User does: an op fails on some rows; the coordinator restarts mid-job.
- Expected: the job ends `partial`; `fg.errors` holds one row per failed row.
- Data moves: `fg.errors` rows committed in the same wave as their data (§4.4).
- Requests, step by step: as UC021; status from `rows_outcome` after the last wave.
- Counts: as UC021.
- Invariants / owner rules: 38.
- Today's code: `host.rs:1543–1565` (`rows_outcome`, per `redesign-step4.md` §4.5).
- Target module: coordinator (status from committed `fg.errors`).
- Covered by test: `tests/test_workers.py::test_rows_failed_before_a_coordinator_restart_make_the_job_partial`.

---

## D. Network cut between each pair of machines

### UC027. Client ↔ coordinator cut while the client waits
- User does: `job = p.run(t.d)`; `job.wait()`; the client's network drops for 20 s.
- Expected: the job keeps running (on a cluster a job belongs to the cluster,
  `redesign.md` rule 12); the client redials at its next call for up to 60 s and resends
  the `wait`; `wait()` returns the job's end status. A cut longer than 60 s raises the
  dropped-connection error in the client; the job still ends on the cluster.
- Data moves: none; the client holds no data.
- Requests, step by step: after the link returns: dial (3); `wait` resent (½); reply at
  the job end (½).
- Counts: 3 + 1 RTT client ↔ coordinator after the cut: T1 and T2 0.6 s (if the job ended
  meanwhile).
- Invariants / owner rules: AGENTS req. 21 (client holds no data); rule 12.
- Today's code: `apps/py/src/client.rs:60` (`REDIAL` 60 s); resend of `wait`, `progress`,
  `cancel`, `pin` (`docs/features/workers.md:424–426`).
- Target module: client (one `Pipe` to the coordinator).
- Covered by test: none: new test needed: `test_sim_a_client_cut_off_for_20_s_gets_its_jobs_end`.

### UC028. Coordinator ↔ node cut longer than G; the node keeps computing
- User does: nothing; m4 is cut from the coordinator but still reaches the store and peers.
- Expected: after G, m4's leases move (path R); m4's later publishes carry the old
  generation and are refused whole; once it is back, it gets `Cancel` for the moved job and
  stops its workers for it; the job ends `succeeded`; no row twice.
- Data moves: files m4 PUT stay unreferenced in the store until gc.
- Requests, step by step: DEAD (if no FIN) + G; re-lease (½); reads (1). On heal: dial (3),
  rejoin report, `Cancel` (½), m4's refused publishes (½ each, 0 commits).
- Counts: added path T1 DEAD + G + 0.225 s; T2 DEAD + G + 0.245 s.
- Invariants / owner rules: 34, 40 (gc never removes what a running job uses; unreferenced
  files go).
- Today's code: fencing by generation (`server/leases.rs:790`).
- Target module: coordinator (fencing per publish).
- Covered by test: `tests/test_partitions.py::test_sim_a_cut_off_or_stopped_machine_is_fenced[partition]`.

### UC029. Node ↔ node cut while both still reach the coordinator
- User does: case F (one row through op1 on m1 → op2 on m2 → op3 on m3); the m1 ↔ m2
  link is cut for 5 s, then for 60 s.
- Expected (5 s): m1's push stream reconnects; the `Pipe` resends unacknowledged batches
  with their idempotency keys; m2's inbox drops positions it already passed on; no row twice
  or missing. Expected (60 s): the job does not hang (invariant 35); see the open item.
- Data moves: m1 keeps its unacknowledged batches (a `Stored` edge spills to disk, `edge.rs`).
- Requests, step by step: 1. m1 sees the drop (at once on RST; after DEAD otherwise);
  2. redial m1 → m2 (3); 3. resend from the last credit ack (½ + batches); 4. stream goes on.
- Counts: added path after the link returns: 3.5 RTT, T1 0.525 s (node↔node 150 ms).
- Invariants / owner rules: 10, 12, 35, 42.
- Today's code: stop-and-wait push from a lease to home, the reply is the ack
  (`split.rs:342–347`, per `redesign-step4.md` §2). unverified: what a failed push does today;
  settle by reading `crates/node/src/execution/split.rs` and `crates/node/src/node/peers.rs`.
- Target module: `Pipe` (§6f: retry with the same key, ordered delivery).
- Open item: `redesign-step4.md` §4.5 covers only loss toward the coordinator. This file's
  rule: a sender whose edge has not reconnected within G says so in its progress; the
  coordinator then treats the receiving stage as lost (path R on its fragments, restarted on
  a node the sender reaches) or, with no such node, fails the job naming both nodes.
- Covered by test: none: new test needed:
  `test_sim_a_cut_between_two_nodes_heals_and_the_edge_resends_without_duplicates`; and
  `test_sim_a_long_cut_between_two_nodes_moves_the_reader_or_fails_naming_both`.

### UC030. Node ↔ store cut
- User does: a job reads blobs and writes a 1 GB checkpoint; m1 loses its route to the
  store for 30 s, peers still reachable.
- Expected: blobs a peer holds come from the peer; reads of fragments only the store holds
  wait, with the reason in `fg.edges` (starved) and the node log; PUTs wait with their files
  pinned in the disk budget; after the cut, everything resumes; no wait without a deadline:
  a store wait past 10 minutes fails the job naming the store error (deadline chosen equal
  to the worker-start deadline, `crates/node/src/wait.rs:13`; a decision of this file).
- Data moves: peer → node (blob fetch); node → store retried by the `Pipe`.
- Requests, step by step: GET retries on the read-ahead `Pipe` with the same keys; peer
  fetch (1 + ⌈size / 1 MiB⌉ acks); PUT parts retried.
- Counts: added path = cut time + 1 RTT node ↔ store: T1 0.15 s, T2 0.17 s after the link
  returns.
- Invariants / owner rules: 35, 47 (no row refers to an uncommitted blob).
- Today's code: peer then store (`docs/features/workers.md:525–527`); no store-wait
  deadline found (unverified: search `crates/store` for retry limits).
- Target module: `Pipe` (node → store), blobs and disk cache.
- Covered by test: `tests/test_partitions.py::test_sim_blobs_come_from_the_peer_then_from_the_store_when_it_is_cut_off`;
  new test needed: `test_sim_a_node_cut_from_the_store_waits_with_a_reason_and_resumes`.

### UC031. Coordinator ↔ store cut
- User does: a job runs; the coordinator loses the store for 30 s.
- Expected: commits wait; publishes are not acknowledged; nodes keep computing and keep
  their publishes; when a node's disk budget fills, its writers pause with a reason
  (`redesign-step4.md` §3.3); `wait()` does not return early; after the cut the queued
  parts commit as one cycle per table; the job ends `succeeded`.
- Data moves: none through the coordinator during the cut.
- Requests, step by step: per table one commit in flight, retried by the coordinator's
  `Pipe`; after the cut: wave 1 (1), wave 2 (1).
- Counts: added path = cut + 2 RTT coordinator ↔ store: T1 0.30 s, T2 0.04 s.
- Invariants / owner rules: 35, 39.
- Today's code: commit log per node with one in flight (`commit_log.rs`, per
  `redesign-requests.md` §6f). unverified: whether a node blocks compute when its log is not
  acked; read `crates/node/src/commit_log.rs:89–92` (log budget, cited in `redesign-step4.md` §7.5).
- Target module: group commit, publish buffer on the node.
- Covered by test: none: new test needed: `test_sim_a_coordinator_cut_from_the_store_commits_after_the_cut`.

### UC032. Client ↔ node (data connection) cut: the relay
- User does: `p.sql("SELECT * FROM t")` from a laptop that cannot reach the node's data port.
- Expected: the client gets a ticket, fails to reach the node, dials the coordinator's relay
  with a second ticket, and TLS runs end to end inside it; the query returns the same rows.
- Data moves: node → coordinator → client as opaque TLS bytes (the coordinator reads none).
- Requests, step by step: 1. `data_node` (1, client ↔ coordinator); 2. dial the node, fails
  after the wait; 3. relay `Hello` (dial 3, client ↔ coordinator); 4. coordinator dials the
  node (3, coordinator ↔ node); 5. TLS inside (1) and `Hello` (1); 6. `sql` (1) and
  `SqlRows` with acks.
- Counts: T1 0.15 + wait + 0.45 + 0.45 + 0.3 + 0.15 = 1.5 s + wait.
- Invariants / owner rules: AGENTS req. 21.
- Today's code: relay `server.rs:719` onward. The wait before relaying is 3 s in
  `docs/features/workers.md:54` and 1 s in `docs/design.md` §6 ("Client data"): the docs
  disagree; unverified which the code uses (read `apps/py/src/client.rs`).
- Target module: client, coordinator relay.
- Covered by test: `tests/test_actors.py::test_a_client_that_cannot_reach_the_node_is_relayed`;
  `::test_a_client_that_reaches_the_node_never_relays`.

---

## E. Cancel at each phase

### UC033. Cancel a job still queued (no node can take it)
- User does: `job = p.run(t.d)` with every node busy or none matching; `job.cancel()`.
- Expected: the job ends `cancelled` at once; nothing is leased; `fg wait` exits 1.
- Data moves: none.
- Requests, step by step: cancel (½); catalog commit (local); reply (½).
- Counts: 1 message pair; T1 and T2 0.15 s; 0 store requests.
- Invariants / owner rules: 38.
- Today's code: `server/calls.rs:519–541` (a job no node runs ends now).
- Target module: coordinator.
- Covered by test: none for the queued case: new test needed:
  `test_cancel_of_a_queued_job_ends_it_at_once_and_leases_nothing`.

### UC034. Cancel right after the lease is sent
- User does: `job = p.run(t.d)`; `job.cancel()` at once.
- Expected: the node, which may get `Cancel` right after `Lease`, stops the job; it ends
  `cancelled`; no process starts for it.
- Data moves: none.
- Requests, step by step: path Q with no final publish content: cancel ½, `Cancel` ½, empty
  final publish ½, no commit wave (nothing to commit), reply ½.
- Counts: 2 RTT: T1 and T2 0.30 s.
- Invariants / owner rules: 38, 35.
- Today's code: fixed race (registration in frame order, `correctness-backlog.md:171`).
- Target module: node host (lease, cancel watch instead of the 200 ms poll at
  `crates/node/src/execution/runtime.rs:310–314`).
- Covered by test: `tests/test_jobs.py::test_cancel`.

### UC035. Cancel while a worker is blocked in user code
- User does: an op that sleeps 1 h per row; `job.cancel()`.
- Expected: the node kills every process running only calls of this job; processes of the
  job's workers that no other running job uses stop for good (no restart); the job ends
  `cancelled`; the next run computes only the rows not committed.
- Data moves: the final publish carries the cells done so far.
- Requests, step by step: path Q.
- Counts: messages: 1 cancel + n `Cancel` + n final publishes + 1 reply; store: one end cycle
  X × 2 (no txn file) + T_out tags (§6c); 6 steps; T1 0.60 s, T2 0.34 s.
- Invariants / owner rules: 38; `redesign-step4.md` §4.5 (cancel).
- Today's code: cancel flag polled every 200 ms (`runtime.rs:310–314`): adds up to 0.2 s.
- Target module: node host (cancel watch), stage driver.
- Covered by test: `tests/test_workers.py::test_cancel_stops_a_worker_blocked_in_user_code`,
  `::test_cancel_stops_a_jobs_processes_for_good`;
  `tests/test_jobs.py::test_cancel_takes_effect_while_failed_rows_wait_for_their_retries`.

### UC036. Cancel mid-step on two nodes, then rerun
- User does: S6: `p.run(takes)` on 2 nodes; `cancel()` halfway; `p.run(takes)` again.
- Expected: the rerun computes only the rest; each fragment's column file is written once,
  plus at most one rewrite per commit interval (`redesign-step4.md` §8 step 2 use case);
  `fg.calls.rows_cached` of the rerun = rows committed by the first job.
- Data moves: final publishes from both nodes; the rerun reads only uncovered fragments.
- Requests, step by step: path Q (both nodes' final publishes in one step), then the rerun's
  path G.
- Counts: cancel T1 0.60 s, T2 0.34 s.
- Invariants / owner rules: 46; req. 10.
- Today's code: whole-column rewrite per touched fragment (`handle/write.rs:698–835`, per
  `redesign-step4.md` §2).
- Target module: fragment-owned cell files; publish.
- Covered by test: `tests/test_workers.py::test_cancel_stops_a_streaming_call_mid_step`; new
  test needed (step 8.2): `test_a_cancelled_run_on_two_nodes_writes_each_fragment_once_and_the_rerun_computes_the_rest`
  (with `StoreProxy`, `tests/conftest.py:141`).

### UC037. Cancel arrives while the job's last commit wave runs
- User does: `cancel()` just after the last node's final publish.
- Expected: the waves in flight finish (a commit is never half done); the job ends
  `cancelled`, because the cancel is durable and came before the end record; its data stays
  committed and a rerun computes nothing.
- Data moves: none new.
- Requests, step by step: cancel (½); `Cancel` push (½, nodes have nothing left); the waves
  already in flight (≤ 2); catalog record (local); reply (½).
- Counts: T1 ≤ 0.6 s, T2 ≤ 0.34 s.
- Invariants / owner rules: 38, 39.
- Today's code: unverified: the order of `finish` and the cancel flag at job end; read
  `host.rs` `finish` and `server/calls.rs:516–551`.
- Target module: coordinator (job end).
- Covered by test: none: new test needed: `test_a_cancel_during_the_last_commit_wave_ends_cancelled_with_its_data_committed`.

### UC038. Cancel in `docker` and `k3s` mode
- User does: `fg node --runtime docker`; a job; `cancel()`.
- Expected: the container of each process running only this job's calls is killed
  (`POST /containers/<name>/kill`); in `k3s`, its pod is deleted; a container serving another
  job, or a hand-started worker, gets `Cancel` and is kept.
- Data moves: none.
- Requests, step by step: path Q; plus one local Engine API request per container (Unix
  socket, not network).
- Counts: as path Q.
- Invariants / owner rules: AGENTS req. 30; `redesign.md` §5 H.
- Today's code: `crates/node/src/docker.rs:57–61` (`kill`); only create and start are
  tested against the mock Engine API (`docker.rs:138`).
- Target module: node host (deployment modes).
- Covered by test: none for kill: new test needed: `kills_a_container_through_the_engine_api`
  (Rust, `crates/node/src/docker.rs`); k3s pod delete: `deletes_a_pod_through_the_kube_api`.

### UC039. A cancelled job's node comes back
- User does: cancel while the job's node is away; the node rejoins.
- Expected: the job ends `cancelled` at once (its node is gone); the rejoining node gets
  `Cancel` and runs nothing of it.
- Data moves: none.
- Requests, step by step: cancel (½), reply (½); on rejoin: dial (3), `Cancel` (½).
- Counts: client sees 0.15 s.
- Invariants / owner rules: 38.
- Today's code: `nodes.rs:66–70` (a cancelled entry is removed on rejoin).
- Target module: coordinator.
- Covered by test: `tests/test_workers.py::test_a_cancelled_job_never_runs_again_when_its_node_comes_back`.

---

## F. Worker placement and process lifetime

### UC040. `hosts=` labels and `count` place processes
- User does: nodes `a` and `b` (`FG_HOST_LABELS`); `p.worker("bee", ops=[double], count=3,
  hosts="b")`; `p.run(t.d)`.
- Expected: three processes on `b`, none on `a`; `fg.workers` shows 3 alive rows on host
  `b`; the result equals test mode's.
- Data moves: the stage runs on `b`, where its workers run (`redesign-step4.md` §3.1); its
  input is read on `b`.
- Requests, step by step: path C; leases to the nodes that run stages (½, in parallel).
- Counts: as path C; placement is CPU in the coordinator (`deal`, `placement.rs:28–60`:
  per process a scan of the candidate nodes).
- Invariants / owner rules: 27; AGENTS req. 20.
- Today's code: `crates/coordinator/src/server/placement.rs:28` (`deal`). Nothing wrong found.
- Target module: coordinator (placement).
- Covered by test: `tests/test_workers.py::test_count_starts_processes_and_hosts_place_them`.

### UC041. A GPU worker no host can hold fails only when its op has rows
- User does: `p.worker("big", ops=[score], gpu=1, count=7)` on nodes with 1, 2 and 3 GPUs;
  `p.run(t.s)` with every cell cached; then append a row and run again.
- Expected: the first run `succeeded` with no GPU host used and no env built; the second
  fails with "needs 7 GPUs; the hosts it may run on have … free", naming the worker.
- Data moves: none for the cached run (coverage in coordinator memory).
- Requests, step by step: cached run: path A (submit ½, tags 1, job_done ½). Second run:
  submit (½), lease (½), the first batch asks for the unplaced worker and fails the job,
  final publish (½), waves, reply.
- Counts: cached run 3 steps: T1 0.30 s, T2 0.17 s, 2 messages, T_out + T_in store requests.
- Invariants / owner rules: `redesign.md` rule 7 (a fully cached run needs no GPU host).
- Today's code: envs still built and workers started at lease for cached ops that can be
  placed (`redesign-step3.md:44`).
- Target module: coordinator (placement); node (worker start only on uncovered rows).
- Covered by test: `tests/test_workers.py::test_a_worker_no_host_can_hold_fails_only_when_its_op_has_rows_to_compute`.

### UC042. Fractional `gpu=` packs inside one device
- User does: `p.worker("s", ops=[score], gpu=0.5, count=3)` on a node with 2 GPUs.
- Expected: two processes share GPU 0 (`CUDA_VISIBLE_DEVICES=0`), the third goes to GPU 1;
  three `gpu=0.6` processes on a 2-GPU node: planning accepts (sum 1.8 ≤ 2), the third waits
  with `reason` "gpu: needs …, every GPU of … is held".
- Data moves: none special.
- Requests, step by step: none on the network beyond the lease; admission is local.
- Counts: 0 extra requests.
- Invariants / owner rules: `redesign.md` §6 item 5 (fractional `gpu=` changed meaning).
- Today's code: `crates/node/src/node/processes.rs:360` (`admit`); placement still sums
  fractions per node (`redesign-step3.md:27`).
- Target module: node admission.
- Covered by test: Rust `crates/node/src/node/processes.rs::whole_gpus_take_free_devices_and_fractions_pack`.

### UC043. Admission waits for memory, with a reason and a deadline
- User does: `fg node --memory 16GB`; `p.worker("w", ops=[f], memory="12GB", count=2)`.
- Expected: one process starts; the other waits with `fg.workers.status = waiting`, `reason`
  "memory: needs 12.0 GB, … free on …"; if it never fits, its rows fail after 600 s with
  "no worker process started in 600 s: memory: needs …"; batches waiting behind busy
  processes have no deadline.
- Data moves: none.
- Requests, step by step: local; the reason reaches the coordinator in the next progress
  message (½, beside the path).
- Counts: 0 extra requests on the path.
- Invariants / owner rules: `redesign.md` rule 12 (every wait has a reason; work waits have a
  deadline); 35.
- Today's code: `processes.rs:360–414` (admission, reason text); `crates/node/src/wait.rs:13`
  (`START` 600 s), `:49` (message).
- Target module: node admission.
- Covered by test: `tests/test_workers.py::test_a_node_runs_workers_within_its_memory_limit_and_says_why_one_waits`.

### UC044. Admission stops an idle process to make room
- User does: job 1 of project P uses worker A (8 GB) on a 16 GB node and ends; job 2 needs
  worker B (12 GB).
- Expected: A's released process (idle, no open call, no running job lists it) is stopped
  first, of any project; B starts without waiting `FG_WORKER_IDLE_MS`.
- Data moves: none.
- Requests, step by step: local.
- Counts: 0 network requests; B's start is delayed by A's `close()` (up to 30 s, then kill,
  `docs/features/workers.md:156–157`).
- Invariants / owner rules: rule 7.
- Today's code: `processes.rs:409` (`stop_idle_processes`), `:479`.
- Target module: node admission.
- Covered by test: `tests/test_workers.py::test_a_released_process_of_the_same_project_makes_room`.

### UC045. The next job reuses a warm worker
- User does: `p.run(t.d)`; edit nothing; append a row; `p.run(t.d)` within 5 minutes.
- Expected: the second job runs on the first job's pid (`fg.workers`: same `process`, one
  `started`); a class op's model is not loaded again.
- Data moves: `Assign` over shm to the existing process.
- Requests, step by step: as UC006 with a warm worker.
- Counts: as UC006.
- Invariants / owner rules: req. 18; `redesign.md` rule 11.
- Today's code: reuse when `runs(op) == Some(code)` (`pool.rs:109–117`, per
  `redesign-step4.md` §6); `Reap::Plain` already deleted (step 3, ec9fd4ef).
- Target module: node host (workers).
- Covered by test: `tests/test_workers.py::test_the_next_job_reuses_the_processes_and_idle_ones_close`,
  `::test_a_process_holding_a_class_instance_outlives_a_later_job_of_plain_ops`,
  `::test_class_loads_once_per_process`.

### UC046. Idle processes stop; an actor's stop at once
- User does: `FG_WORKER_IDLE_MS=3000`; a job ends; wait 5 s. Separately `p.actor("a", Op,
  idle="90s")` with no call for 90 s, and `idle=None`.
- Expected: the project's processes on the node exit 3 s after its last job; the actor's
  processes stop after 90 s without a call and a later call restarts them from the last
  `resume=` value; `idle=None` keeps them.
- Data moves: none.
- Requests, step by step: none on the path; `fg.workers` rows go `exited` (catalog, beside).
- Counts: 0.
- Invariants / owner rules: rule 7; design §3.11.
- Today's code: `crates/node/src/node/leases.rs:324–337` (`idle_after`, `reap_later`).
- Target module: node host.
- Covered by test: `tests/test_workers.py::test_the_next_job_reuses_the_processes_and_idle_ones_close`;
  `tests/test_actors.py::test_idle_stops_and_the_next_call_restarts`,
  `::test_idle_none_and_the_worker_idle_time_keep_the_actor`.

### UC047. Stages run on the node of their op's workers
- User does: case F: `w1`, `w2`, `w3` with `hosts="m1"`, `"m2"`, `"m3"`; one row through
  op1 → op2 → op3.
- Expected: `fg.workers` shows w1/w2/w3 on m1/m2/m3; each hop is one push (½), never a reply
  to a home node plus a new request; over 200k rows the request log shows no store or
  coordinator request per batch (`redesign-step4.md` §8 step 5 use case).
- Data moves: m1 → m2 → m3 push streams; each node publishes its own op's cells itself (no
  push back to the fragment holder m1; interfaces.md §4.2 "Who writes").
- Requests, step by step (§6d F): 1. submit ½; 2. leases to m1, m2, m3 ½; 3. input GET on m1
  (1); 4. push m1 → m2 (½); 5. push m2 → m3 (½); 6. publish m3 → coordinator (½); 7. wave 1:
  the 3 op files, 3 cache files, `fg.calls` data ∥ their first txns (1); 8. caches', `fg.calls`'
  and `t`'s first manifest (1); 9–10. `t`'s second `DataReplacement`: txn, manifest (1 + 1);
  11–12. `t`'s third: txn (1), manifest ∥ output tag (1); 13. job_done (½). The row existed
  before the job, so each op's field set on its fragment is its own `DataReplacement`,
  committed in sequence (interfaces.md §5.3 step 2, §9.2 "O10 decision").
- Counts: 15 messages, 27 store requests (§6c); 13 steps, 10 RTT: T1 1.50 s + ops; T2 0.74 s
  + ops (`redesign-requests.md` §6g LJ016; node↔node 150 ms).
- Invariants / owner rules: 10, 12; memory `performance-target-80pct` (hop gate 0.67 r).
- Today's code: about 5 RTT per hand-off (`redesign-baseline.md:45`); a home node calls
  remote workers (`docs/features/workers.md:36–38`).
- Target module: stage driver per node; edges.
- Covered by test: `tests/test_workers.py::test_a_step_runs_next_to_its_producer`; new test
  needed: `test_sim_three_ops_on_three_nodes_push_without_a_request_per_batch`.

### UC048. Steps over another store root run only on nodes that see it
- User does: `p.table("ext", rows, store="s3://other/root")`; nodes m1 (sees it), m2 (does not).
- Expected: workers, leases, the home node and the data node for that table all go to m1;
  with no node seeing it, planning fails naming the table, the root, the nodes that see it
  and each other node's reason.
- Data moves: as path C on m1.
- Requests, step by step: path C; probe writes are reported at registration and every
  `FG_STORE_PROBE_MS` (2000) beside the path.
- Counts: as path C; probes: 1 PUT per node per 2 s per root (beside).
- Invariants / owner rules: design §8 "Other store roots".
- Today's code: `docs/features/workers.md:130–135`.
- Target module: coordinator (placement).
- Covered by test: `tests/test_workers.py::test_steps_over_a_store_run_only_on_nodes_that_see_it`.

### UC049. A worker started by hand, and `fg worker stop`
- User does: `FG_CLUSTER=… FG_TOKEN=<node token> FG_PROJECT=speech fg worker start
  --connect fg://m2:port w`; later `fg worker stop w`.
- Expected: one more process of `w`, not restarted; `stop` stops every process of `w` on
  every node now, the hand-started one included; while a job holds one, `stop` fails naming
  the jobs to cancel first; a later job starts them again.
- Data moves: over TCP the node sends blobs and values as bytes to the hand-started worker.
- Requests, step by step: start: certificate request (1, worker ↔ coordinator), dial the
  node's data port with mutual TLS (3). Stop: request (1, client ↔ coordinator), stop
  messages to every node (½).
- Counts: start 4 RTT; stop 1.5 RTT: T1 0.225 s.
- Invariants / owner rules: `correctness-backlog.md:30` (owner-approved command).
- Today's code: `server.rs:769` (`worker_cert`).
- Target module: node host, coordinator.
- Covered by test: `tests/test_workers.py::test_hand_started_worker_adds_a_process`,
  `::test_fg_worker_stop_stops_a_workers_processes_now`;
  `tests/test_auth.py::test_a_worker_started_by_hand_connects_over_tcp_with_a_node_token`.

---

## G. Environments

### UC050. A uv env builds once per machine and is checked once
- User does: `p.worker("w", ops=[f], env="envs/hf")` (a dir with `pyproject.toml` and
  `uv.lock`); two jobs on the same node, then a job on a second node.
- Expected: `<root>/envs/<hash of uv.lock and Python version>` is built once per machine
  (hard links from `<root>/uv`); concurrent builds wait for the first; the second job on the
  node runs no `uv sync` and no `python -c`.
- Data moves: packages from the package index into the machine's uv cache (outside the
  Fieldgraph request count).
- Requests, step by step: none on the job path once built; the first build is on the path
  of the first job on that machine (minutes, shown in `fg.workers.reason`).
- Counts: 0 Fieldgraph requests; the env check is remembered per lock digest
  (`redesign-step4.md` §6).
- Invariants / owner rules: AGENTS req. 30; design §7 "Environments are built once".
- Today's code: **slow**: `python -c "import sys; print(sys.version)"` per lease
  (`crates/node/src/env.rs:68–70`).
- Target module: node (envs).
- Covered by test: `tests/test_workers.py::test_env_dir_builds_a_uv_env_once_per_machine`;
  new test needed: `test_a_second_job_on_a_node_runs_no_env_check_subprocess`.

### UC051. A `docker://` image runs unpacked in `process` mode
- User does: `p.worker("w", ops=[f], env="docker://ghcr.io/x/y@sha256:…")`; and the same
  without `@sha256:`.
- Expected: the node pulls the image by digest without a Docker daemon, checks every blob,
  unpacks once per machine, runs the worker under `unshare -r` + `chroot`; without a digest
  `p.worker` raises at definition time.
- Data moves: registry → node (image layers), outside the store.
- Requests, step by step: first use: token request, manifest GET, layer GETs in parallel
  (registry); later: none.
- Counts: first use per machine only; 0 on later jobs.
- Invariants / owner rules: `redesign.md` rule 2 (the image digest keys the op).
- Today's code: `crates/node/src/image.rs`; Rust `launch.rs::docker_envs_need_a_digest`.
- Target module: node (envs).
- Covered by test: `tests/test_workers.py::test_a_docker_env_runs_unpacked_in_process_mode`;
  Rust `crates/node/src/launch.rs::docker_envs_need_a_digest`.

### UC052. The plan is the same in `process`, `docker` and `k3s` mode
- User does: the same script against nodes started with `--runtime process`, `docker`, `k3s`.
- Expected: the same op keys and placement line (`planned job=… placement=…`); results
  equal.
- Data moves: as each mode; shm through `--ipc=host` (docker) and `hostIPC` (k3s).
- Requests, step by step: as path C; worker start is local (Engine API or kube API).
- Counts: as path C.
- Invariants / owner rules: 27; AGENTS req. 30.
- Today's code: `docs/features/workers.md:143–146`. k3s not run on a real cluster
  (`docs/design.md` §7 deployment modes).
- Target module: coordinator (placement ignores the mode).
- Covered by test: `tests/test_workers.py::test_the_plan_is_the_same_whatever_mode_the_node_runs_in`.

### UC053. An env change re-keys exactly the ops that import the changed package
- User does: bump `numpy` in `envs/hf/uv.lock`; rerun.
- Expected: ops whose reached code imports `numpy` get a new op key and recompute; other
  ops stay cached; the key comes from the worker env's lock, not the client's.
- Data moves: as a normal run of the re-keyed ops.
- Requests, step by step: planning finds the new key (coordinator memory); path C or G.
- Counts: as the run it causes.
- Invariants / owner rules: `redesign.md` rule 2; 27.
- Today's code: **wrong**: package versions come from the client's lock (`keys.py:128` as
  cited in `redesign.md` §5 B, reproduced in step 0; the file is
  `python/fieldgraph/cache/keys.py`).
- Target module: Python op version (`cache/keys.py`).
- Covered by test: `tests/test_redesign_repro.py::test_the_op_key_follows_the_worker_env_not_the_client` (xfail today).

### UC054. An env that does not build fails the job with a reason
- User does: `env="envs/broken"` whose lock names a missing wheel.
- Expected: the job fails; `fg.workers.reason` and the job error carry uv's message; it does
  not hang.
- Data moves: none.
- Requests, step by step: path C up to the lease; the failure is reported in the node's
  final publish (½) and the job ends (½).
- Counts: T1 ≈ 0.30 s + build time.
- Invariants / owner rules: 35.
- Today's code: `env.rs`. Nothing wrong found.
- Target module: node (envs).
- Covered by test: `tests/test_workers.py::test_a_worker_env_that_does_not_build_fails_the_job_with_a_reason`.

---

## H. Code bundles

### UC055. A code edit uploads only the changed bundle; an unchanged tree uploads nothing
- User does: `p.run(t.d)`; edit one file of 300 KB of project source; `p.run(t.d)`; then
  `p.run(t.d)` again with no edit.
- Expected: the second run sends the new bundle bytes once, inline with `submit`; the third
  sends only the bundle hash; `fg.jobs.bundle` differs between run 1 and 2 and is equal for
  2 and 3; `tarfile.open(p.get(<bundle>))` returns each job's code.
- Data moves: client → coordinator (bundle bytes inside `submit` when the client's on-disk
  record for this store lacks the hash); coordinator → store (blob PUT) beside the path;
  coordinator → node inside the lease (new bundle bytes).
- Requests, step by step: 1. client: walk and stat files (local; `bundle.py:90`); 2. submit
  with hash (+ bytes) (½); then path C.
- Counts: unchanged tree: 0 extra requests and 0 extra bytes. Changed: 0 extra requests,
  + bundle bytes / bandwidth on the submit leg (a 0.3 MB bundle at 150 ms after idle pays
  TCP slow start: unverified number; `~/fieldgraph-handoff/fast-rewrite-design.md:618`
  estimates ≈ 0.6 s).
- Invariants / owner rules: 28 (an unchanged bundle is not stored again), 53.
- Today's code: `has_blob` ×2 and `settle` before submit (`apps/py/src/client.rs:137`,
  `:176`), removed by `redesign-step4.md` §6.
- Target module: client (bundle cache on disk); coordinator (bundle with lease).
- Covered by test: `tests/test_cache.py::test_a_bundle_uploaded_for_a_refused_run_is_uploaded_again`,
  `::test_gc_keeps_the_code_bundle_of_every_job`; new test needed (step 8.6):
  `test_a_code_edit_uploads_only_the_changed_bundle_and_no_edit_uploads_nothing`.

### UC056. Every job records its git state, cached on the client's disk
- User does: commit, edit a file without committing, `p.run`.
- Expected: `fg.jobs.git_commit` = HEAD, `git_dirty_hash` set; the client runs `git` only
  when a project file's size or mtime changed since the last run, not twice per run.
- Data moves: client local; the record goes with `submit`.
- Requests, step by step: none extra.
- Counts: 0 requests; today two `git` subprocesses per run.
- Invariants / owner rules: req. 3 (history with git commit).
- Today's code: `python/fieldgraph/cache/keys.py:779–783` (`git rev-parse HEAD`, `git diff
  HEAD` each run).
- Target module: client disk cache (`redesign-step4.md` §6 "Client").
- Covered by test: `tests/test_jobs.py::test_every_job_records_its_code_uncommitted_edits_included`;
  new test needed: `test_an_unchanged_tree_runs_no_git_subprocess`.

---

## I. Auth: tokens, organizations, TLS, host policy, permission errors

### UC057. A cluster with no token, then the first token
- User does: run `fg server`; a client on the same machine runs a job; then `fg token
  create --org acme` on the coordinator's machine; the same client runs again without
  `FG_TOKEN`.
- Expected: before the first token, loopback clients need no credentials (organization
  `local`); after it, every connection needs a token: the client gets `PermissionDenied`.
  `$FG_STATE_DIR/auth.json` (mode 0600) holds BLAKE3 hashes of token secrets, never the secrets.
- Data moves: none.
- Requests, step by step: dial (3); the check runs before the `Hello` reply; a refused peer
  gets one `Error` and the connection closes.
- Counts: 3 steps: T1 0.45 s.
- Invariants / owner rules: design §6 "Security and tenancy".
- Today's code: `server.rs:600–620` (`PermissionDenied` on `Hello`); `docs/features/auth.md:10–27`.
- Target module: coordinator (auth).
- Covered by test: `tests/test_auth.py::test_fleet_tables_show_every_project_and_node_of_a_cluster_without_tokens`;
  new test needed: `test_the_first_token_makes_every_connection_need_one`.

### UC058. Organization tokens keep organizations apart
- User does: client A with an `acme` token opens `fg.project("speech")`; client B with a
  `globex` token opens `fg.project("acme.speech")`; an owner token opens `fg.project("speech")`.
- Expected: A gets `acme.speech`; B gets `PermissionDenied`; the owner gets an error naming
  `"<org>.speech"`; `fg.projects` and `fg.nodes` show A only `acme`'s projects and the nodes
  serving it.
- Data moves: none.
- Requests, step by step: dial (3) with the project in `Hello`.
- Counts: 3 steps.
- Invariants / owner rules: design §6 (the organization is the boundary).
- Today's code: `Access::qualify` (`docs/features/auth.md:55`).
- Target module: coordinator (auth).
- Covered by test: `tests/test_auth.py::test_org_tokens_keep_organizations_apart`,
  `::test_fleet_tables_show_an_org_token_its_org_and_the_nodes_serving_it`.

### UC059. A node certificate is bound to its token; a token is revoked
- User does: node m1 joins with token T1; restart it with token T2 but the old
  `identity.json`; then `fg token revoke <id of T2>`.
- Expected: the certificate issued to T1 is refused with T2; after the revoke, new
  connections with T2 or its node certificates are refused; connections already open stay
  open until they drop.
- Data moves: none.
- Requests, step by step: dial (3), refused at the `Hello` check.
- Counts: 3 steps.
- Invariants / owner rules: design §6 ("`fg token revoke ID` refuses the token and the node
  certificates issued to it on every new connection").
- Today's code: the docs disagree: `docs/features/auth.md:158` lists "Revoking a token" as
  not implemented, while `python/fieldgraph/__init__.pyi` lists `fg token revoke ID` and
  `correctness-backlog.md:336` says it was added in 0.4.5. unverified: which holds; read
  `apps/fg/src/lib.rs` for the `revoke` command.
- Target module: coordinator (auth).
- Covered by test: `tests/test_auth.py::test_node_certificates_are_bound_to_their_token`,
  `::test_tokens_secrets_and_stores_can_be_removed`.

### UC060. A host policy rejects a worker
- User does: m1 runs `fg node --policy p.json` with `{"ops": {"train": ["<key v1>"]}, "envs":
  [null]}`; the client runs `train` at v2, and an op defined in the script (shipped by value).
- Expected: `p.run` fails at planning, naming each host's reason; an unstored step that a
  host rejects runs on an accepting host and streams to its reader; code shipped by value is
  refused with the reason; an operator node with `--runtime process` and no `--policy`
  refuses to start.
- Data moves: none (planning error).
- Requests, step by step: submit (½); planning error reply (½).
- Counts: 1 RTT: T1 0.15 s; 0 store requests.
- Invariants / owner rules: design §6 "Host policies".
- Today's code: policy check at placement (`docs/features/auth.md:124–127`).
- Target module: coordinator (placement and policy).
- Covered by test: `tests/test_auth.py::test_host_policies_decide_where_steps_run`,
  `::test_a_policy_host_rejects_other_versions_of_an_accepted_op`,
  `::test_a_policy_host_says_why_it_refuses_an_op_shipped_by_value`,
  `::test_an_operator_node_runs_no_process_workers_without_a_policy`.

### UC061. Another organization's job, blob or actor answers like a missing one
- User does: with a `globex` token, `p.job("<acme job id>").status`, `p.get("<acme blob
  hash>")`, a raw FGP `Fetch` of that hash, and a call to an `acme` actor.
- Expected: each answers `PermissionDenied`, the same answer as for an id that exists
  nowhere; a client's `Fetch` to the coordinator is always `PermissionDenied`.
- Data moves: none.
- Requests, step by step: 1 request, 1 error reply.
- Counts: 1 RTT.
- Invariants / owner rules: design §6.
- Today's code: `docs/features/auth.md:71–73`, `docs/features/workers.md:47–48`.
- Target module: coordinator (auth); node data port.
- Covered by test: `tests/test_transport.py::test_a_raw_fetch_returns_the_range_of_its_own_projects_blob_only`;
  `tests/test_actors.py::test_a_token_of_another_organization_reaches_no_actor`.

### UC062. TLS on every link; an unauthenticated peer learns nothing
- User does: a plain TCP client dials a node's data port; separately two nodes exchange a
  batch.
- Expected: the stranger gets one `Error` (`PermissionDenied`) and the connection closes;
  node ↔ node uses mutual TLS with certificates from the cluster CA; the node asks the
  coordinator which organization the peer serves (`check_peer`) and refuses batches of
  other organizations' jobs.
- Data moves: none for the stranger.
- Requests, step by step: dial; for a peer node, `check_peer` (1, node ↔ coordinator) on the
  first connection only (unverified: whether the answer is cached per connection).
- Counts: 3–4 steps per new peer connection.
- Invariants / owner rules: design §6 "TLS on every TCP connection".
- Today's code: `docs/features/auth.md:31–50`.
- Target module: protocol (transport), node data port.
- Covered by test: `tests/test_auth.py::test_a_data_port_answers_an_unauthenticated_peer_with_an_error_alone`;
  `tests/test_workers.py::test_ops_on_other_machines_go_over_tls`.

### UC063. A client-owned store's short-lived credentials are refreshed during a long job
- User does: `fg store set acme --role ARN`; a job longer than `FG_STORE_SESSION_SECONDS`
  (3600).
- Expected: each lease carries current credentials; a node asks for new ones
  (`store_credentials`) five minutes before they expire; no request fails with expired
  credentials; nodes hold no long-lived keys.
- Data moves: none extra.
- Requests, step by step: 1 request node → coordinator per node per refresh, beside the path.
- Counts: n requests per hour.
- Invariants / owner rules: design §6 "Store credentials".
- Today's code: `server/calls.rs:329–332` (`store_credentials`).
- Target module: coordinator (stores).
- Covered by test: `tests/test_auth.py::test_a_client_owned_store_holds_the_projects_of_its_organization`;
  refresh is untested (`docs/features/auth.md:160–161`): new test needed:
  `test_lease_credentials_are_refreshed_before_they_expire` (with
  `FG_STORE_SESSION_SECONDS=360` on moto).

---

## J. Secrets

### UC064. `fg secret set`; the value is never stored in clear or logged
- User does: `echo -n $KEY | FG_PROJECT=speech fg secret set HF_TOKEN`; an op takes
  `fg.secret("HF_TOKEN")`; `FG_LOG=fgp=trace` on the node; then change the value and rerun;
  then `fg secret rm HF_TOKEN` and rerun with a new row.
- Expected: the value is read from stdin, sealed in the catalog (BLAKE3 keystream + MAC
  bound to the name, key file outside store and catalog); only the name enters op keys,
  cell keys, `fg.ops`, `fg.jobs`, `fg.calls.args`; the trace shows no field values of the
  request; changing the value keeps every cache entry; after `rm`, the new row fails with
  `SecretNotSet` in `fg.errors`, naming the secret. A value a user function prints reaches
  `fg.logs` as printed.
- Data moves: client → coordinator (set, inside TLS); coordinator → node → worker (on use).
- Requests, step by step: set: 1 request client → coordinator. Use: the worker asks its node
  (shm), the node asks the coordinator (1) when the worker's environment lacks the variable.
- Counts: set 1 RTT; use 1 RTT node ↔ coordinator on the path of the first call that needs
  it: T1 0.15 s. unverified: whether the node keeps the value per job or asks per call; read
  `crates/node/src/node/worker_link.rs:432–438` (it calls the coordinator each time) and the
  worker's caching in `python/fieldgraph/workers`. §6c has no cap for secret requests: add
  "≤ 1 per (job, node, secret name)".
- Invariants / owner rules: `docs/features/secrets.md`; design §3.2.
- Today's code: `crates/coordinator/src/secrets.rs:22–51`; `server/calls.rs:325–328`.
- Target module: coordinator (secrets); node host.
- Covered by test: `tests/test_graph.py::test_secrets_resolve_on_the_worker_and_are_never_stored`,
  `::test_stored_secrets_are_sealed_everywhere`, `::test_an_unset_secret_fails_naming_it`,
  `::test_secret_placeholders_show_only_their_name`, `::test_printed_secrets_reach_the_logs_as_printed`;
  `tests/test_workers.py::test_a_secret_resolves_from_the_node_environment`. New test needed:
  `test_a_secret_is_asked_once_per_job_and_node` (counts coordinator `secret` calls).

### UC065. Workers never inherit the node's credentials
- User does: start `fg node` with `AWS_SECRET_ACCESS_KEY` and `FG_TOKEN` set; an op prints
  `os.environ`. Then a policy host with `"variables": ["HF_TOKEN"]`.
- Expected: without a policy, the worker's environment lacks every `FG_*` variable, the
  memory settings and the listed cloud credentials; with the policy, it holds only
  `HF_TOKEN` (plus what the node sets for it).
- Data moves: none.
- Requests, step by step: none (local process start).
- Counts: 0.
- Invariants / owner rules: `docs/features/secrets.md` "Worker environment".
- Today's code: `start_process` in `crates/node/src/node.rs` (per `docs/features/secrets.md:175`).
- Target module: node host (process start).
- Covered by test: `tests/test_auth.py::test_an_organization_s_workers_get_none_of_the_node_s_cloud_credentials`,
  `::test_a_policy_host_gives_its_workers_only_the_variables_it_lists`;
  `tests/test_workers.py::test_fg_sets_its_memory_settings_and_its_workers_do_not_inherit_them`.

---

## K. Several projects and clients at once

### UC066. Two projects on one node
- User does: projects `acme.speech` and `acme.tts` run jobs on the same node at once.
- Expected: each has its own worker processes, disk-cache directory, secrets and store; no
  process serves both; admission counts both projects' memory and GPUs.
- Data moves: per project, as path C.
- Requests, step by step: two independent path C runs; leases are separate messages.
- Counts: 2 × path C; no shared step.
- Invariants / owner rules: design §6 ("processes are never shared across projects").
- Today's code: `docs/features/auth.md:82–84`.
- Target module: node host.
- Covered by test: `tests/test_auth.py::test_a_node_runs_each_project_of_its_organization_in_its_own_processes`.

### UC067. Two clients run jobs that write one table at once
- User does: client 1 runs `p.run(p.table("common"))` with writer `hf_x`; client 2 runs the
  writer `hf_y` (story S2); separately both define different recipes for `common.score`.
- Expected: both jobs `succeeded`; per commit cycle the coordinator takes both jobs'
  parts into one `Append` of `common` (new fragments carry their op files; no per-cycle
  `Merge`, interfaces.md §4.2, §5.3), one commit in flight; each writer
  keeps its own reserved `_pos` range, so order is writer then position. Different recipes
  for one column: the second job fails `RecipeConflict`.
- Data moves: each node PUTs its fragments and publishes; nothing node → node.
- Requests, step by step: §6d I: submit ½ (each client), leases ½, input reads 1, publishes
  ½, wave 1 (1), wave 2 ∥ tags (1), job_done ½.
- Counts: per cycle `common` 3 store requests whatever the writer count; 7 steps, T1 0.75 s
  path after compute, T2 0.51 s.
- Invariants / owner rules: 10, 30, 31; §4.2 (at most 3 Lance commits per table per cycle;
  superseded by interfaces.md §5.3 step 2: one transaction per kind, Append, Delete, Update,
  one `DataReplacement` per op field set, so ≤ 3 + field sets, each 2 cs in sequence).
- Today's code: two commits of one table in flight conflict and retry (R8 in
  `redesign-requests.md` §2.1; `commit_log.rs:586–657`).
- Target module: group commit.
- Covered by test: `tests/test_jobs.py::test_recipe_conflict_between_running_jobs`; new test
  needed (step 8.1): `test_sim_two_jobs_writing_one_table_commit_once_per_cycle`.

### UC068. Many clients query at once; queries spread over data nodes
- User does: 20 clients each run `p.sql("SELECT count(*) FROM common")` on a 4-node cluster.
- Expected: the coordinator hands each a data node in turn with a one-time ticket (60 s);
  catalog-only queries (`fg.jobs`, `fg.ops`, `fg.recipes`, `fg.tables`, `fg.workers`) are
  answered by the coordinator without a node.
- Data moves: node → client (`SqlRows`, at most 8 unacked batches).
- Requests, step by step: 1. `data_node` (1, client ↔ coordinator); 2. dial the node (3);
  3. the node checks the ticket (`check_ticket`, 1, node ↔ coordinator); 4. `sql` (1) and
  `SqlRows`.
- Counts: cold: 6 RTT: T1 0.9 s + query; a client that keeps its data connection pays 1
  RTT per later query (unverified: whether the Python client reuses it; read
  `apps/py/src/client.rs` `data_call`).
- Invariants / owner rules: AGENTS req. 21; design §6 "Client data".
- Today's code: round robin `server/calls.rs:785`; `TICKET_TTL` `server.rs:319`.
- Target module: coordinator (data node), node data port.
- Covered by test: `tests/test_workers.py::test_catalog_queries_need_no_node_runtime`,
  `::test_a_query_waits_for_a_node_runtime_to_connect`; new test needed:
  `test_queries_of_many_clients_go_to_every_data_node`.

---

## L. 100 machines

### UC069. Planning and leasing a job over 100 nodes and 1B rows
- User does: `p.run(t.d)` over a 1B-row table (≈ 15,259 fragments of 65,536 rows,
  `redesign-step4.md` §5) on 100 nodes, 100,000 rows new.
- Expected: planning reads only coverage in memory, finds the uncovered fragments (2 at
  the table's end), and leases them to the nodes that ran them last; with nothing new, path
  A. A job with every fragment uncovered leases ≈ 153 fragments per node.
- Data moves: each lease carries a manifest of only its fragments; nodes read their
  fragments from the store.
- Requests, step by step: 1. submit (½); 2. plan in memory (CPU); 3. leases in parallel
  (½); 4. reads (1–2); then path G per node; final publishes from every node in one step.
- Counts: messages 2 + n leases + Σ publishes + n × ⌈D⌉ progress (§6c); path as G: 9–11
  steps. Lease size: the 49 KB lease of 15 ops took 0.376 s instead of 0.075 s
  (`redesign-requests.md` O6, slow start after idle); a lease must fit the first TCP window
  (10 segments ≈ 14.6 KB, Linux's default initial window: unverified on the target hosts) or
  each doubling adds 1 RTT. Placement CPU: `deal` scans candidates per process
  (`placement.rs:36–55`): count × nodes × placed so far, 10⁶ comparisons at count = 100,
  n = 100 (milliseconds; unverified).
  Superseded by interfaces.md §4.2, §9.3 rules 1–2 (K-FRAG, K-LEASE): fragments hold up to 2^21
  rows, so 1B rows are ≤ 485 fragments at rest (≈ 4.8 per node on 100 nodes, not ≈ 153), and a lease
  is ≤ 14 KB with at most 40 fragment entries, the rest in `LeaseMore` messages.
- Invariants / owner rules: 51, 52; AGENTS rule 7 (no per-row state in the coordinator);
  memory `plan-ahead-for-scale`.
- Today's code: about 41 sequential round trips for a rerun at any size
  (`redesign-baseline.md:34–38`); chunk pairs `next_chunk`/`chunk_done` per chunk with 200 ms
  retry (`node/leases.rs:164–256`, per `redesign-step4.md` §2).
- Target module: coordinator (planning from memory, fragment-set leases).
- Covered by test: `tests/test_partitions.py::test_a_table_of_many_fragments_splits_by_fragment`,
  `::test_a_node_leases_again_the_partitions_it_last_ran`; scale: none: new bench needed:
  `benches/coordinator_scale.py` (100 simulated node connections, lease size and plan time
  at 15k fragments).

### UC070. Commit rate per table with 100 writers
- User does: a job whose 100 nodes all write cells of one table for an hour.
- Expected: one commit of the table in flight; every publish that arrives meanwhile joins
  the next commit, at most one transaction per kind (≤ 3 Lance commits per cycle whatever
  the node count); the commit rate never grows with nodes.
- Data moves: node → store (fragment files over 256 KB); node → coordinator (publishes);
  coordinator → store (inline files, txn, manifest).
- Requests, step by step: per cycle: wave 1 (data ∥ txn, 1), wave 2 (manifest, 1).
- Counts: publishes ≈ 100 nodes / 10 s interval = 10 per second plus one per closed
  fragment. Cycle = 2 coordinator ↔ store RTT: 40 ms at 20 ms → ≤ 25 cycles/s per table
  (`redesign-step4.md` §4.2); 0.3 s at 150 ms → ≤ 3.3 cycles/s, so each cycle takes ≈ 3
  publishes. Store requests per table: ≤ 3 per cycle. Manifest rewrite per commit at 15k
  fragments: unmeasured (step 8.7; fragments grow only if one commit exceeds 100 ms at 20 ms,
  `redesign-step4.md` §5). Superseded by interfaces.md §5.3 (pacing, K-PACING; k_t
  transactions take 2k cs) and §9.3 rule 2: while nobody waits, at most one cycle per
  `commit_interval` per table; 1B rows are ≤ 485 fragments at rest and a manifest ≤ 448,880 B (≈ 1.26 MB while 100
  producers append in `_pos` order, interfaces.md §4.2 "Manifest bound").
- Invariants / owner rules: memory `plan-ahead-for-scale`; `redesign.md` §4 ("one table
  takes about 12 commits/s at 20 ms").
- Today's code: one log in flight per node, built by the coordinator, stale retries with no
  cap (`commit_log.rs:201–291`, `:586–657`, per `redesign-step4.md` §2).
- Target module: group commit (per-table queue).
- Covered by test: `tests/test_partitions.py::test_each_node_writes_one_log_per_commit_interval`
  (today's shape, to be replaced); new test needed:
  `test_sim_many_publishes_of_one_table_make_one_commit_in_flight` (counts manifest PUTs per
  table against publishes).

### UC071. Coordinator CPU and message load at 100 nodes
- User does: 100 nodes run a long job of 20 tables (speech-like, X = 19–20).
- Expected: the coordinator's work is per message and per commit, never per row; one core
  holds it with room.
- Data moves: control messages only; no table bytes through the coordinator except inline
  parts under 256 KB.
- Requests, step by step: per second: n = 100 progress messages; ≈ 10 publishes; ≤ 25 commit
  cycles per table.
- Counts: 100 + 10 messages/s; store requests ≤ X × 2 per cycle (no txn file, interfaces.md §5.3). Measured today: 4.3–6.4% of
  a core at 10 commits/s (debug, 3–6 nodes, `docs/design.md` §7 "Scale check"). At 100 nodes:
  unverified. `jobs.json` is written whole on every change of any job (`server.rs:440–450`):
  O(unfinished jobs) bytes per lease, cancel or end; cancel writes it twice
  (`server/calls.rs:530`, `:538`).
- Invariants / owner rules: AGENTS rule 7; `redesign-step4.md` §10 risk 1 (framework CPU).
- Today's code: progress per op per batch (~63 messages in the speech job,
  `redesign-requests.md` §2.2).
- Target module: coordinator.
- Covered by test: none: new bench needed in `benches/coordinator_scale.py` (CPU per 1,000
  progress messages and per commit cycle).

---

## M. Job queue

### UC072. Jobs wait in a queue in submit order; there are no priorities
- User does: three jobs submitted while no node can hold their workers; then a node joins.
- Expected: `status = "queued"` until leased; leased in submit order when room appears; a
  job whose worker no node can hold stays queued only until planning shows rows to compute,
  then fails naming the worker (UC041). The API has no priority option (`fieldgraph.pyi`
  `p.run`), so none is added (AGENTS rule 5).
- Data moves: none while queued.
- Requests, step by step: on node join: leases (½ each, in parallel).
- Counts: 1 lease per job.
- Invariants / owner rules: 35; AGENTS rule 5.
- Today's code: **wrong order**: `lease_waiting` walks a `HashMap` (`server/nodes.rs:301–319`),
  so waiting jobs are leased in hash order, not submit order.
- Target module: coordinator (queue ordered by submit time).
- Covered by test: none: new test needed: `test_queued_jobs_are_leased_in_submit_order`.

---

## N. Seeing what happens

### UC073. `fg wait` exit codes
- User does: `fg wait J`, `fg wait J --timeout 5`.
- Expected: prints `{"job", "status", "error"}`; exit 0 `succeeded`, 1 `failed` or
  `cancelled`, 2 still `queued`/`running` after the timeout, 3 `partial`. A cancel in
  progress is not an end: with `--timeout` it exits 2, never 1, until the job is `cancelled`.
- Data moves: none.
- Requests, step by step: dial (3); `wait` (½); reply at the end or the timeout (½).
- Counts: 4 RTT client ↔ coordinator from a fresh process: T1 0.6 s + wait.
- Invariants / owner rules: 38.
- Today's code: `apps/fg/src/lib.rs:752–767`: any status other than the four maps to exit 1
  (`_ => exit(1)`). **Gap in the target**: `redesign-step4.md` §4.5 adds a durable
  `cancelling` status, which is not in `fieldgraph.pyi`'s status list and would exit 1 while
  the job still runs. This file's decision: keep the cancel flag durable and keep the visible
  status `running` until `cancelled` (no new status value). Decided the same way in
  interfaces.md §4.7 (`jobs`), §5.7 (K-K6): the flag is appended to `jobs.json` only; the
  catalog gets no new status value.
  A connection error also exits 1 today (unverified: `anyhow` error exit code in `main`).
- Target module: CLI; coordinator (status).
- Covered by test: `tests/test_jobs.py::test_fg_wait_waits_for_a_job_to_end_and_exits_with_its_outcome`;
  new test needed: `test_fg_wait_on_a_job_being_cancelled_exits_2_after_its_timeout`.

### UC074. `job.logs(follow=True)` streams worker output
- User does: `for line in job.logs(op=train, follow=True): print(line)`.
- Expected: every stdout/stderr line of the op's calls once, in time order, including bytes
  C extensions write to fds 1 and 2; the iterator ends when the job ends; lines appear
  within one commit cycle of being printed (`fg.logs` rows commit in the same wave as their
  data, `redesign-step4.md` §4.4).
- Data moves: worker → node (`Log` over shm); node → coordinator (inline in publishes);
  coordinator → store; client ← data node (SQL).
- Requests, step by step: per poll: `sql` over the data connection (1) filtered by `time >
  last seen`; between polls the client waits on `wait(job, timeout)` (1, ends early at the
  job's end).
- Counts: per poll 2 RTT; lines visible ≤ `commit_interval` (10 s) + wave (2 coordinator ↔
  store RTT) after they are printed.
- Invariants / owner rules: 39; memory `ui-scale` (no O(rows) per refresh).
- Today's code: **O(lines) per poll**: `python/fieldgraph/project.py:146–160` re-reads every
  line of the job each 0.2 s (`seen` slices in Python), so a job with 10⁶ log lines reads
  10⁶ lines per poll.
- Target module: Python API (`Job.logs`).
- Covered by test: `tests/test_jobs.py::test_logs_are_captured_per_job`,
  `::test_logging_output_is_captured_per_op`, `::test_ops_sharing_a_process_keep_their_own_log_lines`,
  `::test_a_process_worker_logs_what_is_written_to_its_file_descriptors`; new test needed:
  `test_logs_follow_reads_only_new_lines_each_poll`.

### UC075. `job.progress()` while the job runs
- User does: `job.progress().to_pandas()` every second.
- Expected: per op rows done, cached, pending, failed, throughput, workers; numbers at most
  one second old on a cluster (nodes send progress once per second); counters add up for
  views and calls.
- Data moves: node → coordinator (progress); coordinator → client.
- Requests, step by step: `progress` (1, client ↔ coordinator); answered from memory.
- Counts: 1 RTT per call: T1 0.15 s; staleness ≤ 1 s + ½ RTT node ↔ coordinator.
- Invariants / owner rules: `redesign.md` §5 I ("progress from one source").
- Today's code: progress per op per batch with a reply (`redesign-requests.md` §2.2, O4:
  a batch waited on a progress reply).
- Target module: node (progress once per second, never awaited); coordinator.
- Covered by test: `tests/test_jobs.py::test_progress_reports_per_op`,
  `::test_progress_shows_rows_pending_while_they_compute`, `::test_progress_of_a_running_source`,
  `::test_progress_counts_add_up_for_views_and_calls`.

### UC076. `fg ui` on a cluster
- User does: `FG_CLUSTER=… FG_TOKEN=… fg ui --project speech --port 0`, opens the URL.
- Expected: one line with the URL and a token; the graph of the job with live counters,
  rows/s and hits; machines and worker tags from `fg.nodes` and `fg.workers`; requests
  without the token get 403; on 127.0.0.1, a foreign `Host` gets 403. Each refresh costs no
  work in proportion to rows (sizes cached per table version, samples of 200 rows).
- Data moves: `/progress` and `/graph` from the coordinator; `/sizes`, `/storage`, `/sample`,
  `/source`, `/sql` from a data node.
- Requests, step by step: per second: `/progress` → `progress` (1, ui ↔ coordinator); per
  5 s: tags (`fg.nodes`, `fg.workers`: catalog SQL on the coordinator, 1); per popup: `/sql`
  through a data node (1 when connected).
- Counts: ≈ 1.2 coordinator requests per second per open page.
- Invariants / owner rules: memory `ui-scale`.
- Today's code: `docs/features/ui.md:279–323`. Nothing wrong found.
- Target module: `crates/ui`.
- Covered by test: `tests/test_ui.py::test_ui_counters_are_live_while_a_job_runs`,
  `::test_ui_answers_only_requests_with_its_token_and_host`,
  `::test_ui_listening_beyond_loopback_answers_any_host_with_the_token`,
  `::test_ui_serves_the_graph_a_job_ran_and_its_counters`.

### UC077. `fg graph` and the metrics viewer on a cluster
- User does: `fg graph --cluster fg://c:7333 --project speech`; `fg graph … J --rows 2`; the
  metrics viewer's graph view calls the coordinator's `graph` and `progress`.
- Expected: the JSON of every definition with each box's latest `run`, or with `J` its
  definitions, `status`, `error` and per-op counters; the same JSON for the same
  definitions; an empty project gives empty lists.
- Data moves: catalog rows (`job_graphs`) on the coordinator; with `--rows`, the first rows
  of each stored table, which the coordinator does not hold.
- Requests, step by step: dial (3); `graph` (1). With `--rows N`: unverified: the coordinator
  reads no table bytes (`tests/test_workers.py::test_the_coordinator_reads_no_table_or_blob_bytes`),
  so the rows must come from a data node (1 more); read `server/calls.rs:565–572`.
- Counts: 4–5 RTT: T1 0.6–0.75 s.
- Invariants / owner rules: AGENTS req. 31 (boxes); `docs/features/graph.md`.
- Today's code: `crates/coordinator/src/diagram.rs`; `server/calls.rs:565`.
- Target module: graph diagram; coordinator.
- Covered by test: `tests/test_graph.py::test_fg_graph_gives_the_definitions_and_what_a_job_ran`,
  `::test_fg_graph_shows_what_never_ran`, `::test_p_diagram_is_the_plan_as_fg_graph_gives_it`;
  the metrics viewer is outside this repo (no test here).

---

## O. Disk, memory and worker crashes

### UC078. A node's disk fills (`FG_DISK_CACHE`, `ENOSPC`)
- User does: `fg node` with `FG_DISK_CACHE=3GB` on a disk ~99% full (memory
  `local-node-disk-cache`); a job reads 17k audio blobs and writes more.
- Expected: the node keeps its data caches (blobs, Lance blocks, bundles of ended jobs)
  within `FG_DISK_CACHE`, least recently used first, `disk_cache=True` tables last; envs and
  images go only when the disk has under 10% free; pinned: blobs waiting for commit, files
  being handed to a reader, envs in use, bundles of running jobs. A spill that would pass
  the budget pauses its writer with a reason in `fg.edges` (`redesign-step4.md` §3.1, §3.3).
  A real `ENOSPC` fails the job with the OS error's text, never "batching queue stopped", and
  never hangs.
- Data moves: evicted blobs are fetched again from a peer or the store when read.
- Requests, step by step: re-fetches only: 1 + ⌈size / 8 MiB⌉ store GETs or a peer fetch per
  evicted blob read again.
- Counts: 0 extra requests while the working set fits; else one fetch per re-read blob.
- Invariants / owner rules: 29; `redesign.md` §5 G; rule 12; memory `local-node-disk-cache`.
- Today's code: one budget swept every minute (`crates/node/src/budget.rs:58`, `RECENT`
  600 s at `:15`); `ENOSPC` text not built: `crates/node/src/batching.rs:111–113` still says
  "batching queue stopped" (`redesign-step3.md:57`).
- Target module: node (disk budget, spill).
- Covered by test: `tests/test_workers.py::test_a_node_keeps_its_caches_within_one_disk_budget`,
  `::test_outputs_without_disk_cache_leave_the_node_once_uploaded`; new test needed:
  `test_a_full_disk_fails_the_job_with_the_os_error` (a small tmpfs as `FG_NODE_DIR`).

### UC079. A worker is OOM-killed
- User does: `p.worker("w", ops=[embed], memory="2GB")`; `embed` is a `batch=` op whose big
  batches exceed 2 GB; separately a streaming call that is OOM-killed twice at the same read
  positions.
- Expected: the batch is split by the op's queue until it fits (about log₂ n calls); each kill
  writes an `fg.logs` line naming the worker, its `memory=`, the cgroup's peak and the hint to
  raise `memory=`; a row too big alone fails with `OutOfMemory` in `fg.errors`; the job is
  `partial`. The stream fails with `OutOfMemory`, naming the call. The node runtime is never
  the one killed (`oom_score_adj` 800 for workers).
- Data moves: the split batches go again over shm.
- Requests, step by step: none on the network; restart after 0.1 s doubling to 5 s.
- Counts: 0 network requests; ≤ ⌈log₂ batch⌉ extra calls.
- Invariants / owner rules: `redesign.md` §5 J (ONNX OOM recognised too); 26 (a failed cell
  has no cache entry).
- Today's code: `docs/features/workers.md:387–397`; ONNX's message not matched
  (`inprocess.py:342`, reproduced in step 0).
- Target module: node (worker pool), Python worker.
- Covered by test: `tests/test_workers.py::test_an_oom_killed_batch_is_split_until_it_fits`,
  `::test_a_stream_oom_killed_twice_at_one_point_fails`, `::test_process_workers_get_cgroup_limits`;
  `tests/test_redesign_repro.py::test_an_onnx_out_of_memory_batch_is_split` (xfail today).

### UC080. A worker process crashes and restarts
- User does: an op that calls `os._exit(1)` on its first attempt for some rows.
- Expected: the batch in flight is sent again to another process or to the restarted slot,
  up to `retries`; rows commit once; after the attempts, rows go to `fg.errors` as
  `WorkerDied`. A worker whose child still holds its socket is detected (the node kills the
  scope).
- Data moves: the batch again over shm.
- Requests, step by step: none on the network.
- Counts: 0 network requests; restart delay 0.1 s doubling to 5 s.
- Invariants / owner rules: 34, 46.
- Today's code: `docs/features/workers.md:384–391`. Nothing wrong found.
- Target module: node (worker pool).
- Covered by test: `tests/test_workers.py::test_killed_worker_restarts_and_rows_commit_once`,
  `::test_a_killed_worker_whose_child_holds_its_socket_restarts_and_its_batches_run`;
  `tests/test_actors.py::test_a_killed_process_resends_without_duplicates`.

---

## P. Clients that die

### UC081. The client dies while its job runs
- User does: `p.run(t.y)` then the client process is killed (`kill -9`), on a cluster and in
  test mode.
- Expected: on a cluster the job keeps running and ends on its own; a new client sees it in
  `fg.jobs` and can `p.job(id).wait()`. In test mode the client is the runtime: when a
  process next opens the store, the job is set `failed` with an `fg.errors` row
  `ClientDied`.
- Data moves: none from the client.
- Requests, step by step: cluster: none extra; a new client: dial (3), `wait` (½), reply (½).
  Test mode: local.
- Counts: cluster 0 extra on the job's path.
- Invariants / owner rules: `redesign.md` rule 12 ("a dead client never orphans a job"); 35.
- Today's code: test mode `crates/coordinator/src/host.rs:1190–1215` (`ClientDied`).
- Target module: coordinator (jobs owned by the cluster); test-mode runtime.
- Covered by test: `tests/test_jobs.py::test_jobs_of_a_killed_test_mode_client_end_failed`;
  cluster: new test needed: `test_a_cluster_job_ends_after_its_client_is_killed`.

### UC082. The client dies with actor calls in flight
- User does: 20 `env.step(a)` calls sent (Futures pending); `kill -9` the client.
- Expected: the calls already sent are answered and committed in the call log; a new handle
  catches up from the log (`resume=`), with no call run twice.
- Data moves: client → node (calls over the data connection); the node publishes the call log.
- Requests, step by step: each call ½ client → node; replies are dropped with the
  connection; the call log is published beside (§6d M), `resume=` replies per §6d N.
- Counts: per call 2 steps without `resume=` (1 RTT, T1 0.15 s + compute); 6 steps with it
  (½ + ½ + 1 + 1 + ½ + ½ = 4 RTT, T1 0.60 s + compute; T2 0.075 + 0.075 + 0.02 + 0.02 +
  0.075 + 0.075 = 0.34 s). §6d N states 0.45 s for the same 6 steps; its own steps add to
  0.60 s at 150 ms.
- Invariants / owner rules: 21; design §3.11.
- Today's code: `tests/test_actors.py:712`. Nothing wrong found.
- Target module: stage driver (actors), publish.
- Covered by test: `tests/test_actors.py::test_a_client_that_dies_leaves_its_calls_committed`.

---

## Q. Version skew

### UC083. A node on another fieldgraph version
- User does: `fg update 0.5.1` with the owner token while m2 holds a `follow=True` job; a
  new node joins on 0.5.0.
- Expected: the coordinator installs 0.5.1 and restarts (UC021); nodes poll `update` every
  5 s and update once they hold no work; m2 updates only after its follow job ends; a node
  on another version gets no new job or lease but still serves queries, uploads and blobs;
  a job that finds only nodes on other versions waits, and the coordinator logs a warning
  naming them; `fg.nodes.version` shows each node's version.
- Data moves: none.
- Requests, step by step: `update` (1, client ↔ coordinator); per node one `update` poll
  every 5 s (1, beside the path); after restart, rejoin (dial 3).
- Counts: n poll requests per 5 s.
- Invariants / owner rules: memory `cluster-frozen-build`; `docs/features/workers.md` "Updates".
- Today's code: `crates/coordinator/src/server/version.rs:22–52`.
- Target module: coordinator, node (update).
- Covered by test: `tests/test_workers.py::test_work_goes_only_to_nodes_on_the_cluster_version`.

### UC084. Two versions with different protocols talk during an update
- User does: during an update, a 0.5.1 coordinator and a 0.5.0 node whose message types
  differ.
- Expected: the `Hello` carries the protocol version; a peer whose protocol differs gets one
  `Error` naming both versions and is offered only the `update` call, so no message is
  misread. Nothing hangs; the node updates and rejoins.
- Data moves: none.
- Requests, step by step: dial (3), refused `Hello` (in step 3), `update` (1).
- Counts: 4 RTT.
- Invariants / owner rules: 35; AGENTS rule 11 (fail loudly).
- Today's code: **gap**: "Processes on two versions talk to each other during an update.
  Nothing checks that the two speak the same protocol" (`docs/features/workers.md:485–486`).
- Target module: protocol (`Hello`).
- Covered by test: none: new test needed: `test_a_peer_on_another_protocol_version_gets_one_error`
  (Rust, `crates/protocol`).

---

## Open items found while writing these cases

Each is on a path above and is settled before coding, not guessed:

| # | Item | Case | Source |
|---|---|---|---|
| K1 | Node loss starts G only after a coordinator restart; a dropped node connection re-leases at once | UC007 | `server.rs:715–717`, `server/nodes.rs:227–269` vs `redesign-step4.md` §4.5. Decided: interfaces.md §5.6 (the grace applies to every lost connection) |
| K2 | Losing the home node of a split job fails it `NodeLost`; the target restarts only its stages | UC010, UC016 | `server/nodes.rs:248–287` |
| K3 | A cut between two nodes that both reach the coordinator has no rule in the design | UC029 | `redesign-step4.md` §4.5 covers only coordinator-side loss. Decided: interfaces.md §5.6 "Node lost" step 4 (`Progress.edges_down`) |
| K4 | A stopped (SIGSTOP) node is not detected by TCP; the target needs lease liveness from progress | UC020 | `docs/features/workers.md:382–383`. Decided: interfaces.md §5.6 (no `Progress` for `DEAD_PEER` + grace) |
| K5 | Store waits (node ↔ store, coordinator ↔ store) need a deadline and a reason | UC030, UC031 | `redesign.md` rule 12. Decided: interfaces.md §2.1 `Retry::STORE` deadline |
| K6 | `cancelling` would be a new status value and `fg wait` would exit 1 on it | UC073 | `redesign-step4.md` §4.5; `apps/fg/src/lib.rs:765`. Decided: interfaces.md §4.7, §5.7 (no `cancelling` status) |
| K7 | Queued jobs are leased in hash order | UC072 | `server/nodes.rs:301–319`. Decided: interfaces.md §4.1 (`jobs.json` keeps `submit_order`) |
| K8 | `job.logs(follow=True)` reads every line each 0.2 s | UC074 | `python/fieldgraph/project.py:146–160` |
| K9 | §6c has no cap for `secret`, `check_peer`, `check_ticket`, `store_credentials` requests | UC062, UC064, UC068, UC063 | `redesign-requests.md` §6c |
| K10 | No protocol version check between processes | UC084 | `docs/features/workers.md:485–486`. Decided: interfaces.md §3.2 `Hello.protocol` |
| K11 | `jobs.json` rewritten whole on every job change | UC071 | `server.rs:440–450` |
| K12 | A restarted coordinator does not know fragment leases | UC022 | `docs/features/workers.md:417–420` |
| K13 | Docs disagree: relay wait 3 s vs 1 s; token revoke "not implemented" vs listed | UC032, UC059 | `docs/features/workers.md:54`, `docs/design.md` §6; `docs/features/auth.md:158` |
| K14 | Docker kill and k3s pod delete are untested | UC038 | `crates/node/src/docker.rs:57–61`, `:138` |
| K15 | The 49 KB lease paid slow start; leases at 100 nodes must stay within the first TCP window | UC069 | `redesign-requests.md` O6 |
| K16 | `test_continuous_dedup_resumes_from_its_last_yield_after_a_node_kill` fails with `VersionGone` | UC012 | `~/fieldgraph-handoff/correctness-backlog.md:97` |

## New tests named above

UC003 `test_a_cluster_without_tokens_refuses_a_client_from_another_machine`; UC006
`test_a_cold_worker_start_shows_its_reason_and_overlaps_the_input_read`; UC007
`test_sim_a_short_link_drop_keeps_the_nodes_leases`; UC010
`test_sim_a_1_to_n_call_killed_mid_call_leaves_exactly_its_new_children`; UC012
`test_sim_a_resume_trainer_on_a_killed_node_resumes_from_its_last_committed_yield`; UC013
`test_sim_an_upstream_node_killed_leaves_a_trainer_on_another_node_running`; UC016
`test_sim_the_node_running_an_n_to_1_call_dies_and_the_job_succeeds`; UC017
`test_an_actor_resume_reply_survives_a_node_kill`; UC019
`test_a_node_killed_right_after_its_last_publish_ends_the_job_without_a_re_lease`; UC022
`test_sim_a_job_on_three_nodes_keeps_its_leases_across_a_coordinator_restart`; UC023
`test_a_publish_committed_before_a_coordinator_crash_is_acked_not_committed_again`; UC024
`test_a_node_rejoining_with_a_job_leased_again_elsewhere_stops_it`; UC027
`test_sim_a_client_cut_off_for_20_s_gets_its_jobs_end`; UC029
`test_sim_a_cut_between_two_nodes_heals_and_the_edge_resends_without_duplicates`,
`test_sim_a_long_cut_between_two_nodes_moves_the_reader_or_fails_naming_both`; UC030
`test_sim_a_node_cut_from_the_store_waits_with_a_reason_and_resumes`; UC031
`test_sim_a_coordinator_cut_from_the_store_commits_after_the_cut`; UC033
`test_cancel_of_a_queued_job_ends_it_at_once_and_leases_nothing`; UC036
`test_a_cancelled_run_on_two_nodes_writes_each_fragment_once_and_the_rerun_computes_the_rest`;
UC037 `test_a_cancel_during_the_last_commit_wave_ends_cancelled_with_its_data_committed`;
UC038 `kills_a_container_through_the_engine_api`, `deletes_a_pod_through_the_kube_api`; UC047
`test_sim_three_ops_on_three_nodes_push_without_a_request_per_batch`; UC050
`test_a_second_job_on_a_node_runs_no_env_check_subprocess`; UC055
`test_a_code_edit_uploads_only_the_changed_bundle_and_no_edit_uploads_nothing`; UC056
`test_an_unchanged_tree_runs_no_git_subprocess`; UC057
`test_the_first_token_makes_every_connection_need_one`; UC063
`test_lease_credentials_are_refreshed_before_they_expire`; UC064
`test_a_secret_is_asked_once_per_job_and_node`; UC067
`test_sim_two_jobs_writing_one_table_commit_once_per_cycle`; UC068
`test_queries_of_many_clients_go_to_every_data_node`; UC069 and UC071
`benches/coordinator_scale.py`; UC070
`test_sim_many_publishes_of_one_table_make_one_commit_in_flight`; UC072
`test_queued_jobs_are_leased_in_submit_order`; UC073
`test_fg_wait_on_a_job_being_cancelled_exits_2_after_its_timeout`; UC074
`test_logs_follow_reads_only_new_lines_each_poll`; UC078
`test_a_full_disk_fails_the_job_with_the_os_error`; UC081
`test_a_cluster_job_ends_after_its_client_is_killed`; UC084
`test_a_peer_on_another_protocol_version_gets_one_error`.

## Consistency pass 2026-11-25

Aligned with interfaces.md and redesign-requests.md (README "Which file wins"):

- UC010, UC047: each node publishes its own op's cells (interfaces §4.2 "Who writes"), no push
  back to the fragment holder.
- UC047: path F with one `DataReplacement` per op field set in sequence: 13 steps, 27 store
  requests, T1 1.50 s, T2 0.74 s (requests §6d F, §6g LJ016), instead of 9 steps, 0.90 s.
- UC067: one `Append` per cycle, no per-cycle `Merge`; "≤ 3 commits per cycle" noted as
  superseded by one transaction per kind (interfaces §5.3).
- UC069, UC070: ≤ 485 fragments of up to 2^21 rows per 1B rows at rest, manifest ≤ 448,880 B, leases
  ≤ 14 KB with `LeaseMore`, commit pacing (interfaces §4.2, §5.3, §9.3).
- UC073 and open item K6: no `cancelling` status; the cancel flag lives in `jobs.json` only.
- Open items K1, K3, K4, K5, K7, K10: marked decided where interfaces.md decides them.
- Commit-log mentions are all "Today's code" and stay.

