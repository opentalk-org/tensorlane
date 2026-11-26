# Notes digest: every requirement, decision, invariant, rejected design and known bug

Scope: this file collects what the owner has recorded across the repo and the owner notes, so
the rewrite loses none of it. It is a digest, not a design. Every line names its source.
Nothing here was run; all facts come from reading files (2026-11-25).

Source abbreviations used on every line:

| Short | File |
|---|---|
| INV | `~/projects/fieldgraph/invariants.md` (owner's own list, mtime 2026-11-24) |
| AG | `~/projects/fieldgraph/AGENTS.md` (`CLAUDE.md` is a symlink to it) |
| DES | `~/projects/fieldgraph/docs/design.md` |
| ARCH | `~/projects/fieldgraph/docs/architecture.md` |
| PYI | `~/projects/fieldgraph/python/fieldgraph/__init__.pyi` (byte-identical to `docs/api/fieldgraph.pyi`, checked with `cmp`) |
| F/x | `~/projects/fieldgraph/docs/features/x.md` |
| RD | `~/projects/fieldgraph/redesign.md` (2026-11-24) |
| RB | `~/projects/fieldgraph/redesign-baseline.md` (2026-11-24) |
| RS0..RS4 | `~/projects/fieldgraph/redesign-step0.md` .. `redesign-step4.md` (2026-11-24) |
| RR | `~/projects/fieldgraph/redesign-requests.md` (2026-11-25, newest plan file) |
| BEN | `~/projects/fieldgraph/benches/README.md` |
| DAG | `~/projects/fieldgraph/docs/comparisons/dagster.md` |
| SK | `~/projects/fieldgraph/skills/fieldgraph/` (SKILL.md and references/) |
| M:x | `~/.claude/projects/-home-coder-projects-fieldgraph/memory/x.md` |
| CB | `~/fieldgraph-handoff/correctness-backlog.md` (mtime Nov 13) |
| FRD / FRI | `~/fieldgraph-handoff/fast-rewrite-design.md` / `fast-rewrite-invariants.md` (Nov 14) |
| FCD / FCI | `~/fieldgraph-handoff/fast-commit-design.md` / `fast-commit-inventory.md` (Nov 13) |
| FD / FDN | `~/fieldgraph-handoff/fast-design.md` / `fast-design-narrow.md` (Nov 13) |
| RCP / RCR | `~/fieldgraph-handoff/request-count-proposal.md` / `request-count-review.md` (Nov 13) |
| CSD / CSG | `~/fieldgraph-handoff/cell-storage-decision.md` / `cell-storage-gates.md` (Nov 13) |
| RW1 / RW2 | `~/fieldgraph-handoff/rework-proposal.md` / `rework-proposal-v2.md` (Nov 9) |
| WD | `~/fieldgraph-handoff/writers-design.md` (Nov 10) |
| SR | `~/fieldgraph-handoff/speed-report-2026-11-13.md` |
| PAS | `~/fieldgraph-handoff/PLAN-actors-streaming.md` (Oct 23) |
| WB | `~/fieldgraph-handoff/WORKER-BRIEF.md` (Oct 26) |
| US | `~/fieldgraph-handoff/user-stories.md` (Nov 9; no copy exists in the repo, see §6) |
| UC | `~/fieldgraph-handoff/use-cases.md` (Nov 13) |
| RP | `~/fieldgraph-handoff/reorg-plan.md` (Nov 24) |
| ACF / ACA | `~/fieldgraph-handoff/acceptance_checklist.frozen.md` / `acceptance_checklist.actors.md` (Oct 23) |
| ACC | `~/fieldgraph-handoff/acceptance/*.md` and `validation/*.md` |
| GIT | `git -C ~/projects/fieldgraph log` (400 commits, 2026-11-05 .. 2026-11-25), cited by hash |

Line numbers are `file:line`; `§` is a section of that file.

---

## 1. Invariants

### 1a. invariants.md (the owner's list)

`invariants.md` lines 1–20 are unnumbered bullets; they are numbered here I1–I20 by line. Each
line: the invariant, then what in a rewrite would break it.

- I1 (INV:1) Store metrics through the general framework, no special handling. Breaks if the rewrite adds a metrics type, table or API; metrics must be ordinary yields of a training op (`t.of(T)`), DES:1736, ACF C-REQ-001.
- I2 (INV:2) Store checkpoints through the general framework. Breaks if checkpoints get a special type or path; they are yielded files (blobs) plus `resume=`, DES:1079-1093.
- I3 (INV:3) Store history of runs/training/processing: what ran, checkpoint, step, config, code (git commit), what data. Breaks if `fg.jobs` (git_commit, git_dirty_hash, bundle, inputs), `fg.calls` (args, cursor) or `_cursor` are dropped or stop being written on the fast path, PYI:369-378.
- I4 (INV:4) Serve data with SQL. Breaks if `p.sql`/`fg sql`/views stop reading committed versions or system tables, or if the client starts holding data, DES:630-702.
- I5 (INV:5) Process data with smart cache and smart networking (local, other machines, parallel) for any Python function or class, stateless or stateful. Breaks if per-cell caching, local-first routing (DES:1153-1154), class ops with `init=` or async ops are lost.
- I6 (INV:6) Run jobs: training and data processing. Breaks if long streaming calls (trainers) or `follow=True` continuous jobs lose their place in the same runner.
- I7 (INV:7) Ultrafast, Rust wherever possible. Breaks if the hot path (probe, commit, transport, batching) moves into Python or adds per-row round trips; the 75–80% floor target applies (M:performance-target-80pct).
- I8 (INV:8) Resilient to failures and crashes. Breaks if a rewrite loses exactly-once results under kill -9 (ACF C-EXEC-032), cancel durability (CB v0.4.0 #8), rejoin handling (GIT 4796c2b6, 0d1384f6) or resume from the last yield.
- I9 (INV:9) Batching and dynamic batching. Breaks if `fg.Batch(max_items, max_cost, cost, max_wait_ms)`, OOM halving (F/batching:19-29) or bad-row bisection (GIT 15f96969) is lost.
- I10 (INV:10) Smart reprocessing, processing more, streaming. Breaks if appended rows recompute old rows, if coverage (RD rule 9) is lost, or if streams continue/rewind wrongly (DES:560-566).
- I11 (INV:11) Training returns outputs of any type during training (metrics, checkpoints); no special training features; training reads its data as a stream. Breaks if yields only commit at call end (FRI #20: metrics must commit while training runs) or a trainer must load all data first.
- I12 (INV:12) Scales to 10–100 machines and 50M–1B objects. Breaks with any per-row coordinator state, any O(rows) work per job or per refresh, any table-wide scan to find new rows (AG rule 7, M:ui-scale, RD rule 9).
- I13 (INV:13) Data stream first: the full pipeline streams, never step by step. Breaks if a step waits for its upstream's commit or completion (RD rule 3: "A reader inside the job never waits for a commit", RD:142).
- I14 (INV:14) Designed around generalization; no predefined fields for training. Breaks if the rewrite adds named fields or types (ACF C-REQ-014 greps for `class Metric|Checkpoint|Audio|Model`).
- I15 (INV:15) Every worker is a process speaking one shared protocol; under it the transport is network or something more efficient; possibly one process per machine coordinating shared memory and network. Breaks if workers talk to the coordinator (ACF C-WRK-015), or if shm/unix/TCP stop being chosen per connection (DES:1126-1133).
- I16 (INV:16) One-to-many, many-to-many (different counts), many-to-one jobs. Breaks if the six signature shapes (PYI:59-64) are reduced.
- I17 (INV:17) Update a function without recomputing data (silent code update). Breaks if `p.run(keep=[op])` is removed or the kept key is not taken from the code that computed the column (M:keep-approved; GIT c4c53162, 911fcfbb, c7b0a35d).
- I18 (INV:18) Fast boot and start of processing. Breaks if planning reads rows, envs build for cached ops, or submit takes several round trips (RD rule 11; RB: boot 6.17 s first row at 150 ms today).
- I19 (INV:19) Fieldgraph builds fast. Breaks if the rewrite drops the debug dylib (`crates/deps-dylib`), mold, or the few-test-targets rule (AG:217-258), or makes files over 2000 lines (GIT 3dc1bda1).
- I20 (INV:20) Column-based so only needed columns recompute. Breaks if a column recompute rewrites whole rows or whole tables (CSD: in-place rewrite 29 rows/s at 1B rows, 38 GB per commit), or if adding a column reruns other columns.
- Happy stories (INV:22-29): YouTube scrape → … → TTS trainer; many HF datasets into one common format reusing the same pipeline; HF emotion datasets → F0 features → voice and style classifiers; models + voice references → calibration → benchmarks → results; G2P training with an RL loop (diagram INV:31-233). Breaks if any of these needs an API it does not have; AG:111-120 makes them acceptance workflows (requirement 32).
- Diagram rule (INV:231-233): all shared audio stages retain source metadata, transcripts, prompts and MOS when available; repeat the dataset-N branch per HF dataset. Breaks if writers/union tables drop extra source columns (writer columns match by name, missing ones are NULL, PYI:117-120).

### 1b. Requirements 1–32 in AGENTS.md (owner's binding list, same content widened)

"A change that breaks one is wrong, however much simpler it makes something else" (AG:57-58).

- R1–R3 store metrics, checkpoints, history incl. git commit and data read (AG:61-64). Break: as I1–I3.
- R4 SQL (AG:65). R5 smart cache/networking, any function, stateless or stateful (AG:66-67). R6 run jobs (AG:68).
- R7 ultrafast, Rust (AG:69). R8 resilient (AG:70). R9 batching, dynamic batching and collating (AG:71).
- R10 smart reprocessing, more data, streaming (AG:72). R11 any-type outputs during training, no training features, data as a stream (AG:73-74).
- R12 10–100 machines, 50M–1B objects (AG:75). R13 stream first (AG:76). R14 no predefined fields (AG:77-78).
- R15 stable API; a use case that does not fit is fixed in the model, not the API (AG:81-82). Break: adding an option to fix a use case (AG coding rule 5).
- R16 no thousands of APIs, no artificial primitives (`fg.latest`, snapshot or `at` params, explode or group nodes) (AG:83-84).
- R17 SQL over Python helpers (AG:85). R18 simple internals; complexity causes performance problems (AG:86-87).
- R19 one shared protocol, per-connection transport (AG:88-89). R20 workers defined in code, not one per GPU/CPU slot (AG:90).
- R21 client never materializes data; `p.get` and `Future.result` are the exceptions (AG:91-92). Break: returning rows to the client from `p.run` or a progress call.
- R22 functions 1→1, 1→N, N→M, N→1 from the signature (AG:93). R23 nodes group into one input→output node (`@fg.graph`) (AG:94).
- R24 a run computes only what is asked; new audio before finetuning needs the processing listed; a changed training config reruns only training; data someone else added is not used unless its processing is listed (AG:94-97).
- R25 cache controllable, adding data keeps cache valid, reruns store no N copies (AG:98-99).
- R26 changes that cannot change results (batch size, placement, unrelated code, unrelated package env) never invalidate the cache; op versions follow code and packages automatically; nobody writes a version (AG:100-102).
- R27 long-lived bidirectional nodes (agents) and feedback loops (`train_A(A,B)` with `train_B(A,B)`, RL players with a trainer) (AG:103-105).
- R28 node libraries are ordinary Python packages (AG:106). R29 hosted training: client calls `train_tts()` that runs on the owner's infra via one coordinator; data in the client's or owner's bucket (AG:106-108).
- R30 plain processes, Docker or k3s, sharing a uv cache (AG:109). R31 markdown diagrams as boxes, never Mermaid (AG:110).
- R32 acceptance workflows with one API: the YouTube → TTS chain plus ASR features → training → WER/CER → export; many HF datasets; train/finetune/evaluate; dataset prep with and without a human; processing on the training host vs distributed (AG:111-120).

### 1c. Core rules of the redesign (RD §3, 2026-11-24)

- Rule 1 cell: "A result depends only on its key; one key has one value" (RD:127-130). Break: `_pos` from arrival order (one key, two values for N→1 over a union) (RD:389-390); a sliced refresh not tombstoning keys (RS1 §2.4).
- Rule 2 op version: Fieldgraph-owned options (`batch`, `concurrency`, `retries`, `timeout`, `workers`, `count` outside DDP, `by`) are not in the key; user args always are, `device` included; packages come from the worker env (uv lock or image digest) (RD:131-139).
- Rule 3: a reader inside the job never waits for a commit (RD:142; GIT 13caa5f0).
- Rule 4: committed cells stay valid whether or not their inputs committed; "Durability is ordered, readers are not"; a commit carrying a cursor, a `resume=` yield or a call's end commits after the input rows it covers, so `_cursor`, resume and `FOR VERSION AS OF '<call>'` always name rows that exist (RD:151-155).
- Rule 4 cont.: after a crash a step recomputes only cells with no committed key; `_pos` from the producer's reserved ranges; unions and writer tables order by writer, then each writer's own order (RD:155-160).
- Rule 5 views (RS2 §2): driving input; keyed, lookup and live relations; set-based list = GROUP BY, DISTINCT, aggregates, windows, ORDER BY, LIMIT, WITH over live, UNION, derived table over live, outer/anti joins of two in-job inputs.
- Rule 6 run rule as approved in RW2 (RD:172-175): table target = whole dataset; nothing upstream runs unasked; code-stale upstream is a planning error naming the fixing run; editable tables read at latest; `limit=` per root; a graph output runs the inner steps it reads.
- Rule 7 resources (RD:176-189): planning reads only catalog metadata and coverage; an op with nothing to compute needs no worker or host; a fully cached run needs no GPU host; policy errors before anything runs; DDP placed with all ranks at once; worker released when all its ops reach end of input, "never on an empty queue"; idle class-op processes stay 5 min; `gpu>=1` takes whole devices via `CUDA_VISIBLE_DEVICES`, fractions pack by memory inside one device.
- Rule 8 slices: partial work is always a slice of `_id`s; `refresh={op: slice}` evaluated at job start; streaming, N→1 and DDP calls refresh whole; replaced keys tombstoned in `cache:<op>` (RD:190-201).
- Rule 9 coverage: per (column, fragment), written beside each commit; a 1B-row table with nothing new costs a metadata read; 1,000 new rows cost 1,000 rows; no content hashes, no stable row ids (RD:202-225). "Cell keys stay the truth: coverage only says where they cannot have changed" (RD:225); losing coverage "costs a reread and never a wrong hit" (RS1 §2.2).
- Rule 10 no idle round trips: pipelined requests, windows sized to bandwidth × latency, push never poll, one-message lease and stage end, sequential round trips per job a constant per case (RD:226-235).
- Rule 11 boot: client caches op-code hashes, parsed `uv.lock` and git state per file content on disk; coordinator plans from memory; index builds and cache snapshots in background; envs checked once per lock/digest; worker starts only when coverage shows uncovered rows; first rows dispatched before input is fully listed (RD:236-247).
- Rule 12 waits: every wait shows a reason; a wait on work has a deadline, a wait on outside input has none; a dead client never orphans a cluster job; test mode keeps `ClientDied` (RD:248-252).
- Requests invariants (RR): coordinator "never sits between two steps, and is the only writer of Lance versions" (RR:52-55); each byte crosses each link at most once; sequential requests are "a constant per graph … never per row, batch, file or table" (RR §6b); one `Pipe` for every link, no per-link read-ahead/retry/window code (RR §6f).

### 1d. fast-rewrite-invariants.md (53 invariants from 113 rejecting reviews)

Each line: the invariant (FRI line 9+n), then the symptom if broken.

1. Unlisted steps and editable tables read at job-start versions. Break: inputs drift mid-job.
2. Every read sees every earlier commit, across compaction, restart, re-lease. Break: missing rows.
3. `FOR VERSION AS OF '<job>'` = job input or output version. Break: wrong pin.
4. `FOR VERSION AS OF '<call>'` = exactly the rows the call read. Break: later fold into an opened version.
5. `_cursor` type and `_fieldgraph.json` contract 4 stay. Break: renumbered versions/fragments.
6. No version shows rows whose inputs are in no version. Break: partial publish, rebuild restoring a gap.
7. Duplicate `_id` raises `DuplicateId` across jobs, edits, writers. Break: silent duplicates.
8. Rows not computed under the current recipe read NULL.
9. Plain Lance readers see cells as data files, job tags as Lance tags. Break: Lance overlays.
10. `_pos` never depends on timing, batching or placement, and is unique.
11. `_pos` has gaps only if design §3.3 says so (FRD §5 adds that sentence).
12. Stream readers get rows in table order, same on every reread.
13. A 1→N recompute leaves the parent with exactly its new children, in one version.
14. A rewind removes dropped yields before anyone reads them.
15. `limit=` caps every root in `_pos` order.
16. Two concurrent first runs of one call leave one run's yields.
17. A `Succeeded` record never commits before its rows or `drop_after`'s delete.
18. `follow=True` and loop readers never skip rows or hang.
19. A later pass reads what was written when it starts.
20. Metrics and checkpoints commit while training runs, also in endless streams.
21. An actor `resume=` reply commits before its Future resolves.
22. A stored view reads empty until its first commit, never half.
23. A set-based view settles only at versions where every edit's cells are computed.
24. Edits, deletes and reorders reach stored views.
25. Params switching back reuse that run's rows.
26. A failed cell has no cache entry.
27. Placement, batching and lease shape never change a key or result.
28. Reruns store no N copies; an unchanged bundle is not stored again.
29. `disk_cache=True` holds the files the node reads.
30. Writers keep ranks and ids; redefining one replaces only its rows.
31. Two running jobs never write one column without `RecipeConflict` or serialisation.
32. Upserted or retried rows keep downstream cells (`carry_cells`).
33. A newer value never loses to an older resend; deletes not reordered past upserts.
34. Results land exactly once under resend, re-lease, coordinator rebuild, timed-out PUTs.
35. A job ends or fails loudly; nothing hangs (source: bug 26).
36. A rebuilt catalog keeps every commit with its code and `limited`.
37. Version → job records stay exact (`version_jobs` returns a set).
38. `partial` stays `partial`; cancel is durable.
39. Records are in Lance before the job reports its end.
40. gc never removes versions or blobs a running or pinned job uses; retention runs during long jobs.
41. No new refusals from `p.drop` or `fg gc`.
42. The home node reads each lease row once, in order; a rerun lease replaces older rows.
43. Tables a source fills stream into leases as they commit.
44. `fg.calls.partition` keeps its meaning (now: the unit's first fragment).
45. Clusters run on any host (no kernel settings needed).
46. A slow op's crash repeats only the rows in flight.
47. No committed row refers to an uncommitted blob.
48. A cell computed for an `_id` lands on that row wherever it moved.
49. A release never loses the owner's staged writes, also under re-lease.
50. Reference views keep meaning under `Overwrite` renumbering.
51. A node gets back the partitions it ran last (cache locality).
52. Partition leases keep every machine busy to the end.
53. `tarfile.open(p.get(<fg.jobs.bundle>))` returns a job's code.
- Internals a rewrite may drop (FRI:64-69): per-machine commit logs, sealing, one log in flight, URGENT_WINDOW, coordinator-built upserts, first cells and cache appends, `_running/`, `cache/`, `system/` layouts, TAIL_POLL if #18 holds. Kept: fencing by generation, 10 s commit interval.
- Owner-mandated constraints (FRI:73-74): no per-row coordinator state; bounded queues; 100 nodes and 1B rows; ≥80% of floor; net lines down; no new components.
- Lance limits to design around (FRI:76-79): `DataReplacement` conflicts per field; no commit across tables; no delta manifests; `Merge` conflicts with concurrent writes.

### 1e. Guarantees stated in design.md (the contract a rewrite keeps)

- "Results depend only on what was read, never on how it ran" (DES:85); placement options never change results except `count` on a streaming op without `by=` (DES:89-91).
- `p.run` runs the listed nodes and nothing else; a listed table = producer + every current column (DES:76-78).
- Listed nodes and listed editable tables are read live; unlisted steps as stored at job start; a changed definition upstream fails before start (DES:79-82).
- `_cursor` records what a node read from a live input (DES:92-93).
- Position never depends on timing, batching or placement; same version read twice gives the same order (DES:282-283, 296-298); the only timing-dependent order is UNION ALL of independent inputs and the writers a job runs (DES:299-301).
- Adding a writer never changes ids or moves rows (DES:352-361).
- Failed cell has no cache entry; `partial` = other rows committed, next run computes only failed rows (DES:305-309).
- Rows not computed under the current recipe read NULL (DES:395-396).
- `job.wait(timeout)` never cancels (DES:479-480).
- Unchanged rerun is all hits; a step hits whether listed or not (DES:572-573).
- Comments, docstrings, formatting, local names don't count toward keys; parameter names do (DES:931-932); unreached edits change no key (DES:933).
- Cell keys independent of the table/view read through (DES:969-970); key collision < n²/2^129, "1.5·10^-21 for 10^9 cells" (DES:972-973).
- `store=` URI, `index=`, `disk_cache=` enter no key (DES:957, 1501-1503, 1042).
- A derived version contains only rows whose inputs exist in the versions it read; deletes propagate (DES:1012-1015).
- RNG seeded from call or cell key, so reruns draw the same numbers (DES:1024-1029).
- Storage grows with new/changed rows, not runs; unchanged rerun stores nothing; blobs never duplicated in one root (DES:322-323, 1472-1473, 1485-1486).
- At-least-once execution, exactly-once results by idempotent row-key commits (DES:1340-1341); a commit is durable only after its blobs are in the store (DES:1339-1340).
- A read never sees a stale version (DES:1282-1283); a GC'd version is `VersionGone`, "never silently another version" (DES:1636-1637).
- Job records, errors, logs and read positions always kept (DES:1074-1075); history grows with ops and reruns, never rows (DES:490-491).
- Scale-out "never [changes] what a user sees" (DES:1233-1234); coordinator stores nothing per row (DES:1238-1239).
- Test mode has production semantics on the production code path (DES:129, 742-744).
- TLS end to end through the relay (DES:1163-1164); processes never shared across projects (DES:1198-1199); revoked share holds from the next query (DES:1207-1208).
- Same `env` gives the same keys in process, Docker or k3s (DES:718-719).
- Stored results readable without Fieldgraph; layout frozen and versioned like the API (DES:1508-1509).

---

## 2. Owner decisions and rules

### 2a. Memory notes (one line each, newest note date in brackets)

- Act, don't ask; don't inflate his words. Diagnose and fix obvious things, report after; quote his words in briefs [2026-11-10] (M:act-dont-ask-dont-inflate).
- Agents never idle on builds; one cargo job per checkout; kill only own PIDs; check 0%-CPU processes >10 min [2026-10-22] (M:agents-no-idle-waiting).
- API rework approved 2026-11-09 (RW2 "Approved"): table target = whole dataset, code-behind upstream = planning error, editable tables at latest, `limit=` per root, sources (later replaced by writers), `_source`, `partial`, `fg.calls.args` map. API changes must be symmetric in add/remove (M:api-rework-approved).
- Auto release: after implementing and a green full gate (workspace tests, every `tests/*.py`, tour test + cluster, speech), bump patch, tag, push without asking; never with an open bug [2026-11-10] (M:auto-release). The full-gate part conflicts with M:no-full-suite (§6 #45).
- Batch where possible in model runs; put it in every brief [2026-11-12] (M:batch-where-possible).
- Full TTS benchmark run < 10 min on a 5090 (~100× real time); prep before renting; check by hand every 2 min [2026-11-20] (M:benchmark-run-speed).
- Cell-logs redesign built to M1, measured slower at 150 ms; branch deleted 2026-11-24; do not rebuild as a throughput fix; owner rules out new cache layers (M:cell-storage-decision).
- Run long-lived clusters from a frozen copied kit, never the live main build [2026-11-12] (M:cluster-frozen-build).
- Correctness backlog C1–C8, W1–W2, clear-error items: keep the list, mark each fixed with commit + failing-before test [2026-11-08] (M:correctness-backlog).
- Design API from user stories, fewest names and tables, no needless stored tables/columns, ids automatic, one verb per action (`p.table` adds, `p.drop` removes), one recommendation not option lists [2026-11-10] (M:design-from-user-stories).
- Disk cleanup: never prune cargo deps "newest per name"; delete whole profiles [2026-10-22] (M:disk-cleanup-cargo-targets).
- Speed design status 2026-11-13: edge rule rejected; clean-slate claims design rejected 3 rounds; "The write path stays"; narrow design rev 15 accepted (F3+F4, ≈1.07×) but not implemented; no semantics-preserving 5× design exists (M:edge-rule-plan). Superseded later by M:internals-free-api-fixed and RD/RS4 (see §6).
- Fast builds: `cargo check -p`/`test -p`; Python changes via `uv run --no-sync`; release builds CARGO_BUILD_JOBS=1, lance opt-level=1 [2026-10-21] (M:fast-builds-and-tests).
- Fast iteration: ~30 min measure → fix → re-measure, no multi-hour sweeps [2026-11-13] (M:fast-iteration).
- GPU rental: RTX 5090, DLPerf >180, < $0.70/h, 100 GB disk, network < $8/TB, consumer CPU, not deverified, EU then US/CA, never more than one GPU without say-so (M:gpu-rental-criteria).
- Acceptance material in `~/fieldgraph-handoff/`; HANDOFF.md retired 2026-10-28, do not recreate (M:handoff-acceptance-state).
- Internals free, API fixed: "you dont need to mantain current code, just the same api"; "even better, if high reduction in loc / even api can be slightly modified"; large API changes still need the owner; every feature keeps its visible meaning; update `docs/api/fieldgraph.pyi` and `docs/design.md` together [2026-11-13] (M:internals-free-api-fixed).
- `keep=` approved 2026-11-12: "i want keep equivalent so i can change code without nuking all cache"; never remove it; kept key comes from the code that computed the column; one place computes kept key_base (M:keep-approved).
- Local nodes on the dev box run with `FG_DISK_CACHE=3GB`; ops needing one field of a blob struct take that field in SQL (M:local-node-disk-cache).
- After merges, `cargo check --workspace --all-targets` before agents rebase (M:merge-check-compile).
- Never delete rating data; back up to `~/VOTES-BACKUP-DO-NOT-DELETE/<ts>/` before changes (M:never-delete-rating-data).
- Never run the full suite (~20 min), not even before release; new tests + 2–3 affected files [2026-11-12] (M:no-full-suite).
- Every agent command in `timeout 120`, one test file or build per call, ≤2 min per call; a timeout is a bug to report [2026-11-25] (M:no-long-test-runs).
- No patch stacking: after the second fix in one mechanism, propose the simpler design with its cost [2026-11-12] (M:no-patch-stacking).
- No `pkill -f`/`pgrep -f` self-match; kill by PID (M:no-pkill-f-self-match).
- Never tag a release while any bug is open; "documented as known limit" does not count [2026-11-09] (M:no-release-with-known-bugs).
- Owner wants features, not internals: "i dont care how it works internally, i just want my features"; ask the owner no questions; research docs, code, chat logs, then decide; reliability counts as much as speed [2026-11-13] (M:owner-wants-features-not-internals).
- Performance target: every case ≤ floor / 0.8 (2026-11-13), restated 2026-11-24 as ≥75% of hardware/protocol/network limits at 0.2/20/150 ms, "boot almost instant", "never wait minutes to process one row because an earlier table is big"; regardless of data shape (5 GB/s network must carry 4 GB/s); keep bandwidth-delay product in flight (170 ms × 4 GB/s ≈ 680 MB); never shrink scope to win acceptance (M:performance-target-80pct).
- Plan ahead for scale: target architecture for 100 machines first, in one md file, steps checked against it, never "scale later" [2026-11-14] (M:plan-ahead-for-scale).
- Process rules 2026-11-13: no small-step benchmark loops; no baseline/old-copy runs; think through the whole problem and count requests before code; use cases are user stories, not tests, do not collapse them; a change adding more than it deletes is wrong; "five or six internal ways of moving data is already too many"; never state unverified facts; don't move goalposts; plain English; files-only means run nothing (M:process-feedback-2026-11-13).
- Request-count plan approved 2026-11-13 (8 steps: node uses received versions, one latest() per path, blobs via commit log, one end-of-job cycle, no node catalog queries, code = 1 PUT via node, cross-node group commit for data tables, drop per-call Lance tags); "fast and minimal requests count", "don't overfit to speech", "don't move the problem" (M:request-count-plan).
- Rootless Docker via nix; `--cpus`/`--memory` work, no cpuset (M:rootless-docker).
- No sccache; `RUSTC_WRAPPER` unset (M:sccache-one-version).
- Simple code is fast code; finish features and correctness before profiling; cap optimisation work (2026-10-23, restated 2026-11-13 "you overcomplicate...") (M:simple-code-is-fast).
- Never use git worktrees; one checkout on main; no stray branches or files [2026-11-24] (M:single-checkout-end-state; AG:238-242).
- Speed work feedback 2026-11-24: several changes per build+test round; cut requests by deleting or simplifying code, never by adding or removing features; never hardcode OS paths or host lookups (`/etc/hostname`); report each change with its gain; speed work must not block pipeline building (M:speed-work-feedback).
- TTS benchmark lives in `~/projects/tts-benchmark` since 2026-11-24; first cluster run after the move needs `keep=` (M:tts-benchmark-repo).
- TTS detector tries already done; never re-propose speaker/quality/accent model swaps (M:tts-detector-tries).
- UI must scale: no O(rows) per refresh; cache by version, sample, label ≈; prefer metadata over scans (M:ui-scale).
- Vote consistency: model-level reliable (0.88), pair decisions flip ~16% (M:vote-consistency).
- Every new fieldgraph file goes inside `~/projects/fieldgraph`; nothing new in `~/fieldgraph-handoff` (2026-11-24) (M:work-inside-fieldgraph).

### 2b. Coding rules (AGENTS.md)

- Rule 1 branches start with `claude/` (AG:268). Rule 2 a paragraph-long justification comment means the code is wrong (AG:269-270). Rule 3 comments only when they save the next reader tool calls (AG:271-273).
- Rule 4 the API is frozen: no add/rename/remove of a public name, parameter, CLI command or system column without owner approval; approved changes update `docs/api/fieldgraph.pyi` and `docs/design.md` together (AG:274-276).
- Rule 5 a use case is never fixed with a new option (AG:277-278). Rule 6 results depend only on what was read; placement and speed options never enter an op key (AG:279-280).
- Rule 7 no per-row coordinator state; every queue bounded; nothing loads a whole table (AG:281-282). Rule 8 do each piece of work once, count copies; Arrow batches cross processes without copying; no row-by-row Python when a batch works (AG:283-284).
- Rule 9 the common case pays zero for rare features (AG:285). Rule 10 invalid states unrepresentable (AG:286-287). Rule 11 every option does what it claims or fails loudly at definition time (AG:288-289).
- Rule 12 no toggles, legacy flags or compatibility shims; "the project has no users yet" (AG:290-291). Rule 13 performance claims need `benches/` numbers before and after (AG:292-293).
- Rule 14 all changes tested; a bug test fails without the fix; no `sleep`, wait for a condition with a deadline (AG:294-295). Rule 15 follow neighbouring code (AG:296). Rule 16 be humble and honest (AG:297-298).
- Code structure by process: `apps` → `coordinator`, `node`, `ui` → `store` → `graph` → `protocol` → `core`; node never depends on coordinator nor vice versa (AG:168-185).
- Cargo: edition 2024; deps in `[workspace.dependencies]`; core deps `lance, arrow, datafusion, object_store, blake3, tokio, sqlx, pyo3`; adding a dep is a last resort; `thiserror` in libs, `anyhow` only in `apps/`; `unsafe` only in `crates/protocol` and `apps/py` with `// SAFETY:` (AG:187-199).
- Build: mold; deps without debug info; lance crates built as release in dev; debug builds link third-party crates as one dylib (debug `fg` 107 MB beside a 517 MB dylib, relink 1.5 s) (AG:246-258).
- Tests: unit tests in the file; feature integration tests one file per feature; few test targets (each up to 350 MB); `doctest = false`; acceptance tests in test mode with production semantics; `sim` tests skipped by default (AG:214-234).
- Cleanup: delete dead code in the same change; when an approach changes remove all of the old one; nothing temporary committed (AG:300-311).
- Docs rules: current design only, no history words; one fact one place; verified claims; honest status; box diagrams; every doc opens with a scope paragraph (AG:313-347).

### 2c. Handoff decisions (approved, with date)

- Actors and streaming plan approved 2026-10-23: no API change in part 1; part 2 actor API `p.actor(name, op)`, `t.<method>()` → `fg.Future`, `f.result()`; first row at trainer < 1 s; empty-call RTT < 1 ms on LAN; kill -9 gives no duplicates or gaps; idle stop 10 min was "owner decision pending" (PAS:1-49).
- Checker brief owner decisions 1–7 (ACC BRIEF.md, per M:handoff-acceptance-state); see §2e for acceptance rulings.
- Frozen API baseline: reference stub is `git show 3df31af:docs/api/fieldgraph.pyi` plus owner-approved diffs only (ACF C-API-001, C-REQ-015).
- Actor feature owner-approved with a fixed stub diff, "No other name changes" (ACA:3, 14).
- `minimal.py` lines 57–62 must be fixed, not the API widened (ACF C-EX-002).
- QUIC and GPU-to-GPU not required for v1 (ACF C-PROTO-018; DES:1133).
- Rework v2 approved 2026-11-09: run rules 1–6; `_id` namespaced automatically; `_source`; job status `partial`; `fg.calls.args` map; sources via `samples.sources[...]`/`del` replacing include/exclude; order R1, R2, rule 1, rules 2–4, sources (RW2:67-81).
- Multi-writer tables approved and implemented 2026-11-10, replacing `t.sources` entirely: `p.table("clips", X)` adds a writer, same input replaces it, `_id` = `<writer>:<id>`, `_source`, `p.drop(T)` removes writer T's rows, one copy per row, no hidden tables (WD:1-46; GIT 8e14f167).
- Worker command approved 2026-11-08: `fg worker start --connect ADDR NAME` and `fg worker stop NAME`, owner: "you decide" (CB:30, 93; GIT 009123ec).
- `p.diagram(json=True)` owner-approved 2026-11-08 (GIT b8aa6cd9); later replaced by `fg graph` JSON and `p.diagram` → dict (GIT 2f25942d, see §6).
- Table order decided by owner 2026-11-09: reads in `_pos` order (fragments sorted by first `_pos`), revert of 5ffe6d5 rewrite-to-end (CB:238; GIT 350e1073, 6440da95).
- Pickle: common types stored natively, everything else still pickles (CB:80; GIT 3f06cfae).
- E1: typed empty columns equal the schema of a first real row; undeclared types give "table X has no columns: op Y yielded no rows and its row type is not declared" (CB:87-91).
- Panic → exception via `catch_unwind` in `block`, only if ~20 lines + 1 test (CB:74-79).
- Request-count revised plan steps 1–8 approved 2026-11-13; step 6 option 3a (coordinator handles client bytes) dropped; step 8 drop per-call Lance tags approved (RCP:134-150; RCR:372).
- Cell-storage hybrid GO 2026-11-13 06:43 (CSD:100-109; CSG:78), then measured slower and the branch deleted 2026-11-24 (M:cell-storage-decision).
- fast-design-narrow rev 15 (F3, F4) accepted by 3 reviewers 2026-11-13, not implemented (FDN:203-206).
- Owner overrode the stop of design rounds: "dont bypass goal": iterate until 3 independent ACCEPTs, every command < 1 min (M:edge-rule-plan, 2026-11-13 later).
- Reorg "by process" steps 4–6 need owner yes (RP:118-120); marked done 2026-11-24 (GIT e4360bad and neighbours).
- WORKER-BRIEF rules (Oct 26): simple code == fast code, failing-first tests, docs in the same change, stub copies and design.md changed together, `timeout 120`, no sleep, `CARGO_BUILD_JOBS=3`, keep `df` > 15 GB, commit every step, ≤20-line reports (WB:6-34).

### 2d. Numbers fixed by the plan files (targets, caps, constants)

- Speed target: every case ≥ 75% of its floor at 0.2/20/150 ms; gate time ≤ floor/0.75; floor = compute + bytes/bandwidth + min sequential round trips × latency (RD:21-24, 272-275).
- RD §4 gates at 150 ms: boot 600 ms + op; rerun nothing new 400 ms; 1,000 new rows ≈ 600 ms + op; one row, 3 steps on 3 nodes compute + 300 ms; throughput ≥ 75%; speech user code + 1.0 s; TTS < 10 min (RD:277-285).
- RS4 §7 gates at 0.2/20/150 ms: boot first row 0.8/80/600 ms + op/0.75; boot done 1.7/173/1300 ms; rerun 0.53/53/400 ms; 1,000 rows first 1.1/107/800 ms, done 2/200/1500 ms; per hop 0.13/13/100 ms; speech user + 1.0 s; TTS < 10 min.
- Latency topologies: 150 everywhere (store request 0.15 s, one-way 0.075 s), and node↔coordinator 150 / node↔store 170 / coordinator↔store 20 ms (RR:17-19; RS4 §7.6; FRD:12-19; FCD:25-31).
- Speech floor = U + 0.755 s (submit 0.075, lease 0.075, first read 0.34, final commit 0.19, status 0.075) (FCD:42-44; RD:284).
- RR targets: speech wall user + 0.64 s at 150 everywhere, user + 0.38 at 150/170/20; O1 and O4 "are part of the work, not optional" (without them user + 1.89, fails) (RR:138-140).
- RR caps (RR §6c, "the implementation may make no more"): rerun nothing new 2 messages, 3 steps; boot 5 messages, 13–15 store requests, 7–8 steps; speech ≈10 messages, 88 store requests, 6 steps; 3 ops on 3 nodes 15 messages, 21 store, 9 steps; throughput 1M ints ≤ 179 store, 9–11 steps; 10 × 2 GB blobs 1,300 part PUTs, 10 steps; actor without `resume=` 1 message, 6 store per cycle, 2 steps; editable edit 3 store, 4 steps; cancel 6 steps.
- RR further: sequential requests ≤ 4 for speech; framework CPU on the path ≤ 1 ms per job; big files ≥ 75% of link bandwidth; each `Pipe` link at 150 ms ≥ 75% of its 0.2 ms rate (RR §6b, 399-427).
- Line budget: ≈28.6k lines per feature kept against ≈82k today (Rust 74.5k + Python 7.3k); "20k is not reachable with every feature kept" (RR §7). Build rule: "Built as the target, not by trimming"; old part deleted in the same change (RR:494-496).
- RS4 decisions: coordinator-only commit; one queue per table; ≤ 3 Lance commits per cycle whatever the node count; 2-request commit via `list_manifest_locations_since`; credit window 2 × bandwidth × RTT, ≥ 64 MiB; acks ≤ one per MiB; 2 batches per worker process; fragment closes at 65,536 rows or 64 MB; `commit_interval` 10 s; inline parts < 256 KB; tags via Lance `create`; index delta at 64k unindexed entries (RS4 §3-5).
- Commit rate limit: one table ≈ 12 commits/s at 20 ms store (RD:297-299; SR:50-53), so commits batch per partition and time window for 100 nodes.
- RS1: key formula `blake3(code_hash | sorted packages | shape_bits)`; `key=` and `stream=` in shape_bits byte for byte; coverage digest BLAKE3 16 bytes; fragment class `fib(id) % count` with `fib(id) = (id × 0x9E3779B97F4A7C15) >> 48` (RS1 §1.1, §2.1, §2.5).
- RS3: `FG_WORKER_IDLE_MS` 5 min; worker-start deadline 10 min; `fg node --check` treats open-file limit < 65536 as missing; default `FG_DISK_CACHE` 64 GB (RS3 §1, §4-6).
- Design constants (DES): 4 batches + 64 MB per stored queue then spill (1248-1252); query budget ≥ 256 MB, test mode memory − min(10%, 4 GB) (1253-1257); version diffs ≤ 4 passes, ≈262,144 rows (1265-1271); orphan deletes 1000 `_id`s at a time (1272-1276); disk cache soft bound + 256 MB blobs awaiting commit (1277-1283); commits every ~10 s or 64 MB, source batch ≤ 256 rows (1336-1342); probe `IN` lists of 2048 (1357-1371); `by=` 4096 buckets, bucket b on process b mod count (1372-1381); partitions default 1024 (1406-1410); reference views need runs ≥ 4096 rows (1462); zone map per 8,192 rows (1488-1491); actor ≤ 64 unanswered calls, 64 MB durability window, futures fail after 8 tries or 180 s (871-883); retry backoff 100 ms doubling, at least half the failed attempt (314-316); `fg.calls` args reprs cut at 200 chars (508-513); store probe 2 s (1610-1611); retention hourly from an hour after open (1640-1641).
- Earlier constants (FCD/FRD, superseded where RS4 differs): `INLINE_BYTES` 1 MB (FCD:125), inline records ≤ 64 KB (FRD), `COMPACT_AFTER` 64, `FG_REJOIN_GRACE_MS` 10 s, `FG_HANDOFF_MS` 30 s, orphan delete after max(retention, 7 days) (FRD:12-19 etc.).

### 2e. Acceptance rulings (Oct 23–26; owner decisions and coordinator rulings delegated by the owner)

- d1 blobs in `store/blobs.lance`, one fragment per commit and partition; gc merges packs; reading contract v2 (acc/BRIEF.md:36-55).
- d2 a stored filter view is a position reference when rows form long runs, else materialized (BRIEF.md).
- d3 a diagram CLI command (then `fg diagram`, now `fg graph`, GIT 2f25942d) (BRIEF.md).
- d4 `fg node --memory <size|percent>`: one budget per node, 4-batch floor per edge, stored edges spill, unstored edges block, worker admission, replaces fixed 64 MB per-edge bounds; `fg.workers` gains `status`, `reason` (BRIEF.md).
- d5 worker cgroups get `memory.max` only, never `memory.high` (it throttles for minutes without swap) (BRIEF.md).
- d6 stop performance tuning in favour of simple code; large blobs copy once (no hard links); every C-PERF item still judged honestly (BRIEF.md).
- d7 scale may be shown by a USL fit from measured 1→6 machine runs; passes only with no bottleneck below 50 machines (BRIEF.md).
- d8 `of(T)` matches exactly type T, no subclasses (acc/SCOPE2.md:6; code `refs.py:282`).
- d9 each call's RNG seeded from its call key (Python random, numpy, torch) (SCOPE2.md:7).
- d10 TCP workers authenticate with a node token plus mutual TLS (SCOPE2.md:8).
- d11 an unlisted input produced under key K has identity K, same as when listed (SCOPE2.md:9).
- d12 `disk_cache=False` default, never in a key (SCOPE2.md:10).
- d13 the coordinator never reads or writes table or blob bytes (SCOPE2.md:11); narrowed by FIX2-R:11: the coordinator may write its own system tables, not upload data (ruling N-06, BEN:965-966).
- d14 per-row steps over N machines stream into the consumer without waiting for a commit per hop (SCOPE2.md:12).
- Duplicate op names are caught at `p.run`, not at `fg.op` (acc/FIX2-P.md:7).
- A row failing all retries: its cells are NULL and views keep the row (FIX2-P.md:8). Note DES:305-309 and ACF C-TBL-019 say "absent"; see §6.
- UDFs left out (FIX2-P.md:10; DES:1738-1739). fd-2 capture on clusters only; test mode captures print/logging per op (FIX2-P.md:12).
- `_pos` and `_cursor` are int64 everywhere (Spark could not read uint64) (FIX2-P.md:13).
- Never send a token to an unauthenticated peer (security) (acc/FIX2-Q.md:6).
- Test mode takes a process lock for RNG-using ops (FIX2-Q.md:7). Write-through disk cache for uploads (FIX2-Q.md:8).
- `of(Metric)` keeps only the final attempt's yields (FIX2-Q.md:9). `fg.ops.reaches` records name=hash (FIX2-Q.md:10).
- A recompute stores a constant 2 copies (table + cache), which satisfies requirement 25 (FIX2-Q.md:11).
- Plain args enter cell keys, not op keys (FIX2-Q.md:12; ARCH:156).
- `by=` count is placement: results and op key unchanged (FIX2-R.md:6; TRIAGE.md:11).
- Data not yet uploaded is never evicted from the disk cache; overshoot reported (FIX2-R.md:7), plus warn once and a counter, documented (FIX4-Y.md:7).
- Commit size follows the node memory budget (FIX2-R.md:8); docs follow code: 256 MiB commits, IN-list probe, `by=` key hash (FIX4-Y.md:8).
- Large payloads copy once (FIX2-R.md:10).
- Ordered readers wait at most retries × (timeout + backoff), backoff 100 ms doubling; per-row readers never wait (FIX3-X.md:6; DES:314-319).
- No per-edge transport column (would be an unapproved API change) (FIX3-X.md:7).
- Blob lookups may read ≤128 KB per job with 0 payload bytes (FIX3-X.md:8; DES:1304-1307).
- Measure in release before ruling a perf target missed; only release CPU counts (FIX3-X.md:11; FIX4-Y.md:9).
- GPU-pinned arena and Docker pull evidence accepted as missing (no GPU, pull denied) (FIX4-Y.md:6).
- Actor rulings: a reply holding files waits for a commit; non-unifying types stored as Arrow IPC and read NULL in SQL; `stop()` is its own request; ranks read through Read/Rows; direct client connections use the one-time data ticket (acc/RULINGS-ACT.md:4-10).
- Fixer rules: frozen API; "simple code == fast code"; failing-first test per fix; docs in the same change; owner decisions beat the frozen checklist (acc/FIXER.md:8-19). Checkers run every check themselves and trust no commit message (BRIEF.md:3-5).


---

## 3. Rejected designs and measured failures

Each line: what was tried, the number, why it was rejected, source.

### 3a. Speed / write-path designs (Nov 12–24)

- Cell logs (per-column append-only logs, pins in table manifest, `_id`-keyed tails), built to M1 on `claude/cell-logs`: speech at 150 ms 94→98 s (2k rows), 144→160–167 s (20k); bytes written 407→160 MB; node rereads every column's tail per read (HEAD `_versions` 50→176); 6 real bugs; branch deleted 2026-11-24 "should be lost". Gates measured bytes, not sequential round trips (M:cell-storage-decision; CSD; RS4 §5).
- In-place column rewrite (today's model at scale): 29 rows/s at 1B rows, 38 GB per commit (CSD:39-40, 87).
- Lance `DataOverlay`: released Lance readers refuse the dataset ("Flags: 64") (CSD:46, 86; RS4 §5; FRD:105-107).
- Pure log storage (option B): fails requirements 4/17, 12, 13 (CSD:48-54). Merged scan 1.3–2.0× slower; a filter pushed onto base only is wrong (20 and 93 overridden hits) (CSG:18-19).
- Lance `inserted_rows_filter`: its rebase refuses an `Update` against every `Append` without a filter (FRD:250-253).
- Edge rule (rows between steps only via edges, commits never hand off): rejected by a reviewer for provenance of later passes, crash consistency, net lines (M:edge-rule-plan; UC:3-8).
- Clean-slate design (segments, claims, row-range ownership, node-written cursors, put-if-absent, node-side `DuplicateId`): revisions 1, 3, 5 rejected 3/3; "every fix opened new blockers, all in the parts that replace the write path"; unmeasured estimate 7–8 s vs 27.7 s (FD:1-12, 219; M:edge-rule-plan).
- Narrow design rounds 6–7 (spill reads): broke stale-retry ordering, `_cursor` and loops; committed reads with fewer round trips recount to ≈12–13.5 s (≈2.4×); hand-offs cost 1.0–1.5 s each (M:edge-rule-plan; FDN).
- Narrow design rev 15 (F3 skip second `drop_after` on fresh yields table; F4 one `last_succeeded_call` per view run): accepted but only ≈1.7–2.5 s (≈1.07×); not implemented; judged too small by the owner's floor rule (FDN:203-211; M:performance-target-80pct "small accepted fixes (≈1.07×) were presented as success").
- F5 end-of-stage versions from `made`: dropped, `made` is per process and misses other machines' commits (FDN:177-178).
- Settling a call's value blob on the node: every node writes `blobs.lance`, Lance's 20 retries run out at 100 nodes; races `pack()` (FDN:159-163).
- fast-commit-design revisions 9–30: node-side upserts checked by Lance key sets (deletes slip, stale cascades, resolver CPU 10²–10³ core-s); committing a set-based reader in the same log as its inputs (skipped rows in follow jobs and loops, broke `build_log` order); revisions 13–20 rejected 3/3, 26–27 rejected; rev 26–30 grew to ≈ +780 net lines (≈ +2,515 with tests) (M:edge-rule-plan; M:internals-free-api-fixed; FCD:516-521).
- Mechanisms that would reach 80% and what each broke (SR:39-48): known versions ≈6–8 s saved, broke stale versions and hid failed jobs' rows; inline logs ≈3 s, swamps coordinator at 100 nodes; node-packed bundle ≈2.5 s, trust and missed entry blobs; pre-commit set-based reads ≈1.2 s per view, `_pos` order, follow, actor results; node-side upserts, lost rows to deletes; call records in the log 0.9 s, zombie records; several logs in flight ≤0.27 s per barrier, barriers before stale writes; first cells as `Merge` ≈2 s, reverted in 62e84941.
- Hard limits measured (SR:50-53): one node uses ≈7–11% of 10 GbE; each 64 MB log pays 0.42–0.76 s fixed; one table ≈12 commits/s at 20 ms, ≈3/s at 80 ms.
- Request-count attempts that were reverted (RCP:77-82): commit pipeline depth > 1 (not the bottleneck); listing fix, node-written log files, one commit per table (each ≤7%, all reverted); warm plain-function workers 9.9 s vs 9.8 s.
- Request-count rule 3a (coordinator handles client bytes), rule 4 as written, rule 5 "don't wait for the apply": no-go (RCR:12-15, 185).
- "LISTs account for most of the 33 s": wrong, LISTs ≈30% (RCR:46).
- Per-item dependency tracking for deferred cell writes: deadlocks feedback loops (FRD:622).
- Reverted "append writes on the reservation's head": 1,000-row append at 150 ms 2.27→1.52 s, reverted as "three mechanisms for one case" (GIT 4e0193e4 → 5408e1aa).
- Tag once at end: unchanged rerun 3.0→3.3 s, kept as a trade-off (GIT c2c59c63).
- v0.4.23–v0.4.27 (commit log carries blobs; reads once; log writes on known version; lease carries call records; view defs from job graph): main reset to v0.4.22 on 2026-11-23, tags only on `claude/main-v0.4.27-backup` (GIT 91fceb09).
- First redesign draft cut `stream=`, `key=`, `disk_cache=`: every cut destroyed a feature (lambdas, partials, library trainers; duplicate 1→N ids, ~35 tests; re-keys every generator), all kept (RD:26-28, 374-376).
- Key migration by offline rewrite or `keep=`: replaced by per-call automatic keep, no rewrite (RD:380-381; RS1 §1.4).
- Arrival-order `_pos`: one key two values (RD:389-390). Refresh writing tables the run does not target: replaced by tombstones (RD:391-392).
- `id % 1024` fragment classes: a 16-fragment table goes to one lease; replaced by Fibonacci hash (RS1 §2.5).
- Stored `__fg_from` lineage: not built, `catch_up` used (RS2 §9).

### 3b. Storage / execution experiments (benches)

- zstd on every column: 52.7→42.8 B/row but random take 7.7→14.5 ms; not enabled (BEN:860-863).
- 32-byte keys: 100 of 139 B/row; replaced by 16-byte keys; 64-char hex keys replaced by `FixedSizeBinary(16)` (BEN:354-359).
- Op cache holding copies of values: replaced by references (BEN:280-281).
- Lance `update_columns` hash join (`HashJoiner` 8–10% of profile): replaced by `DataReplacement` (BEN:282-286).
- `IN` filter of up to 1M literals for upserts: replaced by `_id` index search (BEN:360-364).
- GC with Lance's 1M-row compaction target rewrote whole tables in memory (BEN:365-371).
- Arrow IPC bodies in shared memory (extra copy) (BEN:372-375).
- Probing a growing op cache: quadratic first runs; replaced by a snapshot at open (BEN:351-354).
- Coordinator writing all rows: 1.15–1.30 µs/row coordinator CPU; two-phase writes moved it to 0.25–0.30 but node runtime rose 2.50–2.75→3.50–4.55 µs/row and the hop 2.2–2.7→2.7–3.2 s (BEN:338-347).
- One file per blob → packs: durable 1 KB puts 32,305→117 blobs/s, 100 × 64 MB 1,591→363 MB/s, single read 0.150→2.1 ms; 10,000 one-blob packs 2,321 s (BEN:391-403).
- Allocators: jemalloc 4,840 MiB node at 4M rows; `MALLOC_ARENA_MAX=2` slower (27.7–29.1 s); `MALLOC_MMAP_THRESHOLD_=1048576` node 907 MiB (BEN:904-926).
- Session caches 512 + 256 MB: ~5M rows stopped at 1,400 s, 1,518 MB; chose 64 + 64 MB (BEN:1176-1179).
- `_pos` via `row_number()` window: replaced by `_rowoffset` + BTREE (BEN:1089-1092).
- Chunks sized by wall time kept H_seq at 1 row: replaced by compute time (BEN:1299-1306).
- Lance block-size read merging (82–146 GETs, varying): replaced by a fixed plan (BEN:1264-1268).
- Streaming `y` on the home node: 17.8 CPU s, waits of 27 s; replaced by tailing leases (BEN:1574-1583).
- Compaction rewrite-to-end (5ffe6d5): purge wrote 58.8 MB; then table-order reads; chain merge 5× slower on overlap (BEN:1645-1716; CB:259; GIT 350e1073, 6440da95).
- Each `by=` bucket querying its own output: 10.3 s, replaced (0.71 s) (BEN:1013-1014).
- USL projection to 50/100 machines (2,091 rows/s at 10, 492 at 50, 246 at 100): disclaimed as "not evidence about Fieldgraph" (BEN:579-583).
- Fat LTO wheel killed on the 7 GB runner; per-Python images replaced by one 3.12 image + uv Pythons (GIT 7c89744f, 37697eb4).
- Read-order design gate: overlap is common (`by=` 63 fragments, depth 60; two sources depth 6), Lance compaction cannot reduce overlap; superseded by owner's table-order design (CB:179-238).

### 3c. API designs rejected

- `fg.latest`, snapshot/`at` params, explode/group nodes, `p.lineage`, `p.sql(at=)` (AG:83-84; DES:1734-1735; ACF C-REQ-016).
- HTTP API, schedule/sensor/check/partition objects, roles within an org, bandwidth scheduler, global cross-partition transactions, Merkle snapshot trees, special training/metric/checkpoint types, incremental GROUP BY/DISTINCT, UDFs, auto-scaling, actor generator methods / several handles / `batch=` / plain-function actors / `refresh=` (DES:1728-1743).
- Setting up `t.sources[...]` up front, a special first source, naming sources by op name, a list-of-parts definition, a needless per-model column (`t["generated"] = op(...)`): rejected 2026-11-10 (M:design-from-user-stories).
- `Table.include/exclude` (RW1) → `t.sources[...]` (RW2, approved Nov 9) → removed Nov 10 for `p.table(name, X)` writers (WD; GIT 3e677a37, 8e14f167).
- Per-edge "direct" transport column (unapproved API) (FIX3-X.md:7).
- Fixing `minimal.py` by accepting an Op in `p.run` or giving `p.sql("")` meaning (ACF C-EX-002).
- Mermaid diagrams (AG:110). Git worktrees (AG:238-242). sccache (AG:246-247).

### 3d. Baseline numbers the rewrite must beat (main, debug, sim)

- Boot second job at 150 ms: first row 6.17 s, done 15.5 s, ≈39/98 sequential RTTs, 14×/34× the floor (RB §Results).
- Rerun 10k/100k/1M rows at 150 ms: 6.47/6.46/6.35 s, ≈41 RTTs, 22×; per rerun 7 PUT, 13–16 GET, 8 HEAD (RB §Results).
- 1,000 new rows over 1M: 6.12 s first / 16.0 s done; `t.append(1000)` alone 3.0–3.2 s, 21× (RB §Results).
- 3 ops on 3 nodes: 16.4 s, 24×; hop ≈5 RTT (RB §Results).
- Throughput: 16.4/22.7/75.7 µs per row at 0.2/20/150 ms; ≈350 B/row on wire vs 30 B logical; BTree index build 7.9 s on the path (RB §Results, §Where).
- Speech job trace (RR §2): 173 store requests (node 51, coordinator 122), 48 sequential, path 7.20 s, total request time 26.0 s, wall 10.25 s for 1.6 s user code. Earlier: 31.25 s (FCI; RD:284), 27.7 s (FD:219), 37 s at v0.4.21 (RCP:31).
- Step 1 result: rerun 5.6 s at 150 ms (expected ≈3.5 s; job does not end at planning); submit alone 2.4 s (RS1 Changes).
- Real cluster history: 200-row job ~10 s, 2k-row speech job 37 s at 150 ms, rows stream at ~13k rows/s (M:request-count-plan); 3 h beetle-256k benchmark run vs < 10 min target (M:benchmark-run-speed).

---

## 4. Known bugs and correctness backlog

Status words: fixed (commit), partly, open, unverified. "Rewrite part" names the module of the
rewrite that must keep the fix or close the gap. A fixed bug is listed because the rewrite must
not reintroduce it; each has a test named in CB.

### 4a. Owner's backlog C1–C8, W1–W2 (2026-11-08, CB:1-18)

- C1 edits to a listed editable table never reached a stored view ("the worst one"). Fixed 61968dc (non-fresh rows checked by hash and `_pos`); test `tests/test_sql.py::test_edits_to_a_listed_editable_table_reach_a_stored_view`. Rewrite part: view maintenance (CB:8).
- C2 under follow, deletes missed views whose `_id` is an expression. Fixed 1d57aaf (deletes carry old rows). Test `test_streaming.py::test_follow_job_deletes_reach_a_view_whose_id_is_an_expression`. Part: follow jobs / view deletes (CB:9).
- C3 LEFT JOIN on `_parent` treated as streaming, wrong unmatched rows. Fixed 713c688 (outer `_parent` join of live inputs is set-based). Test `test_sql.py::test_a_left_join_on_parent_keeps_parents_without_children`. Part: SQL classification (CB:10).
- C4 self-join view stale from version diffs. Fixed 8ef318c (a query reading one table twice recomputes). Part: view maintenance (CB:11).
- C5 reorders did not reach views (diff ignored `_pos`). Fixed 225a977. Part: diffs (CB:12).
- C6 literal rows A→B→A left the table at B (stale literal tag). Fixed 3d16cb4. Part: editable tables (CB:13).
- C7 editable tables inside a listed graph not read live; wrong version recorded. Fixed 16b3144, mechanism replaced by run Rule 3 (GIT 96f6d349, b4d09fc3). Part: planner (CB:14, 138-141).
- C8 int above int64 failed mid-run after 8976 rows; int > 2^53 next to floats lost precision. Partly fixed d0d3ab2: clear error naming column/op/row, but at the batch or commit holding the value, not at the first batch as asked. Part: codec (CB:15).
- W1 op inside a graph ran twice per row (double GPU and paid API work). Partly fixed 349dabd for the reproduced shape. Validation could not reproduce W1 in another shape (val/ultradata.md:34). Part: graph index (CB:16).
- W2 unstored views evaluated twice. Partly fixed 3133780 for the stage run; still open at step 0: reconcile re-queries (engine.rs:373), view.rs:1043 runs it twice more; `reconcile` deleted in step 2 (RS2 §9). Unverified whether W2 is fully closed. Part: planner / views (CB:17; RS0 A).
- Docs `by=`: state must be keyed by k (one call per bucket). Fixed c61391e; same CB row also says "Phase A: open" (CB:18).
- Deferred: past the 262k-row diff limit views stay correct but slower (CB:20; DES:1268-1271).

### 4b. Clear-error items (CB:22-30)

- Panic → exception: done 7f697cd for `block`; NOT wrapped: client.rs, link.rs, actor.rs, SQL stream `next`. Open in part. Part: Python binding (CB:23).
- Diagram layout panic on dense graphs: fixed 0163a9d; text layout later removed (GIT 2f25942d). Part: `fg graph` (CB:24).
- View SQL validated at planning: fixed 6f4d1a8; open: a view over a column computed in the same job, or over a live input (CB:25). Part: planner.
- One encoder for view params (datetime): fixed b0b8d00 (CB:26).
- Pickle fallback: common types native (3f06cfa); wrong kind fails commit (dfcbad3, top-level only); `str | int` union declares no type (35c1b82); not native: aware time, complex, range, bytearray (CB:27). Part: codec.
- Planning checks: set-based view under follow (55aa326); `Batch(cost=)` checked at `fg.op` for params, at planning or first batch for columns (ea325f1, a2603df) (CB:28; DES:209-211).
- Worker stop command: done 009123e; AGENTS/CLAUDE.md still say `fg worker --connect fg://` (CB:30, 99). Part: CLI docs.

### 4c. Other backlog findings (CB:49-177)

- View over a 1→N output with no rows failed when read: handled be025c8 (CB:50).
- OPEN: columns of a `store=False` view cannot be read by another view ("No field named y") (CB:51-52). Part: SQL planner.
- STILL TRUE: `finish_rows` checks `_id` uniqueness per batch only (CB:53-54). Part: views (DuplicateId across batches, FRI #7).
- NOT INVESTIGATED: under follow, a row appended right after job start was read while `fg.jobs.inputs` recorded the start version (CB:55-57). Part: run rule / inputs recording.
- `fg.errors` one row per retry → one row per failed row with `attempts` (fixed) (CB:58).
- E1 empty `t.of(T)` had no columns: fixed be025c8; OPEN: fields annotated `Any`, bare `np.ndarray` or `torch.Tensor` get a column only once rows exist (CB:62-67). Part: schema from types.
- E2 `test_a_slow_first_row_holds_back_delivery_but_not_memory` WorkerDied in full run: open but passed twice 2026-11-08 (CB:68-70).
- Follow on a table empty at job start gave VersionGone: fixed (CB:92; GIT 9b312cf0).
- OPEN, not investigated: `test_continuous_dedup_resumes_from_its_last_yield_after_a_node_kill` fails with VersionGone, also with that round's code reverted (CB:97). Part: resume / gc.
- OPEN: pyo3 "interpreter not initialized" panic from an fg-runtime thread when a test-mode script exits with a job running (CB:98). Part: Python binding shutdown.
- R1 two stored columns of one reopened table in one run → PlanningError: fixed f88ed54 (CB:103-113).
- R2 after a `limit=` run a full rerun left `n` NULL and the sample became committed state: fixed 4ed6fd5, simplified (CB:114-135).
- Rule 2/3/4 and F1 (run rule rework): done with tests (CB:122-151). ultradata `collect` fails until it lists its steps (CB:146-151).
- NOT DONE: `p.diagram` step status (current / data behind / code behind) (CB:152-154). Part: graph JSON.
- Found, no status: a streaming call raising KeyError on every attempt left 6 `fg.errors` rows and the job `succeeded` (CB:161-162); `partial` (2ab6309) may cover it. unverified: settle with a test where a streaming call raises on every attempt and the job status must be `partial` or `failed` (DES:307-311). Part: job status / runner.
- `partial` status fixed 2ab6309, 66c26f7; `fg wait` exits 3 (CB:168).
- Views keyed by normalized SQL: fixed c1ed36d; identifier case still counts (CB:170; DES:959-961).
- Split job read 53–60% of its input (1 in 3 runs): fixed 5ffe6d5 then table-order reads; OPEN: tables with writers or upserts stored out of `_pos` order (CB:177). BEN:1567-1573 still lists the "partial first run reports succeeded" with no fix stated. Part: reads in `_pos` order.
- Reads in `_pos` order (5a/5a′, silent loss 45 of 85 and 5 of 45 rows): fixed; still overlapping: upserted rows and `by=` outputs; non-split table-stage readers out of order (CB:233-272). Part: table reads.

### 4d. v0.4.0 known bugs 1–18 (all fixed on main, CB:282-308)

1 stored view read before first commit showed NULLs (ca92392); 2 settle version held a row without its cells (8ea496a, 5e4c03d); 3 job not `partial` after coordinator restart (012f6c8, b011d7b); 4 `codes`/`limited` lost on catalog rebuild (6044f0c); 5 a step partly rewritten by a failed job counted as current (6044f0c); 6 steps the script does not define never checked (6044f0c); 7 reopened editable table not an editable root (3467b76, 85fa548); 8 cancel not durable (579169a, 40b506e; rejoin path untested); 9 first-lease rule (8e6cff5); 10 `produced` refactor (f52a96f); 11 rerun storage bounds ≤1 KB/8 KB/16 KB per rerun (1ca7d5f, test only); 12 `limit=` did not cap streams (f7d5c1d); 13 cells keyed without the limit (6a92912); 14 rejoining node kept running an ended job (4796c2b); 15 store-lost job ended `cancelled` (0d1384f); 16 views over a capped root (b53a9f0; behaviour change: a limited run of a table with sources holds the sample alone); 17 tailing leases (a5672f2); 18 limit cap order (3414b34, test only). Rewrite parts: planner (4–7, 12, 13, 16, 18), commit/settle (1, 2, 17), coordinator state (3, 8, 9, 14, 15).
- Still open after v0.4.0: `test_a_job_committing_often_keeps_its_table_compacted` has one passing run only; 5e4c03d's edit lock can be held by a node that stops reading; cost of a5672f2's wait never measured (CB:311-322).

### 4e. Bugs 19–26 (CB:328-346)

- 19 chunk panic dropped rows silently → `caught()`; 20 Lance debug_assert lance#10219 → lance crates release in dev; 21 "Merge operation is missing original fragments" → `is_stale`; 22 `p.drop` refused wrongly; 23 `cancel()` ignored a lost job. All fixed 2026-11-10. Parts: 19 runner (a panicking chunk fails the job), 20 build profile, 21 commit (cells prepared against a compacted version are prepared again), 22 `p.drop` refusal rules (definitions), 23 coordinator job state.
- 24 a resend during the first build builds the log twice; 25 a late resend can overwrite a sealed log (plain `put_object`); 26 a node can prepare on a stale version forever. Found by reading 2026-11-13, never reproduced. Status at step 0: 24 unclear, 25 gone, 26 still true (RS0 D). All three live in the commit log, which RS4 deletes (publish + coordinator-only commit). The rewrite must not have any of: double build per log, overwrite of sealed data, unbounded stale retry (FRI #34, #35).

### 4f. Redesign step 0 problem groups A–M (RS0, 2026-11-24, main dcd2dfa9)

- A views: C1–C7 gone; join-view duplicate `_id` gone (edfb48c3); subquery views gone; dropped-view rerun gone (9944f0fa). LEFT JOIN with live right side: one delete removed every view row, finite run panicked on progress underflow; fixed narrowly c7340bb5. Fixed UNION ALL arm in a streaming run never got appended rows: fixed c97f3cd8. Not built: test 4 blocklist `_parent NOT IN` recomputes in full (O(table)); query counter (RS2 §1, §9). Part: views.
- B keys: package versions came from the client not the worker (fixed step 1a, ed8af1a9); default-arg labels carried module paths (fixed; ops reading `__file__` or module-named strings still re-key); struct field re-keys every row (intended) (RS0 B; RS1 Changes). Part: op keys.
- C hand-off: polls committed versions (2.5 s per hand-off); cache check hashes every row; parent joins reread every batch; source rows reach other machines only every 10 s; 200 ms lease polls. Still true at step 0 (RS0 C). Part: streaming hand-off (RS4).
- D write path: whole-column rewrite still true; Lance conflicts partly gone (DataReplacement message not handled); tag already exists gone; bugs 24–26 as §4e (RS0 D). Part: commit (RS4 deletes the commit log).
- E resources: GPU memory kept until job end (release inside a running job not built); per-GPU placement still sums fractions per node, not per device; envs built at lease for cached ops; memory reservations blocking planning; cached rerun needing a GPU host fixed ce348819 (RS0 E; RS3). Part: node admission.
- F operations: poisoned lock, cause not found, not built; orphans; worker-start deadline built (65332b2c, 79965e1c); `GLIBC_TUNABLES` stack overflow exit 134 fixed c1376439; ENOSPC message not built; link-drop recovery not built (RS0 F; RS3 §4). Part: node runtime.
- G disk: 64 GB blob cache and unbounded caches fixed by one disk budget (41dfc626) (RS3 §5).
- H ops: systemd units, `fg node --check`, container cancel built (154250f3; tested only against a mock Engine API); node labels from the token and cert tied to token still true, no step plans them (RS0 H; RS3 §6). Part: auth / node identity.
- I observability: error message needs a second query; no `fg --version` (added 936ef9d4); no `fg.versions` (added 52eb4a60); `information_schema` fails; `fg.edges` mislabels column writers (fixed 4cd2f19e); JSON drops null keys (fixed 5cd90fca); "batching queue stopped"; `fg.calls` lags `fg.edges`; not tried: set-based views show 0 rows until done (RS0 I). Part: SQL/system tables.
- J failed rows: one bad row failed its batch; ONNX "Failed to allocate memory" not split. Fixed 15f96969, d1bbd967 (bisect in ≈log₂ n calls, splits capped at log2(max)+1) (RS0 J; RD:317).
- K SQL: `map_concat`, `any_value`, IN-subquery in CASE, `array_has` on all-None list stored as Utf8 reproduced; fixed 500e738d, e70f1471 (RS0 K). Part: SQL engine.
- L schema: a declared table had no columns while its first job ran and the error text was wrong; fixed 128c7080, 38209138, 43a942d4 (RS0 L).
- M batching: shared batching queue fix 1e5a28f7 lost in the crate moves (`test_rows_of_several_tables_share_one_queue[tm]` 3 batches instead of 1); restored 28d9d436 (RS0 M; GIT). Part: batching.
- Live bug in step 4 notes: later passes read `latest_version` without waiting for the producer's flush (`feed.rs:357-359`); `ReadOrder::Arrival` makes an ordered reader over a union timing-dependent and a continue rewinds to 0 (RS4 §2, §3.3). Part: streaming reads.
- Open path items O1–O8 (RR §5): O1 1.1 s idle gap, O2 0.6 s, O3 0.65 s, O4 progress awaited, O5 Lance method, O6 lease size, O7 rerun with external input 0.45 s vs 0.40 s gate (decide before step 8.6), O8 trace predates 13caa5f0/6dc8ef1e.

### 4g. Acceptance passes: items still open at pass 5 (Oct 26) or never rechecked

- C-EXEC-006 Postgres catalog: 894 connections, race losing 55–93 of 5000 rows, intermittent failures; p5 fail on a test assuming SQLite. Open (acc/B.md:162; pass5:22). Part: catalog.
- C-SCALE-004/005 commit logs and PUT rate: 15/11/16 logs in 59 s; 0.744–0.812 non-blob PUT/s per node vs 0.2 limit; coordinator 3.52 PUT/s. Open (pass5). Part: commit (RS4 replaces logs).
- C-SCALE-014 coordinator memory: 713–758 MiB at 1M (limit 200 MB), regression from 429 not bisected. Open (pass5:54). Part: coordinator (no per-row state).
- C-SCALE-015: projection shows a bottleneck below 50 machines (33–60 debug, 42–84 release). Open (pass5:15).
- C-PERF-006 coordinator CPU: release 3.85–8.05% of a core at ~10 commits/s vs 5%; CPU per commit grows ≈6 µs per earlier commit (one core gone after ~16,000 commits) (pass4:40-42; pass5:16; BEN:705-716).
- C-QUAL-031 whole-result collection: `diff.rs` HashMap of every `_id`; `view.rs:657-660` HashSet; `of.rs:116-127`, `expand.rs:186-195` unbounded `_id` sets. Open (pass5:11). Part: views/expand (AG rule 7).
- C-DOC-002: architecture.md:106 says "GPU-pinned" (no pinned path); QUAL-031 limit undocumented (pass5:21).
- C-CLI-005 sim tests skipped by default: pending owner choice (pass5:23).
- C-SYS-013 `gpu_seconds` hard-coded 0 (DES:499); C-ACT-057 GPU free on stop; C-ACT-063 LAN RTT < 1 ms: evidence missing (hardware) (FIX2-P:11).
- Never rechecked, silent-bug candidates from the Oct 23–26 passes. None has a later fix commit found in GIT; each is unverified: settle by writing the named test against the rewrite. Each line gives the part that must handle it.
  - `p.run(t)` for `t` from `run.of(dict)` runs nothing and succeeds (FIX2-R:32; A:133). Part: planner (yield-table targets).
  - DDP `count=8` over 3 rows gives rank 0 no rows and no checkpoints (FIX2-R:33). Part: streaming DDP dealing.
  - Recompute of 200k int64 adds 33–51 MB cache index; gc keeps old cache data (FIX2-R:36). Part: cache + gc.
  - `p.run(metrics)` with a `store=False` trainer reruns the trainer every time (FIX2-R:37). Part: planner / cache (unstored producers).
  - `fg diagram` spun 28 CPU-minutes (FIX2-R:40); the text layout is gone (GIT 2f25942d). Part: `fg graph`.
  - retries=0 N→1 gate left 65 `fg.errors` rows ("6 of 100" … "6 of 36") (C:76, 99). Part: runner error recording.
  - A committed Value read by an unlisted call is missing from `fg.jobs.inputs` (C:54). Part: run rule / inputs recording.
  - An untracked-only git change gives `git_dirty_hash` NULL (C:52). Part: client bundle.
  - An LC run gave y=NULL for a secret-using op (C:30). Part: secrets resolution on cluster workers.
  - Every `extra` map holds a spurious `{type: dict}` entry (C:109). Part: codec.
  - Arch 8.2 DDP trainer had `rows_in=0` with 3 rows (C:135). Part: `fg.calls` counters.
  - `fg.calls.op_key` omits count while `fg.ops` includes it (pass3-ACT:32). Part: op keys.
  - Test-mode DDP actor all_reduce hangs (pass3-ACT:37). Part: actors in test mode.
  - LC first_row from another cwd: KeyError "unknown node n5" (pass2-Q:18). Part: client / project root.
  - A failing column emptied a sibling 1→N table (A:117). Part: runner failure propagation.
  - `__fg_table` NULL when an op runs next to a graph that uses it (D:160-163). Part: graph index / storage.
  - Literal and appended rows have `_job` NULL (C:69, 94); DES:336-337 says this is by design (writes outside a job). Part: editable tables (documented).

### 4h. Validation on main cf49936 (Nov 9) — mostly closed by the run-rule rework

- st1 edited upstream `mos` → `p.run(tr)` hit on old MOS, `src.m` NULL; `p.run(src)` did not run its columns (val/requirements.md:206-215) → closed by rule 2 and the table-target rule (GIT 96f6d349, 9843f09b). Part: planner.
- st2 append outside a job read by an unlisted trainer with `m` NULL (val/requirements.md:217-223) → stale-step planning error (rule 2); the coordinator now reports "no job has computed it" (`crates/coordinator/src/coordinator.rs:1549`). Part: planner.
- st3 view identity is raw SQL text → normalized SQL key (c1ed36d). Part: op keys for views.
- `'{"a":1}'->>'a'` "not yet supported", no `json_get_str` (val/requirements.md:237-240). No test in `tests/*.py` and no handling in `crates/store/src/sql/*.rs` mentions `->>` or `json_get_str` (grep, 2026-11-25), so it is most likely still open. unverified: settle with `p.sql("SELECT '{\"a\":1}'->>'a'")` in a new test. Part: SQL engine (JSON functions).
- P0 `p.run(samples)` committed rows with `n` NULL; P4/L5 `limit=` did nothing on an editable root; L1→L2 a limited run became committed state; L3 rerunning a source rewrote rows with `n` NULL; story 8 unlisted `fixes` read at job start (val/semantics.md:20-31) → closed by R2, rule 3 and rule 4 (CB:114-145). Part: planner.
- F1 ultradata `collect` does nothing and reports success; F2 `labeling` skips 2 of 3 GPU ops and reports success (val/ultradata.md:29-30). F1 is closed by rule F1 (fails planning); F2 by graph rule b4d09fc3. Part: planner.
- F3 on a fresh store the run order is load-bearing ("No field named v.id"); F5 `p.diagram` drew CTE names as tables (val/ultradata.md:31-33). No fix commit found in GIT. unverified: settle with a fresh-store test that runs ultradata's steps in another order (F3), and a `p.diagram` test over a view with a CTE (F5). Parts: planner (F3), graph JSON (F5).
- exp1: after an append, `p.run(v, tot)` gave row 9 with y NULL and a total of 30, silently wrong (val/acceptance.md:353-358). This is most likely closed by rule 2 / "stored column with rows no job computed" planning error (GIT ee264d85). unverified: settle with a test that appends, then runs a view and an N→1 over it. Part: planner.
- exp3: an unlisted pinned Value fails "never been computed" (:361-364). The message still exists (`crates/node/src/execution/runtime.rs:373`, "list the call that produces it"), so this is current, intended behaviour, not a bug. Part: run rule (documented).
- speech_fakes ids "0","1","2" collide across datasets (:365). This is closed for writer tables by `<writer>:<id>` (WD; GIT 8e14f167). unverified for a hand-written UNION view; settle with a test of two writers sharing ids. Part: writers.

### 4i. Open limits and gaps stated in design.md and benches (not bugs by doc, but "documented limit does not count" per M:no-release-with-known-bugs)

- GC race "Not covered yet": a commit can name a blob GC erases (a recomputed value equal to one no version holds, an upload of such a file, a commit outside a job at retention 0, a per-row hit read from a replaced latest version) (DES:1658-1664). Part: gc + commit.
- Orphan and gone-row deletion not bounded; DataFusion hash join does not spill (DES:1256-1257, 1272-1276). Part: store (deletes, query memory).
- Disk cache bound is soft (DES:1278-1281); FRD §5 proposed a hard bound (FRD:592-612). Part: node disk budget.
- Coverage: a table with readers in the job reads every row "for now" (DES:1355-1356). Part: coverage (RD rule 9).
- Concurrent streaming calls in test mode share RNG (DES:1031-1032). Part: test-mode worker.
- Moving a table while another job writes it unsupported (DES:1607, 1769). Part: store roots.
- Cross-project reads do not tag versions, so GC can remove them (DES:1784-1785). Part: gc + cross-project reads.
- §10 limits list (DES:1745-1771): UNION ALL order and live reads timing-dependent; epoch trainers retrain; loops timing-dependent and cached whole; one hot `by=` key is one process; joins of two live inputs wait; catalog-backed system tables read once in continuous jobs; `store=False` view columns not stored; set-based SQL recomputes in full; `now()` views not stored; `t.of(T)` exact; dynamic code invisible to keys; actors replay by position; outside readers see compacted versions only; local-disk root only on the coordinator machine or shared mount; rebuilt catalog knows only project-store tables. Parts: views, streaming reads, loops, by= routing, actors, store roots, catalog.
- Concurrent same-key calls into one fresh yields table: the second job can delete the first's yields (FDN:57-60); gap 13: two first runs both keep rows (FCD:394, 561); FRI #16 requires one run's yields. Part: streaming calls (call ownership).
- A node on another host without `FG_CATALOG` opens its own SQLite file (FDN:109-113). Part: node/catalog config (RR: no node catalog queries).
- `definitions()` leaves out writer tables, costing 0.75 s of `views` lookups (SR:61-62). Part: coordinator definitions.
- Bench-reported open problems: 3 nodes slower than 1 on per-row jobs (BEN:455-458); 4 machines not 2× of 2 (BEN:482-483); split jobs slower than one node 175–215 vs 124–155 s (BEN:1607-1610); all-hit volume rerun grows faster than rows (36–50 s at 1M → 389 s at 4M) (BEN:1611-1618); test-mode job memory grows with rows, OOM past ~3 GB (BEN:1071-1074); RSS grows after caches are full 728→1,068 MB (BEN:1181-1183); manifests grow with the square of commits, 10M-row store 14 GB (BEN:1186-1193); cells of one fragment written by two nodes conflict 2–6 times per node per 60 s (BEN:968-971); pack count ≈864,000/day at 100 machines (BEN:1637-1639); blob lookup scans unindexed pack fragments 100–600 ms per fetch at RTT 100 (BEN:1374-1375); `PeerFeed` and `by=` readers read no blobs ahead (BEN:1376); 4 slow batches stall a stage (`inflight_batches` 4) (BEN:1629-1630); `by=` job in test mode ≈2,000 rows/s, 60k rows not done in 600 s (BEN:1725-1727); 885 `/etc/hosts` and 158 cgroup reads per job (BEN:570-572); relayed actor calls failed at 4994249 (BEN:771-772; later fixed per C-ACT-047 p4). Parts: scheduling and partitions (first four), memory (next two), commit (manifests, fragment conflicts, packs), blob reads (lookup, read-ahead), runner (inflight slots, by= rate), node identity (/etc/hosts reads).
- Never measured: Postgres catalog, real S3, multiple real machines, 10–100 machines (DES:43-45; BEN:1377; US:229). Part: benches / sim (RS4 §8 cases).
- Four partition tests failed once under `-n 4` load, unverified on main; "block any release until they run there with their errors captured" (FDN:197-201). Part: partitions.

---

## 5. Features checklist (nothing here may be lost)

Paths: PYI line numbers; runtime checks in `python/fieldgraph/project.py`, `graph/ops.py`,
`graph/refs.py`; CLI in `apps/fg/src/lib.rs` (LIB); system tables in
`crates/store/src/system/catalog_tables.rs` (CAT), `fleet.rs`, `writer.rs`.

### 5a. Module `fieldgraph` (public names are exactly 17: `python/fieldgraph/__init__.py:11-29`)

- `fg.project(name, *, store=None, cluster=None) -> Project`; `store=None` → `~/.fieldgraph/<name>`; local store = test mode in-process; `cluster="fg://host:port"`; credentials from `FG_TOKEN` or `~/.fieldgraph/credentials`; org "local" without tokens (PYI:33-42; F/auth:57-64).
- `fg.op(fn, *, name=None, init=None, batch=None, by=None, key="id", stream=(), concurrency=1, retries=3, timeout=None, resume=None) -> Op` (PYI:45-56); wraps functions, async functions, generators, async generators, classes (DES:106; ACF C-API-034).
- `name=`: default `fn.__qualname__`, unique per project (PYI:46).
- `init=`: class `__init__` kwargs once per worker process, may hold Values (resolved, in op key) (PYI:47; DES:190-192).
- `batch=fg.Batch(...)`: 1→1 only, lists in, equal-length list out (PYI:48; F/batching).
- `by="col"`: stream ops only, equal values to one process; 4096 buckets (PYI:49; DES:1372-1381).
- `key="id"`: yielded record field used as `_id`, missing → `_parent:index` / `_call:index` (PYI:50; DES:274-276).
- `stream=("x",)`: stream params for unannotated functions (PYI:51).
- `concurrency=N`: async calls in flight per process (PYI:52).
- `retries=3`: attempts per row/call (PYI:53). `timeout=`: seconds per attempt (PYI:54).
- `resume="param"`: generators, param replaced by last yield of its annotated type; streams restart at recorded cursor (PYI:55; DES:1079-1085).
- Six shapes from the signature: 1→1 Column; 1→N Table with `_parent`; N→M Table; N→1 Value; row + stream (1→1 or 1→N, stream read in full per row); source (no table input, yields) (PYI:59-64; DES:162-188).
- Generator `return` value as `.result`; each `iter()` a new pass; returned list is one value (PYI:66-67; DES:181-188).
- Class op `close()` before worker exit; class defining `stop`/`__enter__`/`__exit__` as actor is an error (PYI:68-69; DES:906-908).
- Definition errors: batch with yield or stream params; `by` without stream; `resume` on unannotated param; duplicate names; warning for dynamic code (PYI:69-73; DES:203-216).
- Docstring, dataclass field docs and SQL comments are descriptions (DES:218-223).
- `@fg.graph`: refs in, refs out; never adds columns to passed tables; output runs the inner steps it reads; fused on one worker with same results; key = hash of inner keys; nesting (PYI:77-85; F/graph:42-44; DES:598-626).
- `fg.Batch(*, max_items=32, max_cost=None, cost=None, max_wait_ms=50)`; `cost` column name or `fn(**row)`; OOM halving; NULL cost = 0 (PYI:88-91; F/batching:7-32; `graph/ops.py:41-48`).
- `fg.secret(name)`: resolved on the worker, never stored/logged/hashed, name in keys (PYI:94-98; F/secrets).
- Exceptions: `fg.RecipeConflict`, `fg.VersionGone`, `fg.PermissionDenied` (PYI:355-364).

### 5b. `Project`

- `p.name` (PYI:104).
- `p.table(name, source=None, *, store=None, index=(), doc=None, disk_cache=None) -> Table`: literal rows (editable), `None` (empty editable or reopen), writer (op output Table, table/view, Column) (PYI:106-138).
- Writers: each `p.table(name, X)` adds a writer named by the table it reads; same name replaces; other scripts' writers stay; `_id "<writer>:<id>"`; `_source`; columns by name, missing NULL, non-unifying types fail; order = first-added writer then its own order; editable table with rows takes no writers (PYI:114-120; DES:343-379; WD).
- `p.table` declared `None` then given a writer = feedback loop (PYI:122-123; DES:762-765).
- What is stored: named outputs, `resume=` ops, DDP ops, actors (PYI:124-126; DES:1050-1070).
- `store=URI` other root; `store=False` is an error (PYI:127-129; DES:1065).
- `disk_cache=True` keeps files on local disk (PYI:130-133). `index=` BTREE, zone maps otherwise (PYI:134-136). `doc=` (PYI:137-138).
- Name rules: non-empty, no ".", no leading "_" (`project.py:241-242`).
- `p.view(name, sql, *, params=None, store=True, index=(), doc=None, disk_cache=False) -> Table`: DataFusion dialect, unique `_id`, row-local streams, set-based waits, `:name` params in key, system tables as inputs, external Iceberg/Delta/Parquet at a snapshot, `project.table`/`org.project.table` read-only, `store=False` computed per reader (PYI:140-157; F/sql).
- `p.worker(name, *, ops, env=None, cpu=1, gpu=0, memory="4GB", count=1, hosts="*") -> None`: implicit "default" CPU worker; `count` processes or DDP ranks; `env` dir with uv.lock / `docker://...@sha256:` / None; fractional `gpu` (PYI:159-170; F/workers:114-257).
- `p.run(*targets, follow=False, refresh=(), keep=(), limit=None, name=None) -> Job` (PYI:172-206).
- Run rule: Table target = producer + every current column; Column target = its op; unlisted read as stored at start (`fg.jobs.inputs`); editable at latest, listed or continuous live; listed column the script did not define runs its stored recipe (PYI:175-187; DES:243-251).
- `follow=True`: continuous job, survives client exit, until `cancel()` (PYI:188-190).
- `refresh=[ops]` and `refresh={op: view_of_ids}` slice; streaming/N→1/1→N refresh whole (PYI:190-194; GIT 47440e9f).
- `keep=[ops]`: code change that keeps results; `fg.ops.keeps`; per-row (1→1) ops only per code (PYI:194-196; `coordinator.rs:333-361`; M:keep-approved).
- `limit=N`: per root, never read by a full run; positive int; ≥1 target (PYI:196-197; `project.py:509-512`).
- `name=`: sets `fg.jobs.name` (PYI:174; ACF C-API-021).
- Planning errors: stale code upstream (names steps, upper bound rows, fixing run); `limit=` sample upstream; stored column never computed; listed editable table read only by unlisted nodes; waiting node downstream of followed node; diamond through an unlisted per-row node; host policy; unknown `ops=` name (PYI:200-206; DES:527-543).
- `p.diagram(*targets) -> dict` with `boxes`, `edges`, `groups`; runs nothing (PYI:208-212; F/graph:33-36).
- `p.job(id) -> Job` (PYI:214-215).
- `p.drop(name | job_id | "cache:<op>")` with refusal rules (PYI:217-228; DES:236-241).
- `p.gc(target=None) -> dict` report keys `jobs_collected, jobs_forgotten, versions_removed, bytes_removed, cache_entries_removed, blobs_removed, copies_removed, workers_removed, columns_dropped` (PYI:230-238; GIT fab5e685).
- `p.sql(query, params=None) -> Result`: read-only, never computes, `?` and `:name` params, NULL for missing, blobs as hashes (PYI:240-243; ACF C-API-023).
- `p.get(ref)`: Value, Column (in `_pos` order) or blob hash; files come back as local Paths (PYI:245-247; ACF C-API-024).
- `p.actor(name, op, *, idle="10m") -> Actor`: calls logged in table `name` (`method`, `args`, `reply`), replay, rewind on divergence, `count=k` DDP with rank 0 replying, `idle` "90s"/"10m"/"2h"/None, ≤64 unanswered calls, one driver; rejection list (PYI:249-260; DES:800-908; ACA C-ACT-001..064).

### 5c. Refs, Job, Actor, Future, Result

- `Column.__getattr__` struct field; `bool(Column)` raises (PYI:265-267; `refs.py:171-172`).
- `Table.name`, `__getattr__`, `__getitem__`, `__setitem__` (names a 1→1 computed column of the same table, no leading "_"), `__delitem__` (removes recipe) (PYI:270-279; `refs.py:252-271`).
- `Table.of(type_)` exact type; `Table.append(rows)`, `update(row_id, **values)`, `delete(row_id)` on editable tables only; `Table.result -> Value` (one call only, not `by=`) (PYI:280-292; `refs.py:282-322`).
- `Value.__getattr__`; `Op.name`, `Op.__call__` (PYI:295-302).
- `Job.id`, `Job.status` ∈ queued, running, succeeded, partial, failed, cancelled (PYI:307-311).
- `Job.wait(timeout=None)` returns the Job, never cancels, prints per-op computed/cached/failed to stderr on failed rows (PYI:313-315; DES:479-480).
- `Job.cancel()`, `Job.progress() -> Result` (done, cached, pending, failed, throughput, workers), `Job.logs(*, op=None, follow=False)`, `Job.pin()` (PYI:316-322).
- `Actor.<method>()` → Future; `Actor.stop()`; context manager (PYI:327-336).
- `Future.result(timeout=None)`: re-raises; TimeoutError leaves the call running (PYI:339-344).
- `Result.__iter__` (RecordBatch), `to_arrow`, `to_pandas`, `to_pylist` (PYI:347-352).

### 5d. SQL features

- `FOR VERSION AS OF '<job>'` (input or output version) and `'<call>'` (rows read to final cursor) in `p.view` and `p.sql` (DES:325-330).
- External: `iceberg.db.t FOR VERSION AS OF 8812`, Delta at a version, Parquet snapshot ids, `parquet."<dir>"`; `FG_ICEBERG_CATALOG`, `FG_ICEBERG_WAREHOUSE`; rejected: Iceberg delete files, Delta deletion vectors, partitioned Delta, column mapping (DES:637-639; F/sql:156-174).
- Cross-project `project.table`, `org.project.table`; shares (DES:640-650; F/auth:96-103).
- Streaming vs set-based classification; joins on `_id`/`_parent` stream when inner; lookups against fixed sides (DES:654-669; F/sql:18-27, 52-57).
- Set-based views settle in follow jobs; duplicate `_id` fails the job (DES:675-690; F/sql:101-112).
- Reference views (runs ≥4096 rows) vs materialized (F/sql:138-152; DES:1462).
- Writers exposed as `<table>:sources` view (F/sql:118-137).
- Functions added: `map_concat`, `any_value`, IN subqueries in SELECT list (GIT 500e738d).
- `now()` / unsnapshotted external reads only with `store=False` (DES:694-697).

### 5e. CLI (`fg`)

- `fg --version`, `--help` (LIB:26-31; GIT 936ef9d4).
- `fg server [--store URL]` (LIB:40-43).
- `fg node --connect fg://host:port --runtime process|docker|k3s --policy FILE --memory SIZE|PERCENT --check` (LIB:45-64; F/workers:82).
- `fg worker start NAME --connect fg://…|unix:///…/node.sock`; `fg worker stop NAME` (LIB:170-181; GIT 009123ec).
- `fg project rm P` (LIB:186-189).
- `fg secret set NAME` (stdin) / `fg secret rm NAME` (LIB:194-199).
- `fg sql "QUERY"` with `FG_SQL_FORMAT` table|csv|json (LIB:80-82; F/sql:176-185).
- `fg gc [TARGET]` (table, view, `cache:<op>`, job) (LIB:83-88).
- `fg graph [JOB] [--store DIR | --cluster URL] [--project P] [--rows N]` JSON (LIB:95-106; GIT 2f25942d).
- `fg wait JOB [--store|--cluster] [--project] [--timeout S]`, exit 0/1/2/3 (LIB:107-121, 762-764).
- `fg ui [--store|--cluster] [--project] [--port 7766] [--listen 127.0.0.1]` (LIB:126-139; F/ui).
- `fg token create [--org O] [--node] [--owner] [--hosts H] [--policy F]`; `fg token revoke ID` (LIB:204-225).
- `fg share P.T --to ORG|public [--revoke]` (LIB:145-155).
- `fg store set ORG --role ARN`; `fg store unset ORG` (LIB:229-241).
- `fg update VERSION|latest` (LIB:161-165).

### 5f. System tables and columns (PYI:369-421)

- Every table has `_id`, `_pos`, `_job`; op outputs add `_parent`, `_call`, `_cursor`; writer tables add `_source` (PYI:418-421; DES:1520-1528).
- `fg.jobs`: id, name, status, submitted, started, finished, git_commit, git_dirty_hash, bundle, client_host, targets, pinned, inputs (`{node, table, version}`) (PYI:369-372; CAT:88-106).
- `fg.calls`: id, job, op, op_key, call_key, partition, worker, attempt, started, finished, status, rows_in, rows_out, rows_cached, cursor, gpu_seconds, wait_s, blob_s, worker_s, transfer_s, bytes_in, bytes_out, args (map) (PYI:373-378).
- `fg.ops`: name, op_key, code_hash, packages, reaches, init, args, defined_in_job, doc, current, keeps (PYI:379-382).
- `fg.errors`: job, op, call, _id, attempts, error_type, message, traceback, time (PYI:383-384).
- `fg.logs`: job, op, worker, process, time, stream, line (PYI:385).
- `fg.workers`: name, process, host, env, cpu, gpu, memory, ops, transport, started, alive, status, reason (PYI:386-388).
- `fg.recipes`: table_name, column, op_key, job, defined, current (PYI:389-390).
- `fg.versions`: table_name, version, job, committed, rows (PYI:391-393; GIT 52eb4a60).
- `fg.tables`: name, kind, doc, op, columns, rows, bytes, defined_in_job, defined, project, org, shared (PYI:394-398).
- `fg.edges`: job, upstream, downstream, op, label, rows_in, queued, read, starved_s, saturated_s, blocked_s (PYI:399-408).
- `fg.projects`: name, org, store, created, opened (PYI:409-410).
- `fg.nodes`: id, host, labels, cpu, gpu, memory, budget, started, alive, leases, version (PYI:411-417).
- Internal, not queryable: `fg.tracebacks`; catalog tables `job_graphs`, `leases`, `logs`, `sources`, `shares`, `job_code`, `codes`, `coverage`, `kept_calls` (F/graph:50; F/partitions:80, 142; F/sql:124; F/auth:96; F/workers:270; CB:122; RS1).
- Internal columns `__fg_key_<c>`, `__fg_recipe_*`, `__fg_hash`, `__fg_id_idx`, `__fg_btree_<c>`, `__fg_zone_<c>` (DES:1529-1533).

### 5g. Storage contract (frozen like the API, DES:1508-1586)

- `store/tables/<t>.lance`; `store/blobs.lance` (`hash fixed_size_binary(32)`, `bytes`, `written`); `store/cache/<op>.lance`; `store/_fieldgraph.json` (contract 4); internal `system/`, `logs/`, `_running/`, `_gc`, `_catalog.sqlite`; job ids as Lance tags; arrays as `{data, shape, dtype}`; reference view metadata `fg.ref.*`; DuckDB/Polars/pandas read without fieldgraph (DES:1510-1586; ACF C-STO-020..030).
- Store roots: local, `file://`, `s3://`, `gs://`; `store_id` 32 hex; per-org paths `<root>/<org>/<project>` (DES:1588-1626; GIT 27a8e864).
- Retention: `FG_RETENTION` default 7d, hourly; pinned and running jobs kept; `VersionGone` (F/cache; DES:1628-1657).

### 5h. Environment variables and files

- Settings table (F/workers:87-108): `FG_LISTEN` 0.0.0.0:7333, `FG_CATALOG`, `FG_STATE_DIR` ~/.fieldgraph/server, `FG_CA`, `FG_TOKEN`, `FG_HOST_ID`, `FG_HOST_LABELS`, `FG_NODE_LISTEN`, `FG_NODE_DIR`, `FG_PYTHON`, `FG_CACHE_ROOT` /var/cache/fg, `FG_DISK_CACHE` 64GB, `FG_COMMIT_INTERVAL_MS` 10000 (test 200), `FG_WORKER_IDLE_MS` 300000, `FG_TRANSPORTS` shm,unix,tcp, `FG_SHM_DIR` /dev/shm, `FG_NO_CGROUP`, `FG_DOCKER_SOCKET`, `FG_KUBE_API`, `FG_NODE_NAME`, `FG_PROJECT`, `FG_CLUSTER`.
- Elsewhere: `FG_STORE` (F/sql:178), `FG_PARTITIONS` 1024 (F/partitions:21-23), `FG_HANDOFF_MS` 30 s (F/partitions:64-68), `FG_RETENTION` (F/cache:12-13), `FG_REJOIN_GRACE_MS` 10 s (F/workers:421), `FG_STORE_PROBE_MS` 2000 (F/workers:132), `FG_STORE_SESSION_SECONDS` 3600 (F/auth:143-144), `AWS_ENDPOINT_URL`, `AWS_REGION` (F/auth:145), `FG_SECRET_KEY_FILE` (F/secrets:28-31), `FG_SQL_FORMAT`, `FG_LOG` (F/transport:9), `FG_NODE_SOCKET`, `FG_WORKER_NAME` (F/workers:358), `FG_TEST_MODES` (F/workers:535).
- Internal plumbing (code only): `FG_WORKER_TOKEN`, `FG_WORKER_INDEX`, `FG_WORKER_COUNT`, `FG_WORKER_ENV`, `FG_HOST_POLICY`, `FG_WORKER_OPS`, `FG_WORKER_RESOURCES` (`crates/node/src/node/processes.rs:199-229`), `FG_WORKER_IDENTITY`, `FG_NODE_ADDRESS` (LIB:665-666), `FG_ARENA_BYTES`, `FG_UPDATED_TO`; memory settings `LANCE_MEM_POOL_SIZE`, `MIMALLOC_PURGE_DELAY=0`, `MALLOC_MMAP_THRESHOLD_=131072` (`crates/core/src/memory.rs:35-41`).
- Worker env: DDP `RANK`, `WORLD_SIZE`, `LOCAL_RANK`, `MASTER_ADDR`, `MASTER_PORT` (20000–39999), `CUDA_VISIBLE_DEVICES`; `FG_*`, memory settings and cloud credentials stripped (F/workers:343-346; F/secrets:10-22).
- Files: `~/.fieldgraph/credentials`, `$FG_STATE_DIR/auth.json` (0600), `tls/ca.pem`, `identity.json`, `jobs.json`, `version`, `_coordinator.json` marker (local `fg gc` refuses a marked store), host policy JSON, systemd units `deploy/systemd/fg-server.service`, `fg-node.service`, `deploy/k3s/` (F/auth:23-33, 107-123; F/workers:110-112; GIT 0e895ddd, 154250f3).

### 5i. Runtime behaviours that are features (from feature docs)

- Auth: loopback-only without tokens; TLS with cluster CA; mTLS on node data ports; one-time 60 s data tickets; relay fallback; identical `PermissionDenied`; reserved names fg, iceberg, delta, parquet, datafusion, public; per-org client buckets with STS refreshed 5 min before expiry (F/auth; F/workers:42-58).
- Transports: in-process direct, shm arena (≥64 KiB, half of `memory=`), unix socket, TCP+TLS Arrow IPC; `FG_LOG=fgp=trace` with secrets never logged (F/workers:277-298; F/transport).
- Workers: process reuse, `close()` with 30 s kill, restart backoff 0.1 s → 5 s, 10 min start deadline, cgroups `memory.max` only, admission headroom min(10%, 4 GB) + 256 MB, GPU admission whole/fraction, `oom_score_adj` 800, rejoin grace 10 s, client redial 60 s, other-language workers 1→1 (F/workers:151-543).
- Updates: `fg update`, nodes update when idle (F/workers:452-491).
- Blobs: 8 MB chunks, settle before commit, 32 MB packs, conditional puts required (F/workers:493-530).
- Execution: chunk lanes 4 → 64, ~100 ms compute chunks, source chunks 256 yields or 50 ms, stream read-ahead ~256 MB, edge memory floors, commit 10 s/64 MB (F/execution).
- Tables: fragments ≤65,536 rows, chains, upsert by `_id`, compaction every 64 commits, ≤4 chains, BTREE/zone maps, Python type table, tensors as structs, type unification (F/tables).
- Partitions: P=1024, leases, hand-off, fencing, crash-safe log builds, catalog rebuild limits, simulator (F/partitions).
- UI: ELK graph, 1 s polling, 20,000 calls per job read cap, 200-row sample popup, `/sizes` sampling 256 rows, `/sql` ≤1000 rows, token and Host checks, endpoints are not an API (F/ui; M:ui-scale).
- Skill (`skills/fieldgraph/`): edit an op without `_v2` copies, `fg.ops WHERE current`, stored recipe run on new rows, debug and slow guides (SK SKILL.md:13-83).
- Library (DES §11): `asr.Transcriber`, `audio.Diarizer/Denoiser/cut/prosody`, `quality.MOS/Classifier/train_voice/train_style`, `prompts.Processor`, `g2p.Phonemizer/AlignmentReward`, `sources.search/channel_videos/wikipedia/hf_rows/hf_emotions/hf_recording`, `learning.fit/Resumed/drain`, `training.speaker_budget/asr/export_asr`, `asr.features`, `files.materialize` (DES:1792-1813). Speech example keeps the acceptance pipeline, RL and library (GIT b677de10; examples/speech/README.md).

---

## 6. Contradictions between notes

Each: both sources, then which is newer. Where the newer one is a plan, the rewrite follows it;
where it is a doc of today's code, the newer plan decides.

1. Write path. M:edge-rule-plan (2026-11-13): "The write path stays", narrow design pending owner. Newer: M:internals-free-api-fixed (2026-11-13 later: internals may be replaced wholesale) and RS4 + RR (2026-11-24/25: publish, coordinator-only commit, commit log deleted). Newer wins: the write path may be replaced. MEMORY.md one-liner still says "keep the write path".
2. Performance bar. M:performance-target-80pct and FRI:73 (2026-11-13): ≥80% (time ≤ floor/0.8). RD:21-24, RS4, RR and the same note's 2026-11-24 update: ≥75% (≤ floor/0.75) at 0.2/20/150 ms. Newer: 75%. CLAUDE memory index line says "≥75–80%".
3. Request plan. M:request-count-plan (2026-11-13): approved 8 steps incl. "blobs via commit log" and "cross-node group commit for data tables". RR P1–P6 and RS4 §8 (2026-11-24/25) replace the commit log with publish. Newer: RR. Step 8 (drop per-call Lance tags) carried through (GIT ef4e40e4).
4. Speech numbers. 27.7 s (FD:219), 31.25 s (FCI; RD:284), 37 s at v0.4.21 (RCP:31), 10.25 s wall (RR §2, newest trace after 36705e61). Target: RD user + 1.0 s gate; RS4 §7.6 user + 0.84 s; RR user + 0.38 s at 150/170/20 and + 0.64 s at 150 everywhere. Newest: RR.
5. Rerun with an external input. RS4 §7.3: 2.5 r, passes the 2.7 r gate. RR §4/O7: 0.45 s vs 0.40 s gate, fails, decide before step 8.6. Difference is submit accounting (r/4 vs ½ step). RR newer; open.
6. Commit rate per table. RD:297 ≈12 commits/s at 20 ms; RS4 §4.2 25 cycles/s with 2 requests; RS4 §5 threshold "under 10 commits/s per table". Same date; RS4 refines RD.
7. Cell storage. CSD/CSG GO 2026-11-13 06:43; RCP 11:16 same day lists cell logs "parked: measured slower"; M:cell-storage-decision 2026-11-24 branch deleted. Newest: abandoned. RD:311 "step 4 measures before choosing" vs RS4 §5 "Decision: one path, nothing to measure". RS4 newer.
8. Call tags. CSD item 8 / CSG §3 (older) keep call-id tags; RCP step 8 (approved) drops them; FCD D2 "Call tags stay in gc (ef4e40e4)". GIT ef4e40e4 (2026-11-13): streaming calls no longer tag versions; `fg.calls.cursor` resolves; gc keeps their versions. Newest: no per-call tags.
9. Sources API. RW1 `include/exclude` (Nov 9 00:16) → RW2 `t.sources[...]` approved (Nov 9 03:39; M:api-rework-approved) → WD multi-writer `p.table(name, X)` (Nov 10), `t.sources` removed (GIT 8e14f167). M:api-rework-approved still names `t.sources`. Newest: writers. `_id` across sources: RW1 error; RW2 `spotify:<id>`; WD `<writer>:<id>` (newest). Row order: RW1 source-name; RW2 first-included; WD first-added writer (newest).
10. US story 1 "multi-source needs a hand-kept UNION ALL" and "`p.run(samples)` does not run the columns" (US:33-35) vs writers (WD) and table-target rule (GIT 9843f09b). US is older (Nov 9); gaps closed.
11. user-stories.md location. RD:120 and plan/README.md:25 say `~/projects/fieldgraph/user-stories.md`; no such file exists; the only copy is `~/fieldgraph-handoff/user-stories.md`. M:work-inside-fieldgraph (2026-11-24) says nothing new goes to handoff, but reading old material there is allowed. Unresolved: the repo copy is missing.
12. Diagram. GIT b8aa6cd9 (`p.diagram(json=True)`, owner-approved, Nov 8), d3 (`fg diagram` command). GIT 2f25942d (2026-11-25): text drawing removed, `fg diagram` → `fg graph`, `json=` gone, `p.diagram` returns a dict. Newer wins. ACC files and ACF C-API-035 still list `fg diagram`.
13. Frozen CLI list. ACF C-API-035 (Oct 23): exactly `server, node, worker, secret set, sql, gc, token create, store set`. Today PYI/LIB add `worker start/stop`, `project rm`, `secret rm`, `graph`, `wait`, `ui`, `token revoke`, `share`, `store unset`, `update`, `--version`. ACF C-DOC-010 bans a UI; `fg ui` exists. AG:35 list omits `fg wait`; DES:150 includes it. The frozen checklist predates owner-approved additions (GIT ad054201, 27a8e864, c9542054, 009123ec).
14. Stub copies. ACF C-API-002 allows removing `docs/api/fieldgraph.pyi`; ACA C-ACT-001 requires both byte-identical; AG rule 4 and M:internals-free-api-fixed name `docs/api/fieldgraph.pyi`; plan/README names `python/fieldgraph/__init__.pyi`. Today both exist and are identical (GIT fab5e685 "docs stub is the package stub again").
15. Failed-row representation. DES:305-309, ACF C-TBL-019: a row failing all attempts is absent with its descendants. FIX2-P:8 (Oct 23 ruling): failed cells NULL and views keep the row. Actor failed calls keep a NULL `reply` row (ACA C-ACT-006). Unverified which today's code does for per-row ops; settle by reading the commit path and `test_tables.py`.
16. Recompute copies. FIX2-Q:11 ruling: constant 2 copies (table + cache) satisfy requirement 25. architecture.md:242 and F/tables:14 say "one new copy". Unresolved wording.
17. Commit size. ACF C-EXEC-030: ~64 MB. FIX4-Y:8: docs follow code, 256 MiB. DES:1336 and F/execution:115-117 say 64 MB. Unresolved; RS4 sets fragment close at 64 MB.
18. Disk cache default and bound. AG:263 and M:local-node-disk-cache (`FG_DISK_CACHE` default 64GB, run with 3GB locally); GIT c1000c8d: `HF_HOME`/`TORCH_HOME` no longer set, envs evicted only below 10% free; AG:263 still says models go under the node's machine cache unless `HF_HOME` is set. RD (G) says `HF_HOME`/`TORCH_HOME` sit under the budget. FRD §5 proposes a hard bound; DES says soft. Newest code commit c1000c8d (2026-11-24); docs disagree.
19. Worker lifetime. GIT c7b0a35d (Nov 12): plain workers stop with their job. GIT ec9fd4ef (Nov 24) and RD rule 7: processes stay warm, released at end of input, idle class ops 5 min. Newer wins.
20. Batching queues. GIT 0dfc43f9: per call site; GIT 28d9d436 (Nov 24): shared queue restored. Newer wins. RD:320 says M "Fixed in step 0" while RS0 only reproduced it.
21. Key migration. RD:353-355, 380-381 offline rewrite; RS1 §1.4 per-call automatic keep, no rewrite. RS1 newer.
22. Unresolvable imports. RS1 §1.1 planning errors; RS1 Changes "stay out of keys, as before". Changes section newer.
23. Node compaction. RS1 §2.4 nodes stop compacting; RS1 Changes 1d keeps those calls. Changes newer.
24. Split rule and fragment leases. RS1 §2.5 split when uncovered fragments ≥ 2× nodes; RS1 Changes 1f by ≥2 fragments per node, row split kept for small tables (also F/partitions:13-23). RD:266-268 "A lease is a set of fragments". unverified whether RS4 assumes the original rule: settle by reading RS4 §3 lease description against `crates/coordinator` lease split code (GIT b83c87c2 splits big tables by fragment).
25. Edge memory. ARCH:224 fixed 4 batches + 64 MB per stored edge; ARCH:234 and d4 one node budget with a 4-batch floor. d4 is the decision; ARCH:224 is outdated wording.
26. Coordinator role. DAG:82 "control only"; ARCH:48-50 and AG:147-148 the coordinator applies rows that commit-log entries and edits carry; d13 coordinator never reads/writes table bytes, narrowed by FIX2-R:11 to its own system tables. RR: coordinator is the only writer of Lance versions, nodes PUT files and the coordinator commits manifests. Newest: RR (coordinator commits, does not carry row bytes except inline parts < 256 KB).
27. Full test suite. AG:204-210, 227-231 and WB:33 document running the whole suite. M:no-full-suite (2026-11-12) and M:no-long-test-runs (2026-11-25): never. Memory notes newer.
28. Worktrees. WB:4 assumes worktrees; AG:238-242 and M:single-checkout-end-state (2026-11-24) forbid them. Newer forbids.
29. `fg worker` syntax. AG and CLAUDE.md text `fg worker --connect fg://` (CB:30, 99) vs LIB `fg worker start NAME --connect`. Code and GIT 009123ec newer; AG text stale.
30. Token revoke. F/auth:158 "not implemented"; PYI:458, LIB:222-225 implement it (GIT ad054201). Doc stale.
31. `keep=` scope. PYI:195-196 "a DDP group op cannot be kept"; code rejects any non-1→1 op (`coordinator.rs:344-352`); SK edit-op.md:49 "per-row ops only". Code newest.
32. Catalog-backed tables. CAT:13 six (jobs, ops, recipes, tables, versions, workers); F/sql:20, F/sql:62, F/workers:49-50, DES:1157-1159 each list a different subset; DES:1752-1753 adds edges, projects, nodes. Code is the truth.
33. Docs index and settings. docs/README.md lists 3 of 12 feature docs; F/workers:74 says every setting is in its table but 11+ vars are missing (§5h).
34. Status of the project. DAG:7-9, 33 "runtime does not exist"; ARCH:1 "(proposal)"; DES:10 and AG:7 "partly implemented". DES/AG newer.
35. Scale claims. AG:75, DES:117, 1405 10–100 machines; DES:43-45, US:229, README:6-8 measured only on ≤4 simulated machines (6 Docker containers in BEN:505-508); acceptance p5 coordinator saturates at 33–84 machines (pass5:15). Requirement stands; evidence missing.
36. Resilience. AG:70 resilient; ARCH:310 v1 jobs wait while the coordinator is down; DES:1439-1440 lease clocks pause. Consistent only if "wait" counts as resilient; RD rule 12 requires a reason on every wait.
37. Line-count rule. M:process-feedback-2026-11-13 and FDN:145 "a change that adds more than it deletes is wrong"; FCD ≈ +780 net sent to the owner as a trade; M:internals-free-api-fixed: large net reduction is a goal; RR §7: ≈28.6k target vs ≈82k, "20k is not reachable with every feature kept"; RS1 §3 misses "delete more than add" by ≈60 lines. Newest: RR budget.
38. API symmetry vs additions. M:api-rework-approved: API changes symmetric add/remove. RD §6 adds `refresh={op: slice}`, `fg.versions`, `fg --version`, `fg.edges.read` with no removals; GIT 2f25942d removed `p.diagram(json=)`, text drawing. Unresolved; RD changes were made 2026-11-24.
39. "No needless tables/columns" (M:design-from-user-stories) vs RS1 adding catalog tables `coverage`, `kept_calls` and a counter row. These are internal (not user-visible), so not a direct conflict.
40. Bench docs. BEN:4-5 says results are from commit 344ad55 but most sections use other commits; benches README has no 0.2/20/150 topologies and no 75–80% target (§3 of BEN digest). Benches predate the redesign targets.
41. Several bench numbers disagree with each other (1M all-hit rerun 1.8 s / 1.182 / 0.557 / 0.242 / 0.229 s; first row 0.029–0.063 s TM; coordinator RSS 368 / 447–480 / 704–802 MiB) (BEN:93, 760, 1449, 1520, 1749; BEN:924, 1456, 1596). Each is from a different commit; the newest line in the file is the latest measurement.
42. Inline size. FD rule 9 (rejected) 256 KB; FCD `INLINE_BYTES` 1 MB; FRD inline records ≤ 64 KB, edits ≤ 1 MB; GIT 3ae989c3 small appends inline below 64 KB; GIT 701f58d9 blobs ≤ 1 MB with submit; RS4/RR inline parts < 256 KB. Newest plan: 256 KB (RR).
43. Appends window. RCR step 7 adds a 100 ms window per log reply; FCD D3 deletes the `WINDOW` sleep; GIT 95ae80ce (2026-11-24) removes the 100 ms group-commit window. F/partitions:162-169 still says system-table appends wait up to 100 ms. Code newer; doc stale.
44. Release state. M:auto-release (patch release after each change) vs M:no-release-with-known-bugs; GIT: main reset to v0.4.22 (91fceb09), v0.4.23–27 exist only on a backup branch, no tag since 2026-11-13. Open bugs in §4 block any tag.

### 6b. Contradictions between memory notes and process rules

Dates are the notes' `modified` dates or the dates written in them.

45. Release gate. M:auto-release (2026-11-10) defines the gate as the full gate: workspace tests, every `tests/*.py`, tour test and cluster, speech. M:no-full-suite (2026-11-12) says never run all tests, "not even before a release": new tests and 2–3 affected files, plus clippy and ruff. The newer note wins. M:no-release-with-known-bugs (2026-11-09) still blocks any tag while a bug is open.
46. sccache and build jobs. M:fast-builds-and-tests (2026-10-21) says sccache is set and `CARGO_BUILD_JOBS=2`, with at most ~3 agents compiling. M:sccache-one-version (2026-10-26) and AG:246-247 say no sccache and `RUSTC_WRAPPER` unset. M:agents-no-idle-waiting (2026-10-22) and WB (Oct 26) say `CARGO_BUILD_JOBS=3`. The MEMORY.md index lists both "sccache" (fast builds line) and "No sccache". Newer: no sccache. Job count is unresolved (2 vs 3).
47. Worktrees. M:merge-check-compile (2026-10-22) runs `cargo check` "in an idle worktree". M:disk-cleanup-cargo-targets (2026-10-22) deletes finished worktrees' targets. M:agents-no-idle-waiting says one cargo job "per worktree". M:single-checkout-end-state and AG:238-242 (2026-11-24) say never use worktrees. Newer forbids. Dangling links to notes that do not exist in the memory dir: `[[user-try-worktree]]` (M:cluster-frozen-build) and `[[seed-worktree-target]]` (M:sccache-one-version).
48. Where material lives. M:handoff-acceptance-state (2026-10-23) puts acceptance material in `~/fieldgraph-handoff/`. M:work-inside-fieldgraph (2026-11-24) says nothing new goes there and supersedes it. Old handoff files stay readable.
49. Asking the owner. M:owner-wants-features-not-internals (2026-11-13) says ask the owner no questions; research and decide. AG rule 4 (AG:274-276) and M:internals-free-api-fixed (2026-11-13) say API changes, large ones at least, need owner approval. M:act-dont-ask-dont-inflate allows questions only for real forks. plan/README.md (2026-11-25, newest) says "API and features are fixed" and "Internals may be replaced wholesale". This governs the rewrite: no question is needed for internals, and no API change is planned.
50. One file vs many. M:plan-ahead-for-scale (2026-11-14) says one md file, with the target architecture at the top: "one md, otherwise you will lost context". RD plus RS0–RS4 plus RR (2026-11-24/25) split the plan into 7 files, and `plan/` adds one file per planning agent. Newer practice is many files. The rule's intent (target architecture first, steps checked against it) still applies.
51. Baseline runs. M:process-feedback-2026-11-13 says "No baseline runs and no old-copy runs": benchmark only the new build and compare with numbers already measured. RB (2026-11-24) is a baseline measurement of main for the §4 cases. The newer practice measured a baseline once. The rule against repeated per-step baselines stands.
52. Small steps vs batches. M:simple-code-is-fast (2026-11-13 addendum) says "one small change, measure, show the number". M:speed-work-feedback (2026-11-24) objects to one small change per build/test cycle and wants several changes per round. RS4 §8 says "one change per step". Newest: several changes per build+test round (M:speed-work-feedback). The plan/README goal is one pass, then compile and test once.
53. `fg.op` storage options. ACF C-API-008 (Oct 23) lists `store=True` on `fg.op`. pass2-Q:70 and SCOPE2 list `store=` and `disk_cache=` on `fg.op`. GIT acfe9683 (2026-11-06) moved storage options to names: `fg.op` lost `store=` and `disk_cache=`, and `p.table`/`p.view` got `disk_cache=`. PYI:45-56 has neither on `fg.op`. Code and stub are newer.
54. Memory index vs notes. The MEMORY.md one-liners "Speed design status — … keep the write path, narrow design pending owner" and "Hardware-limit target ≥75–80%" lag their notes' later text and RD/RR (see #1, #2). The note bodies and the plan files win.
