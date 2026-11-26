# Fieldgraph redesign proposal (2026-11-24, revised after code review)

This proposal turns the problems of the last month into a few rule changes instead of more
fixes. It starts from the owner's requirements (`invariants.md`) and the stories in it,
groups every reported problem by root cause, and gives one fix per cause, plus a small
API change and the order of work. It changes no code yet.

Status: proposal, checked against the code by six read-only reviews (API, cache keys,
views and hand-off, workers and resources, every use case in the stories, checklists,
examples and tests). §8 lists what the reviews changed. Groups A, B, I–M of §5 were reproduced on `main` in step 0 (`redesign-step0.md`,
`tests/test_redesign_repro.py`: 16 xfail tests); C–H were checked by reading the code
and measured (`redesign-baseline.md`).

## 1. Requirements

`invariants.md` items 1–20 are the requirements, as written there. AGENTS.md requirements
21–32 stay too: the client never materializes data, 1→1/1→N/N→M/N→1 from the signature,
nodes group into one node (`@fg.graph`), a run computes only what is asked, a controllable
cache, keys that ignore what cannot change results, long-lived nodes and feedback loops,
node libraries as packages, hosted training, process/Docker/k3s, box diagrams, the
acceptance workflows. Speed target (§4): every case reaches at least 75% of its
hardware, protocol and network floor, at 0.2 ms, 20 ms and 150 ms links alike; boot is
almost instant; the first new row never waits for the size of an upstream table; the TTS
benchmark run takes under 10 minutes on one 5090.

No feature is removed. The first draft cut `stream=`, `key=` and `disk_cache=`; the code
review showed each cut destroys a feature (§8), so the API does not shrink. The cut is in
rules and internal code instead. §6 adds four things and changes one meaning
(fractional `gpu=`).

## 2. The stories, in the proposed API

Each story is an acceptance test of step 5. Names marked `(new)` are in §6; everything
else exists today.

**S1. YouTube speech pipeline** (invariants.md, first story). One script, one run, every
step streaming into the next.

```python
@fg.graph
def speech(channels):
    videos = scrape_videos(channels.channel)                 # 1→N
    videos["rating"] = rate(videos.title, videos.thumb)
    good = p.view("good_videos", "SELECT * FROM videos WHERE rating > 0.5", store=False)
    audio = download_audio(good.url)                         # 1→1, blob
    segs = cut(diarize(transcribe_parakeet(audio)))          # 1→N
    segs["asr1"], segs["asr2"], segs["asr3"] = asr1(segs.audio), asr2(segs.audio), asr3(segs.audio)
    segs["clean"] = denoise(segs.audio)
    segs["mos"] = mos(segs.clean)
    segs["style"], segs["voice"] = style_cls(segs.clean), voice_cls(segs.clean, voice_ckpt)
    segs["prompt"] = llm_prompt(segs.asr1, segs.asr2, segs.asr3, segs.style, segs.voice)
    segs["phonemes"] = phonemize(segs.prompt.text, g2p_ckpt)  # checkpoints from S3, S5
    return segs

p.table("common", speech(p.table("yt_search", rows)))       # one writer of `common`
p.run(p.table("common"))                                     # all of it, streaming
```

**S2. Many HF datasets into the same pipeline.** Adding a dataset is one line; already
computed rows stay cached. Sources run only when listed (approved run rule).

```python
names = ["xyz", "abc", "n"]
for name in names:
    raw = p.table(f"hf_{name}", hf_download(name))           # 1→N source per dataset
    p.table("common", to_common(raw))                        # one more writer of `common`
p.run(*[p.table(f"hf_{n}") for n in names], p.table("common"))  # only new rows compute
```

**S3. Classifiers from emotion datasets.** N→M training yields metrics and checkpoints
while it runs. Library trainers without annotations keep `stream=`.

```python
emo = p.view("emo", "SELECT * FROM common WHERE emotion IS NOT NULL")
emo["f0"] = f0_features(emo.audio)
train = fg.op(library.train_voice, stream=["examples"])  # unannotated library trainer
voice = p.table("voice_train", train(emo))                   # N→M: Metric / Checkpoint
p.run(voice)
p.sql("SELECT step, loss FROM voice_train WHERE loss IS NOT NULL")  # live metrics
```

**S4. TTS benchmark.** Models and voices go through calibration, the benchmark and then
the results; adding a model reruns only that model.

```python
takes = p.table("takes", synthesize(requests.text, requests.voice, requests.model))
takes["scores"] = score(takes.audio)                         # batched detectors
limits = p.table("limits", calibrate(p.table("calib"), takes.scores))  # N→M: a row per detector
ranking = p.view("ranking", RANKING_SQL)                     # reads takes, limits
p.run(takes, limits, ranking, keep=[score])                  # keep: faster code, same results
```

**S5. G2P with RL (the feedback loop).** A training op yields checkpoints, the generator
reads the latest one live, and the reward flows back. Uses design §3.10 as it is.

```python
words = p.table("words", wiki_words(p.table("wiki").text))
ckpt = p.table("g2p_ckpt")                                   # declared: a loop
cands = p.table("candidates", propose(words.word, ckpt))     # reads the latest checkpoint
cands["loss"] = align_loss(cands.audio, cands.phonemes)
p.table("g2p_ckpt", rl_update(cands))                        # N→M: yields Checkpoint
p.run(ckpt)                                                  # runs the whole loop
```

**S6. Recompute only part, or compute more.** `score` was edited in place to fix a bug
that changes only Polish rows; some outputs are bad; a new model is checked on one voice
before all of them.

```python
pl = p.view("pl", "SELECT _id FROM takes WHERE lang = 'pl'", store=False)
p.run(takes, keep=[score], refresh={score: pl})              # (new) other rows kept, Polish redone
bad = p.view("bad", "SELECT _id FROM takes WHERE wer > 0.5", store=False)
p.run(takes, refresh={synthesize: bad})                      # (new) redo those takes and what reads them
one = p.view("one", "SELECT * FROM requests WHERE model = 'new' AND voice = 'v1'")
one["audio"] = synthesize(one.text, one.voice, one.model)    # a named column: stored, cached
p.run(one)
p.run(takes)                                                 # the rest; v1's cells are hits
```

Stories 1–16 of `user-stories.md` stay acceptance stories too.

## 3. Core rules

Every feature follows from these. A feature that needs an exception is a design bug, not a
special case to add.

1. **Cell.** A table is rows of cells. A cell's key is its op's call base plus the identity
   of what it read: argument values, stream input identities, call-site table names of
   N→1 and streaming calls, `store=False` columns by their cell key, `init=` Values by call
   identity (today's `cell_keys`). A result depends only on its key; one key has one value.
2. **Op version.** As today: the code an op reaches (functions, literal constants,
   defaults, closures; a class by its whole body and bases, since `self.` calls cannot be
   followed) plus the package versions it imports. Packages come from the env the worker
   runs: the uv lock (equal to the client's today), or the image digest for a `docker://`
   env, known at planning without building anything. Options Fieldgraph owns are not in
   the key (`batch`, `concurrency`, `retries`, `timeout`, `workers`, `count` outside DDP,
   `by`). User arguments always are, `device` included: it can change numerics.
   A struct output that gains a field is a code change; fill it with `keep=[op]` and
   `refresh=`, so one key never holds two values.
3. **Hand-off.** Rows go from step to step as soon as they exist: in memory inside a
   process, over the data connection between processes. A commit makes rows durable and
   visible to other jobs and SQL. A reader inside the job never waits for a commit:
   - a join on `_parent`/`_id` with two live sides reads the parent from an in-job index
     by `_id` built from the live log, and stays streaming;
   - a later pass (epoch trainer, DDP pass) reads the complete, ended stream from the
     job's spilled live log, so every pass sees the same rows;
   - a set-based step waits for the end of its input stream, or, over a live editable
     input, runs at each settled version of it (today's follow behaviour).
   A set-based view is keyed by the identity of its inputs (producer keys), as streaming
   calls already are, not by input versions.
4. **Crash and history.** Committed cells stay valid whether or not their inputs
   committed, because keys are content (rule 1). Durability is ordered, readers are not:
   a commit that carries a cursor, a yield of a `resume=` type or a call's end commits
   after the input rows it covers. So `_cursor`, resume and `FOR VERSION AS OF '<call>'`
   always name rows that exist. After a crash the job continues and each step recomputes
   only cells with no committed key. Positions (`_pos`) come from the producer's reserved
   ranges. A `UNION ALL` or a table with several writers orders rows by writer (in the
   order writers were added), then each writer's own order (as `p.table` documents
   today); each writer has its own reserved range, so it still streams and the order is
   deterministic.
   `fg.jobs.inputs` records the versions read from outside the job.
5. **Views.** A view is row-local or set-based.
   - Row-local, maintained per row by key, including input deletes and updates: filters,
     projections, `UNION ALL`, joins of any kind (inner, left, semi, anti, `NOT IN`) on
     `_id`/`_parent`, and lookup joins where every side but one is read at a fixed version
     (a dimension table, an external snapshot).
   - Set-based: recomputed in full from its inputs, then diffed against its own previous
     output by `_id`, so downstream gets deletes and updates.
   No diff algebra for aggregates, subqueries, self-joins or outer joins of two live
   inputs. A GROUP BY over 1B rows that must stay live is written as per-key logic in a
   `by=` streaming function.
6. **Run.** As approved in `~/fieldgraph-handoff/rework-proposal-v2.md`. A table target is
   the whole dataset; nothing upstream runs unasked; code-stale steps upstream are a
   planning error naming the run that fixes it; editable tables are read at latest;
   `limit=` per root. An `@fg.graph` output runs the steps inside the graph that it reads.
7. **Resources.**
   - Planning reads only catalog metadata and coverage (rule 9), never rows. An op with nothing
     to compute needs no worker and no host, so a fully cached run needs no GPU host.
     Policy errors still come before anything runs. A worker starts and its env is built
     once coverage shows uncovered rows for its op (rule 11); a DDP group is placed all
     ranks at once.
   - A worker process serves several ops and jobs. It is released when every op it serves,
     in every job, has reached the end of its input and has no open call, never on an
     empty queue. Idle class-op processes stay for reuse (5 minutes, as today), but node
     admission stops idle processes of the same project when a new one needs the room.
     Actors (`idle=`), follow jobs, loops and hand-started workers keep their processes.
   - `gpu=` counts devices as today. `gpu=1` or more takes whole devices, pinned with
     `CUDA_VISIBLE_DEVICES`; a fraction packs inside one device by its memory. Nodes
     report memory per device, and admission counts every job on the node.
8. **Slices.** Partial work is always a slice, a view of row `_id`s.
   - Running a slice computes its missing cells; the full table reuses them later (rule 1).
   - `refresh={op: slice}` recomputes that op's cells on the slice's rows, evaluated at
     job start, plus the cells that read them; other ops' cells stay. It works for per-row
     ops; a streaming, N→1 or DDP call refreshes whole, as today.
   - `keep=[op]` together with `refresh={op: slice}`: the op's other rows keep their
     cells under the new code, the slice is recomputed.
   - The new values are written to the tables this run writes. The replaced keys are
     tombstoned in `cache:<op>`, so another table holding them misses and recomputes
     when it is itself run (nothing runs unasked, rule 6). Older versions stay as they
     were.
   - Failed rows are never cached, so the next run computes only them.
9. **Work follows change, not size.** Coverage is recorded per (column, fragment):
   the fragment id, the data files of the argument columns, and the effective key base.
   It is written beside each commit, so it never points at a Lance version gc removed.
   A run finds its misses from coverage: fragments added since, fragments whose argument
   files changed (another op's cell write does not count), or a changed base. Only those
   rows are read, hashed and probed. A 1B-row upstream table with nothing new costs a
   metadata read; 1,000 new rows at its end cost 1,000 rows. Today's `current_cells`
   (`crates/node/src/execution/stages/table.rs:688`) does this for one case (a leaf table,
   one machine); the rule makes it the only path.
   - **Effective base:** the call base plus `init=` Values, stream identities and the
     bases of identity-kept `store=False` upstream columns. When one of them is produced
     in the job, coverage is decided once it is resolved.
   - **Compaction and gc** carry coverage over: a rewritten fragment is covered when all
     its source fragments were (`order::rewrite` knows them). No content hashes, no
     stable row ids.
   - **`keep=[op]`** moves coverage to the new base; a **tombstone** in `cache:<op>`
     (rule 8) is part of the base, so tombstoned keys miss.
   - **Each lease** reads only its uncovered fragments; a reader in the job reads the
     uncovered rows its consumers need, not the whole table.
   - **Input kinds:** row-local views map to their root fragments; set-based views,
     stream parameters and N→1 calls use their one call key; external tables use their
     data file paths as fragments; `limit=` counts covered rows toward the limit in
     `_pos` order.
   Cell keys stay the truth (rule 1): coverage only says where they cannot have changed.
10. **No idle round trips.** Every request on a row's path is pipelined: many batches in
    flight per link and per worker process (today a process takes one request at a time,
    `crates/node/src/pool.rs:108`), windows sized to the bandwidth × latency product.
    Leases, rows, cancels and progress are pushed, never polled (today: lease retry and
    cancel flags every 200 ms, node commits every 10 s, fixed 100 ms and 50 ms windows).
    A lease is granted with its range in one message, not a `next_chunk`/`chunk_done`
    pair per chunk. Commits run beside the data path and never delay the next step
    (rule 3); the end of a stage is one message, not a settle chain. The sequential
    round trips per job are a constant per case (§4 table), never a number per step,
    batch or row.
11. **Boot.** `p.run` to the first computed row costs only the round trips the work needs:
    - the client caches op-code hashes, the parsed `uv.lock` and git state per file
      content on disk, not per process; it uploads only bundle files the store lacks
      (already content-addressed);
    - the coordinator plans from catalog state kept in memory; index builds
      (`set_index`) and op-cache snapshots leave planning and run in the background;
    - envs are checked once per lock or image digest and remembered on the node (no
      `python -c` per lease); warm processes of the project are reused;
    - a worker starts as soon as coverage shows uncovered rows for its op, so its start
      overlaps the first input read (consistent with rule 7: no uncovered rows, no worker);
    - the first rows are dispatched as soon as they are read, before the rest of the
      input is listed, also for tables with several writers.
12. **Waits.** Every wait shows a reason in `fg.workers.reason` or `fg.edges`. A wait on
    work (a lease, a commit, a placement, a worker start) has a deadline; a wait for
    outside input (follow jobs, loops, actors) has none. On a cluster a job belongs to
    the cluster: a dead client never orphans it. Test mode keeps `ClientDied`, since
    there the client is the runtime.

## 4. Target architecture: 100 machines, 1B rows

```
 client ──bundle, plan──▶ coordinator ──leases (job, partition range)──▶ node × 100
                           │ catalog: jobs, calls, versions, ops         │
                           │ no user rows on the data path               ├─ workers (process/docker/k3s)
                           ▼                                             │   rows in memory / shm
                         store (S3/R2/local): Lance tables, blobs ◀──────┘ commits per partition
```

- **Rows** move node to node over the data connection (rule 3), never through the
  coordinator. Cell writes to existing rows go through the node that holds that range's
  lease for the job (movable and fenced, as today). A lease is a set of fragments, not
  an `_id` hash range: today every fragment holds rows of every hash partition, so 100
  nodes would rewrite the same column files. `by=` still routes rows to processes by
  hash; only storage ownership follows fragments. Appends from any node create new fragments and need no owner. Edits of
  editable tables keep going through the coordinator's commit sequence. `by=` calls and
  1→N steps keep running where they run today.
- **Floors.** Floor = compute (GPU/CPU at full use) + bytes / bandwidth + the minimum
  number of sequential round trips × latency. Gate: every case at ≥ 75% of its floor,
  i.e. time ≤ floor / 0.75, measured at 0.2 ms, 20 ms and 150 ms links (the simulated
  cluster). RTT is the link round trip; `op` is the op's own time.

  | Case | Floor | Gate at 150 ms | Measured on `main` at 150 ms (0.2 ms) |
  |---|---|---|---|
  | Boot: `p.run` to first row computed | 3 RTT (submit, lease, first input read) + op | 600 ms + op | 6.17 s (0.56 s); about 39 sequential round trips |
  | Rerun with nothing new over a big upstream table | 2 RTT (submit, metadata) | 400 ms | 6.4 s at 10k, 100k and 1M rows alike (0.3–0.56 s); about 41 round trips |
  | 1,000 new rows at the end of a big table: first output / done | boot + one fragment read | ≈ 600 ms + op | 6.12 s / 16.0 s at 1M rows (0.39 / 0.77 s) |
  | One row through 3 steps on 3 nodes | compute + 3 one-way hops | compute + 300 ms | 16.4 s (1.32 s); ≈ 5 round trips per hand-off, ≈ 60 after the first row |
  | Steady throughput | min(compute, bandwidth) | ≥ 75% of it | 75.7 µs per row (16.4 µs), latency-bound: ≈ 1.7 round trips per 4,096-row batch, ≈ 350 B on the wire per 30 B row |
  | Speech job (speed report) | user code + 0.755 s | user code + 1.0 s | 31.25 s |
  | TTS benchmark, one 5090 | GPU compute | under 10 min | not reached |

  Measured once (`redesign-baseline.md`, `benches/redesign_baseline.py`): debug build,
  equal RTT on every link, connections already open. Rows did not change the time up to
  1M rows and 100 fragments; the reported long waits behind big tables did not reproduce
  at that size, and step 0 finds their cause. Where the time goes: chains of sequential
  store requests at submit (≈ 1.6 s), planning (≈ 2 s, opens the table's index) and node
  start (≈ 4.5 s: table opens, probe, a second index load); after the first row, commits,
  the call log and job end (≈ 60 round trips); during the run, a cache-key index build
  (7.9 of 27.6 s at 50k rows). There is no warm worker on `main`: every job starts one.
  A cold worker adds its Python start and imports; that time is measured and shown in
  `fg.workers.reason`, and it overlaps the first input read (rule 11).
- **Throughput limits to design for** (speed report): one table takes about 12 commits/s
  at 20 ms to the store, so commits batch per partition and per time window, sized so that
  100 nodes stay under that rate.

## 5. Problems by root cause

Every item of the Nov 4–24 inventory, by the mechanism behind it, and the rule that
removes it. Benchmark and rating-app items are out of scope here (fixed in tts-benchmark).

| Root cause | Problems reported | Fixed by |
|---|---|---|
| **A. Views updated from version diffs** | Step 0: C1–C7, join-view duplicate `_id`s, subquery views and dropped-view rerun are **gone** (fixed on `main`). Left: after each streaming run the view stage reruns the whole view query twice more (`view.rs:1800–1825`); W2 double evaluation still true by code | Rule 5, now for simplicity and cost, not for open correctness bugs |
| **B. Op key from the wrong place** | Step 0: package versions come from the client's lock, not the worker env (`keys.py:128`, reproduced); default arguments are keyed under the module path, so moving a package changes the key (`keys.py:358`, reproduced). **Gone or not a key bug:** editing calibration in `failures.py` leaves `detect_failures`' key unchanged; `keep=` works when `device` is added to `init`; the NISQA rename comes from the benchmark's own `model_name` (`tts_benchmark/models.py:421`) | Rule 2: worker-env packages, defaults keyed by qualname without the package path |
| **C. Commit barrier between steps** | 2.5 s per hand-off; ~9 sequential round trips per op; speech job 31 s vs 4.5 s floor; 8-minute cache check before every benchmark run; parent joins reread the parent every batch; 10 s source fan-out; 200 ms lease polling | Rules 3, 4, 9, 10; the cache check reads every input row except in one case (a leaf table on one machine, `table.rs:688`), so its cost grows with the table, not with what changed |
| **D. Cell writes rewrite whole columns** | 211–1,024× write amplification; Lance commit conflicts ("missing original fragments", DataReplacement); job tag already exists; commit-log bugs 24–26 | Rule 4 plus range leases (§4); the cell-logs attempt failed on rereading tails, so step 4 measures before choosing |
| **E. Process lifetime and GPU accounting** | GPU memory kept until job end; finished job's worker blocks the next; OOM next to 3 Beetle processes; envs built for fully cached ops (3 min, 5–7 GB each); cached rerun needs a GPU host; memory reservations block planning | Rule 7 |
| **F. Waits without deadline or reason** | silent stalls (Nov 12, 13, 20); 10-minute pauses; orphaned jobs; no recovery after a node link drop; poisoned lock after a full disk; full node disk hangs the job; silent `fg node` exit with `GLIBC_TUNABLES` | Rule 12 |
| **G. Unbounded local state** | blob cache 64 GB per project per store; env, uv, image, weight and client caches unbounded; disks full Nov 11, 13, 17, 24 | One LRU budget per node over every cache, shared hard links counted once, `HF_HOME`/`TORCH_HOME` set under it. Pinned: blobs waiting for commit, files being handed to a reader, blob paths given to a worker, envs and images in use or being built, bundles of running jobs, and `disk_cache=` tables (kept, highest priority) |
| **H. Operations gaps** | no auto-restart after reboot; cancel only in process mode; node labels from the token; certificate tied to the token; fresh nodes lack `Python.h`, compiler, espeak, nvrtc, open-file limit; manylinux tag; rebuilding main broke the running cluster | Shipped systemd units with restart (node id kept in `identity.json`); `fg node --check` lists every missing system dependency before joining; cancel through docker/k3s stop, never a container serving another job or a hand-started worker |
| **I. Hard to see what happens** | Step 0 reproduced: failed-row message needs a second query; no `fg --version`; no `fg.versions`; `information_schema` fails; `fg.edges` labels a column writer with the table it reads; `fg sql` JSON drops null keys. Still true by code: "batching queue stopped" for disk-full; `fg.calls` lags `fg.edges` | §6 items 2–3; errors carry the first row's message; progress from one source |
| **J. One row fails its batch** | Step 0 reproduced both: one row's exception fails its batch; ONNX OOM is not recognised (`inprocess.py:342`) | A failed batch bisects like the OOM path (about log₂ n calls) before a row counts as failed; innocent rows keep their `retries=`; the OOM test also matches ONNX's message. A batched op seeds from its first row, so a row run alone may draw other random numbers (allowed non-determinism, documented) |
| **K. SQL gaps** | Step 0: DataFusion is already 54; `unnest` of list-of-struct, a column named `values` and the ambiguous-field failure are **gone**. Reproduced: no `map_concat`, no `any_value`, IN-subquery inside CASE fails, `array_has` fails because an all-None literal list field is stored as Utf8 (a Fieldgraph typing bug) | Register the two functions; fix the list typing; each case as a test |
| **L. Schema changes** | Step 0: editable schema changes, removed op classes, `del` and `p.drop("cache:…")` on gone ops work (**gone**). Reproduced: a declared-row-type table has no columns while its first job runs, and the error then says "row type is not declared"; a never-run table is "not found" | Declared row types give columns up front |
| **M. Lost or unchecked releases** | Step 0 reproduced: the lost batching-queue fix (`1e5a28f7`): `test_rows_of_several_tables_share_one_queue[tm]` fails, 3 batches instead of 1 (`misses.rs:378`); v0.4.23–27 shipped after targeted tests | Fixed in step 0; step 5 gate: every story test, plus every §4 case |

## 6. API changes

No name is removed: each removal the first draft proposed would destroy a feature (§8).
Four additions and one changed meaning, each needed by a story or a reported problem.

| # | Change | Why |
|---|---|---|
| 1 | `p.run(refresh={op: slice})`: recompute one op on a view of rows, also with `keep=[op]` on the same op; `refresh=[op]` stays | partial recompute (S6) |
| 2 | `fg.versions`: table, version, job, committed, rows | `FOR VERSION AS OF` needs a list |
| 3 | `fg --version` | I |
| 4 | `fg node --check` | H |
| 5 | changed meaning: fractional `gpu=` packs by GPU memory inside one device | E; whole devices unchanged |

Unchanged on purpose: `stream=` (lambdas, `functools.partial` and library functions have
no annotations to read), `key=` (`key=None` is the fix for duplicate ids of 1→N records),
`disk_cache=` (pins a table's files across jobs), `keep=`, `batch=`, `resume=`,
`retries=`/`timeout=`/`concurrency=` per op, `name=`, `init=`, `by=`, `store=`, `index=`,
`doc=`, `params=`, `follow=`, `limit=`, `p.get`, `p.view(store=False)`, `p.diagram`,
actors (`p.actor`, `idle=`), `fg.secret`, `p.drop("cache:<op>")`, `fg gc cache:<op>`,
`_pos` order of `UNION ALL` and writers.

## 7. Steps

Each step is checked against §3 and §4, deletes more lines than it adds, and is accepted
by its stories as tests (not unit tests alone). Every command has a timeout.

0. **Verify the inventory and measure the floors.** Measure each case of the §4 table
   once on `main` at the three link latencies, to fix the baseline. Reproduce each §5 item on `main` as a failing test, or drop
   it. For B, find which part of the key caused each recompute. Fix the independent bugs
   on the way: commit-log bugs 24–26 and the lost batching-queue fix.
1. **Keys and coverage (rules 2, 9).** Coverage per (column, fragment), carried
   through compaction; leases as fragment sets; the probe reads only uncovered rows. Image digest for docker envs; any key part step 0 finds wrong. If
   keys change, one offline rewrite of the `__fg_*` key columns and `cache:<op>` keys from
   the stored inputs, with no op run; `key=` and `stream=` stay in `shape_bits`
   byte-identical. Stories S4 and 3.
2. **Views (rule 5).** Classify at planning, with lookup and anti joins row-local; delete
   the diff code for set-based views. C1–C7 tests stay. Stories S1, 8 and 12.
3. **Resources and waits (rules 7, 12), disk budget (G), operations (H), batches (J).**
   Stories S3, S4, S5 and 9, 13.
4. **Hand-off, pipelining and boot (rules 3, 4, 10, 11).** The speed core. Its design states the floor and the target
   for S1 and S4 first, then covers the cases that broke earlier rounds: `_pos` order,
   `follow=True` readers, loop readers, actor results, two-live parent joins, later
   passes, cursor durability order. Measured once at the end: every §4 case at
   0.2/20/150 ms on the simulated cluster, and S4 on one 5090.
5. **Slices and API (§6, rule 8), docs, skill and tts-benchmark migration.** Release gate:
   all stories pass, every §4 case is at ≥ 75% of its floor, the benchmark runs in under
   10 minutes, and no bug is open.

## 8. What the code review changed

The first draft would have removed or broken these; each is now kept:

- **Kept `stream=`** (removal broke lambdas, partials and library trainers, S3) and
  **`key=`** (the only fix for duplicate 1→N ids, used by `minimal.py`, the speech example
  and about 35 tests). Removing either would also re-key every generator op.
- **Kept `disk_cache=`** as a pin inside the node budget; kept `"cache:<op>"` strings
  (ops created inside graphs have no object to pass).
- **`device` stays in the key** (fp16 vs fp32); struct fields re-key as before.
- **Key migration** is an offline rewrite, not the `keep=` path (which covers per-row ops
  only).
- **Views:** lookup, anti and `NOT IN` joins stay streaming (human review with
  `follow=True`, blocklists, external snapshots); two-live parent joins stay streaming.
- **Hand-off:** later passes, cursors, resume and `FOR VERSION AS OF '<call>'` keep exact
  rows via ordered durability; followed views over editable tables still run per settle.
- **Workers:** released per process at end of input, not per op on an empty queue; idle
  model reuse, actors, follow jobs and loops kept; `gpu=` keeps whole devices.
- **Run rule:** a graph output runs only the steps it reads, as today.
- **`_pos` order** stays writer order, then each writer's order: arrival order would give
  one key two values for an N→1 call over a union.
- **Refresh on a slice** tombstones replaced keys instead of writing into tables the run
  does not target.
- **Stories S2, S3, S4, S6** rewritten to match the current API (sources listed, trainer
  output named, calibration as a table, `score` edited in place instead of a new op).
  Checked against `fieldgraph.pyi`, not run.
