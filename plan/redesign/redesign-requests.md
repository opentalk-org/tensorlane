# Requests per use case: today and after publish (2026-11-25)

Every request a job makes, where its data moves, and which requests are on the path.
Source for "today": the trace of job `job-1c606ebe1c35`, the speech job at 150 ms on every
link (`benches/redesign_baseline.py speech 1 150`, after 36705e61): the store's request log
(173 requests, one line each) and the node/coordinator message log. Line numbers below are
lines of those two logs (scratchpad `gate/sp.log`, `gate/sp.proc`).

Columns used in every table:

- **Total requests**: every request the job makes, on or off the path.
- **Total request time**: the sum of their round trips (what the links carry, not wall time).
- **Sequential on path**: requests that each wait for the one before and that the job's end
  waits for; one-way messages count as 0.5.
- **Path time**: their time. Wall time = path time + user code + local CPU.

Link times at "150 everywhere" (the bench today): store request 0.15 s, node↔coordinator
message one way 0.075 s. At the design's topology (redesign-step4.md §7.6): node↔coordinator
150, node↔store 170, coordinator↔store 20 ms.

## 1. Where data can move

```
                 submit, wait, job_done                commit: data file, txn, manifest, tag
   client ─────────────────────────────► coordinator ─────────────────────────────────────► store
                                          ▲      │                                            ▲
               publish (file names +      │      │ lease, cancel, "table T is at version V"   │
               rows under 256 KB inline)  │      ▼                                            │
                                     ┌─────────────────┐  push stream (rows, cells)  ┌──────────────┐
                                     │ node m1         │◄──────────────────────────► │ node m2      │
                                     │  stages: one    │  blob bytes, peer to peer   │              │
                                     │  process, edges │                             │              │
                                     │  in memory      │                             │              │
                                     └─────────────────┘                             └──────────────┘
                                       ▲ shm: Batch, Result, Release,        │ GET inputs not on any node
                                       │ put_blob, Fetch (blob = file path)  │ PUT files over 256 KB, blob packs
                                       ▼                                     ▼
                                     worker processes                      store
```

| Channel | What moves | Cost per transfer | Today | After |
|---|---|---|---|---|
| In process (node stage → stage) | rows, cells as Arrow batches on edges | 0 requests | yes | same |
| Node ↔ worker, same machine | Batch/Result/Release over shm; a blob is a file path (put_blob, Fetch) | 0 network, µs | yes | same |
| Worker → worker, same machine | always through the node: Result → edge → Batch | 0 network | yes | same |
| Node → node | today: a lease node pushes to home, one batch in flight; blobs fetched from a peer | 1 one-way per batch (today: 1 RTT) | stop-and-wait | stream with credit, no reply per batch |
| Node → coordinator | today: commit log (one in flight, waits for reply), progress per op per batch, finished | 0.5–1 RTT each | 5 logs, ~63 progress | publishes (blob packs early, one at the end), progress once per second |
| Node → store | today: input reads, index pages, log files, cell prepare reads/writes, blob commits | 1 RTT each | 51 requests | input reads not cached, files over 256 KB, blob packs over 256 KB |
| Coordinator → store | commits, tags, inline files | 1 RTT each | 122 requests | commits (data∥txn, then manifest), tags |
| Client ↔ coordinator | submit, wait, status | 0.5 RTT each | 4 | same |

Rule for "p2p where it can be": rows and blobs go to the next step through memory, shm or a
node-to-node stream. The store is written beside the path and read only for data no node holds.
The coordinator gets file names and small rows, never sits between two steps, and is the only
writer of Lance versions.

## 2. Speech job today: every request

Data flow (1 node, 1 worker process running all 15 ops, `conn=3` in sp.proc):

```
yt_search row (node disk cache, written by the append before the job)
  → scrape ─rows→ videos ─rate→ good_videos (filter in the node) ─download→ blob A 320 KB
  → transcribe (Fetch A: path) → diarize → cut ─→ blob B 32 KB per segment ─→ common rows
  → asr1, asr2, asr3, denoise (Fetch B) ─→ blob C 32 KB → mos, style, voice (Fetch C)
  → prompt → phonemize → common cells
Every arrow is in process or shm: no network between steps.
```

### 2.1 Store requests (173)

| # | Group | From | sp.log lines | Requests | Sequential on path | Path time | Note |
|---|---|---|---|---|---|---|---|
| R1 | Tag the job's inputs at planning | coord | 368–383 | 16 | 0 (awaited at job end, done long before) | 0 | |
| R2 | Cache index `page_lookup` reads | node | 384–397, 413 | 15 | 2 (one wave of 13, then scrape's alone) | 0.30 | |
| R3 | Commit log files: node PUT + coordinator seal PUT | both | 398, 420, 442, 494, 514; 408, 430, 476, 513, 525 | 10 | seals: 5 | 0.75 | the log also goes inline in the message |
| R4 | Coordinator builds logs 1–4: data PUTs, then txn + manifest PUTs | coord | 399–407, 414–428, 443–474, 495–511 | 72 | 2 per log = 8 | 1.20 | includes commits of node-prepared cell files |
| R5 | Node prepares cell files: HEAD manifest, GET old data, PUT file | node | 410–412, 431–435, 477–485, 487, 490 | 19 | 10 | 1.50 | rows are new in this job: nothing old to read |
| R6 | Node commits `blobs.lance`: PUT pack, HEAD, PUT rows file, LIST, txn, manifest | node | 436–441, 486–493 (blob part) | 12 | 11 | 1.65 | |
| R7 | Output tags: early (per log) and at the end (update-then-create: PUT, HEAD, HEAD, GET, PUT ×3) | coord | 409, 429, 475; 526–540 | 18 | 5 | 0.75 | |
| R8 | `fg.calls` commit conflict: data, commit, second commit of the same version, delete, LIST, retry | coord | 516–524 | 9 | 6 | 0.90 | two commits of one table in flight |
| R9 | `fg.calls` index pages on the path | coord | 512, 515 | 2 | 1 | 0.15 | |
| | **Total** | node 51, coord 122 | | **173** | **48** | **7.20** | total request time 173 × 0.15 = **26.0 s** |

### 2.2 Messages (not store requests)

| Group | Count | Sequential on path | Path time |
|---|---|---|---|
| client → coordinator: submit, wait, status ×2 | 4 | submit 0.5, job_done 0.5 | 0.15 |
| coordinator → node: Lease (49 KB) | 1 | 1 | 0.376 measured (one way would be 0.075: the 49 KB lease is past the TCP window after idle) |
| node → coordinator: log ×5 with reply | 5 | each reply gates the next log; counted in R3–R6 | (in R3–R6) |
| node → coordinator: progress with reply | ~63 (seq 70–137 minus logs) | 0: dispatch never awaits progress (O4 refuted, `plan/risks-fieldgraph.md` O4: `crates/node/src/node.rs:1069–1094`); cut's first batch did leave 0.15 s after a progress reply (sp.proc 666–683), cause unsettled | 0 (the 0.15 s gap stays in §2.3, unexplained) |
| node → coordinator: finished, update; coordinator → node: job_done | 3 | finished 0.5 | 0.075 |
| node ↔ worker over shm: Assign ×15, Batch/Result/Release per op batch, put_blob ×3, Fetch ×~10 | ~70 | 0 network | 0 |

### 2.3 Today's wall time, 10.25 s for 1.6 s of user code

| Span | sp.proc / sp.log | Time | What fills it |
|---|---|---|---|
| submit → lease at node | 427.81 → 428.30 | 0.49 | submit 0.075, plan 0.04, lease 0.376 |
| lease → first batch | 428.30 → 429.675 | 1.37 | R2 0.30, then **1.1 s with no request or message** (open item O1) |
| user code | 429.675 → ~431.5 | 1.83 | 1.6 user + 0.15 gap before cut's first batch (O4: not a progress wait, cause unsettled) + dispatch |
| commit queue after compute | ~431.5 → 437.14 | 5.64 | 36 sequential requests of R3–R6, R8 (4.4 s) + two gaps with no request: 0.6 s before blob B's PUT (O2), 0.65 s before the conflict retry's LIST (O3) |
| job end | 437.14 → 438.06 | 0.92 | finished 0.075, end tags 5 waves 0.62, job_done 0.075, 0.15 local |

## 3. Speech job after the change: every request

Changes, each tied to the requests it removes:

| Change | Removes | Requests | Path time |
|---|---|---|---|
| P1. Publish: the node sends file names and parts under 256 KB inline (blob packs too) and keeps them until the ack; it never waits for a reply before the next one | R3 log files, R5 prepare (cells of rows new in this job are inline parts, written once by the coordinator), R6 except packs over 256 KB | −40 | −3.9 s |
| P2. Coordinator commits per table, one commit in flight per table, on the head it holds: data, then the manifest, no txn file (see "Commit" below) | R4 becomes one wave pair at the end; R8 (no second commit of a table in flight); R9 after the reply | −15 | −1.95 s |
| P3. Publish only (a) blob packs as soon as they exist and (b) at the job's end, unless an ordered part or a reader outside the job needs it sooner, or `commit_interval` passes | intermediate logs 1–4 | (in P1/P2) | — |
| P4. Tags: the coordinator PUTs the tag JSON itself (put-if-absent of Lance's `TagContents` to `<table>/_refs/tags/<job>.json`), in parallel with the last manifest PUT, and deletes it if that PUT fails. Lance's `Tags::create` is not used: it HEADs the manifest first, so it cannot run beside the manifest PUT (`plan/risks-lance.md` R10, lance `dataset/refs.rs:345–361`). `manifest_size` is known before the PUT (the handler holds the bytes). Input tags after the reply | R7: 18 → 3 PUTs, no HEAD/GET rounds; R1 stays off the path | −15 | −0.75 s |
| P5. Index page lookups from the node's disk cache, or pushed with the lease | R2 | −15 | −0.30 s |
| P6. Small lease: it names the graph and the code by hash (cached on the node), carries the manifests of the leased fragments only and no blob bytes; it is one message split into 14,336 B chunks over the m = 19 path connections, each within TCP's restart window of 10 segments = 14,480 B, so up to 256 KiB costs ½ RTT after idle (interfaces.md §2.1, §3.1; `plan/risks-network.md` §2, `plan/risks-fieldgraph.md` O6) | 0.3 s of the 0.376 s lease | 0 | −0.30 s |
| P7. Transaction kinds: one Lance transaction per table per cycle, so one version. It is an `Update` carrying the cycle's new fragments (with their base and op files), every op file on an existing fragment and every deletion file (risks-lance R8 settled; O10). When the cycle adds fields (a new column, a struct's new child), the same whole cycle is one `Merge` in place of the `Update`, 0 extra: Lance's `Merge` keeps every original fragment and its `physical_rows`, may change deletion files and add fragments (`plan/interfaces.md` §2.3). There is no `add_columns` at job start and no `DataReplacement`. A type change is a `Maintenance::Widen` cycle of its own (interfaces.md §4.2 "Types") | the `Merge` wave latency-jobs X2 counted | 0 for speech (all its rows are new: one transaction per table) | 0 |

**Commit** (P2; `plan/risks-lance.md` R1–R3). Lance asks the commit handler for manifests newer than
the read version on every commit. Today's `HeadsHandler` (`crates/store/src/session.rs:217–345`,
switched on by `trust_heads`, set by the coordinator at `crates/coordinator/src/server.rs:562`)
answers it from memory: an empty stream when its head equals the read version (`:298–311`), so
the LIST costs nothing; on any commit error it forgets the head and the retry lists for real.
The rewrite keeps it. Lance writes the txn file, then the manifest, in sequence; data files are
the caller's. So the coordinator starts the Lance commit as soon as the publish arrives, while
the data files still upload, and the handler's `commit()` waits for that table's pending file
PUTs before the manifest PUT. The txn file is not written at all (interfaces.md §2.3
`Committer::commit`, review-7 N4): `BlockWrap` answers its PUT with Ok and sends nothing, since
every reader, the conflict path included, takes the inline copy in the manifest (lance
`dataset.rs:1293-1310`, `io/commit.rs:281`, `:334-356`). A commit is data (1 step), then the
manifest (1 step, 1 request); a commit with no data file (a hit-only rerun's records) is 1 step. A commit makes no
other request when all four hold: (a) every published data file carries `file_size_bytes` and
every fragment `physical_rows` (else Lance reads sizes per file); (b) `with_skip_auto_cleanup(true)`
(else a full cleanup can run on the commit path); (c) on the local filesystem
`LANCE_USE_VERSION_HINT=0` (else one more PUT of the version hint after the manifest); (d) the
head `Dataset` from the previous commit is reused (else one ranged GET of the index section when
the manifest is over 64 KiB). Every cycle of a table is one transaction (P7), so no table
commits two in sequence.

| # | Group | From | Requests | Sequential on path | Path time (150 everywhere) | Path time (150/170/20) |
|---|---|---|---|---|---|---|
| N1 | submit | client | 1 | 0.5 | 0.075 | 0.075 |
| N2 | lease (small) | coord | 1 | 0.5 | 0.075 | 0.075 |
| N3 | input row: node disk cache (in this bench the node wrote it) | — | 0 | 0 | 0 | 0 |
| N4 | blob A pack, 320 KB: node PUT, then publish | node | 1 PUT + 1 msg | 0 (lands ~1.1 s before the end) | 0 | 0 |
| N5 | blobs B, C, 32 KB: inline in a publish, coordinator writes the pack | node → coord | 2 msgs, 2 PUTs | 0 (C: 1.4 + 0.075 + 0.30 = 1.775 s user time, before the rows' manifest at 1.825) | 0 | 0 |
| N6 | `blobs.lance` commits for A, B, C (rows file, manifest) | coord | 6 | 0 | 0 | 0 |
| N7 | last publish: rows and cells of videos, good_videos, common, 15 caches, fg.calls, inline | node | 1 msg | 0.5 | 0.075 | 0.075 |
| N8 | data files, 19 tables in parallel | coord | 19 | 1 | 0.15 | 0.02 |
| N9 | manifests (no txn file) ∥ output tags (3, direct tag-JSON PUTs, P4), in parallel | coord | 22 | 1 | 0.15 | 0.02 |
| N10 | catalog records (Postgres beside the coordinator), job_done | coord | 1 msg | 0.5 | 0.075 | 0.075 |
| N11 | input tags (16), after the reply | coord | 16 | 0 | 0 | 0 |
| N12 | progress, once per second | node | ~3 | 0 | 0 | 0 |
| N13 | node ↔ worker shm (same as today) | — | ~70 | 0 | 0 | 0 |
| | **Total** | | **store 66 (node 1, coord 65); messages ≈ 10 (§6c)** | **4** | **0.60** | **0.34** |

Store count: 1 (N4) + 2 (N5) + 6 (N6) + 19 (N8) + 22 (N9) + 16 (N11) = 66 (was 88 with txn files).
All 19 tables' rows are new in the job, so each takes one `Append` (P7): no `Merge`, and
19 × 2 = 38 end requests.

Total request time: store 66 × 0.15 = 9.9 s at 150 everywhere (today 26.0 s); at 150/170/20,
1 × 0.17 + 65 × 0.02 = 1.47 s.

Path: 0.075 (N1) + 0.075 (N2) + 0.075 (N7) + 0.15 (N8) + 0.15 (N9) + 0.075 (N10) = 0.60 s at 150
everywhere; 0.075 × 4 + 0.02 × 2 = 0.34 s at 150/170/20.
Wall time = 0.60 + 0.04 plan + 1.6 user = **2.24 s, user + 0.64** at 150 everywhere; 0.34 + 0.04 =
**user + 0.38** at 150/170/20. Gate: user + 1.0, allowed user + 1.2 (§6g): passes at both.
This holds only if O1's 1.1 s is designed out (§5); with it, user + 0.64 + 1.1 = user + 1.74,
over the allowed 1.2. O4's 0.15 s gap is not a progress wait (refuted); if it stays unexplained
and on the path, user + 0.79, still within the allowance.

## 3b. Changes for the cases latency-jobs.md found over their gates

Each is a named change to the request plan, with its request count and path effect. Paths at
150 ms everywhere (C) and 150/170/20 (D), priced as `plan/latency-jobs.md` §0.1, with the
corrected end block of this file: last publish ½, data 1, manifests ∥ tags 1, job_done ½ =
75 + 150 + 150 + 75 = 450 ms at C, 75 + 20 + 20 + 75 = 190 ms at D. latency-jobs priced its
done paths with a separate tag wave (its X1) and a `Merge` wave (its X2); P4 and P7 remove both,
so every done path below is 150 ms (C) or 20–40 ms (D) shorter than there. Verdicts in §6g.

| # | Case | Change | Requests | Path C | Path D |
|---|---|---|---|---|---|
| P8 | LJ004: first run from a new script, node never saw the project (2 MB bundle) | the client uploads the bundle in the background from `fg.project()` or the first definition; submit and lease carry only its hash; the node GETs the bundle by hash in parallel with the input read | +1 upload (beside), +1 node GET (in the input-read step); the bundle leaves both messages | 75 + 1,050 + 75 + 1,050 + 150 = 2,400 → 75 + 75 + 150 = 300 | 2,400 → 75 + 75 + 170 = 320 |
| P9 | LJ009 / O7: rerun with an unpinned external input | the tag PUTs go in parallel with the snapshot check (Iceberg metadata GET, Delta log LIST or Parquet LIST); if the snapshot changed, rows are uncovered, the job computes and its end replaces the tag with a plain overwrite PUT (not put-if-absent, which would fail; readers resolve versions from the catalog, P17) | 6, unchanged (+1 tag PUT only when the snapshot changed); steps 4 → 3 | 75 + 150 + 150 + 75 = 450 → 300 | 75 + 20 + 20 + 75 = 190 → 170 |
| P10 | LJ014: 1,000 rows into a 1B-row table whose cache has 1B entries | the probe reads `page_data.lance` byte ranges itself, from the page lookup it holds, through the `Pipe` (window by bytes), so the ≈ 998 pages are one step (Lance's `lookup_page` is private and reads cores − 2 pages at a time); index segments probed in parallel; deletion vectors read only for fragments holding a found row; live segments per index ≤ 8 (`OptimizeOptions::append()` per cycle, `merge(k)` for tiers, risks-lance R14); the first batch is small, so the first row waits for one page | ≈ 1,017 (5 messages, 1,000 node GETs: input, tail, 998 pages; 12 coordinator), unchanged; sequential page steps ⌈998 / 14⌉ = 72 → 1 | first 11,100 → 150 + 150 + 150 = 450; done 450 + 450 = 900 | first 12,560 → 150 + 170 + 170 = 490; done 490 + 190 = 680 |
| P11 | LJ023: `p.table` rows naming 100k local files of 30 KB | the client hashes files locally (BLAKE3, cached by size and mtime), asks `has_blobs` once per chunk of hashes, streams the missing files packed (64 MiB packs) through the `Pipe` to the node; the node PUTs packs in parallel parts and publishes once; `blobs.lance` commits before the rows | 200,000 → ≈ 290: 100k × 30 KB = 3.0 GB; 3.0 × 10⁹ / 64 MiB = 44.7 → 45 packs × (create + 4 parts + complete) = 270, plus the hash checks, 1 publish and the commits | 30,000 s → 150 + 2,400 + 150 + 150 + 75 + 3 × 150 + 75 = 3,450 | 30,000 s → 150 + 2,400 + 170 + 170 + 75 + 3 × 20 + 75 = 3,100 |
| P12 | LJ029: speech job on 3 nodes (2 cross-node hops with blobs A and B) | blobs up to the 1 MiB push batch limit ride the edge push in the same stream instead of a peer request after it, so blob A (320 KB) rides it (interfaces.md §3.1 "Blobs on edges", R9-B1); GB checkpoints stay request + stream (LJ022) | −1 peer request per blob per hop (−2 for the job) | per hop 75 + 150 = 225 → 75; job U + 600 + 450 = U + 1,050 → U + 600 + 150 = U + 750 | per hop 225 → 75; U + 340 + 450 = U + 790 → U + 490 |
| P13 | LJ044 / LJ045: `follow=True` job reacting to an outside edit | idle flush: in a `follow=True` job, a stage fed by a followed table publishes when its input queue empties after a notice, still one commit per table in flight; no other job or stage does this | ≤ 1 publish per notice received; per edit 12 (LJ044) or 15 (LJ045) | edit → durable output up to 10 s + 825 → 75 + 300 + 75 + 75 + 300 = 825 (+ op); with a view +150 = 975 | up to 10 s + 305 → 75 + 40 + 75 + 75 + 40 = 305; with a view 325 |
| P14 | LJ048: first call of a cold actor | the first call rides the start request and the lease through the coordinator's relay while the direct client → node connection (TCP + TLS 1.3, 2 RTT) opens beside | ≈ 7, unchanged; the 2 handshake RTT leave the path | 75 + 150 + 75 + 300 + 75 + 75 = 750 → 75 + 150 + 75 + 75 + 75 = 450 | 75 + 20 + 75 + 300 + 75 + 75 = 620 → 75 + 20 + 75 + 75 + 75 = 320 |
| P15 | LJ049: 1,000 actor calls sent without waiting (op 1 ms) | unanswered calls per handle = the `Pipe` window, ≥ 2 × rate × RTT: 2 × 1,000 × 0.15 = 300 calls; with `resume=` each call holds its slot 0.60 s: 2 × 1,000 × 0.60 = 1,200 | 1,000, unchanged | 64 / 0.15 = 427 calls/s → 1,000/s (op-bound); `resume=` 64 / 0.60 = 107/s → 1,000/s | same as C (client↔node 150) |
| P16 | LJ054: `p.sql` over a project table | the coordinator sends each commit's new head (the manifest, or the new fragments' entries) to the nodes with its commit notice, so a query makes no head lookup | per query 2 messages + the column GETs (1 wave); −1 NC or −2 store requests; +1 notice per commit per node holding the table (beside) | fetched head 450 / today's open 600 → 75 + 150 + 75 = 300 | 470 / 660 → 75 + 170 + 75 = 320 |
| P17 | LJ057: `FOR VERSION AS OF '<job>'` | job → version from the catalog's (job, table, version) record, then open by version number with a known manifest size: 1 GET, 0 if the node kept that manifest (risks-lance R10, R16). Lance's open by tag is HEAD tag, GET tag, [HEAD manifest], GET manifest | 3–4 sequential store requests → 0–1; unverified: how the node gets the (job, table) → version map with no catalog query (O1 rewrite); else +1 NC (+150 ms) | 75 + 4 × 150 + 150 + 75 = 900 (750 without the manifest HEAD) → 300 warm, 450 cold | 75 + 4 × 170 + 170 + 75 = 1,000 (830) → 320 warm, 470 cold (cold = a `head` to the coordinator, which answers from its pinned manifest copy, interfaces.md §9.4) |
| P18 | LJ056: full scan of a 1B-row table (8 GB column) | the scan reads through the `Pipe` window: ≥ 2 × bandwidth × RTT / request size in flight = 2 × 1.25 GB/s × 0.15 s / 256 KiB = 1,430 at C, 1,621 at D (NS 170), instead of Lance's 64; the per-prefix cap of 5,500 GET/s (interfaces.md §2.1 `StoreRead`) holds it to 5,500 × 0.15 = 825 in flight at C, which still carry 825 × 256 KiB / 0.15 s ≈ 1.44 GB/s ≥ 1.25 GB/s, so the scan stays bandwidth-bound (30,500 GETs in 6.4 s = 4,770/s, under the cap; R9-N2) (`LANCE_IO_THREADS` sets the whole process's I/O pool, so it is not used) | ≈ 30,500 GETs, unchanged | 38–72 s → 8 GB / 1.25 GB/s + 75 + 150 + 150 + 75 = 6.4 + 0.45 = 6.85 s | 41–81 s → 6.4 + 0.075 + 0.17 + 0.17 + 0.075 = 6.89 s |
| P19 | LJ059: `fg.edges` / `fg.nodes` query on 100 nodes | the fleet tables join the coordinator's catalog-table list, so the client sends the query to the coordinator, not through a node | 2 → 1 | ½CN + 1NC + ½CN = 300 → 1CC = 150 | 300 → 150 |
| P20 | LJ060: `p.gc()` on a table with 1,000 versions | the coordinator keeps, per table, the files each version added and dropped (it built every transaction), so gc needs one listing check and the deletes, not Lance's cleanup (which LISTs and GETs every tag and reads every manifest in full, risks-lance R18); Lance's cleanup stays usable by plain Lance users | ≈ 1,010 → 1 LIST + batched DELETEs + 1 message | 75 + 150 × (1 + ⌈1,000 / 64⌉ + 1 + 1 + 1) + 75 = 75 + 3,000 + 75 = 3,150 → 75 + 150 + 150 + 75 = 450 | 75 + 20 × 20 + 75 = 550 → 75 + 20 + 20 + 75 = 190 |

Notes on P8–P20:
- P8 holds only if the bundle is on the node by the end of the input-read step: the op cannot
  start without its code. A 2 MB GET on a connection idle past its RTO pays slow start
  (⌈log2(2 MB / 14,480 B + 1)⌉ − 1 = 7 extra RTT, `plan/latency-jobs.md` X6). Unverified for real
  bundle sizes.
- P10 and P18 send bursts of about 1,000 and 825 GETs in flight to one table's prefix. One cap
  and one request size are used everywhere (R9-N2): 5,500 GET/s per prefix (S3's GET/HEAD rate,
  `plan/latency-throughput.md:86`, unverified) and 256 KiB scan requests. P18's 30,500 GETs in
  6.4 s are 4,770/s, under the cap. P10's ≈ 998 page GETs leave over 998 / 5,500 = 0.18 s, so the
  page step ends 0.18 s after the first GET's round trip: first row C 450 + 180 ≈ 630 ms, D 490
  + 180 ≈ 670 ms; done C 900 + 180 = 1,080, D 680 + 180 = 860, all inside LJ014's allowance
  (§6g). Under the 3,500/s PUT figure the burst would take 0.29 s (review-9 N2: C first ≈ 735).
- P11's path needs the client → node stream at link rate: one connection at 4 MiB / 0.15 s ≈
  28 MB/s would take 3 GB / 28 MB/s ≈ 107 s, so the stream is striped (§6f).
- P12: with node↔node 20 ms at D the per-hop cost before the fix is 10 + 20 = 30 ms.

## 4. Other use cases after the change

Same columns; times at 150 everywhere, store requests 0.15 s, messages 0.075 one way.

| Use case | Data movement | Total requests | Total request time | Sequential on path | Path time | Gate |
|---|---|---|---|---|---|---|
| 1. Boot, first row (1 new row, warm node) | store → node (input fragment), node → worker shm | submit, lease; input GET 1 + cache GETs 0–3 (unindexed tail, index page, and the page lookup if neither on disk nor in the lease) = 3–6 | 3–6 × 0.15 = 0.45–0.90 s | ½ + ½ + 1–2 GET steps | 0.30–0.45 + op | 0.60 + op/0.75 |
| 1. Boot, done | + publish inline; coordinator commits output (one `Update`, the row existed), cache, `fg.calls` | whole job: 5 messages (submit, wait, lease, publish, 1 progress) + 10–13 store (input 1, caches 0–3, 3 tables × 2 (data, manifest; no txn file), tag 1, input tags 2) = 15–18; + 0 if the column is new to the schema (the cycle is a `Merge` in place of the `Update`, interfaces.md §4.2) | 15–18 × 0.15 = 2.25–2.70 s | first row + ½ + 1 + 1 + ½ | 0.75–0.90 + op | 1.30 |
| 2. Rerun, nothing new | none: coverage in coordinator memory | submit, wait; T_out tag PUTs ∥ the records commit (the manifest of `calls_recent`, no data file, no txn file: invariant 39; interfaces.md §5.5 step 5) | 0.30 s + 0.15 × (T_out + T_in + 1) | ½ + 1 + ½ | 0.30 | 0.40 |
| 2b. Rerun, external input | + snapshot check of the external table (LIST or metadata GET), in parallel with the tag PUTs (P9) | + 1 | + 0.15 | ½ + 1 + ½ (without P9: + 1) | 0.30 (0.45 without P9) | 0.40: passes either way within the allowed 0.60 (§6g); O7 closed |
| 3. 1,000 new rows | as boot; rows stream in process | first row as 1; done as 1 (rows inline if under 256 KB, else 1 node PUT beside the path) | as 1 | as 1 | first 0.30–0.45, done last row + 0.45 | 0.80 / 1.50 |
| 4. One row, 3 ops on m1 → m2 → m3 | m1 → m2 and m2 → m3 push streams; each op's cell published inline by its own node (the coordinator writes one file per (fragment, op)) | 15 messages (§6c F) + 18 store: `t` takes one `Update` with the 3 op files (P7) | 33 × 0.15 = 4.95 s | ½ per hop; done ½ + ½ + 1 + ½ + ½ + ½ + 1 + 1 + ½ = 9 steps, 6 RTT (§6d F) | 0.075 per hop; done 0.90 | 0.10 per hop |
| 5. Steady throughput | in process / shm per batch; per fragment (clamp(rows / (4 × nodes), 65,536, 2^21) rows, interfaces.md §4.2 "Fragments") the node PUTs its column file and cache file and publishes once | 0 per batch; per fragment 2 PUT + 1 msg; per commit cycle 4 (`t` 1, cache 1, `fg.calls` 2; no txn files) | per 1M rows on 1 node (4 fragments of 250,000 rows, 2 MB each): 4 input GET + 8 PUT + ≤ 4 msg + ≤ 4 × 4 = 16 commit = ≤ 32 × 0.15 = 4.8 s, beside the path; when a fragment's cells take D_f longer than one `commit_interval`, ≤ ⌈D_f / T⌉ op-file PUTs per (fragment, op), T = max(`commit_interval`, 10 × last write time) (interfaces.md §4.2 "When an op file is written"), and + 4 per extra cycle | 0 per batch | 0 | ≥ 75% of compute or bandwidth |
| S2. Two writers into `common` (hf_x on m1, hf_y on m2) | to_common runs where its input is: no node → node data | each node publishes its own fragments; one `Append` per cycle takes both | per cycle 2 msg + `common` 1–2 (manifest; + file if inline) | end: ½ + 1 + 1 + ½ | 0.45 at end | as case 1 done |
| S3. Trainer (`stream=`), emo rows on m1, GPU on m2 | push stream m1 → m2; epoch 2 reads m2's spilled stream (0 network); checkpoint file PUT by m2 beside the path | per checkpoint 1 PUT + 1 msg; yields are dependent parts, committed after their input rows | per checkpoint 0.30 | end: ½ + 2 + 2 (dependent wave) + ½ | 0.75 at end | — |
| S4. TTS on one 5090 | synthesize → score through shm (audio blob = file path); calibrate and ranking in process; packs PUT beside the path | per fragment 1 PUT + 1 msg; end: rows wave, then ranking's dependent manifest (its data PUT at receipt, §6d L) | — | end: 0.5 + 2 + 1 + 0.5 | 0.60 at end | < 10 min, GPU-bound |
| S5. Loop: rl_update on m2, propose on m1 | checkpoint row pushed m2 → m1 on the edge; checkpoint blob fetched m1 ← m2 peer to peer; rewards m1 → m2 push | per round: 1 push each way, 1 peer fetch, commits beside the path | 0.30 per round in links, 0 on path | 0.5 per hop | 0.075 per hop | — |
| Actor `resume=` reply | the reply waits for its part to commit | call, publish + ack, call log 2 (data, manifest), `fg.calls` 2 in the same steps = 6 | 6 × 0.15 = 0.90 s | ½ + ½ + 1 + 1 + ½ + ½ = 4 | 0.60 | — (derived: path / 0.75) |
| Node lost | its fragments are leased again after the grace; restarted stages read committed state | lease 1 msg; GETs of committed fragments it needs | per fragment 1–2 GET | grace + ½ + 1–2 | grace + 0.225–0.375 | — |
| Cancel | Cancel pushed; nodes send their final publish | cancel, n Cancel pushes, n final publishes, X × 2 commit requests (data, manifest; no txn file), T_out tags; n = 1, X = 3, T_out = 3: 3 messages + 6 + 3 = 9 store = 12 | 12 × 0.15 = 1.8 s | ½ + ½ + ½ + 1 + 1 + ½ = 4 | 0.60 | — (derived: path / 0.75) |

## 5. Open items (each is on the path; none is guessed away)

Status from reading the code (`plan/risks-fieldgraph.md` §2) and Lance 13
(`plan/risks-lance.md`). "Designed out" means the rewrite removes every candidate cause, so the
item cannot recur even while its exact cause stays unknown.

| # | What | Evidence | Status | What the rewrite does / what settles it |
|---|---|---|---|---|
| O1 | 1.1 s between the lease and the first batch with no request or message | sp.proc 523–537: stages start 428.31, first progress 429.52 | partly settled: the code path is known; candidates are a missed wake-up in `JobPool::acquire` (1 s timeout, `crates/node/src/pool.rs:420`), the worker's `Assign` handling (bundle and call-site loads, `python/fieldgraph/workers/process.py:149–186`, `:355–371`), `python -c` in `env::build` if the code root has `uv.lock` (`crates/node/src/env.rs:68–82`, `:110`), and node catalog queries (≥ 0.15 s each in the sim, in neither log); no split derived | designed out: nodes make no catalog queries (recipes, views, coverage, drops, positions come in the lease); `Assign` carries everything and the worker loads call sites off its receive loop; the env check reads `.fg-ready` before spawning Python; `acquire` waits on a channel. Settled by one run logging catalog queries, `Assign` start/end and the first `Batch` send |
| O2 | 0.6 s before blob B's PUT, after the cell PUT | sp.log 435 → 436 | partly settled: the trigger is the commit-log flush (`crates/node/src/commit_log.rs:391–394`); the delay is (a) `lookup` before the PUT (`crates/store/src/blobs.rs:293–379`), (b) the per-process `writing` lock (`:219`), or (c) the cell PUT and blob PUT in different logs | designed out: blobs ride the publish; a pack under 256 KB goes inline, a larger one is PUT as soon as it is full with no lookup first (the coordinator dedups by hash at commit); no per-process writer lock |
| O3 | 0.65 s before the conflict retry's LIST | sp.log 521 → 522 | settled: Lance's `SlotBackoff`, unit 1.1 × the first attempt's time (≈ 4 requests × 0.15 = 0.6 s, unit ≈ 0.66 s), random slot 0–3: 0, 0.66, 1.32 or 1.98 s; the trace fits slot 1 (risks-lance R4, lance `io/commit.rs:1840–1846`) | closed: one commit in flight per table (P2), so the coordinator never conflicts with itself; a foreign writer still pays it |
| O4 | cut's first batch waited for progress replies | sp.proc 666–683 | refuted: dispatch never awaits `progress` (`crates/node/src/node.rs:1069–1094`; only a lease's end and the job's final flush wait on sends); what cut's first batch waited 0.15 s for is unsettled | progress stays fire-and-forget, once per second; the 0.15 s is dropped from the path counts (§2.2) and settled by one run logging cut's `acquire` start/end and `Batch` send |
| O5 | P2 assumes the coordinator answers Lance's "newer manifests" listing from memory | redesign-step4.md §4.2 | confirmed: Lance calls `list_manifest_locations_since` on every commit attempt (lance `dataset.rs:3585–3589`); today's `HeadsHandler` answers it from memory (`crates/store/src/session.rs:217–345`, empty stream at `:298–311`) | closed: keep `HeadsHandler` as the coordinator's commit handler, with conditions (a)–(d) of §3 "Commit" |
| O6 | lease 49 KB took 0.376 s instead of 0.075 | sp.proc 504 → 507 | partly settled: the lease carries the whole `JobPlan` (graph, manifests of every head, cache files up to 12 KiB, coverage of tables up to 10,000 rows, slices, the client's blob bytes; `crates/protocol/src/graph.rs:463–560`); the byte split is unsettled. The restart window after idle is 10 segments ≈ 14 KB (`tcp_slow_start_after_idle = 1`, risks-network) | designed out by P6: graph and code by hash, manifests of leased fragments only, no blob bytes; the lease is one message ≤ 256 KiB in 14,336 B chunks over the m = 19 path connections, ½ round trip after idle (interfaces.md §2.2 "Lease size", §3.1 "Chunks") |
| O7 | rerun with an external input is 0.45 s against a 0.40 s gate | §4 above | closed: 0.45 is within the allowed 0.60 (§6g); P9 (tags ∥ snapshot check) makes it 0.30 | P9 |
| O8 | this trace predates 13caa5f0 and 6dc8ef1e | log times | needs a run | one speech run on main before coding P1 to confirm the counts in §2 still hold |
| O9 | one large message or PUT on a connection idle past its RTO pays slow start, and striping cannot split it: the manifest is one put-if-absent of the whole buffer (risks-lance R5), a node file is one PUT under 16 MiB, a final publish is one message | `plan/latency-jobs.md` X6; risks-network (no keep-warm traffic, no kernel settings, invariant #45) | **decided in full (`plan/interfaces.md` §2.1 "Connections per peer", §3.1 "Chunks", §4.2 "Manifest bound", §8 Q14-Q15; the manifest bound is now ≤ 448,880 B at rest counting the inline transaction and properties, ≤ 4 extra CS round trips; this cell's older text below is superseded):** messages over 14,336 B are split into frames over m = 19 path connections per peer (½ round trip after idle up to 256 KiB: LJ044 825 / 305 for its one-row edit; LJ040 warm 600 / 340, after idle C 1,500-1,800 / D 460-500 with the coordinator's CS data and manifest PUTs priced, so C after idle is a recorded miss by 1.43-1.71×, interfaces.md §8 Q18); LJ015 D 1,190 with the edit-written input rows in the lease and the node's own cell PUT, no coordinator route for cells; `_id` point lookups on the data node with prefetched file tails (LJ055 D cold 490); manifests ≤ 448,880 B at rest on measured bytes with the inline transaction and properties (≈ 1.26 MB, 6 extra, only while ≈ 100 producers append to one table in `_pos` order, interfaces.md §4.2), wide tables kept there by a combined writer and op-file merges (Q14 closed; 348 B per entry, risks-lance R5 settled); bulk ramps after idle within 4 round trips with k_open connections. Older text: (1) lease, notices, cancel and progress ≤ 14 KB; LJ040 stays 1,200 against 1,050 within the caps: sending inline parts whenever 14 KB are pending gives 600 but adds up to ⌈B / 14 KB⌉ − 1 publishes per node per interval (256 KB: + 17), so it is the owner's choice (interfaces.md §8 Q18); (2) fragments of up to 2^21 rows (clamped to rows / (4 × nodes), ≥ 65,536), compaction toward 2^21: a 1B-row table has ≤ 541 fragments, ≤ 179 KB of manifest, 3 extra round trips instead of 8 (superseded: 477 + 8 fragments at rest, ≈ 207 KB of entries, ≤ 448,880 B with the inline transaction, ≤ 4 extra): LJ005 C 2,100 → 1,350, D 840 → 740; LJ052 C 1,950 → 1,200, D 390 → 290; (3) `_id` point lookups served by the coordinator when it is nearer the store: LJ055 D cold 660 → 210; (4) LJ015 D stays 1,530 against 1,240: a 300 KB object is one PUT (S3 parts ≥ 5 MiB; object_store 0.13.2 has no conditional multipart, `PutMultipartOptions` has no `mode`), and the coordinator route pays the same slow start on the idle NC link; owner option: `tcp_slow_start_after_idle=0` on rented nodes gives 850 | the manifest cannot be striped (one put-if-absent). Open: tables with ≈ 16 op files per fragment at 1B rows have a ≈ 690 KB manifest, LJ052 C 1,500 (interfaces.md §8 Q14). unverified: bytes per manifest entry (step 8.7); the ramp of k fresh striped connections for bulk after idle |
| O10 | several transactions of one table in one cycle run in sequence (§3 "Commit"): 3 ops' cells on one existing fragment (case F) cost +2 commits = +4 steps | risks-lance R6, R8 | **decided: one transaction per table per cycle** (risks-lance R8 settled; `plan/interfaces.md` §2.3, §5.3): one `Update` carries every op file, deletion file and new fragment; a cycle that adds fields is one `Merge` carrying the same. F is 9 steps, C 900 / D 660, within 1,800 / 1,220. The earlier `DataReplacement` sequence (13 steps, 1,500 / 740) is superseded | – |

## 6. What the trace must show after P1–P7

- node store requests in the job: 1 (blob A's pack); no HEAD, LIST, txn or manifest from the node;
- coordinator store requests: 65 (66 with the node's); all beside the path except two steps:
  19 data, then 19 manifests ∥ 3 tags (no txn files);
- no LIST of `_versions/`, no HEAD of a manifest before a tag PUT, no version-hint PUT, no
  `Merge` transaction, one transaction per table at the end;
- the lease is one message ≤ 256 KiB in path chunks (½ RTT after idle); no message from the node waits for a reply before the next one;
- the last publish ≤ 0.1 s after the last Result; job_done ≤ 0.5 s after the last publish at
  150 everywhere (0.15 + 0.15 + 0.075 = 0.375 s expected);
- wall time user + 0.64 ± 0.1 s at 150 everywhere, if O1 is designed out (allowed by §6g:
  user + 1.2).

Anything else means a step above is wrong; it is reported, not patched.

## 6b. Speed at any latency and any data size

Time of a job = sequential requests × RTT + bytes / bandwidth + CPU + user code. Each term has
one rule; a design that breaks one is wrong whatever the bench says.

| Term | Rule | How the design meets it | Risk |
|---|---|---|---|
| Sequential requests | a constant per graph (4 RTT for the speech job), never per row, batch, file or table | rows hand off in memory, shm or node streams; commits are per table in parallel; one publish at the end; one transaction per table per cycle when its rows are new (P7) | a dependent part adds 1 per dependency level (its manifest; 2 for a cursor-bearing part, whose data waits for the version) (constant per graph; interfaces.md §5.4 wave rule) |
| Bytes | each byte crosses each link at most once, and only links it must cross | worker → node: shm, a blob is a path (0 copies); node → node: one stream, striped over k connections (§6f); node → store: files PUT once, multipart in parallel for big files; never read back after write; the coordinator gets only parts under 256 KB | a column file rewritten at most once per T = max(`commit_interval`, 10 × the last write) for slow ops, each a whole file of the fragment (≤ 2^21 rows), so rewrites use ≤ 10% of the writer's store time (interfaces.md §4.2 "When an op file is written"); base files close at the same T, and compaction rewrites each row ≤ 3 times (≈ 3 × the bytes, interfaces.md §4.2 rule 1) |
| Big files (GB blobs, checkpoints) | bandwidth-bound: ≥ 75% of the link | multipart PUT with parallel parts started while the worker still writes; readers on the same node get the path, other nodes fetch from the peer, ranged, parallel and striped; the store is read only when no node holds it | `put_blob` already hard-links into the node cache and copies only across file systems (`crates/store/src/blobs.rs:153–176`, risks-fieldgraph R1): keep it. Lance's own writer uses 5 MiB parts, 10 in flight, env only (risks-lance R12): set `LANCE_INITIAL_UPLOAD_SIZE` and `LANCE_UPLOAD_CONCURRENCY` in the node's environment before the first Lance write, or PUT parts through the `Pipe` |
| Thousands of small rows | per row CPU in µs, no request per row | rows batched (Arrow) on every edge; parts under 256 KB inline; one file per (fragment, op) | Python per-row overhead in the worker: batch ops are the user's choice |
| Many rows (millions to 1B) | work scales with rows changed, not table size | coverage per (column, fragment) in memory; probes only on uncovered rows, pages read through the `Pipe` (P10); manifests per leased fragment in the lease | each commit rewrites the whole manifest (Lance 13 has no delta manifest): about 330 B per fragment with a base file and 3 op files, 5.0 MB at 15,259 fragments of 65,536 rows; about 1.27 KB per fragment for the speech job's 16 files (risks-lance R5). With fragments of up to 2^21 rows (O9 decision, `plan/interfaces.md` §4.2) a 1B-row table at rest has 477 + 8 fragments: ≈ 207 KB of entries with 4 files each and ≤ 448,880 B with the inline transaction and properties; a 16-op table stays ≤ 5 files per fragment by the combined writer (interfaces.md §8 Q14); while ≈ 100 producers append in `_pos` order it holds ≤ 22 small fragments per producer, ≈ 1.26 MB (a `follow=True` job on 100 nodes fed by 1-row edits: ≤ 50 per producer, ≈ 2.46 MB, 7 extra CS while it runs, no gate case). "≤ 100 ms per commit at 20 ms" holds on 1 Gbit up to (100 − 40) ms × 125 MB/s = 7.5 MB, far above both. Step 8.7 confirms bytes and encode CPU |
| CPU at 0.2 ms links | framework CPU on the path within (allowed − network) per case: first row ≤ 0.6 ms, done ≤ 1.2 ms, rerun ≤ 0.2 ms, per hop ≤ 0.1 ms | per-step budgets and what each step must avoid: `plan/interfaces.md` §9.5 (no Lance opens, no index loads, no subprocess, no catalog SELECT, write or fsync on the path, plan cache by request hash) | today about 0.5 s; the budgets sum to 0.5 / 0.79 / 0.16 / 0.04 ms (the rerun is 2 RTT, so 0.4 ms is left for it; a hop is push to inbox release); unmeasured, the open risk at A: step 8.7 checks each step and the store's own time per request on the A bench store (interfaces.md §9.5) |
| High latency (150 ms+) | path time = constant × RTT | the 4 RTT above; tags in the manifest wave, catalog local | TCP restarts at 10 segments ≈ 14 KB after a connection idles past its RTO (`tcp_slow_start_after_idle = 1`, risks-network): messages on the path stay under 14 KB on their own connection (P6), bulk is striped; no keep-warm traffic. One large single message or PUT after idle still pays it (O9) |

## 6c. Request caps per job (the implementation may make no more)

A request is one network round trip: a store HTTP request, or one message between client,
coordinator and nodes (a request with its reply counts once). Shared-memory frames between a
node and its workers are not network requests and are listed separately. Postgres beside the
coordinator is one local transaction per job end, not counted. O5 holds (the commit listing is
answered from memory by `HeadsHandler`); every cap assumes conditions (a)–(d) of §3 "Commit".
Breaking one adds requests to every commit: (a) a HEAD or GET per data file without its size or
row count; (b) a full Lance cleanup on the commit path; (c) one version-hint PUT after each
manifest; (d) one ranged GET of the index section. A commit error makes the handler forget its
head, so the next commit adds 1 LIST (risks-lance R19); a foreign writer's conflict adds Lance's
backoff (O3).

### Symbols

| Symbol | Meaning |
|---|---|
| n | nodes the job runs on |
| D | job duration in seconds; `interval` = `commit_interval` (10 s) |
| F | input fragments the job must read that no node has on disk; f_i its bytes |
| U | op caches probed whose segment pages or unindexed tail are not on the node's disk |
| X | tables touched in a commit cycle: user tables written + op caches with new entries + `fg.calls` (+ `fg.errors` if rows failed, + `fg.logs` if workers printed) |
| k_t | transactions for table t in one cycle: always 1. One Lance `Update` carries the deletes, the new fragments and every op field set of the cycle (risks-lance R8 settled); a cycle that adds fields is one `Merge` carrying the same whole cycle, deletes included; a type change is a separate `Maintenance::Widen` cycle; maintenance is separate (P7, O10; interfaces.md §2.3, §5.3 step 2) |
| G_new | fields new to a table's schema in this job: they ride the cycle's `Merge` in place of its `Update` (0 extra; interfaces.md §4.2 "Field ids") |
| c | commit cycles: ≤ publishes received, ≤ 1 + ⌈D / interval⌉ + P_blob + L + N_idle (L = levels of dependent parts: cursors, `resume=`, set-based views; 0 for most graphs; N_idle = idle-flush publishes, ≤ notices received in a `follow=True` job, else 0) |
| P_blob | `blobs.lance` cycles before the job end that carry blobs (one pack per cycle, all publishes' inline blobs together; interfaces.md §4.4) |
| S_j | bytes of a node-written file j (data over 256 KB or a blob pack over 256 KB) |
| T_out | user tables the job writes; T_in tables it reads at a version (inputs and probed caches) |
| E | cross-node edges; b_e their bytes |

### Formulas

| Requests | Who → whom | Cap |
|---|---|---|
| submit, and wait (its reply is job_done) | client → coordinator | 2 |
| lease | coordinator → node | n (+1 per node loss re-lease) |
| publish (ack is its reply) | node → coordinator | Σ over nodes of (1 end + ⌊D / interval⌋ + its P_blob + its dependent parts released early + its idle flushes); its P_blob counts one publish per `blobs.lance` part it makes (inline blobs or a node-written pack), each sent at once and alone (`Trigger::BlobPack`, interfaces.md §2.6, R9-B3); an inline blob part is < 256 KiB, so such a publish is far under the 4 MiB body cap; idle flushes (P13) only in `follow=True` jobs, by stages fed by a followed table, ≤ 1 per notice the node received; 0 otherwise |
| head notice (P16) | coordinator → node | ≤ commits of T × nodes serving SQL on T, beside the path; it carries the new fragments' entries, never the whole manifest (a 5 MB manifest per commit per node would bring back F19's byte cost) |
| progress | node → coordinator | n × ⌈D⌉ (once per second) |
| cancel | coordinator → node | n, only when cancelled |
| covering-version notice | coordinator → node | one per commit cycle that a waiting ordered part needs; 0 without cursors |
| push batches + credit acks | node → node | per edge e: batches + ⌈b_e / 1 MiB⌉ acks + 1 end |
| input reads | node → store | Σ over F of (1 if f_i ≤ 64 KB, else 1 + ⌈f_i / 8 MiB⌉) |
| cache index pages and unindexed tails | node → store | ≤ 3 × U (unindexed tail, index page, and the page lookup when it is neither on the node's disk nor in the lease); a probe of many keys: + its distinct uncached pages, read in one step (P10) |
| blob reads | node → store | only blobs no node holds: 1 + ⌈size / 8 MiB⌉ each (blobs of one pack joined into one ranged GET ≤ 8 MiB); else peer fetch: 1 + ⌈size / 1 MiB⌉ acks, only for blobs above the push size cut (P12); smaller blobs ride the edge and count in its b_e; + 0–2 location lookup reads per batch whose locations are not in the node's location cache (`hash_idx` page, then the row; looked up for the next 2 batches ahead; interfaces.md §4.4 "Locate") |
| publish ids | node → coordinator | 0 requests: `Part.ids` rides the publish, ≈ 44 B per row whose `_id` is given by value (interfaces.md §2.2, §5.2 step 3) |
| `_id` check | coordinator → store | + 1 per uncached `__fg_id_idx` page + 1 per fragment with uncached hits, in one step; 0 while pages are on the coordinator's disk (pinned) and hit rows in its block cache |
| widening a column | coordinator → store | 0 unless a type changes (a struct's new child is not a type change: 0); then, in a `Maintenance::Widen` cycle of its own before the cycle that needs it: for F fragments of which F_c hold the column, 2 × F_c (GET, PUT of the cast file, each file ≤ 16 MiB) + (F − F_c) all-null file PUTs + 1 (the manifest; no txn file) + one full index build of the column if it had an index; + 2 per straggler part. 1B rows (477 fragments), column everywhere: 955; on 100 of 477 fragments: 578 (interfaces.md §4.2 "Types", §9.6) |
| node-written files | node → store | Σ_j (1 if S_j ≤ 16 MiB, else 2 + ⌈S_j / 16 MiB⌉) |
| commits | coordinator → store | per cycle, Σ over X of (Σ over the k_t transactions of (1 inline file if it has inline parts + manifest)) = 2 per table per cycle in the usual case (no txn file, interfaces.md §2.3) |
| schema additions | coordinator → store | 0: the cycle that first holds a new field is one `Merge` in place of the `Update`, deletes and updates included (interfaces.md §2.3) |
| small blob packs (≤ 256 KB, inline) | coordinator → store | 1 pack PUT per `blobs.lance` cycle carrying them (was 1 per publish) |
| `blobs.lance` commit | coordinator → store | 2 per cycle with new packs (rows file, manifest) |
| tags | coordinator → store | T_out at the end (on the path: the coordinator's own put-if-absent of the tag JSON, parallel with the last manifests, P4) + T_in after the reply; + 1 DELETE per tag whose manifest PUT failed |
| secrets | node → coordinator | 0 (sealed secrets the job's ops name come in the lease, the worker gets them with `Assign`; risks-fieldgraph R7, K9) |
| peer check | node → coordinator | 1 per new incoming peer connection (`check_peer`, cached per certificate for the connection's life) |
| data ticket check | node → coordinator | 1 per client data connection (`check_ticket`) |
| cache index delta | coordinator → store | 3 per delta (lookup, data, manifest), one per ≥ 64k unindexed entries of a cache or of `blobs.lance` `hash_idx`, during the job and after the reply; a delta takes every unindexed fragment (interfaces.md §4.3) |
| `__fg_id_idx` delta | coordinator → store | 4 per cycle that added rows with `_id` by value (tables that take ids by value), after that cycle, off the path (interfaces.md §4.2 "Indexes") |
| records sidecar | coordinator → store | + 1 PUT in the data step (same step) when a commit's `fg.calls`/`fg.covered` pass 16 KB (interfaces.md §4.6) |
| data-file tails on SQL nodes | node → store | 1 GET of 64 KiB per data file of a table the node serves, once, then per new file; beside every path (interfaces.md §9.3 rule 3) |
| shm (not network) | node ↔ worker | per batch: Batch, Result, Release; per blob output put_blob; per blob input Fetch; per op Assign once per process |

### Per job type

| Job | Network messages | Store requests | Sequential steps (each named in §6d) |
|---|---|---|---|
| Rerun, nothing new (T_out outputs, T_in inputs) | 2 | T_out + T_in + 1 (one `Maintenance::Records` on `calls_recent`, shared by every hit-only job waiting at take: an `Append` of no fragments whose `fg.calls` property holds the records, manifest ∥ tags, no txn file; raised by invariant 39, records in Lance before the job reports its end; interfaces.md §5.5 step 5) + 2 per 32 such jobs off the path (the pending records become one fragment) (speech: 3 + 16 + 1 = 20) | 3 (A): 2 RTT |
| Rerun, external input | 2 | + 1 snapshot check (LIST or metadata GET), in parallel with the tags (P9); + 1 tag PUT at the end only if the snapshot changed and the job computes | 3 (B) |
| Boot: 1 new row, 1 op, warm node | 2 + 1 lease + 1 publish + ⌈D⌉ progress = 5 | input 1 + caches 0–3 + commits 3 tables × 2 = 6 + tags 1 + 2 = 10–13; + 0 if the op's column is new to the schema (that cycle is a `Merge` in place of the `Update`) | 7, or 8 if the page lookup is not on the node (C) |
| 1,000 new rows, 1 op (input ≤ 64 KB, cells ≤ 256 KB) | 4 + ⌈D⌉ | 10–13, + the probe's uncached pages (P10) | 7 or 8 (D) |
| Speech job (S1 bench, 1 node) | 2 + 1 + 4 publishes (blob A, B, C, end) + ⌈D⌉ ≈ 10 | node 1 (blob A) + small packs 2 (one per `blobs.lance` cycle) + `blobs.lance` 3 × 2 = 6 + end commits 19 tables × 2 = 38 + tags 3 + 16 = **66** (88 with txn files) | 6 (E) |
| One row, 3 ops on m1 → m2 → m3 | 2 + 3 leases + 4 push (batch + end, 2 edges) + 3 publishes + 3 progress = 15 | input 1 + `t` (3 op files + one `Update` manifest: 4) + 3 caches × 2 = 6 + `fg.calls` 2 + tags 1 + 4 = **18** (23 with txn files; 27 with 3 `DataReplacement`s in sequence; risks-lance R8 settled) | 9 (F) |
| Throughput: R rows, 1 op, 1 node | 3 + publishes ≤ F_new + ⌈D / interval⌉ + ⌈D⌉ progress (F_new = ⌈R / clamp(R / 4, 65,536, 2^21)⌉ new fragments) | input F × (1 + ⌈f / 8 MiB⌉) + per fragment 2 PUTs (column file, cache file) + per cycle 4 (t: 1, cache: 1, `fg.calls`: 2) + tags 3. R = 1M ints (4 fragments of 250,000 rows, 2 MB each): 4 + 8 + ≤ 16 + 3 = **≤ 31**; + ⌈D_f / T⌉ op-file PUTs per (fragment, op) when a fragment's cells take D_f longer than one `commit_interval` (interfaces.md §4.2) | 9–11 (G) |
| Big outputs: k blobs of S bytes | + P_blob publishes | k × (1 if S ≤ 16 MiB, else 2 + ⌈S / 16 MiB⌉): 10 × 2 GB = 1,300 part PUTs, bandwidth-bound | 10 (H) |
| Two writers into one table on 2 nodes (S2) | 2 + 2 leases + 2 publishes + progress | per cycle: `common` 2 (one Append for both nodes) + caches + `fg.calls` | 7–8 (I) |
| Trainer N→M on another node (S3) | + push per batch + ⌈bytes / 1 MiB⌉ acks; + 1 publish per checkpoint | per checkpoint: file PUTs (formula) + `blobs.lance` 2 + yields table 2 (dependent: after its inputs' commit) | 12 (J) |
| Loop round (S5) | 1 push each way + peer fetch of the checkpoint (1 + ⌈S / 1 MiB⌉) | per round: checkpoint PUTs + 2 + 2 | 3 per round (K) |
| Set-based view or N→1 in the job | 0 extra | + 2 for its output table (a dependent commit) | + 1 (L) |
| Actor call, no `resume=` | 1 (client → node, data connection) | call log and `fg.calls` per cycle: 4 | 2 (M) |
| Actor call with `resume=` | 1 + 1 publish + 1 ack | + 4 (call log 2, `fg.calls` 2) | 6 (N) |
| Editable table append/update/delete | 1 | append and delete 2 (file, manifest; a delete writes a deletion file; no txn file); update 3 (deletion file ∥ data file, manifest: the API replaces stored values, two objects, and Lance has no one-object update); over 16 MiB, ⌈S / 16 MiB⌉ + 3 (a multipart data file streamed by the coordinator from the client's `Upload`, interfaces.md §3.1 "Edits"); + 1 per uncached `__fg_id_idx` page, counted like probe pages (0 in practice: pages are pinned on the coordinator; after a start on an empty disk, + 1 per page until the background refill has it; interfaces.md §4.2 "Indexes", §5.6, §9.6) | 4 (O) |
| follow job, per outside edit | the edit 1 + 1 notice to each node reading the table + 1 publish (idle flush, P13) | the edit's 2 + the job's next cycle (2 per table written) | 4 to the first read, 7 to the durable output (P) |
| Cancel | 1 cancel + n Cancel pushes + n final publishes | one end cycle: X × 2 (data, manifest; no txn file) + T_out tags (n = 1, X = 3, T_out = 3: 3 messages + 9 store = 12) | 6 (Q) |
| Node lost | + re-leases (≤ n − 1) | input reads of its fragments (formula); refused old-generation publishes: 0 | grace + 2–3, then the job goes on (R) |
| `p.sql` over a project table, later query (P16) | 1 (client → node) + 1 head notice per commit per node holding the table, beside | one GET per column file read (≤ 64 KB each; else formula), in parallel | 3 (S) |
| `FOR VERSION AS OF '<job>'` (P17) | 1 | as S + 0–1 manifest GET (0 if the node kept it); no tag HEAD or GET | 3–4 (T) |
| Catalog or fleet table query (P19) | 1 (client → coordinator) | 0 | 2 (U) |
| Actor first call, cold (P14) | start with the call, lease with the call, data ticket, relayed reply; TCP + TLS to the node beside: ≈ 7 | call-log lookup 1 | 5 (V) |
| gc of one table (P20) | 1 | 1 LIST + batched DELETEs | 4 (W) |
| Client upload of N files of s bytes (P11) | ⌈N / chunk⌉ `has_blobs` + stream messages + 1 publish | packs of 64 MiB: ⌈N × s / 64 MiB⌉ × (2 + 4); `blobs.lance` 3; rows table 3; tag 1 (100k × 30 KB: 270 + 3 + 3 + 1 = 277 store; ≈ 290 with the hash checks and messages) | 8 + bytes / bandwidth (X) |

## 6d. Sequential steps, named, per job type

A step is a network transfer the job's end waits for: ½ = one-way message, 1 = request with
reply. Transfers in parallel on one line are one step. Times at 150 ms everywhere (½ = 0.075 s,
1 = 0.15 s). Also on the path but not network, named so nothing is hidden: worker compute over
shm, and the catalog commit (Postgres on the coordinator's machine, local). Everything not
listed runs beside the path; where that holds only under a condition, the condition is stated.

**A. Rerun, nothing new** (3 steps, 2 RTT: 0.30 s at C, 170 ms at D, 0.4 ms + CPU + store time at A)
1. submit, client → coordinator (½). Coverage in coordinator memory finds nothing to compute.
2. tag PUT per output table ∥ the records commit on `calls_recent` (`Maintenance::Records`: an
   `Append` of no fragments, the records in its `fg.calls` property, the manifest only; no data
   file, so one step; invariant 39), coordinator → store (1). Catalog commit (local, after the
   reply).
3. job_done, coordinator → client (½). Input tags after this, beside the path.
Store requests T_out + T_in + 1 (§6c: the `calls_recent` manifest; no txn file). An Append with rows would need a data step first: 3 RTT,
450 ms at C, and no margin at A (interfaces.md §9.5).

**B. Rerun, external input** (3 steps, 0.30 s; P9)
1. submit (½). 2. snapshot check of the external table (LIST or metadata GET) ∥ tag PUTs,
   coordinator → store (1). If the snapshot changed, the rows are uncovered and the job runs as
   C, its end replacing the tag. 3. job_done (½).
   Without P9 the check and the tags are two steps: 4 steps, 0.45 s. An unpinned Parquet
   directory of 100k files lists 1,000 keys per page: 100 sequential LISTs, 15 s at 150 ms;
   planning says so in a warning (pin it with `FOR VERSION AS OF`).

**C. Boot: 1 new row, 1 op, warm node** (7 steps, 0.75 s + op; 8 steps, 0.90 s + op if the page lookup is not on the node)
1. submit (½). 2. lease, coordinator → node (½).
3. input fragment GET ∥ cache unindexed-tail GET ∥ cache page GET, node → store (1);
   +1 step if the segment's page lookup is neither on disk nor in the lease.
   Op computes over shm.
4. publish, node → coordinator (½).
5. wave 1: data file PUTs for the output table (one `Update`: the row existed before the job),
   its cache and `fg.calls` (1). The coordinator started the three commits on the publish; each
   handler waits for its data PUT (§3 "Commit").
6. wave 2: 3 manifest PUTs ∥ output tag PUT (the coordinator's own tag JSON,
   P4) (1). Catalog commit (local).
7. job_done (½).
Condition: if the op's column is new to `t`'s schema, `t`'s cycle is one `Merge` in place of the
`Update` (same 2 requests, the new field ids filled at take; interfaces.md §4.2 "Field ids");
no separate `add_columns` commit runs. (This replaces the earlier `add_columns` at the lease,
which could add 2 round trips.)

**D. 1,000 new rows, 1 op**: C exactly; the rows go over shm in batches, no network step
between batches. Holds while the input fragment is ≤ 64 KB and the cells ≤ 256 KB; above
that, D is G.

**E. Speech job, 1 node** (6 steps, 0.60 s + 1.6 s user code)
1. submit (½). 2. lease (½). No input read: the row is on the node's disk.
   User code 1.6 s over shm. Beside the path: blob A pack PUT (node → store); publishes of
   A, B, C (½ each); for each, pack/rows file, then the manifest. A `blobs.lance` part starts
   its cycle on arrival (interfaces.md §5.3 trigger (d); review-5 N8).
   Condition: blob C's commit starts at 1.4 s of user code and ends at 1.4 + 0.075 + 0.15 +
   0.15 = 1.775 s; the rows' manifests start at 1.6 + 0.075 + 0.15 = 1.825 s. Margin 50 ms at
   150 ms everywhere. If missed, step 5 waits up to 0.375 s, and that wait is a step.
3. publish (½). 4. wave 1: 19 data files (1).
5. wave 2: 19 manifests ∥ 3 output tags (1). Catalog commit (local). 6. job_done (½).

**F. One row, 3 ops on m1 → m2 → m3** (9 steps, 6 RTT, 0.90 s + ops at C; 660 ms at D; one Lance `Update` per table per cycle: risks-lance R8 settled, `plan/interfaces.md` §5.3; per hop ½ = 0.075 s)
1. submit (½). 2. leases to m1, m2, m3 in parallel (½). 3. input GET on m1 (1). op1.
4. push m1 → m2 (½). op2. 5. push m2 → m3 (½). op3.
   Beside: m1 publishes op1's cell after step 4, m2 op2's cell after step 5; both arrive before
   m3's and wait for the cycle (interfaces.md §5.3 trigger rule (c)). The row existed before the
   job, so `t`'s cycle is one `Update` holding all three op files (P7).
6. publish m3 → coordinator (½). 7. wave 1: the 3 op files of `t`, 3 cache files, `fg.calls`
   data (1). 8. wave 2: the 5 manifests ∥ output tag (1). 9. job_done (½).
   Sum: 5 half steps (1, 2, 4, 5, 6) + job_done = 6 half steps = 3 RTT, and 3 full steps (3, 7,
   8) = 3 RTT: 6 RTT = 0.90 s. At D: 75 + 75 + 170 + 75 + 75 + 75 + 20 + 20 + 75 = 660 ms (490
   with the row in the lease, no input GET; interfaces.md §9.4). Store requests 18 (§6c, §4 row 4).
   In-flight term (review-4 N3): m1's and m2's parts wait for `commit_interval` and m3's
   `lease_done` part starts the cycle (interfaces.md §5.3, trigger rule (c)), so no earlier
   cycle of `t` is in flight and the 9 steps hold. If `commit_interval` fires between the first
   part's arrival and the last (a slow op3), one earlier cycle may be in flight when m3's part
   arrives: + up to 2 CS round trips (C + 300 = 1,200, D + 40 = 700), still under 1,800 / 1,220.
   The same term applies to the "done" steps of G and E.

**G. Throughput: R rows, 1 op, 1 node** (9–11 steps + R / rate; rate per §6e)
1. submit (½). 2. lease (½). 3. first fragment tail GET (1). 4. its pages, ranged GETs in parallel (1).
   Batches over shm. Beside: later fragments read ahead (§6e); each closed fragment's column
   and cache files PUT and published.
5. last fragment's files: 1 PUT (1); over 16 MiB: last part PUT (1), then complete (1);
   under 256 KB: inline, no step.
6. publish (½). 7. wave 1 (1). 8. wave 2 ∥ tag (1). 9. job_done (½).

**H. k blobs of 2 GB** (10 steps + last part bytes / bandwidth)
1. submit (½). 2. lease (½). 3. input GET (1). Parts of each blob PUT while the worker writes.
4. last part of the last blob PUT (1). 5. complete multipart (1). 6. publish (½).
7. wave 1: `blobs.lance` rows file, and the rows' data file (PUT at receipt) (1).
8. `blobs.lance` manifest (1). 9. rows' manifests ∥ tags (1): they name the blobs,
   so they wait for step 8 (interfaces.md §5.4 dependency rule). 10. job_done (½).

**I. Two writers into one table on 2 nodes** (7–8 steps)
1. submit (½). 2. leases (½). 3. input reads on both nodes in parallel (1; 2 if > 64 KB).
4. publishes from both nodes (½; the coordinator waits for both). 5. wave 1 (1).
6. wave 2 ∥ tags (1). 7. job_done (½).

**J. Trainer N→M on another node, its inputs computed in the job** (12 steps + training)
1. submit (½). 2. leases (½). 3. input GET (1). 4. first batch push m1 → m2 (½). Training.
5. last checkpoint part PUT (1). 6. complete (1). 7. publishes (½).
8. wave 1: input cells (`f0`) data, checkpoint pack rows (1).
9. wave 2: their manifests (1). 10. wave 3: yields table data, after its inputs: the
   yields carry `_cursor`, whose version is the one that met their dependency, so their file is
   written only then (interfaces.md §5.4 dependency rule) (1).
11. wave 4: yields manifest ∥ tags (1). 12. job_done (½).

**K. Loop round** (3 steps per round + compute + checkpoint bytes / bandwidth)
1. checkpoint row push m2 → m1 (½). 2. checkpoint fetch m1 ← m2, request then stream (1).
   Generator computes. 3. candidates/rewards push m1 → m2 (½). Commits beside.

**L. Set-based view or N→1 inside a job** (+1 step at the end)
Its output is a dependent part without a `_cursor`: its data file is PUT when its publish
arrives, and only its manifest (∥ tags) waits, one wave after its inputs' manifests
(interfaces.md §5.4 dependency rule; `plan/latency-jobs.md` LJ031). When its publish arrives after
its inputs' wave 1, its data PUT is one more step: +2.

**M. Actor call, no `resume=`** (2 steps, 0.15 s + compute)
1. call, client → node over the data connection (½) (`client.rs:809`, `node/actors.rs:75`).
2. reply, node → client (½). Call log and `fg.calls` published beside.

**N. Actor call with `resume=`** (6 steps, 0.60 s + compute)
1. call (½). 2. publish of the call-log row and `resume=` value (½). 3. wave 1: data (1).
4. wave 2: manifest (1). 5. ack, coordinator → node (½). 6. reply, node → client (½).

**O. Editable table append, update or delete** (4 steps, 0.45 s)
1. request with the rows, client → coordinator (½). 2. data or deletion file (1).
3. manifest (1). 4. reply (½).

**P. follow job, per outside edit** (4 steps to the job's first read of it; 7 to its durable output)
O's steps 1–3, then 4. notice "T is at W" with the new rows inline when under 256 KB,
coordinator → node (½), after the edit's commit, in parallel with O's reply to the editor (no
earlier notice: interfaces.md §5.3 step 6). Op computes.
5. publish (½): sent when the stage's input queue is empty (idle flush, P13), not after
`commit_interval` (10 s). 6. data (1). 7. manifest (1).
Edit → durable output: ½ + 1 + 1 + ½ + ½ + 1 + 1 = 5.5 RTT = 0.825 s + op at 150 everywhere;
75 + 20 + 20 + 75 + 75 + 20 + 20 = 0.305 s + op at 150/170/20. This holds after idle for a
one-row edit (LJ044); a 256 KB edit after idle adds 4 CS round trips to step 2 (C 1,425 / D 385),
not a gate case.

**Q. Cancel** (6 steps, 0.60 s)
1. cancel, client → coordinator (½). 2. Cancel push, coordinator → nodes (½).
3. final publishes (½). 4. wave 1 (1). 5. wave 2 ∥ tags (1). 6. reply (½).

**R. Node lost** (grace + 2–3 steps, then the job goes on)
1. `FG_REJOIN_GRACE_MS`. 2. re-lease of its fragments to a live node (½).
3. reads of those fragments (1; 2 if > 64 KB). The job then continues as G.

**S. `p.sql` over a project table, later query** (3 steps, 0.30 s at 150 everywhere; 0.32 s at
150/170/20; P16)
1. query, client → node (½). The node holds the table's head from the coordinator's commit
   notices: no head request. 2. column GETs in parallel, node → store (1). 3. result (½).
   First query of a session: + ticket from the coordinator (1) + TCP and TLS 1.3 to the node (2):
   + 0.45 s, once.

**T. `FOR VERSION AS OF '<job>'`** (3–4 steps, 0.30–0.45 s; P17)
S, with the version taken from the catalog's (job, table, version) record and opened by number
with a known manifest size: + 1 manifest GET (1) unless the node kept that manifest. No tag is
read. unverified: how the node gets the record with no catalog query; if it asks the
coordinator, + 1 step (0.15 s).

**U. Catalog or fleet table query** (2 steps, 0.15 s; P19)
1. query, client → coordinator (½). 2. result (½). `fg.nodes` and `fg.edges` are answered from
the coordinator's memory like `fg.jobs`.

**V. Actor first call, cold** (5 steps, 0.45 s + op at 150 everywhere; 0.32 s at 150/170/20; P14)
1. start with the call, client → coordinator (½). 2. call-log lookup by call hash,
coordinator → store (1; 0 if the coordinator holds the log's recent rows). 3. lease with the
call, coordinator → node (½). Op. 4. reply, node → coordinator (½). 5. reply,
coordinator → client (½). Beside: data ticket to the client, TCP and TLS 1.3 client → node; later
calls go direct (M). A call already in the log: steps 1, 2, 5, 0.30 s, no worker.

**W. gc of one table** (4 steps, 0.45 s; P20)
1. `p.gc()`, client → coordinator (½). 2. LIST of the data directories to check the coordinator's
file lists, coordinator → store (1). 3. batched DELETEs (1). 4. reply (½).

**X. Client upload of many files** (8 steps + bytes / bandwidth; P11)
1. `has_blobs` for the first chunk of hashes, client → node (1). Packs stream to the node through
the striped `Pipe`; the node PUTs their parts while they arrive. 2. last part PUT (1).
3. complete multipart (1). 4. publish (½). 5. wave 1: `blobs.lance` rows file, the rows'
data file (1). 6. `blobs.lance` manifest (1). 7. rows' manifest ∥ tag (1): they name the
blobs. 8. reply (½). 100k × 30 KB at 150 everywhere: 0.15 + 2.4 + 0.15 + 0.15 + 0.075 + 0.45 +
0.075 = 3.45 s.

## 6e. Throughput under latency

An op that does `rate` elements per second keeps that rate only if every element's input is
on the node before the worker asks for it. With a round trip `L` to where the input comes
from, a request answered one at a time caps the rate at `items per request / L`: an op of
100 el/s behind a 150 ms store with one element per request gets 6.7 el/s. The rule
(Little's law): elements in flight on each link ≥ rate × L, and nothing per element waits on
a reply.

| Source of an element's input | Elements in flight needed | How the design gets them | Where today breaks it |
|---|---|---|---|
| Input fragments in the store (L = node↔store) | rate × L (100 el/s × 0.15 = 15) | read ahead whole fragments (up to 2^21 rows, interfaces.md §4.2 "Fragments") and pages, `⌈2 × rate × (2L + t) / rows per fragment⌉` fragments deep, and at least the next fragment's pages ahead of the reader within one big fragment (t = one fragment's transfer time), held by the `Pipe` window; "start the next when half consumed" gives 95k el/s at 170 ms against 1M (`plan/latency-throughput.md` F1) | lease nodes poll the latest version every 200 ms (`table.rs:1018`) |
| Cache probes (L = node↔store when a page is not on disk) | per batch, not per element | one probe per batch for all its keys; index pages kept on disk; the pages a batch needs read through the `Pipe` in one step, segments in parallel (P10); unindexed tail read once per lease with the input; ≤ 8 live segments per index | Lance reads a probe's pages cores − 2 at a time (LJ014: 72 sequential GETs for 998 pages); today's probe searches segments one after another and reads one deletion vector per fragment (`crates/store/src/tables/handle/read.rs:472–492`) |
| Blobs named by rows (L = node↔peer or node↔store) | rate × L blobs, at their size: bytes in flight ≥ bandwidth × L | the node's blob `Pipe` fetches for every batch queued in the stage, not only the worker's second one (F16: two batches cannot hide a 170 ms fetch behind a 50 ms GPU batch); peers first, store ranged, parallel and coalesced into pack ranges; small blobs ride the edge push (P12); locations come from the node's location cache or `hash_idx` (≤ 2 reads per batch), looked up for the next 2 batches in the same step, so the lookup is behind the current batch (interfaces.md §4.4 "Locate") | blobs fetched when the worker asks (`Fetch` per blob, sequential) |
| Rows from another node (L = node↔node) | bytes in flight ≥ bandwidth × L | push stream with a credit window of 2 × bandwidth × L, no reply per batch, striped over k connections (§6f); a 64 MiB floor only on disk-backed edges, one window per receiving link and peer pair split by demand (F12: 100 `store=False` edges would pin 6.4 GB) | push from lease to home: one batch in flight, the reply is the ack (`split.rs:342`): caps at batch / L |
| The worker itself (L = shm, µs) | 2 batches per process; a queue allows 2 × count × concurrency batches in flight (F17) | one computing, one queued with inputs decoded and blobs fetched | one request per process at a time (`pool.rs:109`) |
| Actor calls (L = client↔node) | rate × L calls | unanswered calls per handle = the `Pipe` window, ≥ 2 × rate × L (P15) | a fixed 64 unanswered calls: 64 / 0.15 = 427 calls/s at 150 ms (`test_actors.py:311`) |
| Outputs to the store (L = node↔store) | never waited on by the stage | files PUT and published beside the stage; a full disk budget pauses with a reason | the commit log waits for each reply before the next (`commit_log.rs`) |
| Coordinator (L = node↔coordinator) | nothing per batch | progress once per second; publishes per fragment or interval, plus the idle flush in `follow=True` jobs (P13); leases name fragment sets | progress per op per batch, cancel poll every 200 ms, chunk polls (`node/leases.rs:164`) |

Check for any op: with batch size B and in-flight depth d on its slowest link, the rate is
min(op rate, d × B / L, bandwidth / bytes per element). The design sets d × B ≥ 2 × rate × L
on every link above, so the op rate is the limit at 0.2, 20 and 150 ms alike; at 150 ms and
100 el/s that is ≥ 30 elements in flight per link. Step 8.5 measures it: the throughput case at
150 ms must reach ≥ 75% of the in-process rate.

## 6f. One shared mechanism for every link

Every row of §6e is the same problem: keep enough requests in flight on a link with round
trip L, deliver results in order, never wait per item. It is written once, as one type, and
every link uses it; no link gets its own read-ahead, retry or window code.

**`Pipe<Req, Resp>`**: a bounded queue of requests in flight to one peer.
- Window: in-flight bytes ≤ 2 × bandwidth × L (measured from its own replies), at least one
  request; the caller adds requests and reads results in order. A new pipe to a peer starts at
  the last window measured to it, not at one request (F2: a ramp from one request takes 2.2 s at
  170 ms). On 503 or 429 the window halves (F9).
- Striping (`plan/risks-network.md`): the kernel caps a socket's send buffer at 4 MiB here
  (`tcp_wmem` max, `wmem_max`), so one connection carries at most 4 MiB / RTT (28 MB/s at
  150 ms), and kernel settings are ruled out (invariant #45). Bulk transfers (edges, blob and
  peer fetches, client uploads, results) stripe over k = ⌈bandwidth × RTT / 3 MiB⌉ connections
  (3 MiB: the usable payload of the 4 MiB send buffer) measured from the pipe's own acks, with
  no cap but `RLIMIT_NOFILE` (raised to the hard limit at start): 1 GB/s × 0.15 s → k = 48;
  10 Gbit/s at 150 ms → 60; the owner's 4 GB/s at 170 ms → 217. For the ramp after idle each
  node keeps k_open = max(k, ⌈BDP / (14,480 B × 16)⌉) connections open in total, shared over
  the peers it streams to by bandwidth share (one peer alone gets all), so a transfer reaches
  link rate within 4 round trips (interfaces.md §2.1 "Connections per peer"). The store side gets the same count as
  ranged GETs or multipart parts in flight. Small messages (leases, publishes, acks, notices,
  progress) use their own m = 19 path connections so they never wait behind bulk bytes; a
  message over 14,336 B is split into frames across them, so up to 256 KiB costs ½ round trip
  after idle (P6; MSS 1,448 with TCP timestamps on, restart window 14,480 B, interfaces.md §2.1). No keep-warm traffic, no kernel settings.
- Ordered delivery, one retry layer (retry with the same idempotency key), cancel on drop.
  Ordered means the receiver acts on one stream's messages in push order whatever connection
  each took: every message carries (stream, key), the receiving half (`PipeRecv`) releases
  them in key order, and an ack covers only the released prefix. The streams (node control,
  one publish stream per lease, one stream per (edge, generation), and the others) are listed in
  interfaces.md §2.1 "Ordered streams".
  Lance's own layers are turned off where they can be: `client_max_retries=0` (object_store
  inside Lance, default 3) and `lance_aimd_max_retries=0` (Lance's AIMD layer, default 3);
  Lance's reader keeps a hard-coded 3 retries with no backoff that no option turns off
  (`do_with_retry`, lance-io `object_reader.rs:118–133`), so a Lance read can still be tried up to
  4 times inside one pipe request (risks-lance R12). fg's own object_store 0.14.2 clients
  (fg-store; `Cargo.toml:38`, `Cargo.lock:4809`) and DataFusion's 0.13.2 copy default to 10 retries unless fg sets `RetryConfig` (R20): set it to 0.
  A put-if-absent manifest PUT is not retried blindly: after an error Lance reads the target
  version back and compares transactions (R19).
- One implementation of "send": a message on a framed connection (coordinator, node, worker)
  or an HTTP request (store). The window, striping, ordering and retry are the same code for
  both.

| Link | Requests on the pipe | Replaces |
|---|---|---|
| node → store: input read-ahead | ranged GETs of the next fragments' pages | per-stage reads, the 200 ms tail poll |
| node → store / peer: blob fetch | blob GETs by hash, peer first then store | `Fetch` per blob when the worker asks |
| node → node: edges | batches; the reply is the credit ack | stop-and-wait push (`split.rs:342`) |
| node → worker (shm) | batches, window 2 per process | one request per process (`pool.rs:109`) |
| node → coordinator: publish | publishes, acked, resent after reconnect | commit log with one in flight (`commit_log.rs`) |
| node → store: file PUTs | multipart parts, k in flight (Lance's writer: `LANCE_INITIAL_UPLOAD_SIZE`, `LANCE_UPLOAD_CONCURRENCY` set in the node's environment before the first Lance write) | per-file PUT chains |
| node → store: cache probe pages | ranged GETs of `page_data.lance` for a batch's keys (P10) | Lance's `cores − 2` page reads at a time; sequential segments |
| node → store: scans | ranged GETs, ≥ 2 × bandwidth × L / request size in flight (P18) | Lance's 64 in flight |
| client → node: uploads, results | packed blobs (P11), result batches, striped | `has_blob` + upload per file; one data connection |
| client → node: actor calls | calls; the reply is the result (P15) | a fixed 64 unanswered calls |
| coordinator → node: notices | "T is at V" with the head entries and small new rows (P16, P13) | 200 ms polls of the latest version |
| coordinator → store: commits | per table: data, then the manifest (no txn file); one commit per table in flight | per-log lanes with stale retry (`host.rs:351–540`) |

The message types stay in `fg-protocol`; the pipe is in `fg-protocol` too, next to the framed
connection, so the node, coordinator and client share it. Its use cases: one test per link
that the rate with L = 150 ms is ≥ 75% of the rate with L = 0.2 ms.

## 6g. Gates with the 20% tolerance: every case

Rule (`plan/README.md`, owner 2026-11-25): allowed = gate × 1.2, rounded up to the next whole
round trip of the link the case is measured at. Readings used here:
- 150 ms everywhere (C): round up to a multiple of 150 ms. 0.2 ms (A) and 20 ms (B) likewise.
- 150/170/20 (D): round up to a multiple of the shortest round trip on that case's path (20 ms
  when a coordinator↔store step is on it, else 150 ms). This is the stricter reading. Where
  rounding to 150 ms instead flips a verdict, the row says so (LJ052, LJ059).
- "User + X" gates: the tolerance applies to X.
- Rate gates (≥ 75% of the floor rate): allowed time = floor time / 0.75 × 1.2, so rate ≥ 62.5%
  of the floor; where the case gives a time, it is rounded as above (LJ056).
- Gates marked "derived" are `plan/latency-jobs.md` §0.1's: floor / 0.75. S4's "< 10 minutes" has
  no round-trip unit and is not stretched.
- A (0.2 ms) and B (20 ms) for every gate case of redesign.md §4 and step4 §7, with the CPU
  budget per step at A, the store's own time per request and the bench store per topology
  (a local tmpfs store at A, moto behind netem at B, C, D), are in `plan/interfaces.md` §9.5
  (all pass with 6–30% margin at A if the unmeasured CPU budgets hold); this table keeps C and D.

Targets use the corrected end block (§3b). Times in ms unless marked; op time not included.

| Case | Gate C / D | Allowed C / D | Target C / D | Verdict | Fix where missed |
|---|---|---|---|---|---|
| Boot, first row (§6d C) | 600 + op/0.75 / 627 + op/0.75 (derived) | 720 → 750 / 752.4 → 900 | 300–450 / 320–490 | pass | – |
| Boot, done (C) | 1,300 / 807 (derived) | 1,560 → 1,650 / 968.4 → 980 | 750–900 / 510–680 | pass | – |
| Rerun, nothing new (A) | 400 / 227 (derived) | 480 → 600 / 272.4 → 280 | 300 / 170 with the records commit (no data file, one step; invariant 39) | pass | the records ride a property-only `calls_recent` commit (interfaces.md §5.5 step 5); the earlier Append with rows was 450 / 190 and missed at A once the store's own time is counted |
| Rerun, external input (B, LJ009) | 400 / 227 | 600 / 280 | 300 (450 without P9) / 170 (190) | pass with and without P9; an unpinned 100k-file Parquet directory (15 s) misses | P9 cuts a step; pin big directories |
| 1,000 new rows, first (D) | 800 / 853 (derived) | 960 → 1,050 / 1,023.6 → 1,050 | 300–450 / 320–490 | pass | – |
| 1,000 new rows, done (D) | 1,500 / 1,033 (derived) | 1,800 / 1,239.6 → 1,240 | 750–900 / 510–680 | pass | – |
| Per hop between nodes (F) | 100 / 100 | 120 → 150 / 150 | 75 / 75 | pass | – |
| One row, 3 ops, done (F, LJ016) | 1,500 / 1,007 (derived) | 1,800 / 1,208.4 → 1,220 | 900 / 660 (490 with the row in the lease) | pass: one Lance `Update` per table per cycle (risks-lance R8 settled; O10); the earlier D 620 was an arithmetic slip (review-3 N5; §6d F) | – |
| Speech job, 1 node (E, LJ026–27) | U + 1,000 / U + 1,000 | U + 1,200 / U + 1,200 | U + 600 (wall U + 640) / U + 340 (U + 380); input read from the store + 150 / + 170 | pass | O1 designed out: nodes make no catalog queries, the orphan check runs off the path only after a parent Delete/Update (risks-fieldgraph §11 O1; interfaces.md §9.5 "O1") |
| Speech job + GROUP BY view (L, LJ031) | U + 1,000 / U + 1,000 | U + 1,200 / U + 1,200 | U + 750 / U + 360 | pass | – |
| Speech job on 3 nodes (LJ029) | U + 1,200 (derived) / same; per hop 100 | U + 1,440 → U + 1,500 / U + 1,440; per hop 150 | U + 1,050, hop 225 → U + 750, hop 75 / U + 790 → U + 490 | pass (job and per hop): blobs up to the 1 MiB push batch limit ride the push, so blob A (320 KB) does too (interfaces.md §3.1 "Blobs on edges", R9-B1) | P12: blobs ≤ 1 MiB ride the push |
| Throughput (G, LJ018–20) | ≥ 75% of min(op, bandwidth) | ≥ 62.5% | op rate: no request per batch, window ≥ 2 × rate × L | pass by design; framework CPU per row unmeasured (F14, step 8.7) | – |
| Big outputs, 3 × 2 GB (H, LJ021) | 8.1 s / 7.65 s (derived) | 9.72 → 9.75 s / 9.18 s | 1.2 + 4.8 = 6.0 s / 0.87 + 4.8 = 5.67 s | pass | – |
| Two writers (I, LJ035) | 1,300 / 807 | 1,650 / 980 | 750 / 510 (+ user) | pass | – |
| Editable append (O, LJ012) | 600 / 253 (derived) | 750 / 303.6 → 320 | 450 / 190 | pass | – |
| Actor call; `resume=`; relay; cancel 1 node (M, N, Q, LJ050) | path / 0.75 (derived) | × 1.2, rounded | 150; 600; 300; 600 / 150; 340; 300; 340 | pass (CPU allowance only) | – |
| Cancel on 100 nodes (LJ040) | 800 (derived) warm and after idle | 960 → 1,050 / 560 | 600 warm, 1,500–1,800 after idle (+4 CS for the coordinator's 256 KiB data PUTs, +2 to +4 for the manifest, R9-B2) / D 340 warm, 460–500 after idle; A 0.8 / 2.0–2.4, B 80 / 200–240 | warm pass; after idle D pass, C **misses** by 1.43–1.71× (A, B likewise), recorded (interfaces.md §8 Q18) | the final publish is split into 14,336 B chunks over the m = 19 path connections (§6f, interfaces.md §3.1 "Chunks", Q18); no extra publishes; the CS slow start of one object cannot be split or avoided within the rules (Q18) |
| Follow, edit → durable (P, LJ044: a one-row edit) | 1,100 / 407 (derived) | 1,320 → 1,350 / 488.4 → 500 | 825 / 305, warm and after idle (one row pays no slow start) | pass with P13 | P13: idle flush; the notice (rows ≤ 256 KB, one cap) goes after the edit's commit, like every notice (the notice at commit start is removed: review-5 B2, review-6 B2). Not the gate case: a 256 KB edit after idle is 1,425 / 385 (+4 CS round trips on the edit's data PUT) |
| Follow + set-based view (LJ045) | 1,300 / 433 (derived) | 1,560 → 1,650 / 519.6 → 520 | 975 / 325 with P13 | as LJ044 | P13 |
| Cold worker (LJ003) | as boot, first row | 750 / 900 | 150 + max(150, W) / 150 + max(170, W) | pass while W ≤ 600 / 750 ms | keep workers warm (no full fix) |
| New script, node never saw the project (LJ004) | 600 + op/0.75 / 627 + op/0.75 | 750 / 900 | 2,400 → 300 / 2,400 → 320 | miss without P8 | P8 (holds if the bundle is on the node by the input step) |
| 1 row into a 1B-row table, done (LJ005) | 1,300 / 807 | 1,650 / 980 | 600–750 warm, 2,100 → 1,200–1,350 after idle (manifest ≤ 448,880 B at rest counting the inline transaction and properties: ≤ 4 extra CS round trips instead of 8) / 340–510, 840 → 420–590 | pass | fragments of up to 2^21 rows, manifest bound on measured bytes (interfaces.md §4.2 "Manifest bound") |
| 1,000 rows into 1M, cold index (LJ013) | 800 / 853 | 1,050 / 1,050 | 300 + ⌈240 / 14⌉ × 150 = 3,000 → 450 / 320 + 18 × 170 = 3,380 → 490 | miss without P10 | P10 |
| 1,000 rows into a 1B-row table (LJ014), first / done | 800, 1,500 / 853, 1,033 | 1,050, 1,800 / 1,050, 1,240 | 11,100 → 450, 900 / 12,560 → 490, 680; with the 5,500 GET/s per-prefix cap on the 998 page GETs (+0.18 s, R9-N2): 630, 1,080 / 670, 860 | pass with P10 (miss without it) | P10 |
| Cells over 256 KB, done (LJ015) | 1,500 / 1,033 | 1,800 / 1,240 | 750 warm (75 + 75 + PUT 150 + 75 + 150 + 150 + 75), 1,350 idle / 510 warm (75 + 75 + 170 + 75 + 20 + 20 + 75), 1,190 idle | pass | the edit-written input rows (200 KB) ride the lease, so no input read after idle; the node PUTs the 300 KB cell file (5 NS round trips after idle); no coordinator route for cells (interfaces.md §8 Q15); no kernel setting |
| 2 GB peer read (LJ022) | 2,233 (derived) | 2,679.6 → 2,700 | one connection ≈ 75 s; striped over k = 60: 75 + 150 + 1,600 = 1,825 warm; after idle with k_open: 4 + 9.7 RTT + 225 = 2,280 | pass striped, warm and after idle | §6f striping and k_open |
| Upload of 100k × 30 KB files (LJ023) | 4.0 s (derived: (2.4 s + 4 × 0.15) / 0.75) / – (latency-jobs gives no D floor; not derived here) | 4.8 s / – | 30,000 s → 3.45 s / 3.1 s | miss without P11 | P11 |
| Actor first call, cold (V, LJ048) | 500 / 327 (derived) | 600 / 392 → 400 | 750 → 450 / 620 → 320 | miss without P14 | P14 |
| 1,000 actor calls, op 1 ms (LJ049) | ≥ 75% of 1,000/s | ≥ 625/s | 427/s (43%), `resume=` 107/s → 1,000/s | miss without P15 (under any reading of the tolerance) | P15 |
| Delete on a 1B-row table (LJ052) | 800 / 280 (floor 4 RTT with the `_id` lookup / 0.75; the earlier 1,000 / 307 was path / 0.75) | 960 → 1,050 / 336 → 340 | 450 warm, 1,950 → 1,050 idle / 190, 390 → 270 | pass (C at the allowance) | manifest ≤ 448,880 B (+4 CS after idle); no txn PUT; deletion files, `__fg_id_idx` pages and their `IdFilter`s pinned on the coordinator, lookup decoded in memory; edit route client → coordinator (interfaces.md §9.4) |
| `p.sql` project table (S, LJ054) | 400 / 427 (derived) | 600 / 512.4 → 600 | 300 (fetched head 450, today's open 600) / 320 (470, 660) | pass at C on every route; D misses only with today's open | P16 cuts a step |
| Point lookup by `_id`, 1B rows (LJ055) | 400 / 427 (derived) | 600 / 600 | 300–600 / 320–660 → 300–450 / 320–490 | pass | on the data node: `IndexPages` make a cold page 1 round, and the node prefetches each data file's 64 KiB tail in the background, so a cold lookup is page + data = 2 NS (interfaces.md §9.3 rule 3); no coordinator route |
| Full scan, 8 GB column (LJ056) | 8 GB at 75% of 1.25 GB/s = 8.53 s | 10.24 → 10.35 s / 10.35 s | 38–72 s → 6.85 s / 41–81 s → 6.89 s | miss without P18 | P18 |
| `FOR VERSION AS OF` (T, LJ057) | 400 / 427 (derived) | 600 / 600 | 750–900 → 300 / 320 when the node holds the version's manifest; otherwise C 450 / D 470 | pass (margin 150 / 130) | P17; the data node holds the manifests of versions it applied from `Committed` notices; for any other job ref it asks the coordinator's `head`, whose reply carries that version's filtered manifest from the coordinator's pinned disk copy (0 store requests; interfaces.md §4.1 "Coordinator disk", §9.4), so no manifest GET and no slow start after idle |
| 100 MB query result (LJ058) | 507 (derived) | 608.4 → 750 | one connection ≈ 3.6 s; striped 150 + 80 = 230 warm; after idle with k_open 75 + 4 × 150 = 675 | pass striped, warm and after idle | §6f striping and k_open (the client opens them at the session's first query) |
| Fleet table query (U, LJ059) | 200 (derived) | 240 → 300 / 300 | 300 → 150 / 300 → 150 | pass with and without P19 (D misses without it if rounded to 20: 240) | P19 cuts a step |
| gc, 1,000 versions (W, LJ060) | 400 / 227 (derived) | 600 / 280 | 3,150 → 450 / 550 → 190 | miss without P20 | P20 |
| Framework CPU on the path at 0.2 ms (§6b) | per case (allowed − network) | first row 0.6, done 1.2, rerun 0.4, hop 0.1 ms | budgets per step sum to 0.5 / 0.79 / 0.16 / 0.04 ms, no catalog write on any path; with the A bench store's own time (local tmpfs store, ≈ 30 µs per request) the A margins are 7–30% (interfaces.md §9.5); today ≈ 0.5 s | pass if the budgets hold: unmeasured, the open risk at A; step 8.7 measures each step | per-step budgets and the work each step must avoid (interfaces.md §9.5) |
| 100k scattered 30 KB blobs (LJ025) | ≥ 75% of min(op, bandwidth) | ≥ 62.5% | 13% (one prefix caps GETs near 5,500/s) → link rate: packs over 16 prefixes give 88k GET/s ≥ 41k needed; locations cached or ≤ 2 reads per batch, looked up ahead | pass; unverified for S3 too: S3 splits partitions by load, not at `/`, so the 16 prefixes reach 88k GET/s only once split; R2 and GCS likewise (step 8.7) | interfaces.md §4.4 "Scattered reads" |
| S4 TTS on one 5090 (LJ032–33) | < 10 min, GPU-bound | not stretched | ≈ 2.2 s framework + model load + G | pass: the framework adds 2.2 s (0.4% of the gate) to the GPU floor; a G + load over 597 s is the floor itself missing, which no framework design changes | – |

Cases with no gate: trainer (J), loop round (K), node lost (R), coordinator restart (LJ043),
S3 checkpoint visibility (LJ062).

## 7. Line budget: about 20k, tests not counted


Today: Rust 74.5k (test files left out), Python package 7.3k. The budget below counts what each
part must do in S1–S6 and the six speed cases, with the request plan above. Lance, DataFusion
and Arrow do storage, SQL and columns; Fieldgraph code only moves rows and decides what to
compute. API and features unchanged.

| Part | Must do | Today | Budget |
|---|---|---|---|
| Stage driver (node) | one loop for every op: read input edge, probe cache, send batch to worker, pass rows/cells on; shapes 1→1, 1→N, N→1, N→M stream, actor as small variants | 16.0k (`execution`) | 3.5k |
| Set-based views, `_parent` join, later passes | DataFusion over the ended live stream; an in-job index by `_id` | (in `execution`) | (in 3.5k) |
| Node host: workers, leases, edges between nodes | spawn/reuse workers, shm frames, lease messages, push stream with credit | 5.9k (`node`, `pool.rs`, `node.rs`) | 2.0k |
| Protocol and transport | message types, framing, shm, TLS | 2.9k | 1.5k |
| Graph: plan, keys, placement | graph types, cell keys, op versions; diagram kept small | ≈ 4k (`graph`) | 1.5k |
| File writer and reads | write one file per (fragment, op) or per append; open versions from manifest bytes | 10.9k (`tables`, `partitions`) | 1.5k |
| Publish and group commit (coordinator) | per-table queue, one transaction per kind, ordering of dependent parts, tags | 2.7k (`commit_log.rs`, `host.rs` log build, `appends.rs`) | 0.6k |
| Coordinator: planning, jobs, nodes, auth | coverage in memory, leases, node loss, tokens, projects | 7.2k (`coordinator.rs`, `server`, `host`) | 2.5k |
| SQL and system tables | DataFusion setup, `fg.*` tables, version refs | 5.0k + 1.6k | 1.5k |
| Catalog | jobs, calls, versions in Postgres/SQLite | 2.5k | 0.8k |
| Op cache | key → value probe, index in the background | 2.4k | 0.6k |
| Blobs and disk cache | content-addressed packs, local cache, peer fetch | 2.8k | 0.8k |
| Apps: `fg` CLI, Python bindings | commands, `_native` API | ≈ 2k | 1.5k |
| Python package | `fg.op`, `p.table`/`view`/`run`, keys from code, bundle, worker process | 7.3k | 2.5k |
| **Total** | | **≈ 82k** | **≈ 20.3k** |

**Correction: the table above undercounts.** It folds features into the stage driver. Counted per
feature of `python/fieldgraph/__init__.pyi`, `docs/features/*` and the `fg` CLI, every feature
kept, the total is about 28.6k:

| Feature | Lines |
|---|---|
| Stage driver: op shapes 1→1, 1→N, N→M, N→1, 1→1/1→N with a stream param; `batch` (with cost), `by`, `key`, `concurrency`, `retries`, `timeout`, `init`, `.of()`, `.result` | 3.5k |
| `resume=`, `_cursor`, rewinds | 0.6k |
| Feedback loops | 0.6k |
| `follow=True`, live editable tables | 0.5k |
| Actors: call log, replay, rewind, `idle`, DDP actor | 1.0k |
| DDP groups (`count` on stream ops) | 0.6k |
| Views: streaming and set-based (DataFusion), `params`, `_parent` join index, `store=False` | 0.8k |
| External Iceberg/Delta/Parquet, other projects, `fg share` | 0.6k |
| Several writers per table, `_id`/`_source`/`_pos` | 0.4k |
| Cache keys, recipes, `keep=`, `refresh=` slices, planning errors (Rust) | 1.5k |
| Op version from code and packages, call-site keys (Python) | 1.2k |
| `limit=` samples | 0.2k |
| `store=` URI, `disk_cache`, `index` and zone maps | 0.5k |
| `p.drop`, `p.gc`, `fg gc`, retention, `job.pin` | 1.0k |
| SQL, `fg.*` system tables, `FOR VERSION AS OF` job and call refs | 1.5k |
| Catalog | 0.8k |
| Blobs, disk cache, peer fetch | 0.8k |
| Envs: uv lock, `docker://`, k3s, env check | 1.2k |
| Workers: pool, cpu/gpu/memory/hosts, admission, warm reuse | 1.2k |
| Cluster: jobs, leases, node loss, rejoin, coordinator restart | 1.5k |
| Publish and group commit | 0.6k |
| Auth: tokens, orgs, TLS, host policy, `fg.secret` | 1.0k |
| Protocol, transport, shm | 1.5k |
| `p.diagram`, `fg graph` | 0.4k |
| CLI: server, node, sql, ui, gc, share, token, secret, wait | 1.2k |
| `fg ui` stats | 0.6k |
| Python bindings (`_native`) | 0.8k |
| Python API: op, table, view, run, actor, graph tracing, bundle, worker process | 2.5k |
| **Total** | **≈ 28.6k** |

20k is not reachable with every feature kept; ≈ 28.6k is the estimate, against ≈ 82k today.
Each line is an estimate until that part is rewritten.

Built as the target, not by trimming: publish (P1–P6) is written into the 3.5k stage driver and
0.6k commit, never on top of today's stages. Each part is replaced whole, accepted by the use
cases of redesign-step4.md §8, and the old part deleted in the same change.

## Changelog (2026-11-25: corrections from the plan's risk and latency files)

- §3 P2 and new "Commit" paragraph: the "newer manifests" listing is answered from memory by
  today's `HeadsHandler` (`crates/store/src/session.rs:217–345`); the coordinator starts the
  Lance commit on the publish and the handler waits for the data PUTs before the manifest PUT,
  so a commit is data ∥ txn, then manifest; the four no-extra-read conditions (a)–(d) stated
  (`plan/risks-lance.md` R1–R3). §6c's "if Lance does not allow it, +1 LIST" replaced by what
  breaking each condition costs.
- §3 P7, §6c k_t, §6d C and F: op files are `DataReplacement`, new fragments with their op files
  one `Append`, `Merge` only for `add_columns` at job start (R6). Recounted: speech unchanged
  (88, all rows new); case F 21 → 27 store requests, 9 → 13 steps, 0.90 → 1.50 s; boot +2 beside
  when a column is new. Chained transactions of one table counted at 2 steps each (O10).
- §3 P4, §6c tags, §6d C/E, §3b P17: tags are the coordinator's own put-if-absent of the tag JSON,
  parallel with the manifest PUT (Lance's `Tags::create` HEADs the manifest first, R10); SQL and
  `FOR VERSION AS OF` open by version number from the catalog. This removes latency-jobs' tag wave
  (X1), and P7 its `Merge` wave (X2), so §3's 0.60 / 0.34 s stand.
- §3 P6, §6b, §6f: one retry layer as far as Lance allows (its reader keeps 3 retries, R12; fg's
  object_store clients set to 0, R20); bulk striped over k = ⌈bandwidth × RTT / 3 MiB⌉
  connections (corrected after review 7 N7: 3 MiB is the usable payload of the 4 MiB send
  buffer, §6f), small path messages in their own m = 19 path connections, no keep-warm traffic
  (`plan/risks-network.md`); the lease names graph and code by hash.
- §5: O1–O8 given their settled status (`plan/risks-fieldgraph.md` §2, risks-lance R1, R4): O3
  settled (Lance `SlotBackoff`), O4 refuted, O5 confirmed, O7 closed, O1/O2/O6 designed out with
  the listed changes, O8 still needs a run. New O9 (one large message or PUT after idle) and O10
  (several transactions of one table in one cycle). §2.2/§2.3 drop the 0.15 s "progress wait".
- §3 speech: wall time with O1 unchanged recomputed as user + 1.74 (O4 is no longer counted);
  store count and paths written out step by step; request time at 150/170/20 added (1.91 s).
- §4 arithmetic: actor `resume=` total request time 0.60 → 1.20 s (8 requests); cancel 0.60 →
  2.25 s (15 requests at n = 1, X = 3, T_out = 3); boot first row path 0.30–0.60 → 0.30–0.45
  (1–2 GET steps, as §6d C); boot done given as whole-job totals (18–21 requests, 2.70–3.15 s);
§6c cache cap 2 × U → 3 × U (tail, page and page lookup, which §6d C already allowed), so boot
store 13–15 → 13–16; §6c 1,000-row messages 5 + ⌈D⌉ → 4 + ⌈D⌉ (as boot: 2 + lease + publish);
  rerun request time counts input tags; row 5 per 1M rows 16 → 32 PUTs and ≤ 112 commit requests
  (as §6c G); S2 and S3 include job_done (0.45, 0.75 s); node lost grace + 0.225–0.375 s; case F
  42 requests, 6.30 s. §6d N and Q were already 0.60 s (latency-jobs X9); Q's heading now says so.
- §3b P8–P20: the misses of `plan/latency-jobs.md` (LJ004, LJ009, LJ014, LJ023, LJ029, LJ044/45,
  LJ048, LJ049, LJ054, LJ057, LJ056, LJ059, LJ060) as named changes with requests and paths,
  repriced with the corrected end block; LJ057's path today corrected to 750–900 ms (Lance opens
  by tag with HEAD + GET of the tag and a manifest HEAD, R10); LJ060's path includes the client
  legs (3,150 ms). §6c rows and §6d S–X added for them; §6d B, L, P updated (P9, LJ031, P13).
  §6c formulas extended so the caps cover them: idle flushes only in `follow=True` jobs, ≤ 1 per
  notice (also in `c`); head notices ≤ commits × nodes serving SQL, carrying fragment entries,
  not manifests; peer blob fetches only above the push size cut. P9's tag replacement is an
  overwrite PUT, since P4's tags are put-if-absent.
- §6e, §6f: fixes of `plan/latency-throughput.md` §5 that change these rows (F1 read-ahead depth,
  F2 window start, F9 window halving, F12 credit floor, F16/F17 worker queue) and new pipe rows
  (probe pages, scans, uploads, actor calls, notices).
- §6b: `put_blob` already hard-links (risks-fieldgraph R1); manifest bytes derived (≈ 330 B per
  fragment with 3 ops, 5.0 MB at 15,259 fragments, R5).
- §6g new: every gate re-judged with gate × 1.2 rounded up to a whole round trip, with the D
  reading stated and its two flips named; misses listed with their fixes; §6b's 1 ms CPU gate
  included (allowed 1.2 ms, a miss until step 8.7 measures it). The tolerance clears
  O7/LJ009, LJ059 and LJ054 at C without their changes; those changes stay because each cuts a
  step.
- 2026-11-25, decisions from `plan/interfaces.md` §9: O9 decided (14 KB lease and notices,
  fragments of up to 2^21 rows, coordinator-served `_id` lookups near the store); LJ015 at D is
  a recorded limit (1,530 against 1,240, owner option in interfaces.md §8 Q15); LJ040 stays a
  miss within the caps (1,200 against 1,050; its fix adds publishes, §8 Q18). O10 decided
  (DataReplacement sequence, F unchanged at 1,500 / 740). §6g: LJ005 2,100 → 1,350 (D 840 →
  740), LJ052 1,950 → 1,200 (D 390 → 290), LJ055 D 660 → 210 now pass; the CPU gate stays open
  until step 8.7. §6b "Many rows" manifest sizes follow the fragment rule. Requests: no cap was
  raised. Down: tags (one PUT, no HEAD), restart reads, per-fragment files. Not met and left to
  the owner: an editable update needs 4 store requests against O's 3, a cold `__fg_id_idx` page
  on the coordinator adds 1, a hit-only job's `fg.calls` Append would add 3 (interfaces.md §8
  Q16, Q17).
- 2026-11-25 (reviews 1 and 2, `plan/interfaces.md` §11 and its changelog): nothing is left to
  the owner. §6b CPU row: per-step budgets at 0.2 ms. §6c row A: + 3 (one `fg.calls` Append;
  forced by invariant 39). §6c row O: update 4 (forced by the API: replaced values need a
  deletion and a new file), + 1 per uncached `__fg_id_idx` page counted like probe pages (pages
  pinned on the coordinator). §6f: k = ⌈BW × RTT / 3 MiB⌉ with no cap of 64, k_open for the ramp
  after idle, m = 18 path connections that carry any message up to 263 KB in ½ round trip after
  idle. §6g: A and B moved to interfaces.md §11.1; LJ016 900 / 620 (one `Update` per cycle,
  risks-lance R8 settled); LJ040, LJ015 D, LJ022 and LJ058 after idle now pass; LJ052's gate is
  re-derived from its 4-RTT floor (800 / 280) and passes at 900 / 250 after idle; LJ044 passes
  with the notice at commit start; the CPU row has budgets; S4 is a pass on the framework's
  share; rerun A is 450 / 190 with the `fg.calls` Append. No "recorded limit", "open" or
  "owner's choice" verdict remains.
- 2026-11-25 (reviews 3 and 4; `plan/interfaces.md` changelog; its old §11 is folded into its
  body, cites here renumbered). §6c: k_t = 1, or 2 for a cycle that adds fields and deletes;
  schema additions 0 (a `Merge` in place of the `Update`); widening + 2 per file of the column;
  `Part.ids` bytes, no request; `_id` check + 1 per uncached page or hit fragment; `__fg_id_idx`
  delta per cycle with ids by value; records sidecar; blob reads + 0–2 lookup reads per batch;
  small packs 1 per `blobs.lance` cycle (was per publish); index deltas take every unindexed
  fragment. §6d F: D 660 (490 with the row in the lease; 620 was a slip) and the in-flight term.
  §6e: blob lookups ahead. §6f: ordered streams defined; k_open is a per-node total; fg's
  object_store is 0.14.2. §6g: LJ005 1,200–1,350 / 420–590 and LJ052 1,050 / 270 with the
  ≤ 452 KB manifest bound; LJ016 D 660; LJ025 added and passes; CPU sums without catalog
  writes (done 0.79, rerun 0.19 ms).
- 2026-11-25 (reviews 5 and 6; `plan/interfaces.md` changelog). One rule for commits: every
  cycle of a table is one Lance transaction (`Update`, or a `Merge` that carries the whole
  cycle with its deletes when it adds fields), so k_t = 1 always and schema additions are 0;
  a type change is a `Maintenance::Widen` cycle with a file on every fragment (Lance
  validate.rs:330-353), 956 requests at 1B rows. The txn file goes beside the manifest
  (today's `Cached` rule, `crates/store/src/disk.rs:729-745`): a commit is data, then
  manifest ∥ txn; §3 "Commit", P2, P7, O10, §6c, §6d C/E/F/G/H/J/L/P and §6f updated. §4 row 2
  and §6d A: the rerun's records are a property-only `calls_recent` commit, 2 RTT, T_out + T_in
  + 2 (was an Append with rows, 3 steps, + 3). §4 row 4: 15 msgs + 23 store, 5.70 s, 9 steps,
  0.90 s (was 27 / 42 / 10 / 1.50, the old DataReplacement sequence). §4 speech N8/N9: txn files
  moved to the manifest step (88 total unchanged). §6d F: the 13-step derivation removed. §6d P:
  the notice goes after the edit's commit (the early notice is removed). §6d L: +1 step (data at
  receipt; only a `_cursor` part's data waits). §6g: rerun 300 / 170; LJ044 825 / 305 for a
  one-row edit (256 KB variant 1,425 / 385, not the gate case); LJ015 1,350 / 1,190 with rows in
  the lease and no coordinator route; LJ055 on the data node with tail prefetch, 450 / 490;
  LJ057 passes (C 600 at the allowance on a `head` miss); CPU sums 0.5 / 0.79 / 0.16 / 0.04 ms,
  unmeasured (open risk at A); LJ025 S3 prefixes marked unverified.
- 2026-11-25 (reviews 7 and 8; `plan/interfaces.md` changelog S1-S11). The txn file is not
  written (`BlockWrap` answers its PUT with Ok; every reader and the conflict path take the
  inline copy, lance `dataset.rs:1293-1310`, `io/commit.rs:281`, `:334-356`): every commit is
  1 request fewer, its steps unchanged. §3 "Commit" and the speech table: 88 → 66 (N6 9 → 6,
  N9 41 → 22; request time 9.9 s / 1.47 s; path unchanged). §4 rows 1, 2, 4, 5 and the
  actor row; §6c per-job rows: boot 10–13 store, rerun T_out + T_in + 1 (speech 20; one
  shared `Records` commit), 3 ops 18, edits 2 / 2 / 3 and ⌈S / 16 MiB⌉ + 3 over 16 MiB,
  every "× 3 per table" now × 2. Review-7 N7: fragment figures recomputed for
  clamp(rows / (4 × nodes), 65,536, 2^21)-row fragments (§4 row 5, §6c "Throughput" ≤ 31 for
  1M ints, §6e row 1), with the op-file rewrite count of interfaces.md §4.2 (review-8 N7).
  Review-7 N10: MSS 1,448, so 14,480 B restart window, m = 19, 256 KiB path messages (§6f).
  Waves are gone (interfaces.md §5.4): "wave 1/2" in §6d now names only the data step and
  the manifest step of the tables of one cycle, and the §5.4 rule cited is the dependency
  rule. Every body mention of a txn PUT (P2, P6, §3 lists, §6c commit rows and index delta,
  §6d steps, §6f) is edited to the manifest alone; no step count changes. P6 and the lease
  line: a lease is one message in path chunks (`LeaseMore` removed, review-8 B3). The k
  divisor in an older changelog line corrected to 3 MiB. §6g LJ057: the coordinator answers
  `head` from its pinned manifest copy, C 450 / D 470 (was 600 / 490 at the allowance); LJ052
  notes the filters and no txn PUT. Older changelog entries keep their own figures.
