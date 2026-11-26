# Fieldgraph rewrite: specification (2026-11-25)

This is the plan of the rewrite in one file. It restates `plan/interfaces.md` and the request
caps and named steps of `redesign-requests.md` §6b–§6g, with each item stated once. How each
item was decided is in `plan/history.md`. Nothing was run to write it.

**Conventions.**

- Rules are numbered per part: rule 5.12 is rule 12 of part 5. Other places cite the number.
- This file gives the key types and the rules. Every function signature with its line count is
  in `plan/signatures-base.md` (core, protocol, graph), `plan/signatures-store.md` (store) and
  `plan/signatures-runtime.md` (coordinator, node, ui, apps, Python); names match
  `plan/interfaces.md` (renames: `plan/history.md` "Contradiction picks").
- Paths of today's code: `C/` coordinator, `N/` node, `E/` node execution, `S/` store,
  `P/` protocol, `G/` graph, `K/` core (all `crates/<x>/src/`), `PY/` `apps/py/src/`,
  `FG/` `apps/fg/src/`, `py/` `python/fieldgraph/`. Library cites are under
  `~/.cargo/registry/src/*/` (lance 13.0.0, object_store 0.14.2).
- Case IDs (LJ016, UC010, ...) are the cases of `plan/latency-*.md` and `plan/usecases-*.md`.
- Prices: A = 0.2 ms on every link; B = 20 ms; C = 150 ms; D = client↔coordinator 150,
  node↔coordinator (NC) 150, node↔node 150, node↔store (NS) 170, coordinator↔store (CS) 20.
  ½ = a one-way message, 1 = a request with its reply. Steps in parallel count once.
- "After idle": every connection idle past its RTO. "Warm": used within its RTO.
- Old stores are never read: the owner reimports all data. No compatibility code, no format
  check of old stores, no migrations.
- Every API item of `python/fieldgraph/__init__.pyi`, every `docs/features/*.md` feature and
  every `fg` command and flag stays as it is (§10).

Contents: 1 Overview · 2 Core · 3 Protocol · 4 Graph · 5 Store · 6 Coordinator · 7 Node ·
8 Apps, UI and CLI · 9 Python package · 10 Feature map · 11 Request caps and steps per job ·
12 Known bugs and invariants · 13 Line budget.

---

## 1. Overview

### What the system does

A client script defines tables, ops (Python functions), views and actors, and runs targets.
Tables are Lance datasets in one object store per project. The coordinator plans a job: it
finds the cells not yet computed (coverage), leases partition ranges of the input to nodes,
and is the only process that commits Lance versions. Nodes run the job's stages; each op runs
in Python worker processes fed over shared memory. Rows move only on edges. Nodes PUT data
files themselves and send the coordinator a publish (file names, and parts under 256 KiB
inline). The coordinator commits one Lance version per table per cycle, one cycle in flight
per table. A catalog (SQLite in test mode, Postgres on a cluster) holds jobs, calls, recipes,
coverage and version records. One `Pipe` type serves every link; every framed pipe delivers in
order. Test mode runs the coordinator (`ProjectHost`) in the client process; it is the same
commit path.

### Data paths

| Path | What moves | How (rule) |
|---|---|---|
| same process | rows between stages of one node | in-node edges with spill, `LiveLog` (7.10) |
| shm | node ↔ worker batches, results; a blob is a file path | `Pipe<WorkerBatch>` (window: 3 links table); arena for bodies ≥ 64 KiB (3.24) |
| node → node | rows, cells, `FragmentEnd`, blobs ≤ 1 MiB; larger blobs by fetch | one ordered stream per (edge, generation), `Pipe<EdgePush>` on bulk connections; `Pipe<BlobFetch>` (3.26, 7.9) |
| node → store | base files, op files, blob packs > 256 KB, input and page reads | `Pipe<StorePut>`, `Pipe<StoreRead>` (3.8, 5.45) |
| node → coordinator | publishes (a `Shrink`'s answer rides one, `Publish.shrunk`); `Progress` once a second | publish stream per lease; node uplink stream (3.17) |
| coordinator → store | inline parts' data files, one manifest per table per cycle, tags, inline blob packs, maintenance | `Committer::commit`, one cycle in flight per table (6.10–6.16) |
| coordinator → node | `Lease`, `Committed`, `Cancel`, `JobDone`, `Peers`, `Shrink`, `SecretRevoked`; `IndexPages` | node-control stream; `IndexPages` on its own bulk stream (3.17) |
| client → coordinator | submit, wait, status, cancel, edits, catalog-table SQL | `Control` (3.8, 3.33) |
| client ↔ data node | SQL results, actor calls, file uploads | `SqlStream`, `ActorCall`, `Upload` |

### Commit path

1. A node closes a base file or an op file, PUTs it, and adds a part to its publisher; parts
   under 256 KiB go inline (7.13–7.16).
2. The publish goes on the lease's ordered publish stream. The coordinator fences it, drops
   duplicates by part seq, checks `_id`s, starts the PUTs of inline parts at receipt (6.5–6.9).
3. A cycle of a table starts on a trigger (6.10), takes every ready part, builds one
   `CommitBatch` and commits it as one Lance transaction: data step (inline PUTs, the records
   sidecar), then the manifest PUT ∥ the output tag of each job whose last cycle of the table
   it is (5.44, 6.11–6.13).
4. After the commit: `Committed` notices, `Published` acks, the catalog transaction off the
   reply path (6.14).
5. Job end: every lease sends `lease_done`, `settle`, status, reply, `JobDone` (6.20–6.24).

### Recovery

- Lance is the source of truth. Every table version carries cumulative transaction
  properties (5.49), and every restart rebuilds lost catalog rows from them (6.33).
- A lease is one node's share of one job, named by its generation (6.26). One recovery path
  for every lost lease: fence every generation of the job, let its queued parts commit or
  drop, then plan the job again from committed state and lease it whole (6.27). Edge streams
  are per generation, so nothing is rewound.
- The same node process reconnecting keeps its leases (6.29). A restarted node process is a
  lost lease. A restarted coordinator fences every generation of the old process and plans
  every running job again (6.32).
- `_pos` and generations come from durable counter blocks (5.53), never reissued.
- `jobs.json` holds each running job's `RunRequest` and input versions, so a restarted
  coordinator plans it again to the same call keys (6.3, 6.32).

### Gates

Allowed = gate × 1.2, rounded up to the next whole round trip of the link the case is measured
at (README "Gate tolerance"). At A, B and C every link has one latency. At D (150/170/20) a
case is measured at the coordinator↔store link (20 ms) when a coordinator↔store step is on its
path, else at 150 ms; so "1,000 new rows, first" (no commit on its path) is 853 × 1.2 =
1,023.6 → 1,050, and "done" is 1,033 × 1.2 = 1,239.6 → 1,240. D rows rounded at 150 ms (no CS
step on the path, §11.2 step lists): boot first row, 1,000 new rows first, per hop, LJ003,
LJ004, LJ013, LJ014 first, LJ054, LJ055, LJ057 (its `head` miss is 1 NC, not a store read),
LJ059; every other D row is rounded at 20 ms. LJ003 at D: submit ½ + lease ½ + max(input NS 1,
worker start W) = 150 + max(170, W) ≤ 900, so it passes while W ≤ 750 (review-13 N5's 760 would
apply only with a CS step on the path; there is none). Margin is (allowed − plan) in that
round trip. **⚑** marks a gate within one round trip of its allowance, a miss, or a verdict that
rests on something unmeasured. Times in ms unless marked; op time not included; U = user code.

| Case (steps, §11) | Topo | Gate | Allowed | Plan | Margin (RTT) |
|---|---|---|---|---|---|
| Boot, first row (C) | A | 0.8 + op/0.75 | 1.0 | 0.70–0.93 (net 0.2–0.4 + CPU 0.50 + store 0–0.03) | 0.35 ⚑ CPU unmeasured |
| | B | 80 | 100 | 70–95 | 0.25 ⚑ moto unmeasured |
| | C | 600 | 750 | 150–300 | 3 |
| | D | 627 | 900 | 150–320 | 3.9 |
| Boot, done (C) | A | 1.7 | 2.2 | 1.65–1.88 | 1.6 ⚑ CPU unmeasured |
| | B | 173 | 220 | 169–194 | 1.3 ⚑ moto unmeasured |
| | C | 1,300 | 1,650 | 600–750 | 6 |
| | D | 807 | 980 | 340–510 | 23.5 |
| 1 row into a 1B-row table, after idle (LJ005) | C / D | 1,300 / 807 | 1,650 / 980 | 1,200–1,350 / 420–590 | 2 / 19.5 |
| Rerun, nothing new (A) | A | 0.53 | 0.8 | 0.59 | 1.05 ⚑ CPU unmeasured |
| | B | 53 | 80 | 61 | 0.95 ⚑ |
| | C / D | 400 / 227 | 600 / 280 | 300 / 170 | 2 / 5.5 |
| Rerun of a pinned external view (B, UD072; LJ009 has no case, 6.38) | C / D | 400 / 227 | 600 / 280 | 300 / 170 (no external request) | 2 / 5.5 |
| 1,000 new rows, first (D) | A / B | 1.1 / 107 | 1.4 / 140 | 0.70–0.93 / 70–95 | 2.35 / 2.25 ⚑ CPU, moto |
| | C / D | 800 / 853 | 1,050 / 1,050 | 150–300 (after idle 600) / 150–320 (660) | 3 / 2.6 after idle |
| 1,000 new rows, done (D) | A / B | 2.0 / 200 | 2.4 / 240 | 1.88–2.11 / 192–217 | 1.45 / 1.15 ⚑ CPU, moto |
| | C / D | 1,500 / 1,033 | 1,800 / 1,240 | 600–750, after idle ≤ 1,650 / 340–510, ≤ 930 | 1 ⚑ after idle / 15.5 |
| Per hop between nodes (F) | A / B | 0.13 / 13 | 0.2 / 20 | 0.14 / 14 | 0.3 / 0.3 ⚑ |
| | C / D | 100 / 100 | 150 / 150 | 75 / 75 | 0.5 / 0.5 ⚑ |
| One row, 3 ops on 3 nodes, done (F, LJ016) | A / B | – | 2.4 / 240 | 2.02–2.25 / 206–231 | 0.75 / 0.45 ⚑ |
| | C / D | 1,500 / 1,007 | 1,800 / 1,220 | 900 / 490–660 | 6 / 28 |
| Speech job, 1 node (E, LJ026–27) | C / D | U + 1,000 | U + 1,200 | U + 600 / U + 340 (A U + 1.9 ms, B U + 195) | 4 / 43 |
| Speech + GROUP BY view (L, LJ031) | C / D | U + 1,000 | U + 1,200 | U + 750 / U + 360 | 3 / 42 |
| Speech on 3 nodes (LJ029) | C / D | U + 1,200; hop 100 | U + 1,500 / U + 1,440; hop 150 | U + 750 / U + 490; hop 75 | 5 / 47; hop 0.5 ⚑ |
| Throughput (G, LJ018–20) | all | ≥ 75% of min(op, bandwidth) | ≥ 62.5% | op rate (no round trip per batch) | ⚑ CPU per row unmeasured |
| 3 × 2 GB outputs (H, LJ021) | C / D | 8.1 s / 7.65 s | 9.75 s / 9.18 s | 6.0 s / 5.67 s | 25 / 175 |
| Two writers (I, LJ035) | C / D | 1,300 / 807 | 1,650 / 980 | 750 / 510; after idle 1,350 / 590 | 2 / 19.5 after idle |
| Editable append (O, LJ012) | C / D | 600 / 253 | 750 / 320 | 450 (cold page 600) / 190 (210) | 1 ⚑ cold page / 5.5 |
| Editable update (O, LJ051) | C / D | – | 1,200 / 450 | 450–600 / 190–210 | 4 / 12 |
| Delete, 1B-row table (O, LJ052) | C / D | 800 / 280 | 1,050 / 340 | warm 450 / 190; after idle 900 / 250 (on the 5.27 bound 1,050 / 270) | 1 ⚑ entry bytes unverified (0 on the bound) / 4.5 |
| Actor call; `resume=`; relay (M, N, LJ050) | C | path / 0.75 | ×1.2, rounded | 150; 600; 300 | ⚑ CPU allowance only |
| Cancel on 1 node (Q) | all | no gate (owner: rare) | – | C 600 / D 340 | must be correct and bounded only |
| Cancel on 100 nodes (Q, LJ040) | all | no gate (owner: rare) | – | warm C 600 / D 340 (A 0.8, B 80); after idle C 1,500–1,800, D 460–500, A 2.0–2.4, B 200–240 | must be correct and bounded only: no hang (cancel deadline 6.25), no lost or extra rows |
| Follow, edit → durable (P, LJ044) | C / D | 1,100 / 407 | 1,350 / 500 | 825 / 305 (warm and after idle) | 3.5 / 9.75 |
| Follow + set-based view (LJ045) | C / D | 1,300 / 433 | 1,650 / 520 | 975 / 325 | 4.5 / 9.75 |
| Cold worker (LJ003) | C / D | as boot first row | 750 / 900 | 150 + max(150, W) / 150 + max(170, W) | pass while W ≤ 600 / 750 |
| New script, node never saw it (LJ004) | C / D | 600 / 627 + op/0.75 | 750 / 900 | 300 / 320 | 3 / 3.9 ⚑ holds if the bundle is on the node by the input step |
| 1,000 rows into 1M, cold index (LJ013) | C / D | 800 / 853 | 1,050 / 1,050 | 450 / 490 | 4 / 3.7 |
| 1,000 rows into 1B, first / done (LJ014) | C / D | 800, 1,500 / 853, 1,033 | 1,050, 1,800 / 1,050, 1,240 | 630, 1,080 / 670, 860 | 2.8, 4.8 / 2.5, 19 |
| Cells over 256 KB, done (LJ015) | C / D | 1,500 / 1,033 | 1,800 / 1,240 | 750 / 510; after idle 1,350 / 1,190 | 3 / 2.5 after idle |
| 2 GB peer read (LJ022) | C | 2,233 | 2,700 | 1,825 warm; 2,280 after idle | 2.8 |
| Upload 100k × 30 KB (X, LJ023) | C | 4.0 s | 4.8 s | 3.45 s | 9 |
| Actor first call, cold (V, LJ048) | C / D | 500 / 327 | 600 / 400 | 450 / 320 | 1 ⚑ / 4 |
| 1,000 actor calls, op 1 ms (LJ049) | C / D | ≥ 75% of 1,000/s | ≥ 625/s | 1,000/s (`resume=` too) | pass |
| `p.sql`, project table (S, LJ054) | C / D | 400 / 427 | 600 / 600 | 300 / 320 | 2 / 1.9 |
| Point lookup by `_id`, 1B rows (LJ055) | C / D | 400 / 427 | 600 / 600 | cold 450 / 490; warm page 300 / 320 | 1 ⚑ / 0.7 ⚑ |
| Full scan, 8 GB column (LJ056) | C / D | 8.53 s | 10.35 s | 6.85 s / 6.89 s | 23 |
| `FOR VERSION AS OF '<job>'` (T, LJ057) | C / D | 400 / 427 | 600 / 600 | 300 / 320 when the node holds it; else 450 / 470 | 1 ⚑ / 0.9 ⚑ |
| 100 MB SQL result (LJ058) | C | 507 | 750 | 380 warm (230 with the pages in the node's block cache); 750 after idle | 2.5 / **0 ⚑ after idle, at the allowance** |
| Fleet table query (U, LJ059) | C / D | 200 | 300 / 300 | 150 / 150 | 1 ⚑ / 1 ⚑ |
| gc, 1,000 versions (W, LJ060) | C / D | 400 / 227 | 600 / 280 | 450 / 190 | 1 ⚑ / 4.5 |
| 100k scattered 30 KB blobs (LJ025) | all | ≥ 75% of min(op, bandwidth) | ≥ 62.5% | link rate | ⚑ only if the store splits the 16 pack prefixes (5.43) |
| TTS on one 5090 (S4, LJ032–33) | – | < 10 min, GPU-bound | not stretched | ≈ 2.2 s framework + model load + GPU | pass |
| Framework CPU on the path at A (§6b) | A | allowed − network | first row 0.6, done 1.2, rerun 0.4, hop 0.1 ms | budgets 0.50 / 0.79 / 0.16 / 0.04 ms (11.4) | ⚑ unmeasured, the open risk at A |

Notes:
- A verdicts hold only if the per-step CPU budgets of 11.4 hold and the A bench store's own
  time t_s ≤ 30 µs per request. B verdicts hold only once moto's time per request is ≤ 5 ms
  per sequential store step. The post-rewrite measurement (interfaces.md step 8.7) measures both (11.5).
- LJ052 C after idle, the one path (rule 5.20): delete request ½ CC 75; `_id` → row address
  from the pinned id pages 0 (no take, no GET); the old deletion vector from the coordinator's
  disk 0; new deletion file PUT 1 CS 150 (< 14,480 B, no slow start); manifest PUT 1 + e CS;
  reply ½ CC 75. e = ⌈log2(S / 14,480 + 1)⌉ − 1 for a manifest of S bytes on one idle
connection (5.27; interfaces.md §4.2 "Manifest bound"). This
  manifest: 485 entries × 427 B = 207,095 B + its inline transaction, which is only this
  commit's (Lance writes the transaction it is given and clears an inherited one,
  lance-table 13.0.0 `src/io/manifest.rs:196-207`): the one touched entry, 427 B, and its
  5.49 properties, `fg.kind` = `edit`, `fg.jobs` = `[]`, `fg.ranges` = `[]` with no running
  job, no `fg.calls`/`fg.covered` (a delete completes no call), < 100 B + schema and index
  ≈ 6,000 B (history.md "Manifest bound") + ≈ 1,000 B of HTTP headers ≈ 214.6 KB ≤ 15 × 14,480
  = 217,200 B → e = 3, manifest 600, total 75 + 150 + 600 + 75 = 900 (margin 1 RTT). Above
  432 B per entry, and on the 5.27 bound (448,880 B, which counts an earlier writer's inline
  transaction as large as every entry, e.g. a compaction's), e = 4: 1,050, at the allowance. D: 75 + 20 + 4 × 20 + 75 = 250
  (bound 270).
- LJ058 C (a later query of a session: its k_open data connections are open, 3.12; a session's
  first query adds their TCP and TLS handshakes, and is not this case): query ½ CN 75; first
  column GETs 1 NS 150 (the store read, 11.2 S); 100 MB at 1.25 GB/s 80, store reads and the
  result stream overlapping; result end ½ 75 = 380 warm. After idle both links ramp together,
  ⌈log2(16 × 100 MB / 187.5 MB + 1)⌉ = 4 RTT (3.11): 75 + 600 + 75 = 750.
- LJ040 after idle (counted, not a gate): ½ cancel + ½ `Cancel` + ½ publish + data (1 + 4) +
  manifest (1 + e, e = 2–4) + ½ reply.
- LJ016 D: submit 75, lease 75, input read NS 170, 2 hops 150, publish 75, data CS 20,
  manifest ∥ tag CS 20, reply 75 = 660; with the rows in the lease 490. C: 9 steps = 6 RTT = 900.
- Cases with no gate: trainer (J), loop round (K), node lost (R), coordinator restart (LJ043),
  S3 checkpoint visibility (LJ062), and every cancel case (owner: rare; correct and bounded only).

---

## 2. Core (`next/crates/core`, `fg-core`)

### What it does

Errors, hashes, ids, config, the memory budget, partition classes, logging, `fg update` and
secret sealing. All files are reused unchanged except `error.rs` and the new `seal.rs`.

### Files and line budget: 1,065 (estimate from `plan/signatures-base.md`, which wins over the per-file numbers below; `config.rs` 85 with `lance_settings`, `link_speed`, `save_store_rtt`)

| File | Job | Budget |
|---|---|---|
| `lib.rs` | modules, `BLOB_CHUNK = 8 MiB` (`K/lib.rs:29`) | 29 (reused) |
| `error.rs` | `Error`, `Result`, wire kinds, `is_transient` (from 132) | 157 |
| `hash.rs` | `Key([u8;32])`, `StoredKey([u8;16])`, `Hasher` | 128 (reused) |
| `ids.rs` | `SYSTEM_COLUMNS`, `new_job_id`, `new_call_id`, `new_store_id` | 61 (reused) |
| `config.rs` | `Config` (`K/config.rs:5-32`), `lance_settings`, `link_speed`, `save_store_rtt` (3.16) | 36 (estimate 85: the three helpers add 48) |
| `memory.rs` | `Budget`, `Holder`, `STORED_WINDOW = 64 MB`, `MIN_BUFFERS`, `FLOOR_BATCHES = 4`, `parse_size` | 372 (reused) |
| `partition.rs` | `fragment_class` (fib lease classes), `PartitionRange` | 96 (reused) |
| `logging.rs` | `FG_LOG` setup | 15 (reused) |
| `update.rs` | `fg update` download and replace | 222 (reused) |
| `seal.rs` | `seal`, `unseal` and their keystream and MAC helpers (moved from `C/secrets.rs:98-183`; key loading stays in the coordinator, 6.47) | 45 (estimate 84: the moved helpers are 86 lines today) |

The budget column is the first budget; the estimates of `plan/signatures-base.md` win (total
1,065; `Error::Withdrawn` deleted, 6.31).

### Types and signatures

```rust
pub struct Config { pub commit_interval: Duration /* 10 s; FG_COMMIT_INTERVAL_MS */,
                    pub commit_bytes: u64 /* 64 MB */, pub batch_rows: usize /* 1024 */ }
// inflight_batches is deleted: the WorkerBatch window is in the links table (3)
impl Error { pub fn is_transient(&self) -> bool; }
```

### Rules

**2.1 Error kinds.** `Error` keeps today's kinds (`VersionGone`, `RecipeConflict`,
`PermissionDenied` and the rest) and adds: `Fenced`; `DuplicateId { table: String, ids:
Vec<String> }` (first 10 ids); `PublishBufferFull`; `SecretRevoked(String)`; `TypeConflict {
table: String, column: String, detail: String }` (`detail` names both types or kinds; it
travels in `message`); `Transient { status: Option<u16>, message: String }` (connection lost,
timed out, or an HTTP status, 2.2); `BlobGone { ids:
Vec<String> }` (hex hashes); `BundleMissing { hash }` (`submit` of a bundle the store lacks: the
client uploads it and submits once more). On the wire each is `Error{kind: "<Name>", ids?}` (3.34):
`ids` carries `DuplicateId` ids, `BlobGone` hashes, the `BundleMissing` hash, `[table, column]`
of `TypeConflict` and `[name]` of `SecretRevoked`; no field is parsed out of `message`. One
conversion pair, `WireError::from(&Error)` and `WireError::to_error()` (fg-protocol), serves
`Message::Error`, `Publish.error` and `PublishAck.errors`.

**2.2** `is_transient` is true for connection lost, timed out, HTTP 429 and HTTP 503.

---

## 3. Protocol (`next/crates/protocol`, `fg-protocol`)

### What it does

The shared `Pipe` (window, retry, striping, ordered delivery), framing, the control body,
every message and wire type, and the transports (shm, Unix, TCP, TLS). Wire types used by
several crates live here (`VersionRef`, `YieldPoint`, `EdgeId`, `RowKind`, `Params`,
`BodyIdx`); fg-graph and fg-store re-export them.

### Files and line budget: 4,773

Estimate from the signatures (per file: `plan/signatures-base.md` budget summary, which wins
over the per-file numbers below). +30% over the first budget of 3,648: the transport files
(`conn`, `net`, `peer`, `data`) keep every function today's features call (dial, relay, TLS,
shm bodies, streamed SQL replies, `DataConn`, `fetch_to`, `client_hello`).

`lib.rs` 20 · `message.rs` 295 (`enum Message` 3.34, `reply_seq`, `request_seq`, `name`) ·
`control.rs` 355 (wire types, `Body`, `BodyBuilder`) · `graph.rs` 500 (3.37) · `frame.rs` 210
(reused: `Frame`, `BodyKind`, `encode_raw`, `decode_raw`, `FrameSplitter`, GPU handle columns,
`seed`) · `pipe.rs` 510 (new) · `transport/`: `conn.rs` 220 (Shm/Unix/Tcp; fix the "unix" trace
label for TCP, `P/transport/conn.rs:227-231`), `net.rs` 290 (`Address`, `dial`, `dial_through`,
`introduce`, `handshake`, `pass_through`, `TCP_NODELAY`, `RLIMIT_NOFILE` raise), `peer.rs` 140
(reply routing, path and bulk connection sets), `data.rs` 60 (race direct and relay: `DIRECT`
3 s, `RELAY_AFTER` 1 s); reused: `tls.rs` 213, `arena.rs` 320, `buffers.rs` 311, `shm.rs` 79,
`shareable.rs` 71, `liveness.rs` 54 (`DEAD_PEER` = 10 s).

Deleted: `Heartbeat`, `Commit`, `CallDone` messages, `CommitRecord`, today's direct-call
worker path (`direct_pair`; `TransportKind::Direct` keeps its name for the in-process link of
3.36, shown as `direct` in traces and `fg.workers.transport`, `docs/features/workers.md:279`),
`SQL_WINDOW`, `LeaseMore`, base64 helpers, legacy key fields (3.37).

### Types and signatures: the `Pipe` (`pipe.rs`)

```rust
pub trait PipeSend: Send + Sync + 'static {
    type Req: Clone + Send + Sync + 'static;   // Clone: `unacked` hands back copies (bodies are Bytes)
    type Resp: Send + 'static;
    fn bytes(&self, req: &Self::Req) -> u64;              // counted against Window::Bytes
    /// A resend after an error or reconnect passes the same key; the receiver drops duplicates.
    fn send<'a>(&'a self, key: u64, req: &'a Self::Req) -> BoxFuture<'a, Result<Self::Resp>>;
    fn retryable(&self, err: &fg_core::Error) -> bool { err.is_transient() }
}
pub enum Window { Count(usize), Bytes { floor: u64, cap: u64 } }
pub const CONTROL_FLOOR: u64 = 16 << 20;
pub struct Retry { pub attempts: Option<u32>, pub first: Duration, pub max: Duration,
                   pub deadline: Option<Duration> }
pub struct PipeOpts { pub window: Window, pub retry: Retry, pub start: Option<u64>, pub stripe: bool,
                      pub link: &'static str /* links-table name: 3.6 memory key, error prefix (3.7) */ }
pub struct PipeBudget { /* per process: BW, k and k_open per peer, atomic edge bytes ≤ 2 × BW × L */ }
/// State behind one internal lock, so every method takes &self and a Pipe is shared by Arc;
/// no caller wraps it in a task or a Mutex.
pub struct Pipe<S: PipeSend> { /* connections, window, queue of (key, req, JoinHandle), ready results */ }
impl<S: PipeSend> Pipe<S> {
    pub fn new(connect: Arc<dyn Fn() -> BoxFuture<'static, Result<Arc<S>>> + Send + Sync>,
               opts: PipeOpts) -> Self;                   // connect dials one more connection when k grows
    pub async fn push(&self, req: S::Req) -> Result<u64>;  // returns when the window has room; key 1, 2, 3...
    pub async fn next(&self) -> Option<Result<S::Resp>>;   // next result in push order
    /// push + await this request's own result (the window is taken inside); for request/reply
    /// links (`Control`, `WorkerBatch`, `ActorCall`): a long call never blocks the others.
    pub async fn call(&self, req: S::Req) -> Result<S::Resp>;
    pub fn run(self, reqs: impl Stream<Item = S::Req> + Send + 'static)
        -> impl Stream<Item = Result<S::Resp>> + Send;
    pub async fn drain(&self) -> Result<Vec<S::Resp>>;
    pub fn unacked(&self) -> Vec<S::Req>;                 // in key order: what a reconnect resends
    pub fn limit(&self) -> u64;                           // current window in bytes
    pub fn rtt(&self) -> Duration;                        // the smoothed request time (3.1); Store::save_rtt
}                                                         // Drop aborts every request in flight
impl Retry {
    pub const STORE: Retry; pub const EDGE: Retry; pub const PUBLISH: Retry;  // 3.8; also the redial backoff (3.7)
    /// The one retry loop for work outside a Pipe (redial, rejoin, actor restart, store LIST/DELETE).
    pub async fn run<T>(&self, f: impl FnMut() -> BoxFuture<'_, Result<T>>) -> Result<T>;
}
pub struct PipeRecv<M> { /* next: u64, held: BTreeMap<u64, M>, held_bytes */ }
impl<M> PipeRecv<M> {
    /// from = the message's env.from: next = max(next, from) first; a key < next or already
    /// held is dropped; returns the messages now contiguous from next, in key order.
    pub fn accept(&mut self, key: u64, from: u64, msg: M, bytes: u64) -> Vec<M>;
    pub fn released(&self) -> u64;                        // the only value an Ack may carry
}
```

### Links

| Impl (file) | Link | `Req` → `Resp` | Window | Retry | Stripe |
|---|---|---|---|---|---|
| `StoreRead` (`store/disk.rs`) | node or coordinator → store | `ReadRange { path: object_store::path::Path, range: Range<u64> }`, adjacent ranges of one object joined up to 16 MiB → `Bytes` | `Bytes{0, MAX}`; per prefix ≤ 5,500 GET/s | `STORE` | yes; a scan reads 256 KiB pages |
| `StorePut` (`store/disk.rs`) | node or coordinator → store | `PutReq::Whole { path, bytes, mode: PutMode }` → `PutDone::Whole { created }`; `PutReq::Part { path, upload: MultipartId, idx: u32, bytes }` → `PutDone::Part(PartId)` (3.8a) | `Bytes{0, MAX}`; per prefix ≤ 3,500 PUT/s | `STORE` | yes |
| `BlobFetch` (`store/blobs.rs`) | node → peer node, then store | `BlobRange { hash: Key, loc: Option<BlobLoc>, offset: u64, len: u64 }`; blobs of one pack joined into one range ≤ `BLOB_CHUNK` → `Bytes` | `Bytes{0, MAX}` | `STORE`; a peer error falls back to the store | yes |
| `EdgePush` (`node/execution/edge.rs`) | node → node | `PushBatch { edge: EdgeId, msg: Option<Msg> /* None = end */ }` → `()` (cumulative `Ack`) | `Stored`: `Bytes{STORED_WINDOW, share}`; `Bounded`: `Bytes{4 batches, share}`, grown to 2·r·s·L; each edge ≥ 1 batch | edge deadline (3.8); unacked batches kept as references into the sender's spill | yes (bulk) |
| `WorkerBatch` (`node/pool.rs`) | node → worker (shm) | `BatchReq { msg: Message::Batch, body: RecordBatch }` → `BatchReply { result: Message::Result, body: Option<RecordBatch> }` | `Bytes`: 2 × rate × dispatch latency, ≥ 2 batches per process; `Count(1)` when the op has `timeout=` | `Some(1)`; stage retries re-acquire a process | – |
| `PublishLink` (`node/execution/publish.rs`) | node → coordinator, one per lease | `Publish` with its body → `PublishAck` | `Bytes{CONTROL_FLOOR, MAX}`, one counter shared by the node's publish streams | no deadline (3.8) | path chunks; bulk over 256 KiB |
| `Control` (`node/host.rs`, `PY/client.rs`) | node or client → coordinator | a `Request` → its `Reply` | `Count(64)` | client: redial 60 s; node: edge deadline | no |
| `NodeControl` (`coordinator/server.rs`) | coordinator → node | the node-control pushes → none | `Bytes{CONTROL_FLOOR, 64 MiB}`; at 64 MiB unacked only the newest header-only `Committed` per table is kept (a gap → `head`) | unacked pushes resent after reconnect while the node is not lost | path chunks |
| `ActorCall` (`PY/actor.rs`, `node/peers.rs`) | client ↔ data node | an actor call → its reply | `Bytes{CONTROL_FLOOR, MAX}` | `None` within the durability window | no |
| (no pipe) commits (`coordinator/publish.rs`) | coordinator → store | `run_cycle` calls `Committer::commit(batch)` → version; data files, deletion files, sidecar and tags go through `StorePut`/`StoreRead`; the manifest PUT is Lance's own, on the raw client | one cycle in flight per table (`in_flight`, 6.10) | data step: `STORE`; manifest: 6.13a; a `CommitConflict` rebuilds on the new head (5.35) | – |
| `SqlStream` (`node/peers.rs`) | data node → client | `SqlRows` batch → `()` | `Bytes{8 MiB, MAX}` | `Some(1)` | yes |
| `Upload` (`protocol/transport/data.rs`) | client → data node (file values); client → coordinator (edits over 16 MiB) | chunk ≤ `BLOB_CHUNK`, small files joined into one chunk → `()` | `Bytes{CONTROL_FLOOR, MAX}` | `Some(1)` | yes |

### Rules

Windows:

**3.1** `Window::Bytes`: bytes pushed and not freed ≤ min(max(2 × rate × rtt, floor), cap), and
always ≥ 1 request. rate = bytes completed during the last rtt; rtt = moving average of request
time, weight 1/8 per sample; both from the pipe's own replies. A 503 or 429 halves the window;
each success adds one request's bytes per rtt. cap = the node's share of 2·BW·L (`PipeBudget`)
on edges, `u64::MAX` elsewhere. When floor > cap the cap wins; a `Stored` edge that wants more
spills. L: for a peer's cap, that peer's rtt; for the process edge budget, the largest rtt of
the peers it streams to. Start values: a peer's rtt is its first sample, the dialing side's
`Hello` round trip of the peer's first connection (`dial` measures it, `Peer::rtt`); an
accepting side has no sample until the first reply or `Ack` of a pipe to that peer and its cap is
`u64::MAX` until then (the process edge budget still bounds it, and the first edge `Ack` comes
within one round trip, 3.19). The edge budget is max(2·BW·L, `STORED_WINDOW`); with no peer
streamed to it is `STORED_WINDOW`.

**3.2** `Window::Count(n)`: at most n requests pushed and not freed. Used by `Control` (`Count(64)`) and `WorkerBatch` of an op with `timeout=` (`Count(1)`). A slot frees on the reply.

**3.3** What frees a request: on a framed ordered stream, the stream's cumulative `Ack` covering
its key (3.19); a framed reply (`Published`) only resolves that request's future. On an HTTP
pipe, the worker pipe and `Count` pipes: the reply. One exception: on an upload stream the
`end` chunk is freed by its `Reply` (or `Error`), the only chunk that gets one (3.33).

**3.4** `CONTROL_FLOOR` (16 MiB) is the floor of node control, publish, uplink, actor-call and
upload streams, so no message on a done path waits for an `Ack`. The receiver's `PipeRecv`
holds only messages that arrived ahead of a missing key, ≤ the sender's window, with no spill.
A node's publish streams share one 16 MiB counter; the coordinator counts held bytes in its
`Budget` for reporting and never pauses reading on them.

**3.5** Keys are 1, 2, 3, ... per pipe in push order. A resend after an error or reconnect uses
the same key. `Drop` aborts every request in flight.

**3.6** `PipeOpts.start` is the last `limit()` to the same (peer, link kind), kept in node
memory; `None` starts at the floor.

Retries:

**3.7** One retry layer: the `Pipe`, and `Retry::run` with the same `Retry` values for work
outside a Pipe. Every Lance `ObjectStoreParams` sets
`client_max_retries=0` and `lance_aimd_max_retries=0`; fg's object_store 0.14.2 clients and
DataFusion's 0.13.2 copy get `RetryConfig { max_retries: 0, .. }`. Lance's reader keeps its
3 hard-coded retries (`lance-io src/object_reader.rs:119`). `Retry::PUBLISH` (also the backoff of every
redial): first 100 ms, doubled per attempt, max 5 s. `attempts: None` retries until `deadline` or the pipe is dropped;
past `deadline` the request fails with its last error and link name. Store writes outside
`StorePut` and their retry: a commit's manifest PUT, 6.13a; multipart create, complete and
abort, 3.8a; Lance's own writers (index segments in `index_ids`, `index_column`, `upkeep`,
compaction rewrites), which write through the raw client: the caller runs the whole batch
under `Retry::run(Retry::STORE, ..)` (a retried batch writes new files; the failed attempt's
files are orphans for gc, 5.55); past the deadline the batch is dropped with an `fg.errors` row
and its trigger fires again on the table's next cycle, so the id tail's ≤ 2 cycles (5.28) holds
only while the store answers.

**3.8** Retry per link:
- `STORE` (`StoreRead`, `StorePut`, `BlobFetch`, and `Retry::run` for store LIST, DELETE and
  multipart create/complete/abort): `{None, 100 ms, 30 s,
  deadline 600 s}`, then fail with the store's error and the reason `store`.
- `EdgePush`: `{None, 100 ms, 5 s, deadline DEAD_PEER + EDGE_GRACE}`, `DEAD_PEER` = 10 s,
  `EDGE_GRACE` = 60 s. Past it the edge is cut (6.26).
- `PublishLink`: `Retry::PUBLISH` = `{None, 100 ms, 5 s, no deadline}`. One
  `Pipe<PublishLink>` per lease is the only queue, window and resend layer of publishes: the
  publisher pushes each closed publish and reads acks with `Pipe::next`. The node keeps every
  unacked publish body in its spill (the pipe holds references) and resends after reconnect; at the disk budget writers pause with "publish buffer
  full". A lease ends only by (the one list): the ack of its `lease_done` publish (after
  `Cancel` too: the node still sends that last publish, 6.20, 6.25.5; a node that does not is
  fenced at the 6.25.6 deadline); `JobDone`; a `Fenced` reply; a `Lease` of the same job with a higher generation
  (`LeaseEnd::Moved`); or a coordinator restart seen by the node (3.20).
- `Control`: the client redials for 60 s and resends `wait`, `progress`, `cancel`, `pin` with
  the same key; the node uses the edge deadline.
- `NodeControl`: unacked pushes are resent after reconnect while the node is not lost.
- `ActorCall`: `None` within the durability window (design §3.11). `WorkerBatch`, `SqlStream`,
  `Upload`: `Some(1)`.

**3.8a** Store PUTs (object_store 0.14.2). `PutReq::Whole{path, bytes, mode}` is one
`put_opts` with that `PutMode`; it carries every object ≤ 16 MiB, every put-if-absent
(`PutMode::Create`: tags, `_fieldgraph.json`), and every object on a store without a multipart
API. A `Create` answered `AlreadyExists` is `PutDone::Whole{created: false}`, not an error,
so a resend after a lost reply sees its own object; each caller says what `false` means.
Multipart is never conditional: `MultipartStore::complete_multipart` completes in overwrite
mode (`object_store-0.14.2 src/aws/mod.rs:710`), so only objects with unique names (data,
op, pack and spill files) go multipart. An object over 16 MiB on S3 or GCS (`Store.multipart`
is `Some`: `Store::open` keeps the built `AmazonS3`/`GoogleCloudStorage` as both `dyn
ObjectStore` and `dyn MultipartStore`, `src/multipart.rs:48`) goes as `MultipartPut`:
`create_multipart` (1 request, `Retry::run(STORE)`); parts of 16 MiB (the last shorter), each
a `PutReq::Part` with its 0-based `idx` in the request, all pushed at once (the Pipe window
paces them); a resend after an error reuses `idx`, so it overwrites that part number
(`MultipartStore::put_part(path, id, part_idx, data)`, `src/multipart.rs:84-100`; S3 sends
`partNumber = idx + 1`, `src/aws/client.rs:749`); `finish` awaits every part reply, then
`complete_multipart(path, id, parts in idx order)` under `Retry::run(STORE)`; a retried complete
answered `NotFound` (the first one landed and the upload id is gone) is checked by one HEAD:
an object of the expected size is done. A part or complete failing past the deadline, a
dropped `MultipartPut`, and a `put_file` whose hash is known at the end send
`abort_multipart` once (best effort, logged); the error is the part's. On a local store
(`LocalFileSystem`) and on the schemes `object_store::parse_url` builds (`Store.multipart`
None) every object is one `Whole` (local `put_opts` stages a temp file and renames it,
`src/local.rs:413-416`); `put_file` on a local store renames or hard-links instead (5.59).

Connections:

**3.9** Path connections: every fg peer pair (client, coordinator, node) keeps m = 19 path
connections, dialled at join or connect, kept for the peer's life. A path message over
14,336 B is split into `Chunk` frames of ≤ 14,336 B sent at once over all 19, so a message up to
256 KiB costs ½ round trip after idle (restart window 10 × MSS 1,448 = 14,480 B; ≈ 122 B of
frame, header and TLS per chunk). Every size bound on a path message is in KiB of this unit.
`fg node --check` prints the MSS of its coordinator connection (`TCP_INFO.tcpi_snd_mss`).
Sessions: the first connection to a peer authenticates as today (node and coordinator by
certificate, client to coordinator by token, client to data node by its one-time ticket, which
the node checks with one `check_ticket`); the accepting side answers with a `Hello` carrying
`session` (24 random hex, drawn per first connection, kept in memory while that peer is open).
The dialer then dials the other m − 1 path and its k_open bulk connections at once, each with
a `Hello{session, bulk}` (relayed ones through the relay with the same ticket, which the
coordinator keeps for relay lookups until `TICKET_TTL` = 60 s, while `check_ticket` accepts
it once); the acceptor adds each to that peer (`Sessions::join`; a node or coordinator peer
also presents the same certificate as the first), with no coordinator request, so a client
session still costs 1 `data_node` + 1 `check_ticket`. An unknown or closed session is refused
with `PermissionDenied` "unknown or closed session". A client session dials all its
connections at its start (its k_open at the first query, 3.12) and adds none later, so a relayed
one never needs the ticket past `TICKET_TTL`; node and coordinator peers, which dial direct with
certificates, add bulk connections as k grows (3.10). Until they open, path messages use the
connections already open. A peer is closed when any of its connections ends; recovery is the
one path of 3.20 (redial, resend unacked), never a peer running on part of its connections.

**3.10** Bulk connections: a bulk link to one peer stripes over k = ⌈BW_p × rtt / 3 MiB⌉
connections; BW_p = BW / peers the node currently streams to. No cap but `RLIMIT_NOFILE`,
which `fg node` and `fg server` raise from soft to hard at start. Examples: 10 Gbit/s at 150 ms
k = 60; 1 GB/s at 150 ms 48; 4 GB/s at 170 ms 217.

**3.11** Ramp after idle: a node keeps k_open = max(k, ⌈BW × rtt / (14,480 B × 16)⌉) bulk
connections open in total (810 at 10 Gbit/s and 150 ms), split over the peers it streams to by
bandwidth share. Time for S bytes on a link of bandwidth-delay product BDP: ⌈log2(16 S / BDP +
1)⌉ RTT when S ≤ 15/16 BDP, else 4 + (S − 15/16 BDP) / BDP RTT. Store links keep the same count
of pooled HTTP connections.

**3.12** Path and bulk links never share a connection. On bulk: edges, `IndexPages`,
`SqlRows`, uploads, blob fetches, and any message over 256 KiB. On bulk a frame ≤ 16 MiB goes
whole on one connection (key mod k), and only a larger one is cut into `Chunk` frames
≤ 16 MiB; order comes from `env.key` (3.18), not from the connection. On path, `Chunk` cuts
above 14,336 B (3.9). Chunks are `Bytes::slice`s of the encoded frame, sent with the header in
one vectored write: no copy. The client opens its k_open data connections at the session's first query.
Until a peer's first bulk connection is open, bulk frames go on its path connections with the
bulk rule (whole ≤ 16 MiB on one connection, key mod the open count; larger as `Chunk` frames
≤ 16 MiB), so no frame waits for a dial; once one is open, bulk frames use bulk connections only.

**3.13** BW is the link speed of the interface that routes to the peer
(`/sys/class/net/<if>/speed`, read at start), replaced by the highest rate any pipe measured.
No CLI flag.

**3.14** Sockets: only `TCP_NODELAY`; `SO_SNDBUF`/`SO_RCVBUF` unset; no kernel setting is
changed. `fg node --check` prints `tcp_wmem`, `wmem_max`, `rmem_max`,
`tcp_slow_start_after_idle`, `RLIMIT_NOFILE`, the link speed and the k they imply; it warns,
never refuses.

**3.15** Store connections stay pooled: every object_store client gets
`ClientOptions::with_pool_idle_timeout(24 h)`; every Lance `ObjectStoreParams` gets a
`storage_options_accessor` with `pool_idle_timeout = "24h"` (with or without credentials). The
coordinator and every node keep one `Dataset` per store prefix open for the process's life.

**3.16** Lance's own writers (compaction rewrites, index segments): `fg node` and `fg server`
set `LANCE_INITIAL_UPLOAD_SIZE` = 8 MiB and `LANCE_UPLOAD_CONCURRENCY` = k of the store link
(from the link speed and the store rtt the last run stored in the state dir as
`store-rtt-ms`, ms as text, written by `fg_core::config::save_store_rtt` from the store's
measured rtt; 150 ms on first start; `fg_core::config::lance_settings(state_dir)`) before any
Lance call. Each Lance write task reserves `LANCE_UPLOAD_CONCURRENCY × 8 MiB`
from the process `Budget` while it runs; a semaphore allows 2 such tasks per process.

Ordered streams:

**3.17** Every framed pipe is ordered: the receiver acts on its messages in push order only.

| Stream | Sender → receiver | Messages, one key sequence | Order guarantee used |
|---|---|---|---|
| node control | coordinator → each node | `Lease`, `Peers`, `Cancel`, `JobDone`, `Committed`, `SecretRevoked`, `Shrink` | `Cancel`/`Peers` never overtake their `Lease`; a higher generation replaces the node's lease of that job (a node holds at most one lease per job, 6.26); `Committed` of one table in commit order |
| publishes | node → coordinator, one per lease (generation) | `Publish` | a withdrawal never precedes what it withdraws; part seqs of a table in order; a `shrunk` reaches the coordinator before any later `lease_done` of its lease (6.31) |
| edges | node → node, one per (edge, generation) | `Push` | `Inbox` order rules (7.9); streams of one node pair share connections and `PipeBudget` share, never a key sequence |
| node uplink | node → coordinator, one per node | `Progress` | none needed |
| SQL results | data node → client, one per query | `SqlRows` | result order |
| actor calls | client → data node, one per (client, actor) | `actor_call` | call-log order |
| uploads | client → data node or coordinator, one per upload | `upload` chunks | byte order |
| client control | client → coordinator | `Request` | none: each has its reply |

`IndexPages` go on the bulk connections as their own stream; a node waits for a segment's
lookup by segment name.

**3.18** Envelope: every message on an ordered stream has `env: {pipe: u64, key: u64, from:
u64}`; on the actor-call and upload streams, whose messages are `Request`s, it is the
`Request`'s optional `env` (None on every other request). `pipe` is drawn at random (64 bits) by the sender when it opens the stream. `key` is the
sequence number from 1, no gaps, kept across reconnects of the same process. `from` is the
sender's lowest unacked key at send time. A `PipeRecv` for an unseen pipe starts at
`next = from`.

**3.19** Every ordered stream is acked: the receiver sends `Ack{pipe, key: released()}`. On edge
and SQL streams at most once per MiB received, and always once on the stream's end message; an
edge batch counts as received when the `Inbox` dequeued it or wrote it to its spill within the
disk budget. On every other stream at most once per 100 ms while it released anything.

**3.20** Recovery:
- Same processes reconnect: the sender resends its unacked messages with their keys;
  `PipeRecv` drops what it had.
- Sender restarted: its streams are new pipes. A restarted node is fenced and its jobs
  re-leased (6.27); it deletes its spill at start. A restarted coordinator answers `Hello`
  with a new `process_start`; the node then ends every lease it holds (`LeaseEnd::Moved`),
  drops their unacked publishes and spill (the new process fences every old generation,
  6.32) and its old `PipeRecv`s, and runs the leases the new process sends.
- Receiver restarted: it starts at the `from` of the first message.

**3.21** A message waits only for earlier messages of its own stream. On gate paths every
control-stream message is ≤ 256 KiB.

Framing:

**3.22** Frame: `u32 len ‖ u8 BodyKind ‖ u32 header_len ‖ JSON header ‖ body`
(`P/frame.rs:146-160`). The header is `serde_json` of `Message`, tagged `{"type": ...}`. The
body is one Arrow IPC stream or a shm reference (`BodyKind` 0–3). Every header is parsed by
`decode_raw` through one function, `message::from_json`: serde's derived deserializer of an
internally tagged enum buffers the variant and cannot fill a `RawValue`, so `Request` and
`Reply` (whose `args`/`value` are `Box<RawValue>`) are read through their own structs, chosen by
the `type` tag (also when the tag is not first, as `worker.py` may write it); every other
variant goes through the derive.

**3.23** Control body: a control message (`Lease`, `Publish`, `Committed`, `IndexPages`,
`Request`/`Reply` with binary arguments) never puts bytes in its JSON header. Its body is one
Arrow batch with one column `b: LargeBinary`; every binary field is a `BodyIdx` row of it. No
base64, no JSON number arrays. `Batch`, `Result`, `Rows`, `Yield`, `Push`, `SqlRows` keep a row
batch body.

```rust
#[derive(Serialize, Deserialize, Clone, Copy)] pub struct BodyIdx(pub u32);
pub struct Body { batch: RecordBatch /* one column b: LargeBinary */ }
impl Body { pub fn get(&self, i: BodyIdx) -> Result<&[u8]>; /* past the batch: protocol error */
            pub fn builder() -> BodyBuilder; }
pub struct BodyBuilder { /* rows */ }
impl BodyBuilder { pub fn push(&mut self, bytes: impl Into<Bytes>) -> BodyIdx; pub fn finish(self) -> Body; }
```

**3.24** Size limits: a frame ≤ `u32::MAX`; a `Hello` ≤ `HELLO_MAX` = 1 MiB; bodies
≥ `SHM_MIN_BYTES` = 64 KiB go into the shm arena on node ↔ worker links.

**3.25** Row batches on an edge or to a worker: ≤ `batch_rows` = 1,024 rows and ≤ 1 MiB,
cut at whichever comes first; for an `fg.Batch` op the worker limit is `max_items` (default
32). Their bytes count against the node `Budget`.

**3.26** Blobs on edges: blobs ≤ 1 MiB that a batch's rows name go just before those rows on
the same edge stream as `Push{kind: Blobs}` batches of ≤ 1 MiB. Larger blobs move by
`Fetch`/`Blob` in chunks ≤ `BLOB_CHUNK` (8 MiB). Rows carry the hash either way.

**3.27** Inline publish parts are under 256 KiB; larger parts are node PUTs, no exception. A
publish holds ≤ 64 inline parts and ≤ 4 MiB of body (inline parts, `Part.ids`, `Part.schema`,
`Part.known`); `NodePublisher` closes a publish when the next part would pass it. A publish
over 256 KiB goes on the bulk connections. `Part.ids` over 4 MiB on its own is PUT by the node
as `_fg/ids/<uuid>.arrow` under the table and named as `Ids::File(path)`; the coordinator
reads it with one ranged GET (+1 CS step on that part). `Part.ids` costs ≈ 44 B per row.

**3.28** Edits: `append`/`update` rows ≤ 16 MiB are inline in the `Request`'s control body. A
larger edit goes first as an `Upload` stream to the coordinator, then the request names the
upload's key (6.17).

**3.29** The JSON shapes are mirrored in `py/workers/worker.py`; it changes with any message
the worker sees.

**3.30** Lease size (raw bytes): `plan` ≤ 16 KB; `inputs` and `files` ≤ 160 KB; `caches`
≤ 48 KB; `positions`, `routes`, `placement` ≤ 16 KB each at 100 nodes; `secrets` and `values`
≤ 8 KB; `credentials` ≤ 4 KB; `InputHead.rows` only within what is left. Sum ≤ 256 KiB with
IPC framing. A lease is always one whole message: ≤ 256 KiB on path chunks, larger (only
`inputs`, `files`, and `graph`/`bundle` when sent, 6.37, grow) on bulk chunks. Stages start when the whole message is in.

Wire types:

**3.31** Control and wire types (`control.rs`). All derive `Serialize, Deserialize, Clone`.
Kept as today: `Progress` (`P/control.rs:73`; cumulative counts of one op in one lease;
`units_left` is only on the `Progress` message), `CallStatus` (`:19`), `BatchMode` (`:8`, `Costs` kept: `fg.Batch(cost=<function>)` runs on the
worker, `WorkerPool::call_costs`), `StreamStart` (`:25`), `RankPlace` (`:41`). Kept plus fields: `CallRecord`
(`:52`) + `rows_cached: u64`, `gpu_seconds: f64`, `result_blob`; `Placement` (`:154`) + `start:
bool` (6.39, 7.21), `devices: Vec<u32>`; `Resources` (`:61`) + per-GPU `{index, memory_total,
memory_free}`; `WireError` (`P/message.rs:49`) + `ids: Option<Vec<String>>`; `Covered`
(`:92`) as below; `CallPlan` + `hits: BTreeSet<u32>` (by= buckets whose call key hit at
planning) and `replaces` (3.37). New:
`Declared{kind: Option<String>, disk_cache: bool}` (the `declare` reply), `FirstError{op,
error_type, message}`, `Added{rows, fragments}` (3.38). `CommitRecord` is deleted.

```rust
/// A node's publish. Part identity: (generation, table, Part.seq); a generation names one
/// lease of one job (6.26). The Published reply is matched by the stream key.
pub struct Publish {
    pub job: String, pub generation: u64, pub node: String,
    pub parts: Vec<Part>,
    pub ranges: Vec<ProducerRange>,  // _pos ranges this publish completes, gaps included
    pub calls: Vec<CallRecord>,      // calls that ended; recorded after their parts commit
    pub covered: Vec<Covered>,       // coverage rows of fragments this node finished
    pub lease_done: bool,            // the node's last publish for this lease
    pub now: bool,                   // set by Idle, Cancelled, ReaderWaits and flush(): start a cycle at once
    pub error: Option<WireError>,    // lease-level failure: the job fails after the parts before it commit
    pub first_errors: Vec<FirstError>, // per op: first failed row's type and message (6.40)
    pub shrunk: Option<ShrunkUnits>, // the answer to this lease's `Shrink` (6.31); serde default
}
pub struct Part {
    pub table: String,
    pub seq: u64,                    // per (generation, table), from 1, no gaps, publish order
    pub kind: PartKind,
    pub files: Vec<FileRef>,         // files the node PUT, under the table's data/
    pub inline: Option<BodyIdx>,     // rows as an Arrow IPC stream (part < 256 KiB); blobs.lance: 5.37
    pub pack: Option<String>,        // blob pack name chosen by the node (UUID); DependsOn::BlobPack names it
    pub deletes: Vec<PosRange>,      // rows removed by _pos range, resolved at take (6.12)
    /// Rows that bring _id by value: Arrow IPC with columns file: UInt16 (index into files, 0
    /// for inline rows), _id: Utf8, _pos: UInt64, _parent: Utf8 (nullable), in file row order.
    /// None when every _id is derived (cells, _parent:index, _call:index).
    pub ids: Option<Ids>,
    /// Arrow IPC schema of the files when any column differs from LeaseSpec.outputs[table] at
    /// schema_version (new column, wider type, first value kind); None when they follow it.
    pub schema: Option<BodyIdx>,
    pub schema_version: u64,
    pub depends_on: Vec<DependsOn>,
    /// Blob hashes the rows name that are not in this publish's packs: sorted 32 B keys, zstd.
    pub known: Option<BodyIdx>,
}
pub enum Ids { Inline(BodyIdx), File(String /* _fg/ids/<uuid>.arrow, 3.27 */) }
pub enum PartKind {
    Append,   // new fragments: every file (base and op files) of each new fragment
    OpFiles,  // op files for fragments with an id, or made by an Append of this job (FragmentRef::Job)
    Delete,   // deletes only
    Update,   // deletes and the rows that replace them (editable update, re-append, upsert, 1→N refresh)
}
pub struct FileRef {
    pub files: Vec<WireDataFile>, pub rows: u64, pub fragment: FragmentRef,
    pub pos: Option<(Vec<i64>, Vec<i64>)>,  // first and last _pos of a base file; None for op files
}
/// lance-table DataFile field for field (it derives no serde); converted by two free functions
/// in fg-store, `tables/write.rs::to_wire` and `commit.rs::to_data_file(f, schema)` (field ids
/// need the head schema, 5.11): the orphan rule forbids `From` here.
pub struct WireDataFile {
    pub path: String,
    pub fields: Vec<i32>, pub column_indices: Vec<i32>,  // empty from the node; filled at take (5.11)
    pub columns: Vec<String>,                            // top-level column names in file order
    pub file_major_version: u32, pub file_minor_version: u32,
    pub file_size_bytes: u64,                            // always set
    pub base_id: Option<u32>,
}
pub enum FragmentRef {
    Id(u64),                          // a fragment of a committed version
    /// A fragment a lease made: n = 1, 2, ... per (generation, table), from
    /// `NodePublisher::new_fragment`. Its base file is `data/g<generation>-n<n>-<uuid>.lance`
    /// (5.1); the coordinator maps (generation, n) → Lance id from those names (6.8).
    Job { generation: u64, n: u32 },
}
/// Rows with lo ≤ _pos < hi (lexicographic on list<int64>), and _call = call when set.
pub struct PosRange { pub lo: Vec<i64>, pub hi: Vec<i64>, pub call: Option<String> }
/// A producer's top-level _pos interval [lo, hi) in a table (3.35).
pub struct ProducerRange { pub table: String, pub producer: String, pub lo: u64, pub hi: u64 }
/// A fragment's consumer cells current under `base` while its files hash to `digest`
/// (kept P/control.rs:91-104 + table; fragment a FragmentRef, resolved when it applies, 5.36).
pub struct Covered { pub table: String, pub consumer: String, pub fragment: FragmentRef, pub base: String,
                     pub digest: String, pub version: u64, pub spec: serde_json::Value /* fg_store::coverage::Spec */ }
pub enum DependsOn {
    BlobPack { pack: String },                                       // the blobs.lance version holding the pack committed
    Rows { table: String, producer: String, pos: u64 },              // every row of this job in table at positions ≤ pos committed
    Call { call: String },                                           // the call's record committed
    Cells { table: String, column: String, fragments: Vec<FragmentRef> }, // these fragments' column files committed
}
pub struct PublishAck {
    pub versions: Vec<Option<u64>>,  // per part: the version that took it; None = dropped (6.27)
    pub budget_full: bool,           // coordinator inline budget full: write inline parts as files (6.9)
    pub errors: Vec<Option<WireError>>, // per part: TypeConflict (5.17), BlobGone (5.41), DuplicateId (5.18)
}
/// Pushed after each commit (6.14). Full: fragments, rows, schema filled within caps.
/// Header only: fragments and rows None.
pub struct Committed {
    pub project: String, pub table: String, pub version: u64,
    pub ranges: Vec<ProducerRange>, pub jobs: Vec<String>,  // jobs whose parts this version took (5.49 `fg.jobs`)
    /// zstd of pb::ManifestDelta { removed: Vec<u64>, fragments: Vec<pb::DataFragment>,
    /// manifest_size: u64, index_section: Option<Vec<u8>> /* when this commit changed it */ }.
    /// None past 256 KiB: the reader asks head.
    pub fragments: Option<BodyIdx>,
    /// New rows ≤ 256 KiB (follow edits); for system/calls_recent.lance its pending records (5.50).
    pub rows: Option<BodyIdx>,
    pub schema: Option<(BodyIdx, u64 /* schema_version */)>,  // set when this version changed the schema
    /// fg.calls / fg.errors / fg.logs, only to nodes that read the table live (3.38): the rows
    /// this version added; None for a version that added none (maintenance). serde default.
    pub added: Option<Added>,
}
/// Rows a system-table version added (3.38): inline when they total ≤ 256 KiB, else the Lance
/// ids of the fragments its Append parts made, read in full by the reader.
pub struct Added { pub rows: Option<BodyIdx>, pub fragments: Vec<u64> }
pub struct LeaseSpec {
    pub project: String, pub store: String, pub job: String, pub generation: u64,
    pub plan: Box<JobPlan>,                   // JobPlan holds no graph (3.37); ≤ 16 KB
    pub graph_hash: Key,                      // hash of GraphSpec + CodeRef
    pub graph: Option<Box<GraphSpec>>,        // only when the node lacks graph_hash (6.37)
    pub bundle: Option<BodyIdx>,              // code bundle, same condition (6.37); may pass 256 KiB → bulk
    pub sets: Vec<LeasedSet>,                 // every stage set of the job placed on this node (6.26)
    pub partitions: u32,                      // P: the project's partition count (6.30)
    pub routes: Vec<LeaseRoute>,              // every running lease of the job, this one included (7.8)
    pub inputs: BTreeMap<String, InputHead>,         // per input table: version, filtered manifest
    pub outputs: BTreeMap<String, OutputHead>,       // per output table: stored schema
    pub files: BTreeMap<String, Vec<WireDataFile>>,  // op files of leased fragments
    pub caches: BTreeMap<String, CacheHead>,         // ≤ 48 KB
    pub coverage: BTreeMap<String, Vec<u64>>,        // uncovered fragments per (table, consumer)
    pub positions: BTreeMap<String, Vec<LeasedRange>>, // per output table: _pos ranges with producer ids
    pub rerun: bool,                                 // an earlier generation of this job ran (5.19)
    pub replace_children: BTreeMap<String, Vec<u64>>, // per 1→N op: fragments whose parents had it computed before (5.19)
    pub placement: Vec<Placement>,
    pub credentials: Option<BTreeMap<String, String>>,
    pub secrets: BTreeMap<String, Sealed>,           // sealed to this node
    pub values: BTreeMap<String, Key>,               // result-blob hash of each Value the job reads
    pub blobs: Vec<Key>,                             // blobs the rows name that the node may lack: prefetch
    pub orphans: BTreeSet<String>,                   // 1→N child tables to orphan-check (7.2)
}
/// One stage set of the job on this lease. A stage set is the stages planning splits
/// together; its id is the graph node id of its first stage in GraphSpec order.
pub struct LeasedSet {
    pub set: String,
    pub stages: Vec<String>,                  // graph nodes whose stages run here
    pub mode: SplitMode,
    pub fragments: BTreeMap<String, Vec<u64>>, // fragment mode: leased fragments per input table
}                                             // its partition range is this lease's entry in `routes`
pub enum SplitMode { Home, Fragments, Rows }
/// One running lease as other leases address it: node, generation, data-port address, and
/// per stage set the partitions it holds. Home (unsplit) sets hold [0, P − 1].
pub struct LeaseRoute { pub node: String, pub generation: u64, pub address: String, pub sets: Vec<SetRange> }
/// Partitions [lo, hi] of one stage set; `after`: a rebalance lease in row mode holds only
/// rows with `_pos` > after (6.31).
pub struct SetRange { pub set: String, pub lo: u32, pub hi: u32, pub after: Option<Vec<i64>> }
pub struct LeasedRange { pub producer: String, pub range: Range<u64>, pub committed: u64 }
/// In Hello.leases when the same node process reconnects to the same coordinator process.
pub struct LeaseReport { pub job: String, pub generation: u64 }
/// The job's whole route table; replaces the one the node holds (6.29, 6.31).
pub struct Peers { pub job: String, pub routes: Vec<LeaseRoute> }
/// What `Publish.shrunk` gives back (6.31): partitions [lo, hi] of one set, and in row mode
/// the last `_pos` its reader handed on; `range` None = nothing given.
pub struct ShrunkUnits { pub set: String, pub range: Option<(u32, u32)>, pub after: Option<Vec<i64>> }
/// A secret sealed with the node's seal key (6.47), a body row.
pub struct Sealed(pub BodyIdx);
pub struct InputHead {
    pub version: u64,
    pub manifest: Option<BodyIdx>,       // zstd pb::Manifest with only the leased fragments
    pub manifest_size: u64,              // whole file size: know_size before open, no HEAD
    pub index_section: Option<BodyIdx>,  // manifest bytes from index_section to end: put in the block cache
    pub rows: Option<BodyIdx>,           // uncovered input rows the coordinator wrote, within the room 3.30 leaves (6.35); calls_recent: pending records
}
pub struct OutputHead { pub schema: BodyIdx /* Arrow IPC, stored order; empty for a new table */,
                        pub schema_version: u64 /* version of its last schema change */ }
pub struct CacheHead { pub version: u64, pub manifest_size: u64 /* know_size: no GET to open */,
                       pub unindexed: Vec<u64>, pub tail: Vec<TailKeys> }
pub struct TailKeys { pub fragment: u64, pub keys: BodyIdx /* sorted 16 B keys, zstd */ }
pub struct IndexPages { pub segment: String, pub lookup: BodyIdx /* page_lookup.lance, zstd */ }
pub struct BlobLoc { pub pack: String /* object path */, pub offset: u64, pub len: u64 }
pub enum VersionRef { Version(u64), Job(String), Call(String), Tag(String) }
pub struct YieldPoint { pub call: String, pub bucket: u32, pub pos: u64, pub yields_version: u64,
                        pub fragment: Option<BodyIdx> /* manifest entry of its fragment */ }
pub struct EdgeId { pub from: String, pub to: String, pub table: String }
pub enum RowKind { Fresh, Replayed, Deleted, Settled(u64), ParentEnded { call: String },
                   Cells { fragment: FragmentRef }, FragmentEnd { fragment: FragmentRef, rows: u64 }, Blobs }
pub struct Chunk { pub pipe: u64, pub key: u64, pub index: u16, pub count: u16 }
/// JSON values on the wire (ScalarValue has no serde and would pull DataFusion into fg-protocol);
/// fg-store binds them to ScalarValue.
pub enum Params { Positional(Vec<serde_json::Value>), Named(BTreeMap<String, serde_json::Value>) }
```

`RowKind`: `Settled(version)` is the follow settle marker per (stage, generation), voided on
re-lease; `ParentEnded{call}` lets a streaming LEFT JOIN on `_parent` emit a childless parent;
`Cells`/`FragmentEnd` carry cells to a fragment's writer and close it (5.9); `Blobs` is a
batch of (hash: FixedSizeBinary(32), bytes: LargeBinary) (3.26). Every row batch of a
fragment's rows carries that fragment's ref in `Push.fragment`.

**3.32** `ControlPlane` (kept trait, new method set). The node runtime calls the coordinator
only through it: `ProjectHost` in test mode, `CoordLink` (`node/host.rs`) on a cluster over
`Pipe<PublishLink>` and `Pipe<Control>`. `reserve` and `secret` are deleted.

```rust
/// One notice type for every sender and receiver of `Committed` (coordinator, CoordLink,
/// followers, actors); the body holds its BodyIdx rows (None for header-only).
pub type Notice = Arc<(Committed, Option<Body>)>;
pub trait ControlPlane: Send + Sync {
    /// inline: per part its rows (None for file parts); body: `ids`, `schema`, `known` rows.
    /// Only `CoordLink` encodes inline batches into body rows; test mode passes them as they are.
    fn publish(&self, p: Publish, inline: Vec<Option<RecordBatch>>, body: Body) -> BoxFuture<'_, Result<PublishAck>>;
    /// Cumulative totals of one op in this lease ("" = the lease total); the latest replaces the
    /// earlier one. `CoordLink` sends the latest per op once a second.
    fn progress(&self, job: &str, generation: u64, op: &str, p: Progress);
    fn committed(&self) -> tokio::sync::broadcast::Receiver<Notice>;   // in node-control order
    fn head(&self, table: &str, at: Option<&VersionRef>) -> BoxFuture<'_, Result<(InputHead, Body)>>;
    fn job_status(&self, job: &str) -> BoxFuture<'_, Result<Option<String>>>;
    fn is_cancelled(&self, job: &str) -> tokio::sync::watch::Receiver<bool>;
}
```

**3.33** `Request` methods by connection. Kept unless listed; handlers cited at today's line.
- Node → coordinator (`C/server/calls.rs:49-397`): changed `join`: Hello fields with `leases` → node id, cert, key,
  `seal_key` (6.47), and per reported lease adopt or `Cancel` (6.29). New `head`: project,
  table, `at: Option<VersionRef>` → `(InputHead, Body)` (6.19). New `job_status`: project,
  job → status. New `blob_rows`: project, pack, rows (control body) → version: the
  `blobs.lance` rows of a client upload (5.59), committed through `Publisher::submit_parts`;
  replies after the commit. Kept `worker`: project, `row: WorkerRow`, and `code` (the
  process's `Hello.code`, sent when it is running and `code` is non-empty) → (); the handler
  writes `declare_code` then the `fg.workers` row in one catalog transaction
  (`C/server/calls.rs:316-323`, 7.27). Kept `ready`: node, `listen` (the data-port address
  peers dial) → (); sent once after `join` and after each rejoin; it records the address and
  runs the queue (6.39) (`C/server/nodes.rs:155`). Deleted: `secret`, `reserve`,
  `edit_commit`, `log`, `committed`, `next_chunk`, `chunk_done`, `produced`,
  `report_produced`, `finished`, `record_call`, `find_call`, `latest_call`, `progress`.
- Coordinator → node (`N/node/coordinator.rs:178`): kept `probe_stores`, `worker_jobs`,
  `stop_worker`. The `job_done` and `edit` pushes are now `JobDone` and `Committed`.
- Client → coordinator (`C/server/calls.rs:401-647`), changed or new. On a client connection
  whose `Hello` names no project, `update` is `fg update` (`C/server/calls.rs:408-411`); with a
  project it is the editable `update` below. A node connection's `update` is `node_update`.

| Method | Args → reply |
|---|---|
| `append`, `update`, `delete` | project, table, rows inline (≤ 16 MiB, else `upload: u64`) or `_id`s → version (6.17) |
| `sync_literal` | project, table, rows, hash → version or none (moved from the data node) |
| `declare` | `TableSpec` (with `index`, `doc`, `store`) → `Declared{kind, disk_cache}` (kind None = editable, else `op`/`view`); `set_index` deleted |
| `upload_bundle` | hash, bytes → () |
| `submit` | `RunRequest` (bundle by hash; call-site pickles as body rows) → job id |
| `stored_recipes` | table → `[(column, recipe, graph node, call-site blob hash, job, rows)]` |
| `sql` | query, `params`, the client's unplanned recipes → rows for catalog-only tables; other tables go to a data node |
| `gc` | `target: Option<String>`, `retention: Option<String>` (the client's `FG_RETENTION`, sent as today `FG/lib.rs:769-777`, `PY/client.rs:672-673`; the coordinator parses it with `fg_store::gc::retention`, None → 7 days, 5.55) → `Collected` report |
| `drop` | name: table, view, job id or `cache:<op>` → () (renamed from `drop_table`) |
| `actor_open` | actor → node address once placement picks the node; lock per (project, actor); may carry the first call through the relay |
| `draw`, `graph` | → diagram; rows sampled on a data node, one query for all boxes |
| `table_version`, `table_uri` | deleted |

- Client → data node (`N/node/peers.rs:536`): `sql` streams `SqlRows`; `has_blobs(hashes: [Key]
  ≤ 65,536) → bitmap` replaces `has_blob`; `upload` (a `Pipe<Upload>` stream) replies after
  its `blob_rows` committed, so `settle` is deleted. Only the `end` chunk gets a reply
  (freeing rule 3.3). The same holds for an upload to the
  coordinator (3.28: it replies to the `end` chunk once it holds every chunk, and the edit
  request that names the upload follows). Deleted: `append`, `update`, `delete`,
  `sync_literal`, `settle`.
- Node → node: `push` is the `Push` message; `abort` and the `Batch`/`Read` relays are
  deleted (stages run on their op's node). DDP actor calls reach rank nodes as `Push` on an
  edge from the call log.
- Worker → node (`N/node/worker_link.rs:401`): kept `put_blob`, `value`, `secret`; the node
  answers `value {name, job}` (`LeaseSpec.values[name]`) and `secret` from the lease.

**3.34** Messages (against `P/message.rs:76-276`).

| Message | Direction | Fields | Bound | Carried by | Reply |
|---|---|---|---|---|---|
| `Hello` | every connection, both ways | today's fields + `graphs: Vec<Key>`, `protocol: u32` (a mismatch gets one `Error` naming both versions; only `update` is then served), `process_start: u64` (random, drawn once per node process start), `leases: Vec<LeaseReport>` (same process reconnecting), `session: Option<String>` and `bulk: bool` (3.9: the acceptor's answer names a new session; a further connection names the one it joins) | 1 MiB | first frame | peer's `Hello` or `Error{seq:0}` |
| `Assign` | node → worker | job, op, op_key, bundle, entry, init, batch, workdir | header | once per process and op | none |
| `Batch` | node → worker | seq, job, op, node, mode, process, stream, feed; body: input columns without `_id` | 3.25 | `Pipe<WorkerBatch>` | `Result` or `Error` |
| `Result` | worker → node | seq, errors, worker, seconds, `gpu_seconds` (7.26; also on `Yield`); body: values | as its `Batch` | reply | – |
| `Read` | node → worker (yields of a call); worker → node (stream-param rows) | seq, call, param, pass, from, max_rows | header | one per pull | `Yield`/`Return`/`Error`, or `Rows`/`Error` |
| `Rows`, `Yield`, `Return` | as today | kept | ≤ max_rows; one value | reply | – |
| `Fetch` | worker → node, node → node, client → data node | seq, hash, offset, len, `loc: Option<BlobLoc>` | header | `Pipe<BlobFetch>` | `Blob` or `Error` |
| `Blob` | reply to `Fetch` | seq, hash, offset, path; body bytes when no path | ≤ 8 MiB | reply | – |
| `Log` | worker → node | job, op, stream, line | one line | none | none |
| `Ack` | receiver → sender of an ordered stream | pipe, key = `released()` | header | the stream's connections | – (3.19) |
| `Chunk` | any fg link | `Chunk{pipe, key, index, count}`; body: bytes of one message | ≤ 14,336 B path, ≤ 16 MiB bulk | path or bulk | the message's own |
| `Lease` | coordinator → node | env, `LeaseSpec` | 3.30 | node control | none; ends by the list of 3.8 |
| `Shrink` | coordinator → node | env, job, generation, `set: String`, `give: u32` units | header | node control | `Publish.shrunk` on that lease's publish stream (6.31) |
| `SecretRevoked` | coordinator → node | env, project, name | header | node control | none |
| `Peers` | coordinator → node | env, `Peers` | ≤ 16 KB | node control | none |
| `Cancel` | coordinator → node, node → worker | env (coordinator → node), job; optional `calls: Vec<String>` (a DDP group or one call); optional `lease: generation` | header | node control | none |
| `JobDone` | coordinator → node | env, job | header | node control | none |
| `Committed` | coordinator → node | env, `Committed`; control body | full ≤ 256 KiB; header-only ≤ 1 KB | node control | none |
| `IndexPages` | coordinator → node | project, table or cache, `IndexPages`; control body | one `page_lookup.lance`, zstd | own bulk stream | none |
| `Publish` | node → coordinator | env, `Publish`; control body (inline parts, ids, schema, known) | 3.27 | publish stream | `Published` |
| `Published` | coordinator → node | env.key of the publish, `PublishAck` | header | reply | – |
| `Push` | node → node | env, job, generation (the producer's lease), edge: `EdgeId`, kind: `RowKind`, end: bool, fragment: `Option<FragmentRef>` (= `Msg.fragment`); body: rows (`_id`, `_pos`, read columns), cells, or blobs | 3.25 | edge stream | cumulative `Ack` |
| `Progress` | node → coordinator | env, job, generation, node, `ops: BTreeMap<String /* op */, Progress>`, `edges_down: Vec<EdgeId>`, `units_left: BTreeMap<String /* set */, u32>` | header | node uplink, once a second | none |
| `SqlRows` | data node → client | env, `seq` (of the `sql` request; `Peer` routes streamed replies by it), end; body: one batch | window in bytes | `Pipe<SqlStream>` | `Ack` |
| `Request` / `Reply` | any | seq, method, args / value; optional control body | per method | – | `Reply` or `Error` |
| `Error` | reply to anything | seq, kind, message, `ids: Option<Vec<String>>` (first 10) | header | reply | – |
| `Release`, `Unref`, `Discard` | shm transport; node → worker | kept | header (+ handles) | none | none |

Deleted: `Heartbeat`, `Commit`, `CallDone`, the node → node relay of `Batch`, node → node
`Read` (`PeerFeed`), `Shrunk` (now `Publish.shrunk`).

**3.35** Positions: `_pos` is `list<int64>`. A top-level row has `_pos` = [p]; a 1→N child of a
parent at P has P ++ [index]. Every `u64` position (`ProducerRange`, `LeasedRange`,
`DependsOn::Rows.pos`, `YieldPoint.pos`, counter blocks) is the first element p, and a row is in
a `u64` range when its first element is. `Vec<i64>` positions (`PosRange`, `FileRef.pos`,
`SetRange.after`, `ShrunkUnits.after`) compare lexicographically.

**3.36** `Committed` shapes. Full (fragments, rows, schema within their caps) to nodes that
follow the table, serve SQL on it, a loop's live reader, and, when `schema` is set, nodes holding
a lease that reads or writes the table. Header only (≤ 1 KB) to the job's other nodes. A reader
holding version − 1 applies the delta (drop `removed`, replace fragments by id, append new,
replace its index section when present) and opens with `with_serialized_manifest` after
`know_size(table, version, manifest_size)`; any other reader asks `head`. Every notice leaves
after its commit landed, so notices of one table arrive in commit order and never name a
version that may not commit. Test mode (host and runtime share one `Tables`): `InputHead.manifest`
is None, meaning "use the shared head", and notices carry no `fragments` delta; worker links
use `TransportKind::Direct` (shown `direct`), which moves `Frame` values over an mpsc channel
(no bytes, same messages and `Worker.run`; no FGP socket is opened).

**3.37** Graph types (`graph.rs`). Kept unchanged: `GraphSpec` (`P/graph.rs:9`), `OpSpec`
(`:30`), `ParamSpec`, `OpOptions`, `BatchSpec`, `Cost`, `Shape`, `NodeSpec`, `NodeKind`,
`ArgSpec`, `ArgValue`, `TableSpec`, `TableSource`, `Writer`, `WriterRows`, `SourceArm`,
`ColumnSpec`, `WorkerSpec`, `Target`, `SliceSpec`, `CodeRef`, `CallPlan`, `LoopPlan`,
`BY_BUCKETS = 4096`, `DEFAULT_WORKER`. Changes:
- Deleted: `OpSpec.legacy_op_key`, `legacy_key_base`, `legacy_key_rest`, `RunRequest.keys_v2`.
- `RunRequest` gains `index: BTreeMap<String, Vec<IndexSpec>>`, `docs`, `stores`, `bundle: Key`
  (hash only); its binary fields (`blobs`) are body rows of `submit`.
- `JobPlan` keeps `job_id`, `listed`, `live_tables`, `fixed`, `recipes`, `refresh`,
  `slices`, `limit`, `follow`, `calls`, `loops`, `bundle`, `code`, `idle_ms`, `stores`,
  `declared` (op → the code version a worker in another language declared, 7.27) and the
  methods `refreshes`, `loop_of`, `cap`, `recipe(table, column)`, + `coded(op, key)` (7.27);
  `actor()` moves to `GraphSpec`. `heads`, `manifests`, `files`, `blobs`,
  `cache_versions`, `coverage` move to `LeaseSpec`; `graph` moves out (the node holds
  `(Arc<GraphSpec>, JobPlan)` by `graph_hash`, 6.37). Deleted: `codes`, `partition`,
  `split_rows`, `sizes`, `partitions`, `new_tables`, `split`/`SplitPlan`.
- `CallPlan` gains `resume: BTreeMap<u32 /* by= bucket, 0 without by= */, YieldPoint>`: the
  last committed yield per bucket, recomputed from committed state on every re-lease;
  `replaces: Option<(String /* old call id */, Vec<i64>, Vec<i64>)>` (6.42); and `hits:
  BTreeSet<u32>`, the buckets whose call key hit at planning (nodes hold no catalog).

**3.38** Full `Committed` also goes to nodes with a `LiveLog` reader of the table. The
catalog-backed tables (`fg.jobs`, `fg.ops`, `fg.recipes`, `fg.versions`, `fg.workers`) and the
fleet tables (`fg.edges`, `fg.projects`, `fg.nodes`) are read once, at the start of a
continuous job, as `docs/features/sql.md:62-63` says; they are never re-read. `Committed`
pushes are queued, never awaited.

System tables in a `follow=True` job (`docs/features/sql.md`, "System tables in continuous
jobs"): `fg.calls`, `fg.errors` and `fg.logs` are live inputs (`fg_graph::APPENDED_TABLES`).
The stage set reading one reads it at the leased version like any input, then the rows each
later version adds. Every row of these tables reaches Lance as a part the coordinator takes
(node publishes, coordinator `fg.errors` rows, call records of `CommitBatch.records.calls`,
hit-only records, 5.50), so the coordinator knows what a version added: `system/errors.lance`
and `system/logs.lance` versions add their taken Append parts' rows; `fg.calls` follows
`system/calls_recent.lance`, whose versions add their call records. Each such version's
`Committed` to a node whose running lease reads the table live is full and carries `added`:
the rows inline when they total ≤ 256 KiB, else the fragments to read. Versions that add no
record (compaction, the `calls_recent` moves into `fg.calls` and its record appends, gc) carry
`added: None` and pass nothing, so no row passes twice. The node's `Follower` of a system table
passes the added rows as `Kind::Fresh`, its own job's rows included (they never flowed on an
edge), then `Settled(version)`; no `changed_ids` diff, no deletes. A row-local view over them
streams; a set-based one is refused at planning (4.8). Requests per added version: 1 full
`Committed` ½ CN per reader node, + 1 NS ranged GET per fragment when not inline; nothing when
nothing is added (today's table stage polls every commit interval, a latest-version lookup
and a `system_since` read per poll, `N/execution/stages/table.rs:1529-1545`). Path, a node's system rows
to the live reader: publish ½ NC + the cycle's wait (≤ `commit_interval`, 6.10) + data 1 CS +
manifest 1 CS + `Committed` ½ CN, + 1 NS past 256 KiB: A 0.6 ms (0.8); B 60 (80); C 450 (600);
D 75 + 20 + 20 + 75 = 190 (360). No gate case.

### Requests

The `Pipe` adds no request: `Chunk` frames, path connections and `PipeRecv` are frames of one
message. `Ack`s on control, publish, uplink, actor and upload streams are ≤ 1 header-only frame
per 100 ms per stream while it carries traffic; edge and SQL acks ≤ 1 per MiB + 1 at the end.
Path cost: a message ≤ 256 KiB is ½ round trip warm or after idle; bulk bytes reach link rate
within 4 round trips after idle (3.11).

### Tests

One test per link that the rate at L = 150 ms is ≥ 75% of the rate at L = 0.2 ms.
`test_a_striped_edge_whose_end_arrives_first_loses_no_rows`,
`test_a_bounded_edge_across_nodes_is_striped`,
`test_two_edit_notices_sent_reversed_reach_the_follower_in_commit_order`.

---

## 4. Graph (`next/crates/graph`, `fg-graph`)

### What it does

Pure graph code: lookups over a `GraphSpec`, loops, call and input identities, every planning
refusal that needs no I/O, the in-job live log, the resume rule and the diagram.

### Files and line budget: 3,304

Estimate from the signatures (`plan/signatures-base.md` budget summary wins over the per-file
numbers below). +21% over 2,727: `index.rs` (553) keeps today's lookups and gains `stage_sets`
(30, moved from the coordinator), and `diagram.rs` (649) keeps the whole `fg graph` diagram.

| File | Job | Budget |
|---|---|---|
| `lib.rs` | re-exports (`YieldPoint` from fg-protocol) | 15 |
| `index.rs` | `GraphIndex`: lookups, producers, inputs, listed, shapes (from `G/index.rs`, 761) | 300 |
| `loops.rs` | Tarjan SCC, `deps` | 300 (reused, `G/loops.rs`) |
| `keys.rs` | `Identities`, `derive`, `group_op_key`, `result_call_key`, tombstone counter (from `C/streaming.rs:117-300`, `E/stages/stream.rs:166`) | 310 |
| `checks.rs` | the `PlanError` variants (from parts of `C/coordinator.rs`, `C/streaming.rs:509`) | 520 |
| `streaming/cursor.rs` | `Position`, `CallCursor`, `ReadOrder`, `resume_point` | 222 (reused) |
| `streaming/live.rs` | `LiveLog`: spills past `STORED_WINDOW`, evicts committed segments (from 676) | 520 |
| `streaming/resume.rs` | the resume rule (from `C/streaming.rs::check`, `E/stages/stream.rs:966-1055`) | 190 |
| `diagram.rs` | `describe`, `merge`, `Diagram`, `NodeBox`, `Edge` (from 1,263) | 350 |

### Types and signatures

```rust
// Signatures: plan/signatures-base.md. GraphIndex::{new, node, op_of, table_of, column_of, producers,
// inputs (table, column?, stream?), listed, editable_reads (4.3), shape, stored, loops};
// Identities::{new(index, inputs), node (call key, "fg-node"/"fg-in-loop", 4.2), table (input identity), loop_key};
// derive(key, part, parts), group_op_key(op_key, ranks), result_call_key(key_base);
// stage_sets(graph, plan, placement) -> set id → (stages, nodes) (index.rs; coordinator and node share it, 6.26, 7.8)
pub struct Inputs { pub versions: BTreeMap<String, u64>, pub written_by: BTreeMap<String, Vec<String>>,
                    pub limit: Option<u64>, pub tombstones: BTreeMap<String, u64>,
                    pub listed: BTreeSet<String>, pub live_tables: BTreeSet<String> }  // = JobPlan.listed / .live_tables; Identities::new gets no JobPlan
pub enum PlanError {
    DuplicateOp { name: String }, FollowNeedsComplete { node: String, table: String, reason: String },
    LoopWaits { node: String, reason: String }, LoopOwnStream { node: String, table: String, param: String },
    EditableUnread { table: String, readers: Vec<String> }, ReadTwice { node: String, table: String, through: String },
    Stale { steps: Vec<StaleStep>, run: String },  // row bounds per step (4.11)
    PolicyRejects { node: String, host: String, reason: String },
    RefreshNotRun { op: String }, KeepAndRefresh { op: String }, KeepNotRun { op: String },
    KeepNotPerRow { op: String }, KeepNoOtherCode { op: String }, KeepGroup { op: String },
    CostColumn { op: String, table: String, column: String, reason: String },
    ViewColumn { view: String, column: String }, ViewSql { view: String, reason: String },
    WriterTypes { table: String, column: String, writers: Vec<String> },
    StoreUnseen { uri: String, store_id: String, nodes: Vec<(String, String)> /* (node, reason) */ },
    UnknownOp { worker: String, op: String }, Diamond { node: String, through: String },
    ValueOfOwnTable { node: String, what: String, value: String, table: String },  // today's refusal, C/streaming.rs:412-447
    WorkerTooBig { worker: String, need: String }, PackageNotLocked { op: String, package: String },
    EndlessWriterFirst { reader: String, endless: String, finite: String },
    ExternalUnversioned { table: String, snapshot: String },   // ExternalDeletes is deleted (7.19)
}
pub struct StaleStep { pub step: String, pub what: String, pub job: Option<String>, pub rows: Option<u64> }
// check(index, plan, recorded, heads, limits) -> Vec<PlanError>
pub struct Recorded { /* per (table, column): code key of the job that computed it, limited jobs, incomplete jobs;
                         ops_run; endless (keep= is checked by the coordinator, 4.10) */ }
// LiveLog (API kept, G/streaming/live.rs:70-426): new, push, delete, close, read, wait_beyond, changed_since, order,
//   + committed(ranges: &[ProducerRange], version) (4.4)
pub enum Resume { Hit, Continue { from: YieldPoint }, Rewind { to: YieldPoint }, New }
pub struct PrevCall { pub call_key: Key, pub status: CallStatus, pub cursor: Option<CallCursor>, pub resume: bool,
                      pub yields: Vec<RewindPoint> /* its committed yields in yield order; the last is CallPlan.resume's point */ }
pub struct RewindPoint { pub point: YieldPoint, pub read: YieldRead /* the cursor positions Rewind needs */ }
// resume_rule(prev, now_key, inputs_grew, changed_before) -> Resume; describe(spec, set_based, view_reads, current); merge(jobs)
```

### Rules

**4.1** Every refusal at planning is a `PlanError` whose text names what to change.
`ViewSql` checks a view's SQL against the job's schema including the columns the job computes
(`heads` + `TableSpec.columns`) and its live inputs; a view over an input that is live, not
written yet or gaining a column is checked when it runs.

**4.2** `Identities::node` mixes in the op's tombstone counter (`Inputs.tombstones`), so a
dropped cache starts new keys.

**4.3** `editable_reads` includes editable tables read inside listed graphs; they are read live
under `follow` and `limit=`.

**4.4** `LiveLog::committed` evicts segments a `Committed` notice covers, only as a prefix:
from the first segment on, while each is covered, so offsets stay contiguous and `evicted()`
is one (rows, version) pair; later reads of them come from the committed fragments.
`LiveLog::push` appends `Fresh`/`Replayed` rows and applies `Deleted` (by `_id`); `Settled`
and `ParentEnded` change nothing in the log (the stage acts on them, part C `run_stage` step
1). The private `rebuild` keeps today's callback, `FnMut(RecordBatch, u64) ->
Result<Vec<RecordBatch>>` (`G/streaming/live.rs:215-219`). `ReadOrder` stays (`Arrival` is the order of a `UNION ALL`
of live inputs); the arrival-order fallback for re-read rows goes.

**4.5** `Resume::RewindStart` is gone: a rewind to the start is `Rewind{first yield}`.

**4.6** Texts: `UnknownOp` "p.worker(<worker>) names unknown op <op>"; `Diamond` "<node> reads
<through> twice through unlisted per-row steps; list <through>"; `StaleStep.what` "holds the
sample of job <j> (limit=)" or "has rows no job computed"; `StoreUnseen` "store <uri> (store_id
<id>) is not seen by <node>: <reason>; …; place the step on a node that sees it or mount the
root there", reason "cannot reach it: <store error>" or "it holds store_id <other>".

**4.7** Diagram boxes (`NodeBox`) get `status: "current" | "data behind" | "code behind"` (code
behind: in `PlanError::Stale`; data behind: `Coverage::uncovered` non-empty), from coordinator
memory, O(nodes + edges). CTE names and subquery aliases are not drawn as tables: a view's
boxes are its `View.inputs`, which the client fills from `fg_store::sql::referenced_tables`,
and that leaves out the names the statement's own `WITH` clauses define and derived-table
aliases (signatures-store); fg-graph needs no extra fact.

**4.8** Under `follow`, `fg.calls`, `fg.errors` and `fg.logs` are live (`pub const
APPENDED_TABLES` in `checks.rs`, exported from the crate; the coordinator classifies view SQL
for `ViewFacts.set_based` with them among the live inputs, and the node's `Follower` uses the
same list, 3.38). They are not editable, so they never enter `live_tables`. Whether a view over
them streams is decided by its SQL shape alone: row-local streams; set-based makes `check`
refuse the job with `FollowNeedsComplete{node, table, reason}` in today's text
(`C/streaming.rs:391-398`, `:496-503`, `:581`): `<node> waits for complete input downstream of
a followed node in a continuous job: <reason>; run it in a batch run (without follow=True)`.
`reason` is `waits`'s text followed by `not_followed`'s; for `view "v"` over `fg.errors`:
`set-based SQL (<classify reason>) needs complete inputs, and "fg.errors" is live, and
"fg.errors" is not an editable table (a continuous job keeps a view up to date over editable
tables only)` (several tables: `"a", "b" are live`, `are not editable tables`). Every
`FollowNeedsComplete` uses this one text; its `table` is the first input in `inputs` order
that is live outside the node's loop (the one the reason names first).

**4.9** `stage_sets(graph, plan, placement)`: over the listed nodes in `GraphSpec` order
(`Graph` nodes skipped), a `Call` runs on the nodes where its op's worker (the `WorkerSpec`
listing the op, else `DEFAULT_WORKER`) is placed (`Placement.unplaced` None); views, `of()`
and calls whose worker has no placed node run on the home nodes, the `DEFAULT_WORKER`'s placed
nodes, else the first placed node. Nodes with the same node list form one set; its id is its
first stage's id. Each set's mode and ranges then come from 6.30 (`partition_leases`).

**4.10** keep=: the coordinator checks it, not `check`: `kept_keys` (`C/coordinator.rs:327`)
runs before planning because the kept key changes the op key that every call key and the
`Recorded` facts depend on, and it already reads earlier jobs' graphs from the catalog
(`stored_op_key`), so fg-graph gets no keep list. It raises, per kept op and in this order,
`KeepAndRefresh` (also in `refresh=`), `KeepNotRun` (no listed `Call` of it), `KeepGroup` (a
DDP group op: `fg_graph::keys::ranks(index, id) > 1` for a `Call` of it; before the next,
which would otherwise always hide it, since a group op is never per-row), `KeepNotPerRow`
(some `Call` of it is not `Shape::Row`), `KeepNoOtherCode` (no stored op key other than the
current one), as `PlanError` values (fg-graph's type and texts, `Error::Planning` via
`From`), and the three stored-cell checks with today's texts (`C/coordinator.rs:513-535`). The
`keep_refresh` family of `check` raises `RefreshNotRun` only. Texts (today's,
`C/coordinator.rs:336-358`, except `KeepGroup`, which today has no check; its text is the
plan's, as in `next/crates/graph/src/checks.rs:163-166`): `keep= and refresh= both name op "<op>"`;
`keep= names op "<op>", which this job does not run`; `..., which is not a per-row (1→1) op:
only those keep their cells`; `..., which never ran with other code`; `..., a DDP group op: a DDP
group op cannot be kept`.

**4.11** Row bounds of `Stale`, as today (`C/coordinator.rs:1619-1636`): per stale step, not
one total. `Stale` has no `rows_bound`; `StaleStep.rows: Option<u64>` is None from fg-graph
(it has no row counts) and the coordinator fills it before failing `submit`, for a step the
script defines, with the sum of `Head.rows` of the tables that step's node reads (`fg.*` and
other-project tables skipped, as today), from its held heads (6.1: memory, no store request;
today each is a `count_rows`). Text, today's: `this run would read steps as stored that are not
current:` then one line per step `- <step>: <what>` plus ` (up to <n> row(s))` when `rows` is
Some, then `run them first with the steps between, or add them to this run: p.run(<run>)`.

**4.12** Refusal texts that need more than a node name (today's, `C/streaming.rs`,
`C/coordinator.rs:169`): `LoopWaits{node, reason}` `<node> is inside a feedback loop and would
wait forever: <reason>` (`reason` from `waits`); `LoopOwnStream{node, table, param}` `<node>
reads its own table "<table>" live as stream "<param>" inside a feedback loop, so each cell
would wait for itself; compute it on another table`; `EditableUnread{table, readers}` `<table>
is listed, but no step of this run reads it: list its readers (<r1>, <r2>)`, raised only when
`readers` (the steps of the graph that read it, named as errors name steps) is not empty;
`ReadTwice{node, table, through}` `<node> reads "<table>" both directly and through <through>,
which is not listed: list it too` (`through`: the unlisted per-row step); `ValueOfOwnTable{node,
what, value, table}` `<node> (<what>) waits for the Value of <value>, which is computed from
table "<table>" in the same job, while "<table>" waits for that column: run <value> in an
earlier job, or compute the column on another table`.

### Requests

None: no I/O.

### Tests

Kept unit tests of `index.rs`, `loops.rs`, `cursor.rs`, `live.rs`, `diagram.rs`.

---

## 5. Store (`next/crates/store`, `fg-store`)

### What it does

Store paths, Lance tables (write, read, compaction, indexes, types), the Lance side of the
group commit, op caches, coverage, blobs and packs, the disk caches, the catalog, SQL and
system tables, gc. Commits go only through the coordinator's per-table queue.

### Files and line budget: 9,757

Estimate from the signatures (`plan/signatures-store.md` per-file counts win over the numbers
below): 9,501 for the files listed, + `sql/json.rs` 190 (5.61), + 18 new lines in `session.rs`,
+ 45 in `system.rs` (the `fg.calls` row builder, 5.50).

`lib.rs` 25 · `layout.rs` 240 (paths, contract 4, claim, pooling 3.15) · `session.rs` (shared
session, `HeadsHandler` copied from `S/session.rs:155-345`, not counted, + `arm`) ·
`credentials.rs` 100 · `auth/policy.rs` 97, `auth/sts.rs` 75 (reused), `auth/registry.rs` 350 ·
`tables/`: `mod.rs` 80, `schema.rs` 310 (`unify`, `cast_unified`, `align_to_schema`,
`type_conflict`, `cast_file`, all-null files), `columns.rs` 150, `open.rs` 200, `write.rs` 460,
`read.rs` 250, `compact.rs` 245, `indexes.rs` 265, `sizes.rs` 250 (from metadata, cached by
version), `refs.rs` 300 (stored views as position references) · `refs.rs` 53 (blob refs, reused)
· `commit.rs` 430 · `cache/keys.rs` 387, `keyset.rs` 188, `probe.rs` 32 (reused), `cache/store.rs`
380 · `coverage.rs` 340 · `blobs.rs` 370 · `disk.rs` 560 (`BlockCache`, `BlockWrap`, read-ahead,
tail prefetch, `IdPages`, manifest copies) · `catalog/schema.rs` 30, `db.rs` 640, `records.rs` 120
· `sql/engine.rs` 380, `provider.rs` 160, `refs.rs` 120, `classify.rs` 310, `rewrite.rs` 150,
`functions.rs` 177 (reused), `current.rs` 50, `writers.rs` 50, `external.rs` 400 · `system.rs`
350 · `gc.rs` 430.

Deleted: `S/partitions/log.rs`, `S/partitions/write.rs` except the file writers, blob-v2
`bytes` column, `UNINDEXED_ROWS`/`UNINDEXED_PACKS`, `take_blobs_by_addresses`, per-publish
packs, `READ_BYTES`, `READ_MIN`, `UPLOAD_BYTES`, `kept_calls` reads, the contract-5 refusal,
`MemoryCommitHandler`, `FragKey`.

### Types and signatures

```rust
// Full signatures of every function: plan/signatures-store.md. Key types below.
pub struct Store { pub root: String, pub object_store: Arc<dyn ObjectStore>, pub cache: Arc<BlockCache>,
                   /* + lance session, local flag, multipart: Option<Arc<dyn MultipartStore>> (3.8a),
                      reads: Pipe<StoreRead>, puts: Pipe<StorePut>: signatures-store.md */ }
pub struct Head { pub version: u64, pub manifest: Bytes, pub schema: SchemaRef /* with field ids */,
                  pub schema_version: u64, pub dataset: Dataset /* reused for the next commit */, pub rows: u64 }
/// Catalog `tables.kind` (as_str): editable, op_output, view, of, actor, cache, system, blobs, external.
pub enum TableKind { Editable, Output, View, Of, Actor, Cache, System, Blobs, External }
pub struct FragmentDeletes { pub fragment: FragmentRef, pub offsets: Vec<u32> }  // coordinator only
pub enum DeleteRows { Ids(StringArray), Pos(PosRange), Keys(FixedSizeBinaryArray), Source(String), Job(String) }
pub struct TakenPart { pub part: Part, pub inline: Option<RecordBatch> }
pub enum Edit { Append(RecordBatch), Update(RecordBatch /* _id + columns */), Delete(Vec<String>) }
pub enum Order { Any, Pos }
pub const FRAGMENT_ROWS: u64 = 1 << 21;   // 1 << 22 past 200 KB of entries (5.7)
pub const BLOCK_ROWS: u64 = 1 << 16;      // coverage-digest unit (5.36)
pub struct IdFilter { /* segment, blocks: Bytes */ }   // blocked Bloom: 10 bits/id, 7 hashes in one 512-bit block by xxh3; build, may_contain
pub enum IndexKind { BTree, Zone }
pub struct IndexSpec { pub column: String, pub kind: IndexKind }
// commit.rs (coordinator only)
pub struct CommitBatch {
    pub table: String, pub kind: VersionKind,
    pub jobs: Vec<String>,   // jobs whose parts the cycle took, in take order (5.49 `fg.jobs`)
    pub appends: Vec<FileRef>, pub op_files: Vec<FileRef>, pub rewrites: Vec<RewriteGroup>,
    pub deletes: Vec<FragmentDeletes>, pub updates: Vec<UpdatePart>, pub new_fields: Vec<Field>,
    pub maintenance: Option<Maintenance>, pub properties: BTreeMap<String, String>, pub records: Records,
    pub tags: Vec<String>,   // jobs whose output tag this manifest carries (the cycle is their last on the table, 5.44)
}
pub struct UpdatePart { pub deletes: Vec<FragmentDeletes>, pub appends: Vec<FileRef> }
pub struct Records { pub calls: Vec<CallRecord>, pub covered: Vec<Covered> }
pub enum Maintenance {
    AddColumns(Vec<Field>),   // Merge with no files: declare of typed columns
    Widen(Widen),             // one column to a wider type (5.14)
    Records,                  // calls_recent: Append of no fragments; the records are batch.records.calls (in fg.calls)
    CreateIndex(IndexDelta), DropIndex(String), DropColumns(Vec<String>),
    Overwrite(SchemaRef),     // p.drop(table): empty latest version
    Restore(u64),             // Overwrite with that version's data files (6.41)
    Move(Arc<Store>),         // `store=` move: copy_to in the table's queue (5.66)
}
pub struct RewriteGroup { pub old: Vec<ReadFragment>, pub new: Vec<FileRef> }
pub struct ReadFragment { pub id: u64, pub deletion_file: Option<u64>, pub files: Vec<String> }
pub struct Widen { pub column: String, pub to: arrow_schema::Field, pub files: Vec<(u64 /* fragment */, WireDataFile)> }
pub struct IndexDelta { pub index: String, pub segment: String, pub files: Vec<String>, pub fragments: Vec<u64> }
pub struct Probe { pub hits: Vec<Option<u32>>, pub values: RecordBatch }
pub struct PackFile { pub name: String, pub path: String, pub hashes: Vec<Key>, pub bytes: u64 }
// Catalog::begin -> CatalogTx is unsynced (5.54); reserve_block is synced (5.53); latest_call reads calls_by_base alone
/// One `table_versions` row, field for column (5.51).
pub struct VersionRow { pub table: String, pub seq: u64, pub version: u64, pub jobs: Vec<String>, pub kind: VersionKind,
                        pub rows: u64, pub time: i64, pub columns: Vec<String>, pub files: VersionFiles, pub manifest_size: u64 }
pub struct VersionFiles { pub added: Vec<String>, pub removed: Vec<String> }   // JSON in the `files` column
/// Kind of each commit (5.33): Job = took a part (edits riding it included); Edit = edits only;
/// Declare = AddColumns; Widen; Records = calls_recent records or moves; Compact = rewrite
/// groups only (5.23); Index = CreateIndex / DropIndex; Drop = Overwrite or a drop's Delete;
/// Gc = gc's Deletes, DropColumns and prune; Restore; Move.
pub enum VersionKind { Job, Edit, Declare, Widen, Records, Compact, Index, Drop, Gc, Restore, Move }
// sql/*, system.rs
pub trait CatalogView: Send + Sync {   // coordinator: Catalog; node: ControlPlane::head/job_status + the lease
    fn head(&self, table: &str, at: Option<&VersionRef>) -> BoxFuture<'_, Result<(InputHead, Body)>>;
    fn job_status(&self, job: &str) -> BoxFuture<'_, Result<Option<String>>>;
}
pub enum ViewShape { RowLocal { arms: Vec<Arm>, union: bool, monotone: bool }, SetBased { reason: String } }
pub trait Fleet: Send + Sync {   // each takes the caller's Access
    fn edges(&self, who: &Access) -> RecordBatch; fn projects(&self, who: &Access) -> RecordBatch;
    fn nodes(&self, who: &Access) -> RecordBatch;
}
pub const GC_INTERVAL: Duration = Duration::from_secs(3600);
pub struct Collected { pub jobs_collected: u64, pub jobs_forgotten: u64, pub versions_removed: u64, pub bytes_removed: u64,
                       pub cache_entries_removed: u64, pub blobs_removed: u64, pub copies_removed: u64,
                       pub workers_removed: u64, pub columns_dropped: u64 }
// auth/*: Registry, Grant {Org, Owner, Node{org, hosts, policy}}, Access {Local, Token}, Policy: kept
```

### Rules

Layout:

**5.1** Paths under a store root:

| Path | Holds | Writer |
|---|---|---|
| `_fieldgraph.json` | store contract 4 | first opener |
| `_coordinator.json` | the coordinator that commits this store | `fg server` |
| `tables/<t>.lance` | user tables, yields tables, actor call logs | coordinator commits; nodes PUT data files |
| `tables/<t>.lance/data/g<generation>-n<n>-<uuid>.lance` | base file of a fragment a lease made; other data files are `<uuid>.lance` | node or coordinator |
| `tables/<t>.lance/_fg/records/<version>.json` | records sidecar (5.49) | coordinator, data step |
| `tables/<t>.lance/_fg/idbloom/<segment uuid>.bin` | the `IdFilter` of a `__fg_id_idx` segment; gc deletes it with the segment | coordinator |
| `tables/<t>.lance/_fg/ids/<uuid>.arrow` | `Part.ids` over 4 MiB; gc deletes it once its part committed or was fenced | node |
| `tables/<t>.lance/_transactions/*.txn` | not written (5.33) | – |
| `cache/<op>.lance` | op cache | as tables |
| `system/<name>.lance` | `fg.calls`, `fg.errors`, `fg.logs` | as tables |
| `system/calls_recent.lance` | `fg.calls` rows of recent jobs (5.50); internal | coordinator |
| `blobs.lance` | blob locations (5.38) | coordinator |
| `blobs/<x>/<uuid>.pack` | pack objects; `<x>` = first hex digit of the UUID | nodes; coordinator (inline blobs) |

No commit logs (`logs/<node>/*.fglog` deleted).

**5.2** Coordinator disk (cluster only): `index/<table>/<segment>/<page>` (pinned `__fg_id_idx`
pages of tables that take edits or ids by value) and `index/<table>/<segment>.bloom`;
`deletions/<table>/<fragment>.arrow` (every deletion file it wrote, pinned);
`manifests/<table>/<version>.manifest` (a copy of every manifest a job ref can name: a job's
last version of each table it wrote, written from the PUT buffer, pinned until gc removes the
version); `blocks/` (its `BlockCache`). The deletion files and manifest copies are `BlockCache`
entries keyed by their store path (`put_range(path, 0, bytes)` + `pin`), so every reader hits
them through `Cached`, and the disk bound 5.57 covers them; `IdPages` keeps only the segment
pages and filters. In test mode none of these copies exist; reads open the store's own files.

**5.3** Node disk cache (`FG_DISK_CACHE`, default 64 GiB): `blobs/<hash>`; `blocks/<hash of
path>.<n>` (16 MiB blocks; per-project directories; `disk_cache=True` tables pinned first);
`graphs/<hash>` (`GraphSpec` and `CodeRef` by `graph_hash`). Two owners of disjoint files:
`BlockCache` owns `blobs/`, `blocks/`, `graphs/` and the spill directories it hands out
(`BlockCache::dir`): LRU by mtime within `FG_DISK_CACHE`, evicted at `reserve` (5.57) and by
`BlockCache::sweep`; the node's `budget.rs` owns envs, images and bundles, freed by
`budget::free_up` only under 10% free disk. `fg node` runs both every 60 s
(`sweep_disk_every`). A spill that would pass `FG_DISK_CACHE` pauses its
writer with that reason in `fg.edges`; a real ENOSPC fails the job with the OS error's text
(`Publish.error`), never a hang.

**5.4** Catalog location: SQLite next to the store in test mode, Postgres beside the
coordinator on a cluster.

Tables:

**5.5** Columns: system columns `_id`, `_pos`, `_job`, `_parent`, `_call`, `_cursor`, `_source`
(types at `S/tables/columns.rs:129-138`), then user columns. Every stored op column `c` adds
`__fg_key_<c>` and `__fg_recipe_<c>` (FixedSizeBinary(16)). `is_internal` hides `__fg_*` from
SQL. Yields tables add `__fg_row`, `__fg_index`, `__fg_idval`. An actor's call log is the table
`<name>` with `method`, `args`, `reply`, `_id`, `_pos`, `_job`, `_call`.

**5.6** Data files of a fragment: one base file (system columns and the columns the rows arrived
with), written by the producer that made the rows, or by the coordinator for an inline part
(under the producer's `Job` name) or an edit; and one op file per (fragment, op) (the op's
columns plus `__fg_key_<c>`, `__fg_recipe_<c>`), with the same field set on every fragment.
Rows not done keep their stored value (`merged_with_old`). For a fragment new in the cycle, op
files go into its `FileRef`; for an existing fragment, the cycle's post-image adds the file and
tombstones the fields it replaces.

**5.7** Fragment size: a job writes fragments of at most clamp(rows of the append / (4 × nodes
leased), 65,536, target) rows, using the planned row count when known and the target for
sources and `follow=True` jobs. Target = `FRAGMENT_ROWS` (2^21), or 2^22 once the head's entries
of fragments of at least the target pass 200 KB (measured on `Head.manifest`). No byte cap.

**5.8** Base files: a producer holds one open base file per table (`NodePublisher::
new_fragment`) and closes it, publishes it as an Append (or inline part) and starts n + 1 at the
first of: the clamp reached; T = max(`commit_interval`, 10 × the last base-file write) after its
first unpublished row; `ReaderWaits`, `Idle`, `Cancelled`; lease end. A base file is written
whole once. Count: ≤ ⌈D / T⌉ + 1 base files per (producer, table) over D seconds.

**5.9** Who writes: one writer per (fragment, op): the node of the op's stage set whose lease
range holds the fragment's partition (`route`, 7.8). The producer sends every row batch with its
fragment's ref; the column stage computes and writes the op file under that ref. In fragment
mode the writer knows the fragment is complete at the producer's `FragmentEnd{fragment, rows}`.
In row mode other nodes send their cells to the writer as `Cells{fragment}` batches (spilled
within the disk budget; when the budget fills the writer writes the file with `merged_with_old`
for missing rows and goes on). Within one generation the part seq check drops resends; a
re-lease fences older generations.

**5.10** When an op file is written: when the fragment is complete, at job end or cancel, when
a reader waits, and otherwise, while it has new cells, at most once per T = max(`commit_interval`,
10 × the last write's duration) (`CellWriters::due`). Each write is a whole file with
`merged_with_old`, in the lease's output types, through `Pipe<StorePut>`; an open multipart
upload is never published. Count ≤ ⌈D_f / T⌉ + 1 PUTs per (fragment, op).

**5.11** Field ids: node files carry no Lance field ids. A node writes the columns of
`LeaseSpec.outputs[table]` it has, in stored order, named in `WireDataFile.columns`. At take
the coordinator builds the file's Lance schema by walking the file's Arrow schema in file order
and giving each field, at every depth, the head's id for the same path (the chain of names);
a path the head lacks takes its id from this cycle's `new_fields`. It then fills `fields` and
`column_indices` with `lance_file::versions::data_file_columns(version, &file_schema)`. A
column new to the table gets its id in the cycle's `Merge`; nodes need no `AddColumns`.

Types:

**5.12** A column's type is the unification of every value stored (`unify`): ints widen to
Int64; int meets float as Float64; struct fields are the union. On the node values that fit
are cast to the stored type; values that need more make the file's column `unify(stored,
batch)` and the part carries `Part.schema`. An int beyond 2^53 meeting Float64, and an int
beyond Int64, are refused naming the column.

**5.13** At take the coordinator unifies the head schema with every taken part's `Part.schema`
in take order. A new column, or a struct (or list of structs) gaining a child, adds new field
ids on new paths: the cycle becomes one `Merge` (0 extra requests); older fragments read the new
id as null.

**5.14** A type change of an existing field (Int32 meeting Int64, int meeting float, a struct
child changing type, an `fg.none` column getting its first typed values) is a
`Maintenance::Widen` of the whole top-level column, alone in its cycle, before the cycle that
needs it: one one-column file per fragment of the table (`cast_file` for a fragment holding the
column: ranged GET, cast, PUT; an all-null file PUT for one that does not), all in parallel; the
old ids tombstoned (-2); `preserves_nullability` = false; then one `Merge`. Then a full
`Maintenance::CreateIndex` of the column if it had an index (readers scan until it lands).

**5.15** A part written under an older `schema_version` whose column is narrower than stored is
cast at take with `cast_file` (+1 GET +1 PUT). Nothing is refused for being written at an older
version. `Committed.schema` goes to every node holding a lease that reads or writes the table.

**5.16** Value kinds: UUID, Decimal and Enum columns are Utf8 and tuples and sets are lists,
told apart by `fg.*` field metadata. `align_to_schema` compares `kind_of(new)` with
`kind_of(stored)` for every column that holds a value and is not `fg.none` and refuses with
"column c holds X values but the table stores Y values". The node checks against
`LeaseSpec.outputs[table]` before writing (a mismatch fails the job with `TypeConflict`, nothing
of that file published); a first kind for a new or `fg.none` column goes in `Part.schema`; the
coordinator checks every taken part's kind in take order against the head plus earlier parts;
edits check in `write_edit`.

**5.17** No unification at take (a string column meeting ints, or a kind conflict): that part
fails alone with `TypeConflict{table, column}` naming both types or kinds; its ack carries the
error and None for that table; the rest of the cycle commits without it; later parts of the
same (generation, table) are dropped and the job fails. A part that is NULL in every row of the
conflicting column is not a conflict.

Ids:

**5.18** Rows that bring `_id` by value (editable appends, source and writer rows with given
ids, 1→N yields with `key="id"`) are checked against every row of the table: an `_id` the table
lacks is appended; the same job at another `_pos`, or yielded by two 1→N parents, is
`DuplicateId` (the part fails before any write, the job fails naming the table and the first 10
ids); the same job at the same `_pos` is a no-op (the row joins the part's own deletion vector,
the stored row keeps its downstream cells); another job is an upsert (old row deleted, new row
appended with the `_pos` it was written with, in one version). The node dedups within a batch
first (the later of a retry wins). Derived `_id`s are not checked. The check is 6.7.

**5.19** 1→N children: a parent at P has its children at P ≤ `_pos` < P⁺ (P⁺ = P with its last
element + 1). A 1→N call whose parent may already have committed children sends
`PosRange{lo: P, hi: P⁺, call: None}` in the part with its first new children (the part becomes
`Update`), or as a `Delete` part with its call end when it ends childless. Adjacent re-run
parents of one part share one range. "May already have": the op is refreshed; the fragment is
in `LeaseSpec.replace_children`; `LeaseSpec.rerun` is set; or a retry inside one generation
after the node published some children. Otherwise nothing is sent. Rows the part deletes are
not `_id` hits. The version that takes P's first new children drops all its old ones.

**5.20** `resolve_deletes` (coordinator, at take): offsets of the rows `which` names in the
head plus the parts of lower seq taken earlier in the same cycle, never the deleting part's own
rows or later ones. For `Pos` it reads `_pos` (and `_call` when `call` is set) only of head
fragments whose `_pos` bounds (6.1) overlap [lo, hi), and of the earlier parts' files (inline in
memory, a node file by one ranged GET), block cache first. A head fragment wholly inside a range
without `call` is deleted whole with no read. A `drop_after` withdrawal is `{lo: first
withdrawn position, hi: end of the call's producer range, call: Some(call)}`. `Keys` goes
through `__fg_key_idx`; `Source`/`Job` read `_source`/`_job`. `Ids` (an editable delete or
update) takes each row's address from the id tail or `probe_ids` over the pinned id pages
(5.2, 6.7): fragment = address >> 32, offset = address & 0xFFFF_FFFF, with no take of the row
and no store read. Row reads belong to other steps: 5.18's no-op and upsert check
(`existing_rows`) and an update's stored `_pos` (`write_edit`).

**5.21** Editable tables: appends are base files from the coordinator; an update and a re-append
of an `_id` are one `Update` version (deletion file for the old rows ∥ a file of the new rows,
same `_id` and `_pos`; a partial update first reads the unchanged columns); a delete is a
deletion file. `write_edit` checks every `_id` of an update or delete exists through
`__fg_id_idx` and names the missing ones; an append goes through 5.18. No transaction file.

Compaction:

**5.22** A fragment is open while a lease reads it, or while a running job writes a column of
its table and has not covered it (`Coverage::uncovered`). Open fragments are never in a group;
every other committed fragment, a running job's included, may be compacted. No part names a
covered fragment by id or offset (op files and `DependsOn::Cells` only name uncovered fragments;
deletes are `PosRange`; upsert deletes are looked up at take).

**5.23** One mechanism: `compact` plans groups from the held head, reads the old fragments and
PUTs the new files through the pipes outside the commit slot, recording `ReadFragment`. Groups
ride the table's next `Update` cycle (`CommitBatch.rewrites`: old ids to
`removed_fragment_ids`, new ones to `new_fragments`); never a `Merge` cycle. A group starts
no cycle of its own while parts or edits keep the table busy; a group no cycle took within
`commit_interval` of being ready starts one alone (`VersionKind::Compact`, 6.10 (e)). A group's rows are written in `_pos` order; on a table read in `_pos` order a
group is a run of fragments adjacent in `_pos` order (no other fragment's range between or
overlapping). Op caches and `blobs.lance` group any closed small fragments. Coverage moves by
`Coverage::carry` when the cycle commits; op files move with their fragment.

**5.24** Check at take: a group whose old fragments' head entries differ from what it read, or
that a part of the same cycle touches (deletes resolved first), is dropped and planned again.

**5.25** Rules:
1. Merge small fragments. Class k ≥ 1 holds fragments of [target / 8^k, target / 8^(k−1)) rows.
   (a) 8 closed fragments of one class k ≥ 2 (in one run) merge into one. (b) Class-1 fragments
   of one run summing to ≥ target are rewritten as fragments of target rows plus one remainder.
   (c) Fragments ≥ target merge again only by (d). (d) When the table's producers' leases
   ended, all its small fragments merge into fragments of target rows plus one remainder; a
   remainder whose neighbours are ≥ target merges into the smaller neighbour. A producer that
   never ends (`follow=True`, actor, endless source) gets (a) and (b) only.
2. Op-file merge: a closed fragment with more than 4 data files gets a group whose new fragment
   keeps its base file and replaces all op files with one.
3. Combined writer: when planning finds a job would push a table's fragment entries past
   200 KB, the cells of all the job's ops on fragment f go to one writer (the `route` node of
   the job's last op stage on that table, via `RowKind::Cells`), one file per fragment.
4. Mostly deleted fragments: a gc run queues a group for every closed fragment with a deleted
   row; between gc runs a closed fragment with ≥ half its rows deleted gets one. Each is
   rewritten alone without its deleted rows; a fully deleted fragment is removed with no file.

**5.26** Index hits into fragments no longer in the head are ignored by every reader (`_id`
check, `OpCache::probe`, scalar scans); tier merges drop them. On a table with ids by value the
rows of a group's new fragments enter the id tail at that commit, and an `__fg_id_idx` delta is
queued right after.

**5.27** Manifest bound: a 1B-row table at rest ≤ 448,880 B (31 × 14,480 B), so a commit after
idle costs ≤ 4 extra CS round trips. Entry bytes: 348 B with base + 3 op files, 427 B with 4.
While 100 producers append: ≤ 22 small fragments each (+6 RTT; 50 and +7 for `follow=True` on
1-row edits); no gate case has that shape.

Indexes:

**5.28** `__fg_id_idx` from 50k rows. Tables that take ids by value get a delta after every cycle
that added such rows or rewrote fragments (the tail stays ≤ 2 cycles); other tables when
≥ 65,536 rows are unindexed. A delta reads the `_id` column of the fragments it covers and PUTs
the segment's `IdFilter` beside it. `__fg_btree_<c>` for each `index=` column; `__fg_zone_<c>`
for every other number, string, boolean or timestamp column, built at `ZONE_ROWS` rows and
folded per `ZONE_ROWS` unindexed rows. A column left out of `index=` has its BTREE dropped and
gets a zone map. All are `Maintenance::CreateIndex` commits through the table's queue, during
the job as deltas; `merge(k)` tiers keep ≤ 8 live segments.

**5.29** On a cluster the coordinator pins the `__fg_id_idx` pages of tables that take edits or
ids by value on its disk, decodes each segment's `page_lookup` in memory, caches every
`page_data` file's metadata, and keeps each segment's `IdFilter` in memory (10 bits per id). It
logs the need per table at start and when pinned bytes pass 80% of free disk or filters pass
25% of its memory budget. `fg server` logs its measured random-read rate at start.

**5.30** The newest `IndexPages` of every project a node may serve are pushed at join and beside
each lease; also to nodes that held a lease of the project within `idle_after` (5 min).

Op caches:

**5.31** Cache columns: `__fg_key` FixedSizeBinary(16), `__fg_table`, `__fg_column`, `_id`,
`_job`, `value`, and `__fg_index` for 1→N children. Index `__fg_key_idx` BTree,
`KEYS_PER_PAGE` = 512. A delta whenever ≥ 65,536 entries are unindexed and no delta of that
cache is in flight, during and after the job, and for a follow job when it goes idle;
`OptimizeOptions::append()` (`num_indices_to_merge: Some(0)`) takes every unindexed fragment.

**5.32** `OpCache::probe`: index page (disk cache) + unindexed tail; segments searched in
parallel; deletion vectors read only where a row was found; a small first batch; a whole segment
read when probes exceed its pages / 8. Pages read through `Pipe<StoreRead>` in one step. A
`refresh=` slice deletes replaced entries by `DeleteRows::Keys`. `p.drop("cache:<op>")` raises
the tombstone counter (5.53) and deletes every fragment. Entries are Append parts published on
`Interval` and `SlowRow`, independent of their fragment's op file.

Commit (Lance side):

**5.33** Every `CommitBatch` is exactly one Lance transaction, so one version:
- `maintenance` set: that transaction alone;
- else `new_fields` non-empty: one `Merge` carrying the whole cycle (the schema with the new
  fields; every head fragment, touched ones as post-images; new fragments with new ids);
  `preserves_nullability` = true; groups wait for the next `Update`;
- else one `Update`: one post-image per touched fragment, `fields_modified` = op fields added
  or replaced, new fragments in `new_fragments`.

`CommitBatch.kind` (the `VersionKind` doc in the types above): a cycle that took any part is
`Job`, one with only edits `Edit`, one with only rewrite groups `Compact`; a maintenance
transaction takes its variant's kind (`AddColumns` Declare, `Widen` Widen, `Records` Records,
`CreateIndex`/`DropIndex` Index, `DropColumns` Gc, `Overwrite` Drop, `Restore` Restore, `Move`
Move); gc's Delete parts make a `Gc` cycle and a drop's Delete a `Drop` cycle.

Before building, `Committer` fills `fields`/`column_indices` (5.11) and gives every new
fragment its id, max(`max_fragment_id`) + 1 onward in take order, set on the fragment. A
`FragmentRef::Job{g, n}` resolves through the head's base-file names or to an Append of the
same cycle (appends are built first). No transaction file is written: `BlockWrap` answers the
PUT of an inline-sized `_transactions/*.txn` (`is_inline_transaction`, `S/disk.rs:573-578`)
and its later delete with Ok and sends nothing. `HeadsHandler` awaits the armed writes before
the manifest PUT and answers `list_manifest_locations_since` from memory. Settings on every
commit: `file_size_bytes` and `physical_rows` set, `with_skip_auto_cleanup(true)`,
`LANCE_USE_VERSION_HINT=0`, `Head.dataset` reused. A commit is the data step (when it has data
PUTs), then the manifest; a commit with no data file is one request.

**5.34** Post-images: merge order appends, deletes, updates, op files; within one `_id` an upsert
and a delete apply in receive order, the later wins. One post-image per touched fragment. Its
deletion file is the union of the existing one (coordinator disk, else one GET) and the new
offsets, with `num_deleted_rows` set. An op file that replaces fields tombstones them in the old
file. One (fragment, op) gets one file per cycle.

**5.35** After `Ok`, the head is taken from the manifest `commit_transaction` returned, never
from the handler's result. A `CommitConflict` (matched by Lance error variant: 6.13a's conflict
row) re-reads the head once through the default listing; every other error follows 6.13a.

Coverage:

**5.36** Coverage keys fragments by Lance fragment id only; external tables are read only by
SQL views and `p.sql` (5.47). A node names a fragment it made in this job as
`Covered.fragment = Job{g, n}`; the coordinator resolves it to the Lance id through the
table's (g, n) map (6.8) when the publish's `covered` rows apply, which is after every part of
that publish committed, so the fragment's Append is in and the fragment is still open (5.22).
A `Job` ref the map lacks at that point is a protocol error that fails the job. `uncovered` reads a maintained set, O(uncovered). A commit's catalog transaction writes only the coverage rows
that commit changed (`Coverage::rows_changed`), O(touched). `digest` is per
65,536-row block over the block's deletion offsets and the fragment's per-field file paths, never
rows, so a one-row delete re-probes 65,536 keys.

Blobs:

**5.37** Pack objects hold concatenated blob bytes, no Lance format, under 16 prefixes. A node
writes a pack itself for blobs over 256 KB and for files (`put_file`), joining blobs of one batch
up to `SMALL_PACK` = 32 MB, through `Pipe<StorePut>`, and names it in a `blobs.lance` Append
part (`Part.pack` = its name, `Part.inline` = location rows (hash, offset, len)). Blobs ≤ 256 KB
ride inline in a `blobs.lance` part with `Part.pack` = None and (hash: FixedSizeBinary(32),
bytes: LargeBinary) rows; the coordinator writes one pack per `blobs.lance` cycle holding every
inline blob it took, and records each node-chosen pack name as an alias of it. A part never
mixes the shapes.

**5.38** `blobs.lance` rows: `hash` FixedSizeBinary(32), `pack` Utf8, `offset` UInt64, `len`
UInt64, `written` Int64; index `hash_idx` (BTree), with deltas like an op cache (5.31). One
Append fragment per cycle; compaction by 5.25.

**5.39** `locate`, all hashes of a batch in one step: the node's location cache (packs it wrote
or read, `loc`s producers send); else the `hash_idx` probe and the hit row's (pack, offset,
len); a hash in an unindexed fragment: one read of that fragment's rows. No `blobs.lance` rows
are pushed to nodes. Blobs of another node are fetched from it first. `BlobFetch` looks up the
next 2 queued batches' blobs in the same step. Bytes: one ranged GET per run of blobs of one
pack ≤ `BLOB_CHUNK`, of exactly that span on the raw store (not through the block cache), kept
only in `blobs/<hash>`.

**5.40** Before writing, `Blobs::known` probes `hash_idx`; a known blob is not written. A part
whose rows name a blob depends on the `blobs.lance` version holding it (`DependsOn::BlobPack`).

**5.41** Blobs named without being written: (1) a part lists in `Part.known` the hashes it names
that are not in its own packs; (2) the coordinator keeps a deleted-hash set per project: the
hashes of every queued, in-flight or committed blob Delete of the last `FG_RETENTION`; (3) at
take a `known` hash of a queued Delete is removed from that Delete; a hash whose Delete
committed fails the part with `BlobGone` before any write, and the node puts the blob again and
republishes the part with a `DependsOn::BlobPack`; (4) nodes keep a `known` answer ≤
`FG_RETENTION` / 2; (5) edits and coordinator commits check the same set; (6) after a
coordinator restart the set is empty, and for `FG_RETENTION` / 2 every `Part.known` hash is
probed against the head's `hash_idx`; a missing hash fails the part with `BlobGone`.

**5.42** gc of blobs: `prune` rewrites pack objects whose live share fell under half; the rows'
new locations ride the next `blobs.lance` cycle as rewrite groups; old objects are deleted after
retention. Dead blobs leave by a Delete part of their rows; their hashes enter the deleted-hash
set when that Delete is queued.

**5.43** Scattered reads spread over the 16 pack prefixes; at ≈ 5,500 GET/s per prefix that is
88k GET/s (≥ 41k needed by LJ025). Step 8.7 measures it per store over a cold bucket and after
10 minutes of load (a run-only number, README "Review rules").

Tags:

**5.44** Job tags are named by the job id, on every table the job wrote and every table it read
at a version. Output tags: the coordinator PUTs `_refs/tags/<job>.json` (a `PutReq::Whole`
with `PutMode::Create`, 3.8a),
Lance's own `TagContents{branch: None, version, manifest_size}` serialized by serde, in parallel
with the manifest of the job's last cycle of the table, no HEAD; it names head + 1. A cycle is
the job's last on table t when, at take, every lease of the job that writes t has sent
`lease_done` or is fenced, and the cycle takes every part of the job for t still queued; one
cycle may be the last of several jobs and PUTs each one's tag. A transient retry of the
manifest (6.13a) keeps head + 1, so the tag stands. When the commit lands at another version
(a conflict rebuilt it, 5.35), the tag is PUT again with `PutMode::Overwrite` for that version
before the reply; when the cycle fails (6.13a), the tag is deleted. When no cycle was the last (the job's remaining parts of t were dropped, or its
`lease_done` publishes held no part of t), `settle` PUTs the tag alone for the job's last
version of t, before the reply (+1 CS step; not on a gate path: there the `lease_done`
publish carries the table's last parts, 7.1). Input tags are PUT after the reply, on every input table, other
projects' included. A `Create` that finds the tag present (`created: false`) means the tag already
holds this job's version (only this job's cycles and `settle` write it) and is left alone. Other tags: `fgref.<hex>.<ver>` and
`literal-<hash24>`; `sync_literal` moves `literal-<hash24>` and deletes every other `literal-*`
tag of the table. Job refs never list tags (6.19).

Disk:

**5.45** `StoreRead` read-ahead fills the block cache for the next fragments' pages before the
stage asks; Lance's reads then hit the cache through `BlockWrap`. `OpCache::probe` pages and
`sql/provider.rs` scans read through `Pipe<StoreRead>` with in-flight ≥ 2 × rate × rtt /
request size.

**5.46** A data node serving SQL on a table prefetches each data file's last 64 KiB into its
block cache in the background, when it starts serving the table and for each new file named by
a `Committed` notice, within `FG_DISK_CACHE`. A cold point lookup is then page + data = 2 NS
rounds.

SQL:

**5.47** Nodes hold no catalog and make no catalog query: their `SqlEngine` uses a
`CatalogView` backed by `ControlPlane::head`/`job_status` and the lease's recipes and view
definitions. A query's text is parsed once into a `sqlparser` statement (with `FgDialect`,
5.61); `classify`, the table and identifier lists, `ref_shape`, version rewrites and view
registration all work on that AST, and DataFusion plans the rewritten statement
(`statement_to_plan`), never re-parsed text. `classify` sets `monotone` false when a query
reads one table twice or has an outer join. An outer join streams only as a plain LEFT JOIN of children on `_parent` = `_id`
whose children are the output of a 1→N op of the parent table in the same job (childless parents
emitted on `RowKind::ParentEnded`); `classify` marks the pair and the planner makes it set-based
otherwise. `normalized_sql` folds unquoted identifiers to lower case. External tables are
registered by `sql/external.rs::register(ctx, name, table, snapshot)` at the snapshot the SQL
names, else the current one, and read through the module's own object store client
(`store_for`); delete files, deletion vectors, partitioned Delta tables and Delta column mapping
fail while metadata is resolved, with today's texts.

**5.48** System tables: `fg.calls` reads `fg.calls` ∪ `calls_recent` ∪ the pending records at
the versions the catalog names, deduped by `(call, op)`. `fg.versions` shows kinds job and edit
only. `Fleet` methods take the caller's `Access`. A job being cancelled shows `running`; there
is no `cancelling` status. `fg.nodes` and `fg.edges` are answered from the coordinator's memory.

Transaction properties:

**5.49** Every transaction the coordinator commits on a table carries:

| Key | Value |
|---|---|
| `fg.ranges` | cumulative: JSON `[job, producer, lo, hi]`: per running job, the committed `_pos` intervals of each producer's leased ranges, merged |
| `fg.codes` | `[job, table, column, code_key, limited]`, only on the first transaction of a (job, table, column) |
| `fg.kind` | the `VersionKind` of the commit, lower case (`job`, `edit`, `declare`, `widen`, `records`, `compact`, `index`, `drop`, `gc`, `restore`, `move`) |
| `fg.jobs` | JSON array of the job ids whose parts this version took (`CommitBatch.jobs`; `[]` for other kinds) |
| `fg.pending_from` | `calls_recent` only: first version whose records are not yet in a fragment |
| `fg.calls`, `fg.covered` | per commit: call records and `Covered` rows this transaction completed |
| `fg.records` | instead of the two above when they pass 16 KB: path of `_fg/records/<version>.json`, PUT in the data step |

`fg.ranges` carries the full state of every running job that writes the table on every
transaction, edits and maintenance included. `fg.built`, `fg.job` and `fg.publishes` are
deleted: committed part seqs matter only to the coordinator process that issued their
generation (6.6), and a restarted coordinator fences every old generation (6.32).

**5.50** Call records are kept in four places, each for a reader the others cannot serve:
the catalog `calls` table (planning lookups by `calls_by_key`/`calls_by_base` on the
coordinator, indexed, no store read); the Lance table `fg.calls` (`system/calls.lance`, SQL on
data nodes, which hold no catalog, joined with user tables); `calls_recent` (below: keeps a
rerun's record commit at 1 CS after idle, where an Append to `fg.calls` after a 1B-row job
meets its ≈ 160 KB manifest, +3 CS: C 900 against 600); and the `fg.calls` property (5.49:
in the same commit as the outputs that completed the call, so recovery (6.33) never sees a
record without its outputs, and the only copy of a pending record). One code path writes the
`CallRecord`s (node-written `fg.calls` rows are the Append parts of feed (1) below):
`Publisher` takes the `CallRecord`s once (`CommitBatch.records.calls`), puts them in the
property, the catalog transaction and, for pending records, its memory.
calls_recent: every job's `fg.calls` rows are appended to `system/calls_recent.lance`. Two
feeds reach it: (1) node-written rows, as Append parts: every call a node runs or sums (a
computed per-row unit, each parent of a 1→N unit, a hit sum, actor, stream, source and loop
calls) is one `fg_store::system::CallEvent` that fg-node `report_call` turns into a row with
`calls_rows` and hands to `NodePublisher::record("fg.calls", ..)`; the job's rows join one
`calls_recent` Append part of the next publish (inline ≤ 256 KB, else a node-written file PUT
beside the path, latency-throughput LT046) and commit in that table's cycle, in parallel with
the output tables' cycles (no added message or step); (2) hit-only jobs' records,
below, as pending records. A computed per-row unit's row carries the time split
`wait_s`/`blob_s`/`worker_s`/`transfer_s`/`bytes_in`/`bytes_out` (`CallTimes`, measured by
`RowOp::run` as `E/stages/table/compute.rs:180-217` does today); every other row has them
NULL (`__init__.pyi:373-378`).
A hit-only job's records go into the next `calls_recent` cycle: with no rows waiting it is one
`Maintenance::Records` commit whose `fg.calls` holds the records of every hit-only job waiting
at take (an Append of zero fragments, which Lance 13 accepts: `validate.rs:44-46` passes an
empty list and no empty-Append refusal exists, review-13 N3; no guard is added); with ordinary parts waiting they ride that cycle's Append. Such records are pending:
the coordinator keeps them in memory and hands them out as `Committed.rows`/`InputHead.rows` of
`calls_recent` (≤ 256 KB). At 32 pending property-only versions or 128 KB of pending rows,
maintenance appends them as one fragment. At 32 fragments maintenance moves them: one Append to
`fg.calls`, then one Delete of exactly those fragments. `calls_recent` keeps ≤ 33 fragments and a
manifest ≤ 12 KB. Restart: from the head's `fg.pending_from`, GET the ≤ 32 manifests up to the
head and rebuild the pending records.

Catalog:

**5.51** Tables, keyed by `project` first, valid in SQLite and Postgres, one `CREATE TABLE IF
NOT EXISTS` list. Columns are today's (`S/catalog/schema.rs:3-34`) except:
- `counters` (project, name, value): the durable counters of 5.53.
- `tables` (project, name, kind, created): `next_pos` goes.
- `table_versions` (project, tbl, seq, lance_version, **jobs**, rows, time, columns, **files**,
  **kind**, **manifest_size**), key (project, seq), one column per `VersionRow` field: a row on
  every coordinator commit, of every kind, in that commit's catalog transaction; `jobs` is the
  JSON array of `fg.jobs`; `files` is JSON `{"added": [..], "removed": [..]}`; `kind` is
  `fg.kind`. No `key` column (6.41). A `Move` commit's row names the version it created at the
  table's new root (5.66).
- `jobs`: no new status value; a cancel wins over a later `succeeded`. `inputs` holds JSON
  values (table → version, or `{"value": <call>, "blob": <hash>}`, 6.43); new `outputs`
  (table → the job's last version there), written in the job's end transaction (6.23) and
  rebuilt by 6.33 from `fg.jobs`.
- `leases` (project, job, generation, node, sets, status, started, finished), key (project,
  generation): one row per lease, written off the path by `CatalogTx::record_leases`; `sets`
  is the JSON of its `SetRange`s (`fg.nodes.leases`); status `running` at lease, `done` at its
  `lease_done`, `moved` when fenced by a re-lease or hand-off, `cancelled` when fenced in a
  cancel.
- Kept as today: `projects`, `recipes`, `ops`, `calls` (indexes `calls_by_key`,
  `calls_by_base`), `workers`, `secrets`, `shares`, `views`, `collected`, `limited`, `codes`,
  `identities`, `stores`, `locations`, `job_graphs`, `job_code`, `drops`, `disk_cached`,
  `kept`, `sources`, `coverage`, `declared`.
- Not created: `kept_calls`, `logs`, `current_cells`. The test helper's `CATALOG_TABLES`
  (`tests/test_partitions.py:26-28`) drops `logs`.

**5.52** Every catalog read waits for the transactions in flight at its start; a transaction is
registered as in flight when it begins, before the reply it follows is sent.

**5.53** Counters, never reissued:

| Row (project, name) | Block | Handed to |
|---|---|---|
| (project, `pos`) | 2^40 positions | `LeaseSpec.positions` and edits; unique per table |
| (`''`, `generation`) | 2^20 | every lease generation, server-wide |
| (project, `tombstone:<op>`) | 1 | raised only by `p.drop("cache:<op>")` |
| (project, `refresh:<op>`) | 1 | raised by `refresh={op: slice}` (5.63); passed to planning in `Inputs.tombstones` under that name |

`reserve_block` runs one synced transaction (`UPDATE counters SET value = value + size ...
RETURNING value`, `INSERT … ON CONFLICT` the first time; SQLite `PRAGMA synchronous=FULL`,
Postgres `SET LOCAL synchronous_commit = on`). Values are handed out only below the durable
value. The first block is reserved when the project opens (generation: at server start), before
ready; the next when ¾ is used, in the background. After a crash the next process starts at
the durable value; gaps are allowed. The tombstone is raised in a synced transaction before the
cache's Delete is queued.

**5.54** Every other catalog transaction is unsynced (SQLite WAL `synchronous=NORMAL`, Postgres
`synchronous_commit = off`); Lance is the source of truth and restart rebuilds lost rows (6.33).

gc:

**5.55** `collect` (`fg gc [target]`, `p.gc(target)`, hourly `GC_INTERVAL`): deletes collected
jobs' tags first, then returns commits to queue. It spares files named by queued or in-flight
parts and uncommitted node PUTs (`Publisher::live_files`), every file the head manifest names,
tagged versions and pinned jobs. It uses `table_versions.files`, not manifests. It lists each
table's `data/` and `blobs/` once per run and deletes files older than the window that no
version, head or live part names. The window is one `Duration`, `collect(.., keep, ..)`, used
for collected jobs, removable versions, cache entries and unnamed files alike. Where it comes
from (as today, `docs/features/cache.md` first paragraph): `fg gc` and `p.gc` send the
`FG_RETENTION` of the client's environment as the `gc` request's `retention` (3.33); without
`FG_CLUSTER`, and in test mode, the same value is read in the client process. It is parsed once
by `fg_store::gc::retention(value)`: None → the default 7 days (`DEFAULT_RETENTION`,
`S/cache/gc.rs:104-113`); a bad value → `Definition` "retention <v>: expected e.g. 0, 30s, 15m,
2h, 7d" (`S/cache/gc.rs:82-100`). The hourly `retain()` uses the `FG_RETENTION` of the
coordinator's (test mode: the client process's) own environment, parsed once when `retain()`
starts (as `C/host.rs:336`); a bad value fails the open.

**5.56** `drop_plan`: a table or view → `Overwrite` with an empty version; `cache:<op>` → the
tombstone, then a `Delete` of every fragment; a job id → its tags and history, and its
`fg.calls`/`fg.errors`/`fg.logs` rows by `DeleteRows::Job`, one cycle each (user tables get no
commit). Refusals (`__init__.pyi:216-227`): a table or view while a current table or view reads
it other than as a writer, or a running job reads or writes it; a job id while it is queued or
running, or while a current definition or a table's latest version comes from it.

Additions (open-fixes §3–§4):

**5.57** `BlockCache::reserve(bytes)` evicts unpinned LRU blocks until used + bytes ≤
`FG_DISK_CACHE` (pins count); when pins fill it, the writer waits with "disk cache full of
pinned data".

**5.58** An upsert by another job or with other values carries no cells: the new row is in a
new, uncovered fragment. `OpCache::entries` takes only rows with no `RowError`; a failed cell is
NULL, has an `fg.errors` row, and no entry and no `covered` row.

**5.59** At take a `blobs.lance` cycle drops rows repeating an earlier hash of the cycle;
`locate` uses the first row; gc deletes every row of a hash. `put_file(path) -> (Key, PackFile,
RecordBatch)`: one read hashes and streams a `MultipartPut` (3.8a; a file ≤ 16 MiB, or any file
on a store with `Store.multipart` None, is one `Whole` sent after the read); a `known` hash at the
end → `abort_multipart` (no `Whole` sent), and it returns the key with an empty `PackFile` (no hashes, 0 bytes)
and a 0-row batch, so the caller adds no part. Client uploads (LJ023): the client's codec
gathers every file value of a batch, takes each file's hash from its `path_hash` record (9.4;
BLAKE3 of the bytes, `py/cache/keys.py:754`, so Rust does not hash it again; a directory
value is hashed by Rust over what it sends, since `path_hash` of a directory hashes its files'
hashes, `:750-752`), asks `has_blobs` once per 65,536 hashes, and sends only the missing
files on one `Upload` stream, small files joined into one chunk; the first `UploadChunk`
carries the file list (`files: Vec<UploadFile{hash: Option<Key>, len}>`, in byte order). The data node joins files
≤ 256 KB into packs ≤ `SMALL_PACK` (`put_pack`) and writes each larger file with `put_file`,
hashing as it writes (a file whose hash differs from the client's fails the upload with "file
changed while it was sent"). At the stream's end it sends every row of the upload with one
`blob_rows` (3.33; a body over 256 KiB goes on bulk); the coordinator queues them as a
`blobs.lance` part (`submit_parts`, trigger 6.10 (d)) and replies after the commit; the node
then answers the upload. Path after the last byte: last pack PUT 1 NS, `blob_rows` ½ NC, data
1 + manifest 1 CS, reply ½ NC, upload reply ½.

**5.60** gc (5.55) also spares
versions named by cursors of running calls, `jobs.inputs` of running jobs and live leases'
`InputHead.version` (`collect(.., live_versions)`), and covers `cache/`.

**5.61** SQL: `keyed_relations` keys `d._parent [NOT] IN (SELECT _id FROM r)`, so an edit of `r`
with ids X re-runs the arm over `<key column> IN X` only. `with_information_schema(true)`;
JSON functions in `sql/json.rs` (new, 190 lines; `datafusion-functions-json` is not added): one
`JsonGet` `ScalarUDFImpl` over Utf8 JSON with serde_json, registered as `json_get`,
`json_get_str`, `json_get_int`, `json_get_float`, `json_get_bool`, `json_get_json`,
`json_as_text`, `json_contains`, `json_length` (key: string or integer index); an `ExprPlanner`
(`plan_binary_op`, DataFusion 54 `datafusion-expr src/planner.rs:156-165`) maps `->` to
`json_get_json` and `->>` to `json_as_text`; `SqlEngine` parses with `FgDialect`, a
`GenericDialect` wrapper whose `get_next_precedence` raises only the `->` and `->>` tokens
above comparisons and defers every other token to `GenericDialect` (Generic ranks them below
`=`, sqlparser 0.62 `dialect/mod.rs:974-977`), so `@>`, `?`, `#>` keep today's parse, and plans with
`SessionState::statement_to_plan`; joins spill in a `FairSpillPool` of the SQL `Budget`,
else "query needs more than <budget> of memory for a join; FG_SQL_MEMORY raises it";
`SqlEngine.queries: AtomicU64` (read by `_native.Runtime._sql_queries()`).

**5.62** `fg.tables` and `fg.ops WHERE current` come from coordinator memory; a writers table
lists every writer with its rank. Test mode, non-owner: `progress()` reads
`job_graphs.progress`; `fg.calls` adds the `fg.pending_from` records (≤ 32 GETs).

**5.63** `refresh={op: slice}` raises the counter (project, `refresh:<op>`) synced before the
cache `Delete`; it enters the coverage `digest`, not the key.

**5.64** `changed_ids` reads only differing fragments, ≤ `DIFF_ROWS` = 262,144 pairs per version
in ≤ 4 passes (≤ 21 MB), else `Changes::TooMany` (recompute).

**5.65** `Tables::at` returns `VersionGone` only for a version absent from the version list;
any other load failure is `Error::Storage` with Lance's text.

**5.66** `copy_to` (`store=` move) is a `Maintenance` batch, refused while a job writes the table
("table <t> is being written by job <j>; cancel it or wait"); blobs move by
`Blobs::copy_into(to, hashes)`; the new root goes out in `Committed`. A node's labels come from
its token's hosts; join labels are ignored.

### Requests

Per cycle and table: data step (1 when it has inline data) + manifest (1); no txn file, no
LIST, HEAD or version-hint PUT. Widening, 1B rows: 954 + 1 = 955 requests with the column on
every fragment; 578 on 100 of 477; 3 CS steps plus bytes. Compaction rule 1 at LJ020's shape:
≈ 471k GETs and PUTs over 9,150 s (≈ 51/s), off every path. `DeleteRows::Pos`: 0 on a first
run or with no overlap, else +1 CS step per cycle. Blob lookup: 0–2 reads per batch of uncached
locations. File-tail prefetch: 1 GET of 64 KiB per data file of a served table, off the path.

### Tests

`test_compaction_skips_fragments_a_running_op_has_not_covered`,
`test_a_running_jobs_covered_fragments_are_compacted_and_a_later_withdrawal_still_lands`,
`test_a_delete_committed_during_a_compaction_read_is_kept`,
`test_an_append_repeating_an_id_of_a_compacted_fragment_fails_with_duplicate_id`,
`test_gc_rewrites_a_mostly_deleted_cache_fragment_and_its_bytes_leave_the_store`,
`test_values_of_another_kind_than_the_column_holds_fail_the_commit` (kept,
`tests/test_tables.py:650`), `test_two_nodes_giving_a_none_column_different_kinds_fail_the_job_naming_both`,
`test_a_string_meeting_an_int_column_on_another_node_fails_the_job_and_commits_the_rest_of_the_cycle`,
`test_an_int_column_meeting_a_float_on_two_nodes_mid_job_widens_once`,
`test_a_struct_field_added_in_a_later_commit_reads_null_before`,
`test_widening_a_column_computed_on_only_some_fragments_commits_and_reads`,
`test_a_widened_column_gets_its_index_rebuilt`,
`test_sim_a_1_to_n_call_killed_mid_call_leaves_exactly_its_new_children`,
`test_a_refreshed_1_to_n_op_yielding_fewer_children_keeps_only_the_new_ones`,
`test_a_re_lease_after_a_partial_commit_of_children_leaves_no_duplicate`,
`test_a_cycle_that_adds_a_column_and_deletes_rows_is_one_version`,
`test_an_op_file_replaced_in_one_update_reads_the_new_values`,
`test_upsert_then_delete_of_one_id_in_one_cycle_leaves_it_deleted`,
`test_a_value_equal_to_a_collected_blob_is_written_again`, `test_gc_keeps_a_blob_a_queued_part_names`,
`test_after_a_coordinator_restart_a_part_naming_a_collected_blob_gets_blob_gone`,
`test_blob_reads_are_coalesced_and_read_ahead`, `test_a_blob_written_on_another_node_is_located_without_a_scan`,
`test_gc_removes_files_no_version_names`, `test_positions_after_a_coordinator_crash_are_never_reused`;
external tables (kept): `tests/test_sql.py::test_parquet_snapshots`, `::test_delta_versions`,
`::test_iceberg_snapshots`, `::test_external_tables_in_an_object_store`,
`::test_lookup_against_an_external_snapshot_streams`,
`::test_unversioned_external_reads_need_store_false`.

---

## 6. Coordinator (`next/crates/coordinator`, `fg-coordinator`)

### What it does

Plans jobs, hands out partition leases, receives publishes, commits every Lance version of
every table (one cycle in flight per table), ends jobs, recovers from lost leases, nodes and its
own restart. `ProjectHost` is one project; test mode runs it in the client process as the same
commit path. `Server` is `fg server`.

### Files and line budget: 4,579 (estimate from the signatures)

`lib.rs` 20 · `host.rs` 506 (`ProjectHost`, edits, `drop`, `stored_recipes`, `call`: the one
dispatch of project methods, diagram glue, blob/bundle/literal routes) · `plan.rs` 694
(submit, stale-code check, heads, running calls, combined-writer choice, rows in the lease) ·
`streaming.rs` 220 (`CallPlan`s, DDP ranks, loops) · `jobs.rs` 318 (finish, status, wait,
cancel, pin, hit-only records, `fail_orphans`) · `publish.rs` 900 (queues, triggers, waits, id
check, widening, fence and drain, failed cycles 6.13a) · `server.rs` 613 (`jobs.json`, server-only dispatch, relay,
tickets, restart sequence) · `leases.rs` 424 (leases, route tables, rebalance, hand-off,
liveness, rejoin, re-lease; no adoption at restart) · `nodes.rs` 397 (keeps every function of
the three files it replaces) · `placement.rs` 254 (`stage_sets` moved to fg-graph) · `actors.rs`
63 · `version.rs` 72 · `secrets.rs` 98 (sealing moved to fg-core). +8% over the first budget
of 4,220.

### Types (signatures: `plan/signatures-runtime.md`)

```rust
pub struct ProjectHost { /* name, store, tables, catalog, committer, coverage, sql, jobs, publisher, id pages */ }
// open (catalog, coverage, counter blocks before ready, Publisher::recover over every table, IdPages + refill);
// plan, finish, own (test mode lock <catalog dir>/_running/<job>), fail_orphans, status, wait, cancel, pin, progress,
// publish, declare (typed columns → Maintenance::AddColumns), define_view, open_store, edit -> version, drop,
// delete_recipe (at once), gc(target, retention: Duration) (runs at once, 5.55), sql(query, params, client's unplanned recipes),
// stored_recipes, draw, graph, table_kind, job_graph, job_code, set_secret, remove_secret (+ SecretRevoked push)
impl ControlPlane for ProjectHost {}   // test mode: in process
pub enum JobOutcome { Succeeded, Partial(String), Failed(String), Cancelled }
pub struct Planned { pub plan: JobPlan, pub work: Option<Uncovered> /* None: hit-only (6.22) */,
                     pub hits: BTreeMap<String /* op */, u64 /* rows_cached */> }
pub struct Uncovered { pub fragments: BTreeMap<String, Vec<u64>>, pub stages: Vec<String> }
pub struct StoredRecipe { pub column: String, pub recipe: Key, pub node: String, pub call_site: Option<Key>, pub job: String, pub rows: u64 }
pub struct Publisher { /* per table: queue, in_flight cycle, id tail, schema history; per job: JobPub (prefixes, waits, generations and their fence state, 6.27) */ }
// new(committer, notify: broadcast::Sender<Notice>, deps: PublishDeps), submit(p, inline, body)
// (in key order from PipeRecv; the fence is its own JobPub state, 6.5: lease() registers a generation, fence() marks it), submit_batch(CommitBatch) (coordinator-made commits), submit_edit, submit_parts,
// submit_records, submit_rewrites(table, groups) -> Option<version>, fence(job, generations, why) (6.27), settled(job),
// settle(job), recover(tables, since) -> Recovered, live_files
pub struct Recovered {
    pub prefixes: Vec<(String /* job */, String /* table */, String /* producer */, u64)>,
    pub outputs: Vec<(String /* job */, String /* table */, u64 /* last version naming it in fg.jobs */)>,
    pub calls: Vec<CallRecord>, pub covered: Vec<Covered>, pub failed: BTreeMap<String, u64>,
    pub id_tails: BTreeMap<String, u64>,   // tables whose id tail was rebuilt, rows read
}
/// catalog None = SQLite in each project's store (`C/server.rs:41-42`)
pub struct ServerOptions { pub store_root: String, pub catalog: Option<String>, pub listen: Address, pub state_dir: PathBuf, pub cache_dir: PathBuf }
pub struct Server { /* fields: plan/signatures-runtime.md server.rs */ }   // async new(opts) -> Arc<Server>, start() -> SocketAddr
// check_generation(job, generation) reads the publisher's JobPub: 6.5; plan_placement (kept, + previous holders);
// partition_leases(fragments, nodes, previous, p) -> per stage set (SplitMode, node → (lo, hi)) (6.30)
// job_progress_json(record) -> the one progress JSON (ui, `fg graph`, `Job.progress`; reply also carries started, finished)
pub struct RunningCalls { /* call key → watch of the call's end */ }
```

### Rules

State:

**6.1** In memory per project: `Head` per table; the id tail (rows with ids by value not
covered by `__fg_id_idx`: uncommitted parts and committed rows of unindexed fragments, ≤ 2
cycles); `IdFilter` per segment; counter blocks (next and durable end); running calls; per
(generation, table) the commit queue in seq order; at most one cycle in flight per table;
the committed prefix per (job, table, producer) (the highest p such that every leased position
≤ p is committed; `DependsOn::Rows{pos}` is met when it is ≥ pos); the committed part seq per
(generation, table); pending acks; `Job` refs (g, n) → Lance id from base-file names, and
committed n ranges; first and last `_pos` per head fragment (from `FileRef.pos` and rewrite
groups; after restart or for an outside writer's fragment read once in the background);
waiting rewrite groups; the deleted-hash set; coverage; per job the lease records (6.26).
Memory grows with parts in flight (their inline rows and ids until they commit) and with the
id tail, never with a table's size; no state spans tables.

**6.2** Owner record: `fg server` claims the store (`_coordinator.json`); a direct writer (`fg
gc` without `FG_CLUSTER`, test mode) refuses while it is claimed.

**6.3** `jobs.json` (state dir, beside `projects.json`, `tls/`, `version`, `auth.json`, all kept)
is an append-only log of three line kinds: `Entry{project, job, submit_order, request, body,
inputs}` written without fsync at submit before the first lease (`request` = the whole
`RunRequest`; `body` = the submit's body rows base64, the one base64 use left, a helper in
`server.rs`; `inputs` = table → JSON value as `jobs.inputs`; `request_hash` goes);
`Cancelled{job}` fsynced before `cancel` replies; `Ended{job}` unsynced once the job's status is
final. It holds no generation: leases live in memory only, and a restarted coordinator fences
every old one (6.32). Compacted at start after the catalog rebuild (6.33), keeping only jobs
with an `Entry` and neither `Cancelled` nor `Ended`.

**6.4** `RunningCalls`: a later job with the same call key waits for the call's end, then plans
again.

Publish receipt (`Publisher::submit`, in key order):

**6.5** Fence: `check_generation(job, generation)` accepts only a running lease record of a
running job (6.26), held in the publisher's `JobPub` in memory only; it refuses a job with no
record (unknown, or ended and forgotten) and a fenced generation. A generation of an earlier
coordinator process is never in memory, so it is refused the same way (6.32); no separate
comparison is made. A refused
publish gets `Error{kind: Fenced}` and the node ends that lease (`LeaseEnd::Moved`, 3.8). A
resend of an ended job's already committed publish is refused the same way; the node loses
nothing, since the job ended only after every part of every lease committed or was dropped.
Order at receipt: 6.6's seq dedup runs first, then this fence. A resend whose parts are all
queued, taken or committed is answered from its pending ack (or at once with the committed
versions) while the job's `JobPub` exists, even when its generation is now `Done` or `Fenced`:
the answer is the original ack. Only a publish carrying a new part meets the fence.

**6.6** Order and duplicates: a part with seq ≤ the committed seq of its (generation, table)
is dropped (already in Lance); a queued or taken one attaches to the pending ack; all
dropped → `Published` at once. Else it joins its (generation, table) queue; a part is ready
only when every earlier seq is taken (same cycle or earlier) and its waits are met, so
committed seqs are a prefix.

**6.7** Id check, for every part with `Part.ids` and every editable append: each `_id` is
looked up in the id tail, then per segment its `IdFilter`, then (may contain) `IdPages` (page
not on disk: one CS read, kept); compared as strings; all ids in one probe, segments in
parallel. A hit counts only when its fragment is in the head; `existing_rows` reads the hit rows
(block cache, else one ranged CS read per fragment, in parallel). Rule 5.18 decides. An upsert
makes the part `Update`; the old row's place is looked up again in the id tail at take. The
part's ids enter the tail and leave when a delta covers them. A table's next id cycle starts no
earlier than the last probe's duration after it.

**6.8** `Job` refs: at each commit the coordinator maps (g, n) → Lance id from the base-file
names `g<g>-n<n>-<uuid>.lance` of the head's new fragments (`JobRefs`, memory only, per table;
cleared for a generation when its job ends). A ref whose n is in the committed ranges of (g,
table) but whose base file left the head was rewritten (only after every op covered it): met.
Otherwise it waits for the Append of (g, n), same cycle allowed. Only a fence of g can void it
(6.27).

**6.9** Inline parts: each becomes one data file written by the coordinator (`write_fragment`
or `write_cells`, base files named from `FileRef.fragment`), PUT at receipt in parallel; an
inline cursor-bearing part is PUT only once its `DependsOn::Rows` is met, with that version in
`_cursor`. Inline blobs join the next `blobs.lance` pack (5.37). Inline bytes and manifests use
≤ 20% of the coordinator link; past it `PublishAck.budget_full`. A publish's `ranges` attach to
its parts; its `calls` and `covered` apply only when all its parts commit. The ack goes when
every part committed; the node keeps the publish until then and resends after a reconnect.

Cycle:

**6.10** One cycle in flight per table. With none in flight and a ready part, a cycle starts at
once if (a) something waits on the table (an edit, a `DependsOn` or `Job` ref, `ReaderWaits`,
`flush()`); (b) a ready part came with `now`; (c) a ready part came in a `lease_done` publish and
no other running lease of the job writes the table; (d) a ready `blobs.lance` part; else
`commit_interval` after the first part entered the empty queue; (e) a rewrite group ready for
`commit_interval` that no cycle took starts a cycle of groups alone (5.23). Client `wait`
never starts one. A table whose last id probe took t waits at least t.

**6.11** Take: every ready part and every waiting rewrite group (not into a `Merge`). Parts of
a fenced generation still queued are taken like any other (6.27 lets them commit); `jobs` and
`kind` of the `CommitBatch` follow 5.49; the cycle notes for which jobs it is the last cycle
of the table (5.44).

**6.12** Build: fill field ids and fragment ids (5.11, 5.33), record (g, n) → id, resolve
`Job` refs; resolve deletes (5.20, upsert deletes from the id tail); check groups (5.24); unify
schemas (5.13–5.15, a widen goes first alone); post-images (5.34); one transaction (5.33);
properties (5.49).

**6.13** Commit: `Committer::commit` = data step (inline PUTs started at receipt, records
sidecar; 0 steps without data) then manifest ∥ the output tag of each job whose last cycle of
the table it is (5.44). Conflict: 5.35, then the cycle is built again. Edits, drop, gc, index, compaction all go
through this queue, so a conflict means an outside writer. Every other error: 6.13a.

**6.13a** Commit errors other than a conflict. Lance turns an object_store error into
`lance::Error::IO` (NotFound into `NotFound`, `lance-core-13.0.0 src/error.rs:884-892`); after a
failed manifest PUT it reads the target version back: its own transaction there → `Ok`; absent
or foreign → the PUT's error; unreadable → `CommitStatusUnknownError` in `Error::Wrapped`
(`lance-13.0.0 src/io/commit.rs:1867-1912`, `:259-318`). `Committer::commit` sorts every error
of `commit_once` into one kind:

| Kind | Matched by | Rule |
|---|---|---|
| conflict | `Error::CommitConflict`, `RetryableCommitConflict`, `IncompatibleTransaction`, `TooMuchWriteContention` (all mean another writer, `lance-core-13.0.0 src/error.rs:211-243`) | 5.35: head re-read once, cycle built again; a second one is fatal |
| transient | `Error::IO` or `Error::Wrapped` whose source chain holds an `object_store::Error` that the store mapping calls transient (429, 5xx, connection error, timeout: `Transient`, store "Conventions"); `Error::Timeout`; `CommitStatusUnknownError` | `commit_once` again with the same `Transaction` value (same uuid) under `Retry::run(Retry::STORE, ..)` (100 ms doubling to 30 s, deadline 600 s from the first failure). A manifest that had landed makes the retried put-if-absent see `AlreadyExists`; Lance maps it to a conflict, reads the version back, finds its own transaction and returns `Ok` (`src/io/commit.rs:1791-1823`): no second version |
| fatal | every other error: any other Lance kind (`InvalidInput`, `SchemaMismatch`, `CorruptFile`, `NotFound`, `Internal`, ...), a non-transient store error (400, 403, 404), a data-step write that failed past its own `STORE` deadline, a transient retry past its deadline | the cycle fails |

While a transient retry runs: `in_flight` stays set, the taken parts stay taken (seq order
kept), new parts queue as usual and no other cycle of the table starts; the data step is not
redone (its files are PUT); the output tags stand (they name head + 1, still the target).

A failed cycle: `Committer::commit` deletes the cycle's output tags (`Retry::run(STORE)`;
past the deadline logged) and drops the table's in-memory head (`Tables::forget_head`), so the
next cycle opens the head through the default listing (1 LIST + 1 GET, 5.35); a version that
landed while its outcome was unknown is then taken as an outside writer's (6.1 bounds read in
the background) and holds rows of jobs that failed, which is what a job that fails after a
commit leaves too. Then `run_cycle` (`fail_cycle`): every taken part is acked with `None` and
`errors[i] = Storage("commit of <table> failed: <error>")`, and its job fails as in 5.17
(later parts of the same (generation, table) dropped); the cycle's edits and coordinator
batches get the error; its rewrite groups get `None` (compaction offers them again); parts of
other jobs stay queued; `in_flight` is cleared and `maybe_start` runs. The data files the
cycle PUT are named by no version: gc removes them (5.55).

**6.14** After commit, in order: head from the returned manifest; advance committed prefixes
from `ranges`, gaps included; record (job, table) → version for every job in `jobs`; apply
`calls` and `covered` (5.36) of publishes now whole (6.9); push `Committed` (3.36) per node
stream in commit order; mark waiting parts ready; on an ids-by-value table put riding groups'
new rows in the id tail and queue an `__fg_id_idx` delta; send due `Published`; begin the
catalog transaction (`table_versions` row, `calls` (Succeeded only now), `covered`; test mode
also `job_graphs.progress`), registered in flight before the acks, committed after them. Then
the next cycle by 6.10; tables run in parallel.

**6.15** Dependency rule: a part is taken only when every `depends_on` is met, so its manifest
lands after its dependencies'. `BlobPack` met when the `blobs.lance` version with the pack
committed; `Rows{table, producer, pos}` when the committed prefix ≥ pos; `Call` when its record
committed; `Cells` when those fragments' column files committed. A dependent table costs 1 CS
step after its dependency (2 for a cursor-bearing inline part). Dependent parts: `_cursor`
bearers, `resume=` values, call-end records, set-based view outputs, blob references; dependent
steps per job = longest cursor chain + 2. Committed-only readers hold pushed rows until the
covering `Committed`.

**6.16** Mutual waits: on each arrival and each ready-marking the coordinator follows the unmet
waits of each newly blocked part (its `depends_on` and ≤ 1 FIFO predecessor). A set S whose
every unmet wait names a member of S is taken in one round: each member joins its table's next
cycle, and inline `_cursor`s get the version its dependency's cycle in that round produces. Any
other wait names an earlier-produced part, so nothing else deadlocks. A wait > 3 ×
`commit_interval` with no progress is written to `fg.errors` as a planning bug.

**6.17** Edits (`ProjectHost::edit`, test mode and cluster): rows inline (> 16 MiB as an
`Upload` stream), `_pos` from the counter, ids checked (5.21, 6.7), `write_edit`, then the
manifest; returns the version. An edit arriving while its table's cycle is in flight waits for
the next cycle; all waiting edits ride it in receive order as one version (within one `_id` the
later wins), so notices leave in receive order.

**6.18** Across tables: no atomic commit; each version is final at commit; order between
tables comes only from `DependsOn`. Readers that want one job's tables together name the job.

**6.19** Job refs (`FOR VERSION AS OF '<job>'`, `head{at: Job}`, `t.of(T)`) per table: a table
the job wrote → its last version there (= its output tag); read only → `jobs.inputs`; running
→ "job is running"; else `VersionGone{job}` or "not a call". Memory for running and recent jobs,
else the catalog `jobs.outputs` / `jobs.inputs` of that job (5.51); `head{at: Job}` opens from
the pinned manifest copy (5.2). Data nodes keep the map from notices (`Committed.jobs`).

Job end:

**6.20** Every lease sends its last publish with `lease_done` (cancelled ones too); a fenced
lease sends none.

**6.21** `settle(job)` waits until every part of the job committed or was dropped; `fg.calls`,
`fg.errors`, `fg.logs` rows are parts, so they are in Lance before the reply. Status from
`rows_outcome` (`C/host.rs:1647`): `succeeded`, `partial`, `failed`, or `cancelled`. One output
tag per output table (5.44). A job ends only when every lease is `Done` or `Fenced`, no lease
has a `Shrink` without its answer (6.31), and `settle` returned. The job's lease records are
then forgotten (6.5).

**6.22** Hit-only job (`work` None): one record per listed op (`rows_cached` = hits) into the
next `calls_recent` cycle (5.50), with its tags: submit ½, 1 CS (+ ≤ 1 CS behind an in-flight
cycle), `JobDone` ½.

**6.23** Reply: `wait` returns; `JobDone` on the job's nodes' control streams. Then one unsynced
catalog transaction (status, error, finish time, progress JSON, recipes, identities), begun
before the reply, plus `jobs.outputs` (5.51) and the `Ended{job}` line (6.3). Test mode:
`Runtime` drop and the `_native` atexit hook wait for transactions in flight
(`ProjectHost::close`). `fail_orphans` (owner lock free, status not final): when every output table holds
the job's tag, record the status from its committed records; else fail it with an `fg.errors`
row whose `op` is empty.

**6.24** After the reply, off the path, through the tables' queues: input tags, last op-cache
and `hash_idx` deltas, `index=` and `__fg_id_idx` builds, compaction groups, `calls_recent`
moves.

**6.25** Cancel (correct and bounded; no gate, owner README "Rare operations"):
1. `cancel` appends `Cancelled{job}` and fsyncs before it replies; it wins over a later
   `succeeded`. A cancel of an ended job changes nothing and replies at once. No new status:
   `wait`, `status`, `fg.jobs`, `fg wait` show `running` until it ends `cancelled`.
2. From then on the job is never leased again: no re-lease (6.27 fences only), no `Shrink` or
   new `Lease` (6.31), no hand-off (6.34), no adoption at rejoin (6.29 sends `Cancel`).
3. A job no node holds (queued, or all its nodes lost) ends `cancelled` at once.
4. `Cancel` (header only) goes on each node's control stream after the job's `Lease`.
5. Each node stops dispatch, kills the job's processes, writes the cells it has and sends its
   last publish with `lease_done` and `now`. Its parts are taken as usual.
6. A lease whose `lease_done` has not arrived 30 s after `Cancel` was sent, or whose node is
   lost (6.26), is fenced and drained by 6.27 steps 1–2 (`Publisher::fence(job, [g], Cancel)`); never
   re-leased. The next run computes the rows its dropped parts held.
7. The job ends by 6.21 with status `cancelled` once every lease sent `lease_done` or is fenced
   and `settle` holds no part.
Bound: 30 s plus at most two cycles per table, each 2 CS plus slow start after idle (≤ +4 for a
256 KiB data file, ≤ +4 for a 448,880 B manifest). Counted times: gate table (no gate).

Recovery:

**6.26** Leases. A lease is one node's share of one job: every stage set of the job placed on
that node (`LeaseSpec.sets`), under one generation. Generations come from one server-wide
counter in durable blocks (5.53); every `Lease` message gets a new one, so a generation names
exactly one lease of one job, and (generation, table, seq) names a part. A node holds at most
one running lease per job: the coordinator sends a `Lease` only to a node holding none of the
job (first lease; re-lease, whose fence ended the old one; rebalance, after the node's
`lease_done`), and a node ends a running lease when a higher generation of its job arrives
(`LeaseEnd::Moved`, 3.17). Per job the coordinator keeps in memory only: a `LeaseRecord` per
generation (node, sets with their `SetRange`s, status running / done / fenced, lease clock,
last progress, `units_left`), the route table (`Vec<LeaseRoute>` of the running leases, sent
whole in `LeaseSpec.routes` and `Peers`), and the fenced generations. Nothing of a lease is
durable; catalog `leases` rows (5.51) are reports. Events that take the one recovery path
(6.27):

| Event | Detected by |
|---|---|
| node lost | either (i) its connection closed and did not come back within `FG_REJOIN_GRACE_MS` (10,000), or (ii) while it holds a lease, no frame from it (it sends `Progress` once a second) or its oldest unacked node-control push older than `DEAD_PEER` (10 s) + `FG_REJOIN_GRACE_MS`. An edit never waits on a node. |
| node process restarted | `Hello.process_start` changed; nothing of it is adopted; it deletes its spill at start |
| edge cut | the `EdgePush` deadline `DEAD_PEER` + `EDGE_GRACE` (70 s, 3.8) on a node↔node edge: the reader is placed on the producer's node, or the job fails naming both nodes |
| lease stalled | 6.34 |

A coordinator restart is not an event of a job; it fences every old generation (6.32).

**6.27** Fence and re-lease, in order. Cancel (6.25) uses steps 1–2 only.
1. Fence: `Publisher::fence(job, generations, why)`; for a re-lease every generation of the
   job, for a cancel the one lease. Publishes of a fenced generation are refused at receipt
   (6.5); the node ends that lease (3.8) and drops its unacked publishes and spill. Parts of a
   fenced generation already queued stay and commit by the usual rules (6.6–6.16).
2. Drain: at the fence and after each commit of the job while a fenced generation has queued
   parts, drop every queued part of the job whose unmet wait can no longer be met, which is a
   wait on something of a fenced generation that is not queued: the Append of a `Job{g, n}`
   ref or `DependsOn::Cells` fragment; a `DependsOn::Call` record or `BlobPack` (these name no
   generation: unmeetable when no queued part carries it and no running generation of the job
   is left); or a
   `DependsOn::Rows{producer, pos}` whose producer is held only by fenced leases and whose
   committed prefix plus the ranges of that producer's queued publishes stays below pos. Then,
   until nothing changes, drop every part waiting on a dropped part and every later seq of the
   same (generation, table). Each dropped part is acked None; a publish with a dropped part
   applies none of its `calls`, `covered`, `ranges`. A FIFO predecessor is never missing: a
   lease's publishes arrive in order. The fence is drained when no part of a fenced generation
   is queued: at most two cycles per table (each data + manifest).
3. Plan (re-lease only; a cancelled job never gets here): once drained, plan the job again from
   committed state exactly as a restart does (6.32 step 4): the same `RunRequest` at the same
   `inputs` (same call keys), coverage, op caches, `CallPlan.resume`, and per output table the
   leased positions with their committed prefixes (`fg.ranges`) under the original producer
   ids, fresh ranges above; `LeaseSpec.rerun` set. Units whose parts committed, a done lease's
   included, are covered and get no lease; units of dropped parts are leased again.
4. Lease: `partition_leases` over the live nodes, each keeping its previous partitions where
   counts allow (6.30), one lease per node, new generations, a new route table; a DDP group
   restarts whole. Edge streams are per generation, so consumers read only the new leases'
   streams; nothing is rewound. Re-produced rows keep `_id` and `_pos`; a committed one is a
   no-op (5.18).

Counts (re-lease, after detection; n = leases): n `Lease` ½ CN; drain 0–2 cycles per table;
planning reads memory only; the new leases' input reads 1 NS step. Path: drain ≤ 2 × 2 CS, then
½ CN, then 1 NS: A ≤ 0.8 + 0.1 + 0.2 = 1.1 ms; B ≤ 80 + 10 + 20 = 110 ms; C ≤ 600 + 75 + 150 =
825 ms; D ≤ 80 + 75 + 170 = 325 ms. No gate (case R).

**6.28** Re-lease cost: cache entries publish on `Interval` and `SlowRow`, so only rows in flight
on the lost node repeat; other nodes redo ≤ `commit_interval` of work each, once per event.

**6.29** Node rejoin (same node process, same coordinator process): `Hello` carries the same
`process_start` and a `LeaseReport{job, generation}` per running lease; the node resends its
unacked publishes with their keys and seqs (6.6 dedups). Per report: a running `LeaseRecord`
of a job not cancelled is adopted, and when the node's address changed every node of the job
gets `Peers` with the new route table; any other report gets `Cancel{lease: generation}`. After
the grace the job was re-leased, so its reports are fenced and cancelled.

**6.30** Partition modes (`docs/features/partitions.md:12-20`): fragment mode (≥ 2 fragments per
node): fragment f is in partition `fragment_class(f)` mod P; per stage set the partitions are
cut into ranges of equal fragment counts, keeping previous boundaries. Row mode (fewer): a row
is in partition `hash(root _id) mod 65536 mod P`; every leased node reads the table and keeps
its rows. P is the project's partition count: `fg server` reads `FG_PARTITIONS` when it
creates a project (default 1024, a power of two ≤ 65,536), the catalog keeps it per project and
refuses a later different value (kept, `S/catalog/db.rs:470-505`); test mode uses the stored
value (default 1024) and never reads the variable. `ProjectHost::open` loads it once; every
lease carries it (`LeaseSpec.partitions`). `fg.calls.partition` is the root `_id` partition in
both modes; `fg.nodes.leases` lists each lease's `SetRange`s (home sets [0, P − 1]).

**6.31** Rebalance (stage sets whose input is a table; not edges, sources, `by=`). Units are
partitions. A holder gives away only units it has not started reading: units whose rows its
table reader has not handed to the set's stages (7.5). Every row handed on stays with the
holder and runs there; nothing admitted, queued or in a batch is ever taken back. So each unit
runs exactly once.
1. Ask. When a node's `lease_done` arrives, the job is not cancelled, the node holds no other
   lease of the job and no `Shrink` is out for it, the coordinator picks, over the job's
   rebalanceable stage sets, the running lease with the most `units_left[set]` ≥ 2 among those
   with no `Shrink` out (`Progress.units_left` is per stage set, 7.5), and sends it
   `Shrink{set, give = ⌊units_left[set] / 2⌋}`, recording (sent at, idle node) on that lease.
   At most one `Shrink` is out per holder and per idle node.
2. Give. Fragment mode: the upper partitions [m, hi] of the holder's range whose fragments are
   all unread, m the lowest such that they hold ≤ `give` fragments; its range becomes
   [lo, m − 1]. Row mode: p is the last `_pos` its reader handed on; it gives the upper half
   [m, h] of the partitions it still reads (at first its range [lo, hi]) for rows after p, keeps
   reading [lo, m − 1], and runs every row it handed on, those of [m, h] at or before p
   included. The answer is `ShrunkUnits{set, range: Some((m, h)), after}` (`after` = p in row
   mode, None in fragment mode), or `range: None` when nothing is unread.
3. Answer. The answer rides `Publish.shrunk` on the holder lease's own publish stream, in a
   publish sent at once with whatever parts are pending (`Trigger::Shrunk`). That stream is
   ordered (3.17), so the coordinator sees it before any later `lease_done` of that lease. A
   holder whose `lease_done` publish is already closed when the `Shrink` arrives sends nothing:
   it finished every unit, and that `lease_done` is the answer (nothing given).
4. Apply. The coordinator applies `shrunk` at receipt (not after its parts commit), once, and
   before the receiver releases the stream's next publish, so the new lease is running before
   the holder's `lease_done` can be counted. It applies only to a running lease with a
   `Shrink` out, of a running job not cancelled; any other `shrunk` (a fenced generation, an
   ended or cancelled job, a resend) is dropped. `range: Some((m, h))`: the holder's route entry
   narrows (fragment mode [lo, m − 1]; row mode unchanged), the idle node gets a `Lease` of
   that set under a new generation with route entry `SetRange{set, m, h, after}`, and `Peers`
   with the new route table goes to every node of the job; when the idle node is gone, the job
   takes the recovery path instead (6.27, `Relet`), which leases the given units from
   committed state. `range: None`: nothing (6.34 may act).
5. Clear. A lease's `Shrink` is answered by its `shrunk`, by its `lease_done` (nothing given),
   or cleared by its fence. Nothing is fenced by a rebalance and neither lease is `moved`.

**6.32** Coordinator restart. No lease of the old process is adopted: every generation of
an earlier process is refused, since the new process holds no record of it (6.5), and nodes end their old leases when they
see the new `process_start` (3.20). In order: (1) reserve new counter blocks (generations
first); (2) load `jobs.json`: a job with `Cancelled` ends `cancelled` (catalog status, no
lease); a job with an `Entry` and neither `Cancelled` nor `Ended` is running unless its
catalog status is already final (the unsynced `Ended` line was lost); a running job whose
catalog row was lost too is planned again, which is harmless: its outputs are covered, so it
plans to a hit-only job (6.22); (3) per project
open the catalog, load coverage, run 6.33; a job the catalog lists running that is not running
in `jobs.json` gets status `failed` with "the coordinator restarted before it stored the job's
request; run it again", and `wait` returns that; (4) plan each running job from its `request`
at its `inputs` (same call keys) from committed state, as 6.27 step 3, with the committed
prefixes of 6.33; (5) open `IdPages` from disk and start `refill` (also missing manifest
copies and editable tables' deletion files), ready without waiting; (6) lease clocks start now;
(7) lease the planned jobs in `submit_order` (6.39) once every node of the last fleet
(`Server.known`) has joined or `FG_REJOIN_GRACE_MS` has passed, whichever is first, so the
leases spread over the fleet; (8) compact `jobs.json` (6.3). Counts after the process starts:
6.33's 2 CS steps, each node's `join` 1 NC, then n `Lease` ½ CN and the input reads 1 NS: A 0.4
+ 0.2 + 0.1 + 0.2 = 0.9 ms; B 40 + 20 + 10 + 20 = 90 ms; C 300 + 150 + 75 + 150 = 675 ms; D 40 +
150 + 75 + 170 = 435 ms, plus the wait of step 7. No gate (LJ043).

**6.33** Catalog rebuild, every table of every project, in parallel through `Pipe<StoreRead>`:
one LIST from the catalog's last `table_versions` version, one ranged GET of each newer whole
manifest (inline transaction holds the properties), the sidecar when `fg.records` is set; 2 CS
steps before ready. Write the lost `table_versions`, `calls`, `covered` rows and the lost
`jobs.outputs` entries (the newest version naming the job in `fg.jobs`) in one transaction;
rebuild committed prefixes from the newest `fg.ranges`, and call records, covered rows and
failed counts from the newer versions; rebuild the id tail of ids-by-value tables from
unindexed fragments; rebuild `calls_recent` pending records (5.50). A head without `fg.ranges`
has no running-job state.

**6.34** Hand-off: a lease is stalled after no progress (a committed part, or a `Progress` whose
`done + failed` rose) for `FG_HANDOFF_MS` (30,000) × 2^min(h, 16) on the lease clock (100 ms
tick, pauses while the coordinator is stopped), h = hand-offs of that (job, stage set, lo, hi),
while a node of its stage set sent `lease_done`, holds no lease of the job, and has no
`Shrink` out for it that is younger than `FG_HANDOFF_MS` (6.31; a `range: None` answer
leaves none out). Action: re-lease (6.27) with the stalled lease's
`SetRange`s given to the idle node in step 4, h + 1; the old catalog `leases` rows → `moved`. `Server` refuses to start when
`FG_HANDOFF_MS` ≤ `FG_COMMIT_INTERVAL_MS`, naming both.

**6.35** Rows in the lease: when a job's uncovered input rows were written by the coordinator
(edits, inline parts) and total ≤ 256 KB, the lease carries them (`InputHead.rows`) and the node
makes no input GET; unsent cache-tail keys ride `CacheHead.tail`.

**6.36** `LeaseSpec.inputs` holds only the leased fragments; sizes are 3.30.

**6.37** Plan cache: `Hello.graphs` lists cached `graph_hash` values; the coordinator remembers
per node what it sent and sends `LeaseSpec.graph` and `LeaseSpec.bundle` only when the node
lacks them (stored under `graphs/<hash>`); such a lease may pass 256 KiB and goes whole on bulk.

**6.38** External views: `external_reads(sql)` (kept, `C/coordinator.rs:98`) lists each view's
external tables and `FOR VERSION AS OF` snapshot. A pinned one goes into `Inputs.versions` under
its SQL name and `jobs.inputs`. An unpinned one in a stored view fails with
`ExternalUnversioned{table, snapshot}`: "its current snapshot is <s>; add FOR VERSION AS OF <s>
or make the view store=False" when the coordinator can resolve it (1 metadata request, refusal
path only), else "add FOR VERSION AS OF <snapshot>". No other external request. A changed
snapshot is a changed key; the view recomputes in full.

**6.39** Queue: jobs are leased by `JobEntry.submit_order`, lowest first; no job is leased past
an earlier waiting one. For resources planning refuses only `WorkerTooBig` (a worker no node
can ever hold); a job whose resources are busy waits in the queue. Placement: `Placement.start` is set
when the op has a non-empty `LeaseSpec.coverage` entry or an edge input. `gpu = k ≥ 1` takes k
free devices; a fraction f takes the first device with unreserved ≥ f × `memory_total`;
`Placement.devices` → `CUDA_VISIBLE_DEVICES`; else queued with "gpu: needs <f> of a device,
every GPU of the fleet is held".

**6.40** `Partial`/`Failed` text per op from `Publish.first_errors`: "<op>: <n> rows failed;
first: <error_type>: <message>"; `wait()` prints it.

**6.41** At job end, one `CallRecord` per op whose covered fragments were skipped (`Succeeded`,
`rows_in` 0, `rows_cached` from `Planned`). A stored view whose call key has a `Succeeded` call
row naming a kept version v (the view's call record keeps the version it wrote in `cursor` as
`{"version": v}`; gc spares a version a call row names) is a hit: `Maintenance::Restore(v)` = one Lance `Overwrite` naming
v's existing data files, no copy, `_job` kept, no lease, no catalog column. Lance 13 accepts
existing files: Overwrite validation checks only deletion files and field coverage
(`lance-table-13.0.0/src/transaction/validate.rs:22-31`, `:101-140`); it renumbers fragment
ids from `max_fragment_id` + 1 (`manifest_build.rs:691-698`, `:1017-1027`) and drops every
index (`:1038`); cleanup keeps files any kept version names (`lance-13.0.0/src/dataset/
cleanup.rs:598-670`). It refuses a fragment with a deletion file (`validate.rs:101-114`), so a
v fragment with deleted rows is first rewritten without them (ranged GET, PUT, as rule 4 of
5.25) and the new file goes into the Overwrite. After it, the table's indexes (5.28) are
queued as `CreateIndex` deltas. Requests: 1 manifest CS step (+ 1 GET and 1 PUT per fragment
with deletions, in parallel, before it).

**6.42** `Resume::New` with a `PrevCall` holding committed yields sets `CallPlan.replaces`; the
call's first new part carries `PosRange{lo, hi, call: Some(old id)}`, so the old yields go in
the same version.

**6.43** Call refs `'<call>'`: "call <id> is still running" while it runs; per table the
cursor's `{version, rows}`, the first `rows` by `Order::Pos`; "call <id> did not read <table>".
`jobs.inputs` also gets `{"value": <call>, "blob": <hash>}`; running a yields table (`run.of`)
runs its call.

**6.44** Rebuild with an empty catalog (6.33) reads from version 1, fills `codes`/`limited` from
`fg.codes`, LISTs `_refs/tags/` and PUTs missing tags, and walks every root in `stores` and
`_fieldgraph.json`.

**6.45** (Node loss is detected by 6.26 alone.)

**6.46** Cases US033, US044, US082, US083, US086, US089, UC010, UC013 keep 6.27: `resume=` calls
continue from their last committed yield, others restart and their committed yields are
withdrawn (`LeaseSpec.rerun`); tests assert equal results and resume points, never a kept
process. `docs/features/partitions.md:311-315` becomes "a new generation; every bucket and DDP
group resumes from its last committed yield (`resume=`), or restarts without it".

**6.47** Secrets to nodes. At rest secrets keep today's scheme (`C/secrets.rs`): the
coordinator's 32-byte key from `FG_SECRET_KEY_FILE` (else `~/.config/fieldgraph/secret.key`,
created 0600), a 32-byte nonce, a BLAKE3 keyed-XOF keystream, a BLAKE3 MAC over `name ‖ 0 ‖
nonce ‖ ct` (`:98-145`), stored `hex(nonce).hex(ct).hex(mac)` in catalog `secrets`. To a node:
`join` draws a random 32-byte `seal_key` per node and returns it in the join reply beside the
node's `cert` and `key` (the same mutual-TLS reply that issues the identity today,
`C/server/nodes.rs:102-146`); the node keeps it in memory for its process life, and every
`join` replaces it. `lease_spec` unseals each secret the job's ops name with the coordinator
key and seals it again with the same scheme under that node's `seal_key` into
`LeaseSpec.secrets`. `seal(key, name, value) -> String` and `unseal(key, name, sealed) ->
Result<String>` move to fg-core `seal.rs` (84 lines) so coordinator and node share them. The
node answers a worker's `secret` request from the lease; the node → coordinator `secret` method
is deleted (3.33). `remove_secret` pushes `SecretRevoked` (7.7).

### Requests

Per cycle: 6.13. Publish receipt: 0 store requests while id pages are on disk and hit rows
cached, else +1 CS per uncached page or fragment, parallel. Rebalance: `Shrink` ½ CN, the
publish carrying `shrunk` ½ NC (its `Published` ack ½ CN off the path, in place of the uplink
`Ack` the old `Shrunk` message drew; when parts were pending it is the publish that would have
carried them), `Lease` ½ CN, `Peers` ½ beside: the idle node starts 1.5 CN RTT after its
`lease_done` (A 0.3 ms, B 30, C 225, D 225), unchanged. Hand-off: as re-lease (6.27). Restart: 2 CS steps, T LISTs, then 6.32.
Edits: 6.17 (one cycle per 2 CS carries every waiting edit). Re-lease: 6.27.

### Tests

`test_a_loop_across_two_nodes_and_two_tables_commits_mutually_waiting_parts_in_one_round`,
`test_job_ref_resolves_each_table_to_the_jobs_last_version_there`,
`test_job_ref_after_a_lost_catalog_row_names_the_rebuilt_version`,
`test_a_node_process_restart_re_leases_its_job_and_loses_no_row`,
`test_a_consumer_moved_by_node_loss_gets_every_uncommitted_row`,
`test_a_stalled_lease_moves_to_an_idle_node_and_its_old_commits_are_refused`,
`test_a_range_handed_off_twice_waits_twice_as_long`,
`test_a_holders_lease_done_right_after_its_shrunk_leaves_the_given_units_to_the_idle_node`,
`test_a_shrink_never_gives_rows_the_holder_already_handed_to_its_stages`; kept
`tests/test_partitions.py::test_a_slow_node_keeps_its_leases_and_takes_a_small_share` (`:270`),
`test_leases_longer_than_the_hand_off_time_still_end` (`:303`),
`test_lease_clocks_pause_while_the_coordinator_is_stopped` (`:967`),
`test_sim_a_lost_machine_leases_move_and_rows_commit_once` (`:1451`); cancel: kept
`test_cancel`, `test_cancel_takes_effect_while_failed_rows_wait_for_their_retries`
(`tests/test_jobs.py:654`), `test_cancel_stops_a_jobs_processes_for_good`,
`test_a_cancelled_job_never_runs_again_when_its_node_comes_back`,
`test_cancel_ends_a_job_the_coordinator_state_lost`; new
`test_cancel_with_a_silent_node_ends_after_the_deadline_and_drops_parts_waiting_on_it`,
`test_a_node_lost_during_cancel_does_not_re_lease_the_job`,
`test_rerun_of_a_pinned_external_view_makes_no_external_request`.

---

## 7. Node (`next/crates/node`, `fg-node`)

### What it does

`fg node`: joins the coordinator, runs the stages of its leases (one stage loop for every op),
feeds Python workers over shm, moves rows on edges, writes base and op files, publishes, serves
SQL, blobs and actor calls on its data port.

### Files and line budget: 11,636 (estimate from the signatures)

Top level 5,022, execution core 3,870, variants 2,669 (`plan/signatures-runtime.md` parts B-D;
their per-file sums win over the first budgets below). +14% over the first budget of 10,140:
`host.rs`, `processes.rs` and `pool.rs` keep today's worker, store-watch, update and DDP code
that had no row, and the node-control handlers of 3.20, 6.29, 6.31 and 6.47.

First budgets: `lib.rs` 20 · `host.rs` 495 (join, `LeaseReport`, `CoordLink`, `Committed`, `SecretRevoked`,
`Shrink`, `units_left`) · `peers.rs` 245 · `processes.rs` 400 · `pool.rs` 450 ·
`launch.rs` 350 · `env.rs` 240 · `docker.rs` 150 · `kube.rs` 120 · `image.rs` 350 · `check.rs` 120
(+ socket limits, slow start after idle, `RLIMIT_NOFILE`, link speed) · `bundle.rs` 148 ·
`batching.rs` 400 · `budget.rs` 183 · `wait.rs` 115 · `http.rs` 119 · `execution/`: `mod.rs` 20,
`runtime.rs` 415, `edge.rs` 435, `reorder.rs` 200, `util.rs` 200, `worker.rs` 130, `stage.rs` 760,
`row.rs` 300, `expand.rs` 345, `stream.rs` 550, `resume.rs` 310, `loops.rs` 250, `follow.rs` 260,
`actor.rs` 600, `view.rs` 500, `writers.rs` 120, `of.rs` 100, `publish.rs` 470, `cells.rs` 270.

### Types (signatures: `plan/signatures-runtime.md`)

```rust
pub struct NodeOptions { /* kept, N/node.rs:71 */ }   // NodeHost::run(opts, ready)
pub struct CoordLink { /* Peer, Pipe<PublishLink> per lease, Pipe<Control>, PipeRecv of node control,
                         committed: broadcast::Sender<Notice>, per lease the latest cumulative Progress per op */ }
impl ControlPlane for CoordLink {}
pub struct NodeRuntime { /* tables, sql, pool, budget, config, dial, node, runs (≤ 1 lease per job), actors;
                           graphs live only in NodeHost::graph_for (memory + disk) */ }
// new(tables, sql, pool, budget, config, dial: Arc<dyn Dial>),
// run(lease, body, graph: Arc<GraphSpec> /* from NodeHost::graph_for */, control, to: PublishTo /* Pipe on a cluster, Control in test mode */) -> LeaseEnd,
// stop(job: Option<&str>) (JobDone of one job; None = every lease, a restarted coordinator, 3.20),
// pushed(job, generation, edge, from, msg: Option<Msg>) -> Result<bool /* ack due */>, repoint(Peers) (replaces the route table),
// shrink(job, generation, set, give) -> ShrunkUnits (only unread units, 7.5-7.6), units_left -> BTreeMap<set, u32>, edges_down, add_blobs
pub struct Ctx { pub job: String, pub generation: u64, pub node: String, pub plan: Arc<JobPlan>, pub lease: Arc<LeaseSpec>,
                 pub body: Arc<Body> /* the lease's control body */, pub graph: Arc<GraphSpec>,
                 pub routes: Routes /* Arc<RwLock<Arc<Vec<LeaseRoute>>>>, replaced by each Peers */,
                 pub tables: Arc<Tables>, pub sql: Arc<SqlEngine>, pub workers: Arc<dyn WorkerPool>,
                 pub control: Arc<dyn ControlPlane>, pub config: Config, pub memory: Budget,
                 pub publisher: NodePublisher, pub cells: CellWriters, pub cancelled: watch::Receiver<bool> }
pub enum LeaseEnd { Done, Cancelled, Moved }
pub struct Msg { pub batch: RecordBatch, pub kind: RowKind, pub fragment: Option<FragmentRef> }  // in fg-protocol (fg-graph LiveLog uses it)
pub enum EdgeKind { Stored, Bounded }
// edge(kind, budget) -> (Sender, Receiver); route(routes, set, fragment, pos, p) -> &LeaseRoute (7.8);
// remote_edge(peer: PeerSlot, job, id, generation, kind, budget) -> Sender
pub struct Inbox { /* 7.9 */ }
// WorkerPool trait kept (E/worker.rs:172): call_rows, call_expand, start_source, start_stream, fetch_blobs,
// discard, call_costs (fg.Batch(cost=<function>), worker side); code_version deleted (stages call JobPlan::coded, 7.27); request types kept (E/worker.rs:13-165)
// except that SourceCall folds into StreamCall (a source is a stream call with no positions, dedup D2)
pub struct StageSpec { pub node: String, pub op: Option<Arc<OpSpec>>, pub shape: Shape, pub output: Output, pub inputs: Vec<String> }
pub enum Output { Column { table: String, column: String, stored: bool }, Table(String), Yields(String), None }
// run_stage(ctx, spec, input, out: Outlets, variant) -> StageEnd
/// Units of one stage run concurrently, so every method but `end` takes &self; variants keep
/// their state behind their own locks. `Outlets` is Clone; its methods take &self.
#[async_trait] pub trait Variant: Send + Sync {
    async fn misses(&self, ctx: &Ctx, rows: &RecordBatch, keys: &[StoredKey]) -> Result<Vec<Unit>>;
    async fn hits(&self, ctx: &Ctx, rows: &RecordBatch, probe: &Probe) -> Result<Produced> { /* default */ }
    async fn take(&self, ctx: &Ctx, input: &str, msg: &Msg) -> Result<Option<Vec<Unit>>> { Ok(None) }
    async fn call(&self, ctx: &Ctx, unit: Unit) -> Result<Produced>;
    async fn end(&mut self, ctx: &Ctx, out: &Outlets) -> Result<()>;
}
pub struct Unit { pub rows: RecordBatch, pub keys: Vec<StoredKey>, pub kind: UnitKind }
pub enum UnitKind { Rows, Parent, Stream, ActorCall }
pub struct Produced { pub cells: Option<RecordBatch>, pub rows: Option<RecordBatch>, pub entries: Option<RecordBatch>,
                      pub errors: Vec<RowError>, pub seconds: f64,
                      pub call: Option<String> /* the fg.calls id the errors name (RowOp; None elsewhere, as today), 5.50 */ }
pub struct StageEnd { pub rows_in: u64, pub cached: u64, pub failed: u64, pub waits: Waits }
pub struct Waits { pub starved_s: f64, pub saturated_s: f64, pub blocked_s: f64 }
// Variants: RowOp, ExpandOp, StreamOp (Stream, Reduce, Value, RowStream, ExpandStream, Source), ActorOp, ViewOp, OfOp, WritersOp
pub struct CellWriters { /* per (table, fragment, op) this node writes */ }   // add, due(store, now, end) -> Vec<(Part, Option<RecordBatch> /* inline rows */)>
pub struct NodePublisher { /* Pipe<PublishLink> or ControlPlane, pending, next seq and next n per table, spill */ }
// add(part, inline, ids), ranges(ProducerRange), call_end, trigger(Trigger), flush -> PublishAck, last_pending(call),
// drop_after(call, pos) -> Option<Part>, new_fragment(table) -> FragmentRef::Job, end(lease_done, error) (waits for every ack),
// drop_all (LeaseEnd::Moved), shrunk(ShrunkUnits) (sent at once; nothing once the lease_done publish is closed, 6.31)
pub enum Trigger { FragmentClosed, Interval, Cancelled, ReaderWaits, Idle, SlowRow, BlobPack, Shrunk }
// resume.rs: cursor_column, last_resume(call, bucket) (last_pending, else CallPlan.resume[bucket]), drop_after(ctx, table, call, pos) -> Option<Part>
```

### Rules

**7.1** `run` runs a lease's stages until they end or the lease ends by 3.8 (`Moved`: stages
stop, unacked publishes and spill are dropped). At the end `NodePublisher::end` puts every
pending part in the `lease_done` publish, so the tables' last parts ride it (5.44). It returns
after that publish is acked.

**7.2** Nodes hold no catalog and make no catalog query (5.47); recipes and view definitions
come from the lease. The orphan check of a 1→N op runs only when the parent table has a Delete
or Update version since the child's last check (`LeaseSpec.orphans`: the coordinator lists a child table when the parent
has a `table_versions` row of kind Delete or Update above the parent version recorded in
`jobs.inputs` of the last job that wrote the child; catalog reads only), off the path, publishing a
Delete part.

**7.3** One stage loop (`run_stage`): read edge → coverage → probe → dispatch → emit, with
retries, timeouts, prefetch, sub-batch joining. `Variant::misses` gives the cells or calls
still needed after coverage and probes. One retry loop (`with_retries`, `retries=` attempts per
row) covers row errors and worker crashes; the pool makes one attempt and takes a new process
after a crash. A failed `fg.Batch` batch is split only by the batcher (kept
`N/batching.rs:281`); the stage has no bisect. The only window on the node → worker path is the
per-process `Pipe<WorkerBatch>` window that `acquire` reads, plus the batcher's prepared next
batch (7.4). Edge spill, reorder spill and publish spill share one `SpillFile` (append →
(offset, len), read, free) in `execution/util.rs`.

**7.4** Kept worker rules: env check by `.fg-ready`, `acquire` on a channel, `Assign` work off
the receive loop; two batches per process; `fg.Batch` model batches are kept whole (OOM split
kept); a prepared next batch.

**7.5** Reading on a rebalanceable stage set (6.31) is paced. The set's table reader hands rows
to the set's stages only as they ask: a stage that reads the table asks for one unit's rows
when it starts and again when one of its units ends (results or row errors), and it starts
with 2 × `inflight` asks (`inflight` = worker processes × `concurrency` of its op on this node,
7.4: two batches per process); rows that end without a unit (covered, cache hits) give their
ask back at once. A unit holds the per-row dispatch batch: first batch per worker process 1
row, then ≤ 1 s of work at the measured rate (`RateSizer`); an `fg.Batch` op asks for whole
model batches (`max_items` rows), so a model batch is never cut. With several stages reading the table, the reader hands on the least they asked. A row is
read once handed on; rows fetched from the store (pages, read-ahead, 5.45) and not handed on
are unread. This bounds what a holder keeps to ≈ 2 dispatch batches per process plus the
batcher's prepared one; it adds no request. `Progress.units_left` counts, per rebalanceable
stage set, the unread units: fragments of its range in fragment mode, rows of the partitions
it still reads after its last handed-on `_pos` in row mode (counted over the rows fetched).

**7.6** `Shrink{set, give}`: the set's readers stop before the given units under the same lock
that hands rows on, so no row is both handed on and given; `NodePublisher::shrunk` sends the
answer at once (6.31).

**7.7** `SecretRevoked`: drop the sealed copy; a later worker `secret` request fails as "not set".

**7.8** `route` over the lease's route table (`LeaseSpec.routes`, replaced whole by each
`Peers`): rows for stage set S go to the lease whose `SetRange` of S holds the partition; when
two hold it (a row-mode rebalance), to the one with the greatest `after` below the row's
`_pos` (None counts as lowest). The partition of `Id(f)` is `fragment_class(f) mod P`; of
`Job{g, n}`, `fragment_class(xxh3(g, n)) mod P`, fixed for the fragment's life in the job. Row
mode: the row's root `_id` partition. The writer of fragment f's op file (5.9) is the lease
whose `SetRange` of S with `after` None holds f's partition; others send it their cells.

**7.9** `Inbox` over the ordered pipe: accept only streams whose (node, generation) the
current route table names for the producing stage set; an end marks the range ended and later
pushes of that generation drop; rows must
be strictly after the last position passed per producer (resends at or before drop; else "out
of table order"); a re-produced entry replaces its join-index entry. Ack ≤ once per MiB and on
the end message, when the batch is dequeued or spilled.

**7.10** In-node edges: `Stored` edges spill past their window (`STORED_WINDOW`) within the disk
budget; `Bounded` edges block. Remote edges are `Pipe<EdgePush>` per (edge, generation), both
kinds on bulk connections.

**7.11** `CellWriters::due`: 5.10; rows done counted from own rows and senders' `FragmentEnd`;
cache entries do not wait for it.

**7.12** Base files: the producer keeps one open base file per table, closes it by 5.8, sends
`FragmentEnd` and `Trigger::FragmentClosed`, and starts n + 1 (`new_fragment`).

**7.13** `NodePublisher::add`: inline parts wait for the next trigger; op-cache entry parts go on
`Interval` and `SlowRow` (a row slower than `commit_interval`: its cache entry is published at
once, inline); a `blobs.lance` part goes at once in a publish of its own
(`Trigger::BlobPack`). Rows that bring `_id` by value get `Part.ids` after a batch dedup (the
later of a retry wins; same job, other `_pos` → `DuplicateId`). Seqs per table from 1 at `add`.
Blob hashes named and not in own packs go in `Part.known`.

**7.14** `trigger` sends what is pending and never waits for the ack; `Idle`, `Cancelled`,
`ReaderWaits` set `now`. `flush()` sends with `now` and returns that ack.

**7.15** Pending publishes are kept until acked and spill to disk within the disk budget; past
it writers pause with "publish buffer full" (`PublishBufferFull`). Memory holds ≤ 2 × part size.
On `budget_full` inline parts are written as files.

**7.16** `drop_after(call, pos)` drops unsent rows after `pos`; published rows are withdrawn by a
`PosRange{lo, hi, call}` Delete part on the same stream (5.20), taken after them by FIFO.

**7.17** Resume: `last_pending` (memory) first, else `CallPlan.resume`; no request. `_cursor`
files are written only once the node holds the covering version of every input position the
cursor names (from `Committed`). An actor's resume point after re-lease is its last committed
call-log position; a `resume=` actor call is answered only after the `Published` ack of the
publish carrying its call-log row.

**7.18** Followers keep a (job, table) → version map from notices for job refs; data nodes
prefetch file tails (5.46).

**7.19** External views (`ViewOp`): 5.47. A failure while resolving external metadata fails the
stage before any row is read or published; the job ends `failed` with that text. A Parquet id
that no longer matches fails naming the current id.

**7.20** A restarted node process deletes its spill at start (6.26). A node that sees a
restarted coordinator ends its leases (3.20).

**7.21** Workers: only `Placement.start` workers start at lease; others at their op's first
probe miss. A process (and its GPU) is released when its ops ended input with no open call (not
actors, follow, loops, hand-started workers).

**7.22** DDP deals rows round-robin by `_pos` from rank 0; empty ranks get the end marker;
`rows_in` sums ranks. An N→1 failure is one `fg.errors` row (`_id` = call id). A failed row
NULLs only its cell. A missing secret fails "secret <name> not granted".

**7.23** An N→1 value is an Arrow IPC blob, ≤ 256 KB inline (`Trigger::BlobPack`) else
`put_pack`; `CallRecord.result_blob` = its hash; dependents use `DependsOn::BlobPack`. Bytes
waiting for a pack PUT count in the publish spill; when it is full, `put_blob` waits. A local
(shm) worker sends no `put_blob` for a blob it made: its `Result`/`Yield` body carries the file
path in the blob column, and the node hashes it and runs `put_file` while it handles the
reply; a TCP worker keeps the `put_blob` request.

**7.24** Orphan checks (7.2) go per touched fragment through the parent's `__fg_id_idx`, one
`DeleteRows::Pos` per 1,000. Recomputed set-based views replace their rows by `DeleteRows::Job`;
no `_id` set grows with the table.

**7.25** `parking_lot` locks, none held across `.await`; a task panic (`caught()`) fails its
lease. Workers run in their own process group with `PR_SET_PDEATHSIG = SIGKILL`; the groups in
`<run_dir>/pids` are killed at node start. A stopped batching queue fails with
`Error::Worker("batching queue stopped: <its error>")` (kept in a `OnceLock<Error>`).

**7.26** `gpu=` workers return `RowsResponse.gpu_seconds` (`torch.cuda.Event`, else wall ×
NVML utilisation, else wall) → `fg.calls.gpu_seconds`.

**7.27** Workers in other languages (`docs/features/workers.md`, kept from
`N/node.rs:147-163`, `N/pool.rs:426-439`, `C/coordinator.rs:1390-1410`,
`E/stages/table.rs:351-359`). A process names in its `Hello` the ops it serves (`ops`) and a
code version per op (`code`). The node keeps both in the process's `Declared{ops, code}` and
sends `code` with the process's `worker` request (3.33); the coordinator records it with
`CatalogTx::declare_code` before the `fg.workers` row. Planning sets `JobPlan.declared` = per op
of the graph the version its worker's processes declared last (catalog `declared`, whether or
not a process is connected now); two versions for one op are a `PlanError`. On the node,
`JobPlan::coded(op, key)` extends the op's `key_base` and the op key it records in `fg.calls`
(`Hasher::new("fg-code")` over the key and the version) when `declared` names the op, so a new
version recomputes and the same one hits; `fg.ops` keeps the stub's key. `JobPool::acquire`
gives an op's batch only to a connected process of the job's project whose `Declared::runs(op)`
equals `Some(plan.declared.get(op))` (a Python process, `ops` empty, runs every op of its worker
with no version); when none is connected it fails at once with `Error::Worker("op <op>: no
connected process declares code version <v>, the version this job keys it by")`
(`check_declared`) instead of waiting or starting the Python stub. A process that connects
after the job was planned serves it only if it declares the planned version.

### Requests

Per lease: input reads by 5.45 (1 NS round trip for a file ≤ 64 KB; none with `InputHead.rows`);
one PUT per base file and per op file write (5.8, 5.10); one publish per trigger; `Progress`
once a second.

### Tests

`test_a_striped_edge_whose_end_arrives_first_loses_no_rows` (3), kept `tests/test_partitions.py`
rebalance and hand-off tests (6), `test_sim_a_1_to_n_call_killed_mid_call_leaves_exactly_its_new_children` (5).

---

## 8. Apps, UI and CLI

**Files:** `next/crates/ui` 450 (`lib.rs` 150: `Backend` trait, `Local`, `Cluster`; `http.rs` 300:
routes `/`, `/graph`, `/progress`, `/sql`, `/storage`, `/sample`, `/sizes`, `/source`;
`page.html` reused, not counted; estimate 449). `next/apps/fg` 872 (`main.rs` 3; `lib.rs`:
clap `Cli`, `Command`, handlers; no new flag). `next/apps/py` (`_native`) 1,287: lib 142,
arrow_ffi 64, client 377, runtime 172, actor 330 (the actor durability window), link 182 (the
hand-started TCP worker), workers 20; +33% over the first budget of 970, which had no share for
the actor window and the TCP worker. Signatures: `plan/signatures-runtime.md`.

**8.0** `Backend` is one `_native` class; `_native.Runtime(...)` (test mode) and
`_native.Client(...)` (cluster) are functions returning it, so today's call forms stay. It keeps
today's method names (`PY/client.rs:316-691`; list in `plan/signatures-runtime.md`). Changes:
`append`/`update`/`delete` return the version; `upload_bundle` is skipped when the client's
on-disk record per store has the hash; `submit` names the bundle by hash; `stored_recipes` is
one request; `sql(query, params, recipes)`; `gc(target)` sends `{target, retention}` (`retention` = the
process's `FG_RETENTION`, read in Rust as `PY/client.rs:672`; the Python signature stays
`gc(target)`) and returns the `Collected` keys; `drop`
takes any name of 5.56; `actor` → `ActorLink{call, stop, flush, detach}`; `put_blobs(paths,
hashes) -> list[str]` replaces the per-file `put_blob` (5.59; `put_blob_bytes` kept). One set
of pymethods serves both modes: the project-scoped methods are one dispatch,
`ProjectHost::call(method, args, body)`, which `server.rs` calls for a client connection and
test mode calls in process. Deleted:
`table_version`, `table_uri` (tests move to `fg.versions` and `p._runtime.store_uri`). Kept
`lib.rs` functions: `hash_bytes`, `referenced_tables`, `normalized_sql`, `type_conflict`,
`selects_id`, `cli`; one guarded entry turns panics into exceptions.

**8.1** UI scale: no O(rows) work per refresh; stats cached by version, sampled, labelled ≈.

**8.2** `fg gc [TARGET]` calls `gc {target, retention: FG_RETENTION}` (5.55); `fg sql`, the client and the ui send
catalog-only queries to the coordinator and other tables to a data node, by one function
(`fg_store::sql::catalog_only`), so the ui's `/source` query of `fg.jobs` reaches the
coordinator; `fg wait` shows `running` during a cancel.

**8.3** `_native` mirrors the protocol types (3.29); its atexit hook waits for catalog
transactions in flight (6.23).

---

## 9. Python package (`python/fieldgraph`, 5,452 lines)

Estimate from the signatures; +34% over the first budget of 4,082, which counted today's files
minus deletions but not their kept bodies: `worker.py` 1,396, `codec.py` 698, `project.py` 662,
`tensors.py` 483, `spec.py` 404 hold today's features unchanged (per-file reasons in
`plan/signatures-runtime.md` Part F).

**9.1** The public API of `__init__.pyi` is unchanged. Internal changes only: submit sends the
bundle by hash (`upload_bundle` first when the coordinator lacks it) and call-site pickles as
body rows; edits go to the coordinator (6.17); `p.gc(target)`, `p.drop(name)`; `fg.Batch` model
batches are never cut. Signatures: `plan/signatures-runtime.md`.

**9.2** Kept internal modules (names in `plan/signatures-runtime.md`): `project.py` (`Project`,
`Job`, `Result`); `graph/ops.py` (`Batch` with `max_items=32`, `max_wait_ms=50`; `Op`, `op`,
`graph`, `secret`); `graph/refs.py` (`Node`, `CallNode`, `ViewNode`, `OfNode`, `GraphNode`,
`Column`, `Value`, `Table`, `Writer`); `graph/spec.py` (`_named_twin`, `_same_call`: an op as a
column and inside a graph is one call, W1); `cache/keys.py` (`op_key` cached on disk);
`tables/codec.py`; `workers/worker.py` (`Worker`: one loop for worker processes and test mode,
`batch` modes Rows, Expand, Costs, Source, Stream); `workers/bundle.py`; `streaming/__init__.py`
(`Actor`, `Future`).

**9.3** `codec.unfit` raises for an int beyond int64 or beyond 2^53 beside floats, naming the
column; in a worker an unfit value is a row error naming the op (C8). `-> int` is Int64 and
`-> float` Float64; edits run `unfit` client-side; a computed value fails its row only:
`ValueError("<table>.<column>: <op> returned <value>, which <is beyond int64 | is beyond 2^53
next to floats>, for row <_id>")`; the worker writes the middle (it knows no table, column or
`_id`) and the node's `report_errors` adds the prefix and the suffix. C8 (backlog: "a clear
error at the first batch") is met at the first point that holds both the value and its limit:
the worker's batch for a value beyond int64 or beyond 2^53 next to floats in that batch; the
node's batch against the stored type (`LeaseSpec.outputs`, 5.12) for a value meeting a stored
Float64; only when the int and the floats come from different batches (other nodes, or a later
one) is take the first place both are seen, and the part fails alone with
`TypeConflict{table, column}` naming the column (5.12, 5.17). No value is ever stored with lost
precision and no job fails mid-run without naming the column and value.

**9.4** `op_key` maps `__file__`, its directory, `project_root` and `__name__` to `<file>`,
`<dir>`, `<root>`, `<module>`; `fg.ops` and `fg.calls` use one `op_key`. `path_hash` is keyed by
(absolute path, size, mtime_ns). A field annotated `dict[K, V]` (such as `extra: dict[str,
str]`) is a map holding only each value's own keys (today's annotated path, `py/tables/codec.py`
`_hinted`, `_to_arrow_value`); unannotated dicts with str keys keep today's struct over the
union of the keys (`docs/features/tables.md`, `_merge`). The reported `{type: dict}` entry is
the `type` column of the `.of(dict)` input row (a documented column of yield tables,
`docs/design.md:381-383`), a key the value had (signatures-runtime part F `encode_records`); its
fix is in the example, not the codec: `hf_recording` (`examples/speech/library/sources.py:87-88`)
also skips `type` (§10 "Docs to update after the rewrite", item 7). The dirty hash covers untracked
files. Test mode runs workers on threads of the client process, as today
(`docs/features/workers.md:279`, `py/workers/inprocess.py`; `PyWorkerPool` runs `Worker(link).run()`
on a thread over an in-process link, `TransportKind::Direct`), except a DDP call with ranks
> 1: thread ranks hang `all_reduce` (one `torch.distributed` group per process), so the test-mode
pool starts one `python -m fieldgraph.workers` child process per rank over a Unix socket, the
same worker loop and rank env (`RANK`, `WORLD_SIZE`, `LOCAL_RANK`, `MASTER_ADDR`, `MASTER_PORT`)
as on a node, killed with the call. A `Cancel` in test mode reaches `Worker.cancel`, never an
exit of the client. Test mode gives each call its own `random.Random` and
`numpy.random.Generator` through `contextvars`.

**9.5** `upload_bundle` and `submit` go back to back; an upload failure fails `submit`; the
client writes its bundle record only once it has a job id. `actor_open` follows the same rule:
the bundle goes back to back with it, `BundleMissing` makes one upload and retry, and the record
is written after the actor's first answered call.

New tests of 4.6–9.5 (open-fixes §3–§4): graph `test_diagram_marks_steps_current_data_behind_and_code_behind`,
`test_diagram_does_not_draw_cte_names`, `test_diagram_of_a_500_node_graph_takes_under_a_second`,
`test_a_diamond_through_an_unlisted_step_is_a_planning_error`; store
`test_blocking_two_parents_deletes_only_their_segments_and_runs_two_view_queries`,
`test_json_operators_read_a_string_column`, `test_disk_cache_never_exceeds_its_budget_while_blobs_wait`,
`test_moving_a_table_while_a_job_writes_it_is_refused`, `test_gc_of_project_a_keeps_the_version_project_b_read`,
`test_gc_during_a_long_job_keeps_its_input_versions`, `test_fg_tables_lists_every_writer_of_a_writers_table`,
`test_two_nodes_writing_one_new_blob_in_one_cycle_commit_one_row`, `test_recomputing_an_op_twice_keeps_its_cache_size`,
`test_postgres_catalog_keeps_every_row_of_5000_concurrent_appends`; coordinator
`test_a_node_that_stops_reading_holds_no_edit_and_is_declared_lost`,
`test_three_point_six_gpu_workers_on_two_gpus_place_two_and_queue_one`,
`test_switching_params_back_commits_the_earlier_rows_without_a_query`,
`test_a_new_call_without_resume_replaces_the_previous_jobs_yields_in_one_version`,
`test_a_rerun_after_an_append_counts_covered_rows_as_cached`, `test_ultradata_steps_run_on_a_fresh_store_in_any_order`,
`test_an_append_then_view_and_n_to_1_never_read_a_null_cell`, `test_running_a_yields_table_runs_its_call`,
`test_a_cached_reader_of_an_unstored_trainer_runs_nothing`, `test_a_value_read_by_an_unlisted_call_is_in_job_inputs`;
node `test_a_fully_cached_op_builds_no_env`, `test_a_worker_is_released_when_its_input_ends`,
`test_a_killed_node_leaves_no_worker_process`, `test_a_panicking_stage_fails_its_job_and_the_next_job_runs`,
`test_a_stopped_batching_queue_says_why`, `test_recomputing_a_1m_row_view_keeps_memory_flat`,
`test_a_gpu_call_reports_gpu_seconds`, `test_four_slow_batches_do_not_stall_the_other_workers`,
`test_ddp_with_more_ranks_than_rows_gives_rank_zero_a_row`, `test_a_failing_n_to_1_call_writes_one_error_row`,
`test_a_cluster_op_reads_its_secret`, `test_ddp_call_counts_its_rows_in`, `test_a_failing_column_keeps_a_sibling_one_to_n_table`;
python `test_an_int_op_returning_a_huge_int_fails_that_row_only`,
`test_an_op_reading_its_own_file_path_keeps_its_key_after_the_project_moves`,
`test_two_streaming_calls_in_test_mode_draw_independent_numbers`, `test_an_untracked_file_sets_git_dirty_hash`,
`test_extra_map_holds_only_given_keys`, `test_fg_calls_op_key_equals_fg_ops_key`, `test_ddp_all_reduce_in_test_mode_ends`,
`test_a_run_from_another_directory_finds_its_nodes`, `test_an_op_beside_its_graph_records_its_table`.

---

## 10. Feature map

Every item stays (no API, command or flag added or removed). Item → rule.
- **Module and op options:** `fg.project` 8.0, 6; `fg.op` shapes 7.3; `name=` 4.1, 5.31;
  `init=` 7.4; `batch=fg.Batch` 7.4, 6.31; `by=` 3.37, 6.31; `key="id"` 5.18, 6.7; `stream=` 7.3,
  4.4; `concurrency=`, `timeout=` 9.2, 7.3; `retries=` 7.3; `resume=` 7.17, 3.37; `@fg.graph`
  9.2; `fg.secret` 3.31 (`LeaseSpec.secrets`), 7.7.
- **Project:** `p.table` 5.21, 6.17; literal rows 5.44; several writers, `_source` 5.5; `store=`
  5.1, 5.66 (`copy_to`); `index=` 5.28; `doc=`, `disk_cache=` 3.33 `declare`, 5.3; `p.view` 4.1, 5.47,
  6.38; `p.worker` 7.4; `p.run` 6.10–6.24, 7.1; `follow=True` 3.36, 12; `refresh=` 5.19, 5.32;
  `keep=` (`PlanError::Keep*`, 4); `limit=` 4.3; job `name=`; `p.diagram` 3.33; `p.job`; `p.drop` 5.56; `p.gc`
  5.55; `p.sql` 3.33, 5.47; `p.get`; `p.actor` 3.33, 7.17.
- **Handles:** `Column`, `Table`, `Value`, `Op.__call__` 9.2; `Table.__delitem__` 3.33
  (`delete_recipe`, at once); `Table.of` 7.3 (`OfOp`); `append`/`update`/`delete` 6.17;
  `Table.result` 4 (`result_call_key`); `Job.id`, `status` 6.21, 6.25.1; `wait` 6.23; `cancel`
  6.25; `progress` 3.34; `logs` (poll `fg.logs`) 5.48; `pin` 5.55; `Actor`, `Future`,
  `ActorLink` 8.0; `Result` 9.2; `RecipeConflict`, `VersionGone`, `PermissionDenied` 2.1.
- **System tables and columns:** `fg.jobs`, `fg.ops`, `fg.recipes`, `fg.workers`, `fg.tables`,
  `fg.versions` 5.48, 5.51; `fg.calls`, `fg.errors`, `fg.logs` 5.1, 5.50; `fg.edges`,
  `fg.projects`, `fg.nodes` 5.48; `fg.calls` time split 5.50 (`CallTimes`, measured by `RowOp::run` around the unit's `call_rows`),
  `fg.calls.args`, `fg.calls.partition` 6.30; `fg.nodes.leases` 6.30; system columns 5.5; `FOR
  VERSION AS OF <job>` 6.19.
- **CLI** (`apps/fg/lib.rs`): `fg --version`; `fg server` 6; `fg node` (+ `--check`) 7; `fg
  worker start`/`stop`; `fg project rm`; `fg secret set`/`rm` 7.7; `fg sql` 8.2; `fg gc` 8.2, 6.2;
  `fg graph`; `fg wait` (exit 0 succeeded, 1 failed or cancelled, 2 still running, 3 partial);
  `fg ui` 8.1; `fg token create`/`revoke`; `fg store set`/`unset`; `fg share`; `fg update`.
- **Docs:** auth (kept, `auth/*`); batching 7.4; cache retention 5.55; execution 7.3, 7.10;
  graph (`describe`); partitions 6.26–6.34 (commit logs are replaced by publishes; the doc is
  rewritten at the swap); `benches/cluster_sim.py` with `--store local` (11.5); secrets 7.7
  (worker env strips `FG_*` and cloud credentials); sql 5.47, 6.38, 3.38 and 4.8 (system tables
  in continuous jobs); tables 5.5–5.27; transport 3 (`FG_LOG=fgp=trace`); ui 8.1; workers 7.4.
  Rewritten at the swap, as partitions.md: `docs/features/workers.md`'s client uploads that wait
  for `settle` (`:46`, `:508-511`) and the node → node `Batch` relay (`:23`, `:38`, `:339`),
  both deleted (3.33, 5.59).
- **Docs to update after the rewrite** (no feature changes; the text describes replaced
  mechanisms; one pass once the code is written, review-15 N4):
  1. `docs/features/workers.md:46-47`, `:508-511`: uploads no longer wait for `settle`; an
     `upload` replies after its `blob_rows` committed (3.33, 5.59).
  2. `docs/features/transport.md:15-16`: test mode now runs the worker protocol in process
     over `TransportKind::Direct` (3.36, 9.4), so `FG_LOG=fgp=trace` logs its messages; drop
     "opens no FGP connection, so it logs nothing".
  3. `docs/features/execution.md:136-137` ("Workers"): test mode is `PyWorkerPool` over an
     in-process link (`TransportKind::Direct`, 9.4), not a direct call into `inprocess.py`.
  4. `docs/features/partitions.md`: commit logs, `next_chunk` and rebuilding the catalog from
     logs (`:1-6`, `:28-34`, `:55-65`, `:84-` "Commit logs", `:215`) become publishes, leases and
     the restart rebuild from Lance (6.26–6.34, 6.33); `:311-315` as 6.46 says.
  5. `docs/features/workers.md:409-412` ("Failures"): no node commit log exists, so none is
     built at open; what a restarted node had not published is redone by the re-lease (6.27),
     and the catalog is rebuilt from Lance (6.33).
  6. `docs/features/workers.md:23`, `:38`, `:339`: the node → node `Batch` relay (above).
  7. Example, not a doc: `examples/speech/library/sources.py:87-88` `hf_recording` builds
     `extra` from every input key not starting with `_`, so the yield table's `type` column
     lands in it (`{type: dict}`, `~/fieldgraph-handoff/acceptance/C.md:109`); it also skips
     `type` (9.4, open-fixes 4g, test `test_extra_map_holds_only_given_keys`).
- **Env vars:** `FG_PROJECT`, `FG_TOKEN`, `FG_CLUSTER`, `FG_STORE`, `FG_CA` (fg, py);
  `FG_STATE_DIR`, `FG_LISTEN`, `FG_CATALOG`, `FG_PARTITIONS`, `FG_REJOIN_GRACE_MS`,
  `FG_HANDOFF_MS`, `FG_STORE_PROBE_MS`, `FG_STORE_SESSION_SECONDS` (server); `FG_NODE_DIR`,
  `FG_NODE_NAME`, `FG_NODE_LISTEN`, `FG_HOST_ID`, `FG_HOST_LABELS`, `FG_CACHE_ROOT`,
  `FG_DISK_CACHE`, `FG_PYTHON`, `FG_NO_CGROUP`, `FG_DOCKER_SOCKET`, `FG_KUBE_API`,
  `FG_WORKER_IDLE_MS`, `FG_SHM_DIR` (node); `FG_NODE_SOCKET`, `FG_WORKER_NAME` (worker);
  `FG_TRANSPORTS`, `FG_LOG`; `FG_COMMIT_INTERVAL_MS` (`Config`, 6.10); `FG_RETENTION` (5.55);
  `FG_SECRET_KEY_FILE`; `FG_SQL_FORMAT`; `FG_SQL_MEMORY` (new env var, 5.61; no flag); `FG_ICEBERG_CATALOG`, `FG_ICEBERG_WAREHOUSE`;
  `FG_TEST_MODES` (tests); `AWS_ENDPOINT_URL`, `AWS_REGION`; `FG_WORKER_*`, `FG_HOST_POLICY`,
  `FG_ARENA_BYTES`, DDP variables, `CUDA_VISIBLE_DEVICES` (processes); `LANCE_MEM_POOL_SIZE`,
  `MIMALLOC_*`/`MALLOC_*` (set by `fg node` for itself, stripped from workers);
  `LANCE_INITIAL_UPLOAD_SIZE` (8 MiB), `LANCE_UPLOAD_CONCURRENCY` (k), `LANCE_USE_VERSION_HINT=0`
  (set by `fg node` and `fg server` before any Lance call).

---

## 11. Request caps and steps per job

**11.1** Caps and symbols are req §6c (n nodes, D seconds, F fragments read, U caches probed,
X tables per cycle, c cycles, P_blob, T_out, T_in, E edges); the implementation makes no more.
Overrides: k_t = 1; no transaction file (a cycle is data + manifest = 2, 1 without data); a
node loss is a whole re-lease (n leases), not "+1 lease of its fragments"; rebalance adds
`Shrink`, the publish carrying `shrunk`, `Lease`, `Peers` (6.31); edits waiting on a cycle share it (6.17); the
pinned external view has no snapshot check (5 requests).

**11.2** Per job (store requests; steps: ½ message, 1 request; "data" = data step, "man" =
manifest ∥ tags):

| Job | Messages / store | Steps |
|---|---|---|
| A Rerun, nothing new | 2 / T_out + T_in + 1 | submit ½, man 1 (`calls_recent` records), `JobDone` ½ |
| B Pinned external view, rerun | 2 / as A | as A |
| C Boot, 1 row, warm node | 5 / 10–13 | submit ½, lease ½, input ∥ cache GETs 1 (0 with rows in the lease), publish ½, data 1, man 1, reply ½ |
| D 1,000 new rows | 4 + ⌈D⌉ / 10–13 + uncached pages | as C |
| E Speech, 1 node | ≈ 10 / 66 | submit ½, lease ½, publish ½, data 1 (19 files), man 1, reply ½ |
| F 3 ops on 3 nodes | 15 / 18 | submit ½, leases ½, input 1, push ½, push ½, publish ½, data 1, man 1, reply ½ |
| G Throughput | formula | submit ½, lease ½, tail GET 1, pages 1, last PUT 1 (+2 multipart), publish ½, data 1, man 1, reply ½ |
| H k blobs of 2 GB | + P_blob / k × (2 + ⌈S / 16 MiB⌉) | submit, lease, input, last part, complete, publish, `blobs.lance` data, its manifest, rows' man, reply |
| I Two writers | 2 + 2 + 2 + progress / 2 per cycle + caches + `fg.calls` | submit, leases, inputs, publishes, data, man, reply |
| J Trainer | + pushes, acks, a publish per checkpoint | submit, leases, input, push, last part, complete, publishes, data, man, yields data, yields man, reply |
| K Loop round | 1 push each way + fetch | push ½, fetch 1, push ½ |
| L Set-based view in a job | 0 / + 2 | + 1 dependent man |
| M Actor call | 1 / 4 per cycle | call ½, reply ½ |
| N Actor call, `resume=` | 3 / + 4 | call ½, publish ½, data 1, man 1, ack ½, reply ½ |
| O Edit | 1 / 2 (update 3) | request ½, data or deletion file 1, man 1, reply ½ |
| P Follow, per edit | 1 + notices + 1 / 2 + next cycle | edit 4 steps to the first read, 7 to durable output |
| Q Cancel (no gate) | 1 + n + n / X × 2 + T_out | cancel ½, `Cancel` ½, publishes ½, data 1, man 1, reply ½ |
| R Node lost | n leases / reads of committed state | grace, drain 0–2 cycles (2 CS each), re-lease ½, reads 1 (6.27) |
| S `p.sql` | 1 / GETs in parallel | query ½, column GETs 1, result ½ |
| T `FOR VERSION AS OF '<job>'` | 1 / as S | as S; `head{at: Job}` from the pinned manifest copy, + 1 GET when the copy is missing |
| U Catalog or fleet query | 1 / 0 | query ½, result ½ |
| V Actor first call, cold | ≈ 7 / 1 | start ½, call-log lookup 1, node call ½, reply relayed ½ ½ |
| W gc of one table | 1 / LIST + DELETEs | `p.gc` ½, LIST 1, DELETEs 1, reply ½ |
| X Upload of N files | chunks + ⌈N / 65,536⌉ `has_blobs` + 1 `blob_rows` / packs × 6 + 7 | `has_blobs` 1, last part 1, complete 1, `blob_rows` ½, data 1, man 1, reply ½, upload reply ½ (5.59) |

**11.3** Per-step counts already in the rules: cycle 6.13; id check 6.7; widening and
compaction 5 "Requests"; rebalance and hand-off 6 "Requests"; Pipe 3 "Requests".

**11.4** CPU budgets on the path at A (unmeasured; the open risk at A): first row 0.50 ms, done
0.79 ms, rerun 0.16 ms, hop 0.04 ms (allowed − network: 0.6 / 1.2 / 0.4 / 0.1). Code on these
paths makes no catalog query, no per-row allocation per request, and no extra await on a lock.

**11.5** Bench store per topology: A a local store whose own time is ≤ 30 µs per request; B moto
≤ 5 ms per sequential store step; `benches/cluster_sim.py --store local` (one tmpfs directory
bind-mounted into every simulated machine). The post-rewrite measurement checks both.

---

## 12. Known bugs and invariants → rules

| Item | Rule |
|---|---|
| dfcbad3 kinds; C8 ints | 5.16; 5.12, 9.3 |
| codec common types, pickle fallback | kept rules of `py/tables/codec.py` (9.2) |
| C1 edits to an editable table reach a stored view | `ViewOp` checks edited rows against the view's committed rows by row hash and `_pos` (kept, `E/stages/view.rs:1947`) |
| C2 follow deletes of a view with an expression `_id` | follow deletes carry full old rows; the view diffs by them (`follow.rs`) |
| C3, C4 LEFT JOIN, self-join | 5.47 |
| C5 reordered rows | diffs and row hashes include `_pos` |
| C6 literal tags; C7 editable reads | 5.44; 4.3 |
| W1 one call per (row, op); W2 unstored view once | 9.2; one `ViewOp` stage whose output edge feeds all readers (`skip_unread` kept) |
| backlog 2(b) edit order | 6.17, 3.36 |
| view `_id` uniqueness, view checks, empty view, capped inputs, follow at version 0 | kept: refused naming the `_id`; 4.1; created empty with schema; recomputed, never diffed; takes back no rows |
| system tables as live inputs of `follow=True` jobs (`docs/features/sql.md`) | 3.38 (rows from `Committed.added`), 4.8 (row-local streams, set-based refused at planning) |
| rebalance loses or repeats no unit (review-14 B1, B2) | 6.31 (only unread units given, nothing taken back, `shrunk` ordered before `lease_done`), 6.21, 7.5 |
| 4c.2 `store=False` view read by views | its readers read its edge, never the store |
| 4c.4 follow inputs | `fg.jobs.inputs` records the first read's version per table; each consumed `Committed` adds its version |
| 4c.6, 4c.17 | `declare` types `Any`/`ndarray`/`Tensor` columns (`AddColumns`); 5.47 |
| 4c.18-19, backlog 5a: reads out of `_pos` order | readers of a table with several producers read up to the lowest uncommitted range start across producers (`Committed.ranges`) |
| FRI 21 actor `resume=`; FRI 2, 32 carry cells | 7.17; 5.23, 5.18 |
| gc race on blobs; lost catalog rows; compaction vs delete | 5.41; 6.33, 5.55; 5.24, 5.26 |
| restarted node's publishes; FRI 34 unknown job | 6.26, 6.27; 6.5 |
| files PUT and never published; invariant 10 `_pos` reuse | 5.55; 5.53 |
| duplicate `_id` across nodes | 6.7 |
| FRI 3, 37 job refs; FRI 6, 14 one version per cycle; FRI 13 upsert; FRI 17, 47 cross-table order | 6.19; 5.33; 6.7; 6.15, 6.18 |
| FRI 16 concurrent first runs; FRI 33 upsert then delete; FRI 46 crash repeats rows in flight | 6.4; 5.34; 6.28 |
| invariant 38 cancel durable; 39 records before reply; 34 exactly once; 35 nothing hangs | 6.25.1; 6.21, 6.25.7; 6.6, 5.18, 6.27; 6.25.6, 6.27, 6.16 |
| invariant 51 locality | 6.30, 6.27 |
| external snapshots (UD072, LJ009) | 5.36, 6.38, 7.19 |
| open-fixes §3: C8 9.3; 4a diffs 5.64; 4c.9 5.65, 5.60; 4c.13, 4h F5 4.7; 4d.b 3 links, 6.26; 4f-A, 4f-I, 4h, 4i.2 5.61, 7.24; 4f-B 9.4; 4f-E, Rule 7, I18 6.39, 7.21; 4f-F 7.25; 4f-H 5.66; 4i.3 5.57; 4i.4–6 5.66, 9.4; 4i.7 5.44; 4i.11 5.62; C-SYS-013 7.26; Rule 6 4.6; FRI 4 6.43; FRI 25 6.41; FRI 26, 32 5.58; FRI 40 5.60; G16 5.59; UD015 5.63; UD002 6.41; US008 6.42; US002 7.23; UA091 2.1, 9.5 | as listed |
| I5 (op cache, coverage, placement; async ops) | 5.31–5.32, 5.36, 6.39, 9.2 |
| I7, Rule 10 (one `Pipe`; secrets and values in the lease; path and bulk connections) | 3.1–3.16, 3.31 |
| I8 (nothing waits forever) | 6.6, 6.26–6.27, 6.25, 3.8 (`STORE` deadline), 6.34 |
| I9 (a failed batch is split down to the failing row by the batcher; OOM split) | 7.3, 7.4 |
| I12 (bounded state; plans not stored) | 6.1, 6.3, 3.30 |
| Rule 4 (rows across producers in `_pos` order) | 6.15 (`DependsOn::Rows`), §12 row 4c.18-19 |
| Rule 12 (no hang; a writer that pauses says why) | 6.23, 3.8, 6.25.6, 5.3, 7.15 |
| RR invariants (one retry layer) | 3.7 |
| FRI 5, FRI 41 (contract 4, no old-store refusal; drop refusals) | 5.1, 5.56 |
| FRI 7 (`DuplicateId` across parts, nodes, edits, after compaction) | 5.18, 6.7, 5.26 |
| FRI 12 (`LiveLog` order) | 4.4 |
| FRI 22 (empty stored view; one version per cycle) | §12 row "empty view", 5.33 |
| FRI 24 (edits and deletes reach views) | 3.36, §12 rows C1, C2, C5 |
| FRI 35, FRI owner constraints (deadlines; bounded state and spill) | 3.8, 6.25, 6.34, 6.1, 7.15 |
| FRI 45 (no kernel setting changed; striping) | 3.14, 3.10 |
| FRI Lance limits (one transaction per table per cycle; one commit in flight) | 5.33, 6.10, 6.18 |
| FRI 10, FRI 44 (`_pos` from blocks, unique; `fg.calls.partition`) | 5.53, 3.35; 6.30 |

Tests that keep these rows (kept unless marked new): `test_edits_to_a_listed_editable_table_reach_a_stored_view`,
`test_follow_job_deletes_reach_a_view_whose_id_is_an_expression`,
`test_a_left_join_on_parent_keeps_parents_without_children`, `test_a_self_join_is_maintained_from_version_diffs`,
`test_reordered_rows_reach_a_view`, `test_literal_rows_switched_back_are_the_table`,
`test_editable_tables_inside_a_graph_that_a_continuous_job_reads_are_read_live`,
`test_follow_job_reads_an_unlisted_editable_table_live`, `test_ints_that_do_not_fit_their_column_are_clear_errors`,
`test_common_types_are_stored_natively_and_come_back_as_they_were`, `test_unknown_objects_and_mixed_columns_still_pickle`,
`test_an_op_inside_a_graph_runs_once_per_row`, `test_an_op_as_a_column_and_inside_a_graph_runs_once_per_row`,
`test_a_store_false_view_read_through_sql_is_computed_once`,
`test_a_streaming_view_with_a_repeated_id_from_two_arms_fails_naming_it`,
`test_annotations_declare_the_schema_of_a_first_row`, `test_a_retried_row_keeps_its_downstream_cells`,
`tests/test_sql.py::test_views_over_system_tables_stream_in_continuous_jobs` (`:1053`); new:
`test_a_set_based_view_over_fg_errors_in_a_continuous_job_is_refused_at_run`,
`test_a_follow_job_over_fg_calls_passes_each_record_once_across_a_calls_recent_move`,
`test_follow_job_inputs_name_every_version_it_read`,
`test_follow_job_never_shows_a_row_appended_while_it_settles_without_its_cells`,
`test_a_duplicate_id_from_two_nodes_fails_the_job`, `test_an_id_from_another_job_upserts`,
`test_a_publish_for_an_unknown_job_is_fenced`,
`test_a_part_of_a_fenced_generation_whose_wait_cannot_be_met_is_acked_none_and_redone_by_the_new_lease`,
`test_a_withdrawal_publish_that_overtakes_its_append_lands_after_it`,
`test_an_op_file_for_a_fragment_made_on_another_node_waits_for_its_append`,
`test_a_streaming_call_rewinds_to_its_last_committed_yield_after_a_re_lease`,
`test_a_coordinator_restart_replans_a_follow_job_from_jobs_json`,
`test_a_coordinator_restart_with_one_node_missing_releases_the_job_whole`,
`test_after_a_lost_catalog_transaction_restart_rebuilds_table_versions_of_an_edited_table_and_gc_keeps_its_files`,
`test_a_re_lease_commits_the_queued_parts_of_a_lease_that_already_ended`,
`test_coverage_of_a_fragment_made_in_the_job_is_recorded_by_its_lance_id`,
`test_one_node_running_two_stage_sets_of_a_job_routes_each_by_its_own_range`,
`test_a_cycle_mixing_two_jobs_tags_each_jobs_last_version`,
`test_a_restarted_coordinator_fences_old_generations_and_re_leases_running_jobs`,
`test_a_client_upload_commits_its_blob_rows_before_the_upload_returns`,
`test_commit_verifies_inline_transaction_without_transaction_file`,
`test_concurrent_hit_only_reruns_share_one_records_commit`. Deleted with old stores:
`test_a_store_keyed_by_an_earlier_release_computes_nothing`, `test_cells_kept_with_keep_by_an_earlier_release_stay_kept`.

---

## 13. Line budget

The budget is the estimate from the signature files (2026-11-25, each item's `[est N]`/`[~N]`
summed). Code lines without tests, as the first budgets counted.

| Part | Lines | First budget | Off | Reason (one line) |
|---|---|---|---|---|
| core | 1,065 | 1,161 | −8% | §2 file table (with `seal.rs`, moved in from the coordinator); reused budgets counted tests |
| protocol | 4,773 | 3,648 | +31% | the transport files keep every function today's features call (dial, relay, TLS, shm, streamed SQL, `DataConn`, `fetch_to`, `client_hello`); the lease types; sessions (3.9) |
| graph | 3,304 | 2,727 | +21% | `index.rs` keeps today's lookups and gains `stage_sets`; `diagram.rs` keeps the whole `fg graph` diagram |
| store | 9,757 | 9,504 | +3% | + `sql/json.rs` (5.61), store PUTs of 3.8a, commit errors of 6.13a, the `fg.calls` row builder kept from `SystemWriter` (5.50, +45); dedup savings pay for the rest |
| coordinator | 4,579 | 4,220 | +9% | one project-method dispatch, `jobs.json`, `nodes.rs` keeps the three files it replaces |
| node | 11,636 | 10,140 | +15% | kept worker, store-watch, update and DDP code; node-control handlers; declared code (7.27); `fg.calls` rows of computed units (5.50, +75) |
| ui | 449 | 450 | 0% | (+ `page.html` reused) |
| apps (`fg` 872, `_native` 1,287) | 2,159 | 1,883 | +15% | `_native`: 34 Python methods, the actor durability window, the hand-started TCP worker, the panic guard |
| **Rust total** | **37,722** | 33,733 | +12% | |
| Python | 5,452 | 4,082 | +34% | `worker.py` merges today's two loops (1,396 against 1,512 today), `tensors.py` copied as is, every check and error text kept; −20% on today's 6,816 |
| **Total** | **43,174** (benches ≈ + 40) | 37,815 | +14% | the dedup round (about −1,159) is in; the rest is kept features the first rows left out (history.md "Dedup fixes") |
