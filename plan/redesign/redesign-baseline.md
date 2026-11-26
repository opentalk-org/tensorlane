# Redesign step 0: baseline of the §4 speed cases (2026-11-24)

Measured once on current `main` with `benches/redesign_baseline.py` on the simulated
cluster (`benches/cluster_sim.py`): one `fg server` + Postgres, a moto S3 store, and
`fg node` machines, each in its own namespaces, on tc netem links at 10 Gbit.
- **Build:** debug (`target/debug/fg` and `_native.abi3.so`, both of 11:05).
- **Commit interval:** 10 s, main's node default (`apps/fg/src/lib.rs:606`).

How the numbers were taken:
- **Setup ran at 0.2 ms.** Loading rows and the first compute ran at 0.2 ms. Then the netem
  delay of every link was changed in place, and the case was measured at 0.2, 20 and
  150 ms in that order. TCP connections were therefore already open (warm).
- **Every link has the same RTT.** Node↔coordinator, node↔store and coordinator↔store all
  use it. The speed report used 150 / 170 / 20 ms instead.
- **The client is at half the RTT.** The client reaches the coordinator through a relay
  that crosses only the coordinator's link, so client↔coordinator is RTT/2.
- **The coordinator, the store and the client share core 0.** This is a 6-core box, and
  another agent ran small Python tests at the same time. The load column is the 1-minute
  load average of the invocation.
- **Floors** follow §4: compute + bytes / bandwidth + sequential RTTs × RTT. "×" is
  measured / floor at 150 ms.
- **Sequential RTTs are estimated, not counted.** They come from (T150 − T20) / 0.130 s;
  any client leg counts half.

## Results

All times are in seconds. "first" is `p.run` called until the op computed its first row (the
op returns `time.time()`). "done" is until `job.wait()` returned.

| Case | Rows | 0.2 ms | 20 ms | 150 ms | Floor 0.2 / 20 / 150 ms | × at 150 | Seq. RTTs (est.) | Load |
|---|---|---|---|---|---|---|---|---|
| 1. Boot, cold node, first job ever | 10 | first 0.40, done 0.94 | – | – | 3 RTT + op | – | – | 1.1 |
| 1. Boot, second job on the node (1 new row) | 1 | first 0.56, done 1.34 | first 1.09, done 2.71 | first 6.17, done 15.5 | 0.0006 / 0.06 / 0.45 | first 14×, done 34× | first 39, done 98 | 1.0–1.1 |
| 2. Rerun, nothing new | 10k | 0.56 | 1.15 | 6.47 | 2 RTT: 0.0004 / 0.04 / 0.30 | 22× | 41 | 1.0 |
| 2. Same | 100k | 0.56 | 1.07 | 6.46 | same | 22× | 41 | 1.3–1.7 |
| 2. Same | 1M | 0.29 | 1.04 | 6.35 | same | 21× | 41 | 1.0–1.3 |
| 2. Same, 1M loaded in 100 appends | 1M | 0.45 | – | 6.59 | same | 22× | – | 0.1–1.8 |
| 2. Rerun at 1B (**extrapolated**) | 1B | ≈ 0.3–0.6 | ≈ 1.1 | ≈ 6.4 | same | ≈ 21× | – | – |
| 3. 1,000 rows appended: first / done | 10k | 0.53 / 1.31 | 1.11 / 2.81 | 6.36 / 18.0 | boot + fragment read ≈ 4 RTT: 0.0008 / 0.08 / 0.6 | first 11×, done 30× | first 40, done 116 | 1.0–1.7 |
| 3. Same | 100k | 0.38 / 0.91 | 1.07 / 2.77 | 6.18 / 17.8 | same | 10×, 30× | 39, 115 | 1.3–1.7 |
| 3. Same | 1M | 0.39 / 0.77 | 1.10 / 3.04 | 6.12 / 16.0 | same | 10×, 27× | 39, 100 | 1.0–1.3 |
| 3. Same, 1M loaded in 100 appends | 1M | 0.45 / 0.94 | – | 6.66 / 16.9 | same | 11×, 28× | – | 0.1–1.8 |
| 3. The `t.append(1000 rows)` call alone | any | 0.02–0.06 | 0.42–0.45 | 3.0–3.2 | 1 RTT: 0.0002 / 0.02 / 0.15 | 21× | ≈ 21 RTT-equivalents | 1.0–1.7 |
| 4. One row through 3 ops on m1 → m2 → m3: done | 1 | 1.32 | 2.98 | 16.4 | boot + 3 one-way ≈ 4.5 RTT: 0.0009 / 0.09 / 0.68 | 24× | 103 | 0.7–0.9 |
| 4. Same, per stage: to op1 / op1→op2 / op2→op3 / op3→done | 1 | 0.66 / 0.05 / 0.05 / 0.57 | 1.46 / 0.18 / 0.29 / 1.04 | 7.53 / 0.81 / 0.73 / 7.33 | hop = 0.5 RTT: 0.0001 / 0.01 / 0.075 | hop 10× | hop ≈ 5 | 0.7–0.9 |
| 5. Throughput, cheap batched op (`v + 0`): cost per row | 50k vs 200k | 16.4 µs (61k rows/s) | 22.7 µs (44k rows/s) | 75.7 µs (13.2k rows/s) | ≈ 0.05 µs at every RTT (op 0.025 µs, ≈ 30 B per row at 10 Gbit) | ≈ 1,500× (330× at 0.2 ms) | ≈ 1.7 per 4096-row batch (inferred) | 0.4–0.6 |
| 5. Same: fixed cost per job | | 1.1 | 3.5 | 21.8 | 3 RTT: 0.0006 / 0.06 / 0.45 | 48× | 140 | 0.4–0.6 |
| 5. Same: wall time | 200k | 4.42 | 8.07 | 36.9 | ≈ 0.01 + 3 RTT ≈ 0.46 at 150 | 80× | – | 0.4–0.6 |

Notes on the cases:
- **Case 1: there is no warm worker on main.** Every job starts a new `default` worker:
  `fg.workers` shows a new `started` per job, and `alive = false` afterwards. So "second
  job" means a warm node (bundle uploaded, TLS up) with a cold worker. A cold node was
  measured only at 0.2 ms. At 150 ms it would also pay the first bundle upload and a new
  TLS handshake.
- **Case 2: the rerun time does not grow with rows** at 10k–1M, whether the table was
  loaded in one write or in 100 appends. The slope fits to about 0. The cost is a
  constant: about 41 sequential RTTs, plus 7 PUT, 13–16 GET and 8 HEAD to the store per
  rerun.
  - The 1B value assumes this stays flat. Only 1 and 100 fragments were measured, with the
    cached column on the same table.
  - §4's "Today" (the probe reads every row) does not show at these sizes in this shape.
  - The PUTs on a rerun with nothing new come from calls and job records.
- **Case 3: the first output is flat in N.**
  - At 0.2 ms the append job's GETs rise from 47–57 at one fragment to 94 at 100 fragments.
  - At 150 ms the 100-fragment table costs +0.5 s to the first output and +0.9 s to done.
- **Case 4: placement was checked in `fg.workers`.** w1 ran on m1, w2 on m2 and w3 on m3.
  Each hand-off costs about 5 RTT, against the floor's half RTT. The time before op1 and
  the tail after op3 are each about 7.5 s at 150 ms.
- **Case 5: the per-row cost grows with RTT** (16 → 23 → 76 µs per row). The extra cost
  from 20 ms to 150 ms is (75.7 − 22.7) µs × 4096 ≈ 0.22 s per 4096-row batch, about
  1.7 RTT. This is inferred from the slope, not counted in logs. It means the throughput
  is bound by latency, not by bandwidth or compute.
  - The network carried about 700 B per row, summed over both ends of each link, so about
    350 B per row actually crossed the wire. The logical data is about 30 B per row.
  - The op itself takes 5 ms in-process for 200k rows.
  - A release build would lower the 0.2 ms slope; that was not measured.
- **No case hit the 120 s timeout.** The largest setup was 1M rows in 100 appends: 22 s to
  load and 17 s for the first compute at 0.2 ms.

## Where the time goes

**Throughput at 150 ms, 50k rows, `FG_LOG=info`** (`throughput 50000 150`, run as the
project's first job at 150 ms). The total was 27.6 s.

| From → to | Seconds | What the log shows |
|---|---|---|
| `p.run` → job submitted | ≈ 4.4 | client side; this run includes the first bundle upload: `blobs.lance` created, plus an index |
| submitted → leased on m1 | 1.3 | coordinator planning; `cache/ident0.lance` loads that fail (it does not exist yet) |
| leased → input read (FilteredRead of 50,000 rows) | 5.6 | node opens `t.lance` and probes `cache/ident0.lance` 3 times (each fails, since it does not exist yet) |
| input read → `calls` and `cache` datasets created | 4.2 | compute and batches; loads of `system/calls.lance` |
| → commits: `calls` Overwrite, `t` Merge, `cache` Overwrite, `calls` CreateIndex | 2.4 | 4 Lance commits, each a manifest PUT and a version check |
| → BTree index trained on the 50,000 cache keys, manifest | 7.9 | index build on the cache table, on the critical path |
| → job finished | 1.7 | |

The store requests for this job were 29 PUT, 56 GET and 10 HEAD.

**Boot at 150 ms, 1 new row, `FG_LOG=info`.** This run took 7.96 s to the first row and
17.6 s to done. That is slower than the table's 6.2 / 15.5, because this sim went straight
from 0.2 ms to 150 ms.

| From → to | Seconds | What the log shows |
|---|---|---|
| `p.run` → job submitted | 1.56 | client planning and submit (client↔coordinator at RTT/2) |
| submitted → started → leased on m1 | 1.95 | coordinator opens the table's BTree index on the store |
| leased → first row computed | 4.45 | partition call starts, FilteredRead of the new row, loads `cache/stamp.lance`, opens and loads the BTree index again |
| first row → commits of `t`, `cache/stamp`, `calls` | 2.6 | Lance writes and manifests |
| → partition finished | 2.6 | |
| → second `calls.lance` commit | 2.7 | |
| → job finished in the catalog | 1.7 | |

The same pattern holds in every case:
- about 40 sequential RTTs before the first row;
- about 60 more after it, for commits, index builds and the job's end;
- each store step is a Lance open, an index load or a manifest step, which is a chain of
  sequential GETs and HEADs.

Not measured:
- a cold node at 20 and 150 ms (it adds the first bundle upload and a new TLS handshake);
- the time until the output is visible to a reader (only "first computed" and "done" were
  measured);
- a release build;
- more than 100 fragments;
- the speech and TTS rows of §4.
