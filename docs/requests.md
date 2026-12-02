# Requests and round trips per action

Status: plan, 2026-11-30. This file is the one place for request counts and sequential round trips. Count tests read their expected values from the tables below by the `id` column ([Tests](#tests)). Gaps in the code are figures read from the code at 4f984972 plus work in progress, not measurements. The count tests pin them.

## Method

**The baseline is a plain script.** For each action, a hand-written Python script does the same useful work against the same bucket. It uses boto3 for S3/R2 and pyarrow for Parquet. Wherever it must record state (heads, an `_id` index, cache keys, checkpoints), it uses one database: `sqlite3` on local disk in local rows, Postgres on the LAN in cluster rows. Inside one process, the script caches what it has read (footers, its index), just as fieldgraph's head cache does.

**Hops.** One RTT is 150 ms, and a one-way hop counts ½. These hops each cost 1 RTT:
- client ↔ coordinator;
- coordinator ↔ node;
- node ↔ store;
- coordinator ↔ store;
- client ↔ node (actors and blob peers).

A worker sits on its node's unix Link, at 0 RTT. The catalog is local to the coordinator (SQLite, or Postgres on its LAN), so a transaction costs 0 RTT. A remote Postgres adds +1 to every transaction and fact phase, outside the minimum. In local mode, client, coordinator and node share one process, so only store hops count. They count as written for a remote store, and are 0 on local disk.

**Not counted as RTT.** Compute and the commit interval are separate terms. The speed suite derives RTTs as `(t₁₅₀ − t₀) / 150 ms` from one run at 0 ms and one at 150 ms, which cancels both terms. Rows marked `+ interval` also subtract the coordinator's recorded round wait (part arrival to round start): the two runs wait on different phases of the interval. Connection setup (TCP + TLS 1.3, 2 RTT, the same for Link, S3 and Postgres) is charged once, to `open`. Every other row assumes warm connection pools.

**Requests**, counted exactly:
- `G` is a ranged GET. `H` is a HEAD. `L` is a LIST page of 1,000 keys; pages are sequential.
- `P` is a PUT. A multipart upload counts its n parts + 2 (create, complete).
- `D` is a DeleteObjects call of ≤ 1,000 keys.
- `tx` is a catalog write transaction.
- `M` counts the Link messages between coordinator and node, by kind: Grant, Part, Ack, Notice, Fence. Client calls are the RTT column. Worker messages are always `2⌈N / max_items⌉` and are not listed.

**States.**
- *Warm* means:
  - the coordinator's head cache holds manifests (with inline deletion vectors), fragment footers and key-map footers (fence keys);
  - grants and notices carry the footers a node needs;
  - disk caches hold Bloom blocks and key-map pages, but not data pages.
- *Local* rows act in the process that ran the fixture's `y`. It holds the files of at most 1 MiB that it read whole, the newest 64 (contracts.md #23), so a `.local` row reads `t`'s data file `f1` at 0 G, though not the cell run `y`'s lease wrote. A `.cluster` row reads it on the coordinator.
- *Cold* means the disk caches are empty. The extra cost is in the `cold` column.
- A coordinator restart is its own row.

**Fixture (exact counts).**
- Table `t`: N = 100 rows in F = 1 fragment (≤ 1 MiB), user `_id`, column `x`.
- Op `y = f(x)`: 1→1, `max_items=1`, stored (C = 1 computed column). After the first run there is R = 1 cache run.
- One node. The commit interval is longer than the test deadline, so exactly one round runs, at job end.
- `round.multi` commits k = 3 tables, three views of `t`. `restore` has k = 2 tables (`t`, `fg.calls`) and m = 1 round newer than the snapshot, holding 2 files. `gc` has 10 dead files. `sql.stream` reads S = 64 MiB in F = 8 fragments.
- A target cell holds only the fixture's counts. Formulas over N, F, R, C, k, m and S are in the minimum or gap cell.

**Records.** A job's round writes a `fg.calls` fragment and the `fg.calls` manifest: `+2 P` per round, shared by every table in it (core-model §2 "Call records"). Every `run.*` row counts them. Their rows are one more Part of the lease (K9: a Part per table, contracts.md §8.19), so `+1 M`; the round's one Ack covers all of a lease's Parts. Edits write none.

**Columns.**
- *plain* gives the plain script's requests · sequential RTT.
- *minimum* gives the least fieldgraph can do and still keep durable commit, versions, cache records, fencing and lineage. Its hops: `→` is sequential, `‖` is parallel.
- *target* gives the design's requests, then RTT as `min / target`.
- *gap* explains any difference between target and minimum, and any difference from plain.

## Project and editable tables

| id | plain | minimum (hops) | target | RTT | cold | gap |
| --- | --- | --- | --- | --- | --- | --- |
| `open.local` | 0 · 2 | connect 2 → GET ‖ PUT (`If-None-Match`) of the root marker `_fieldgraph.json` 1; tx: the node's `fg.nodes` row | G1 P1 tx1 | 3 / 3 | — | +1 vs plain: one project per root. One host per store is this machine's `host.lock` and the catalog is on this machine (contracts.md #29), so local mode takes no `_coordinator.lock` and reads no `head.json` |
| `open.cluster` | 0 · 3 | connect 2 → `Open` (token, project, version) 1 | — | 3 / 3 | — | none; Postgres auth is the same hop |
| `table.create.local` | P1 · 1 | fragment PUT ‖ manifest PUT 1; tx | P2 tx1 | 1 / 1 | — | +1 P vs plain: a Lance version that opens without fieldgraph |
| `table.create.cluster` | P1 · 2 | submit 1 → fragment ‖ manifest 1 | P2 tx1 | 2 / 2 | — | as above |
| `edit.append.local` | P1 · 1 | `_id` probe 0 ‖ fragment PUT ‖ manifest PUT 1 | P2 tx1 | 1 / 1 | +1 · G R | cold: the probe must finish before the manifest (upserts delete) |
| `edit.append.cluster` | P1 · 2 | submit 1 → as local 1 | P2 tx1 | 2 / 2 | +1 · G R | none |
| `edit.update.local` | G1 P1 · 2 | probe 0 → take row ‖ C carried cells 1 → fragment ‖ C runs ‖ manifest 1; G(1+C) P(2+C) | G1 P3 tx1 | 2 / 2 | +1 · G 2R | +C G/P vs plain: kept cells move with the row. G C: the row's `f1` is held (States) |
| `edit.update.cluster` | G1 P1 · 4 | submit 1 → as local 2 | G2 P3 tx1 | 3 / 3 | +1 · G 2R | plain needs its index lookup (+1) |
| `edit.delete.local` | 0 · 0 | probe 0 → manifest PUT, inline deletion vector, 1 | P1 tx1 | 1 / 1 | +1 · G 2R | +1 vs plain: versioned delete. Taking the old row (core-model §3 counts it) is needed only when a live set view reads `t` |
| `edit.delete.cluster` | 0 · 1 | submit 1 → as local 1 | P1 tx1 | 2 / 2 | +1 · G 2R | as above |
| `table.sync.local` | P1 · 1 | read stored literal 1 (G F) → read carried cells of the suffix 1 (G C) → fragment ‖ runs ‖ manifest 1 | G1 P3 tx1 | 3 / 3 | — | +2 vs plain: the script keeps per-row hashes in its database. Fieldgraph keeps no per-row coordinator state. G C: the stored literal `f1` is held (States) |
| `table.sync.cluster` | P1 · 3 | submit 1 → as local 3 | G2 P3 tx1 | 4 / 4 | — | as above |
| `table.op.cluster` | 0 · 1 | submit 1 → bundle pack PUT 1 (the code of every op it reaches, once) | P1 | 2 / 2 | — | +1 P vs plain: run history holds the code; a run of the table then ships none |
| `table.same.local` | 0 · 0 | literal digest in the catalog: 0 (target reads G F) | — | 0 / 0 | — | an unchanged literal is found by reading it (flag D9): here the held `f1` (States); a literal this process did not read costs +F G and +1 RTT |
| `table.same.cluster` | 0 · 1 | submit 1 | G1 | 1 / 2 | — | as above |

## `p.run` and jobs

Cluster hops of a cold run:
1. submit ½;
2. grant ½;
3. node reads input 1;
4. compute;
5. cell-run PUT 1;
6. publish ½;
7. round PUT 1 (manifests ‖ records);
8. notice ½.

That is 5 RTT. `p.run` returns the job id after 1 RTT. In local mode only steps 3, 5 and 7 cost RTT.

| id | plain | minimum (hops) | target | RTT | cold | gap |
| --- | --- | --- | --- | --- | --- | --- |
| `run.submit.local` | 0 · 0 | plan from the catalog and head cache; tx (job, recipes, generation, blocks, ids) | tx1 M1 | 0 / 0 | — | none |
| `run.submit.cluster` | 0 · 0 | submit 1 | tx1 M1 | 1 / 1 | — | +1 vs plain: the coordinator holds the plan |
| `run.cold.local` | G1 P1 · 2 | read 1 → f → cell-run PUT ‖ records 1 → records manifest 1 | G1 P3 tx2 M4 | 3 / 3 | — | +1 RTT vs plain: durable versioned commit. `t`'s round adds only a cell run, so it writes no manifest and its edits ride the records manifest (contracts.md O-D1, #23) |
| `run.cold.cluster` | G1 P1 · 3 | steps 1–8 | G1 P4 tx2 M4 | 5 / 5 | — | +2 vs plain: placement and one commit point |
| `run.warm.local` | 0 · 0 | coverage decides at the coordinator; no lease | tx1 | 0 / 0 | — | none |
| `run.warm.cluster` | 0 · 1 | submit 1, whose reply carries the terminal state | tx1 | 1 / 1 | — | none |
| `run.1pct.local` | G1 P1 · 2 | coverage skips `f1`; read `f2` 1 → probe R runs 0 → f → PUT 1 → round 1 | G1 P3 tx2 M4 | 3 / 3 | +1 · G R | plain rereads and rehashes all N rows (same RTT, N× bytes); P as `run.cold` |
| `run.1pct.cluster` | G1 P1 · 4 | steps 1–8 + probe | G1 P3 tx2 M4 | 5 / 5 | +1 · G R | plain probes its cache table (+1); a rerun of unchanged code ships no bundle (stored once, at `run.cold`) |
| `run.chain.local` | G1 P1 · 2 | read 1 → f → g in one lease → 2 runs ‖ 1 → round 1 | G1 P4 tx2 M4 | 3 / 3 | — | as `run.cold`; a cross-node edge adds ½ and no round |
| `run.chain.cluster` | G1 P1 · 3 | steps 1–8 | G1 P5 tx3 M4 | 5 / 5 | — | as above; `g` lives in the module `run.cold` shipped, so its bundle is stored. +1 P and +1 tx: two cold workers put the job's first round over 2 s after its submit, so the submit's rows go to the edit log first (contracts.md #16) |
| `run.fanin.local` | G2 P1 · 2 | read `a` ‖ `b` 1 → f → fragment PUT 1 → round 1 | G2 P4 tx2 M4 | 3 / 3 | — | none beyond `run.cold` |
| `run.fanin.cluster` | G2 P1 · 3 | steps 1–8 | G2 P4 tx2 M4 | 5 / 5 | — | as above |
| `run.first.local` | G1 P1 · 2 | read first page 1 → batch → PUT 1 → round 1 | G1 P3 tx2 M4 | 3 / 3 + interval | +1 · G R | the first part waits for the interval; min has none (flag D4); P as `run.cold` |
| `run.first.cluster` | G1 P1 · 3 | steps 1–8 | G1 P4 tx2 M4 | 5 / 5 + interval | +1 · G R | as above |
| `job.wait.local` | 0 · 0 | in process | — | 0 / 0 | — | none |
| `job.wait.cluster` | 0 · 0 | ½ after the last commit, or 1 after the job ended | — | 1 / 1 | — | +1 vs a synchronous script |
| `job.progress.local` | 0 · 0 | counters in coordinator memory | — | 0 / 0 | — | none |
| `job.progress.cluster` | 0 · 1 | 1 | — | 1 / 1 | — | none |

## SQL and `get`

| id | plain | minimum (hops) | target | RTT | cold | gap |
| --- | --- | --- | --- | --- | --- | --- |
| `sql.small.local` | G1 · 1 | footers from the head cache; data pages ‖ cell runs 1; G F(1+C) | G1 | 1 / 1 | — | +C G: a computed column lives in its cell runs until compaction folds them. G C: `f1` is held (States) |
| `sql.small.cluster` | G1 · 1 | query 1 → pages 1 | G2 | 2 / 2 | — | +1 vs plain: queries run beside the head cache, and clients hold no store credentials |
| `sql.stream.local` | G8 · 1 + S/bw | first batch as `sql.small`; then ranges ≤ 8 MiB, pipelined; G F(1+C) with S = 64 MiB, F = 8 | G16 | 1 / 1 | — | none; throughput is `scan_and_sql_reach_read_floor` |
| `sql.stream.cluster` | G8 · 1 + S/bw | query 1 → pages 1, streamed on credit | G16 | 2 / 2 | — | as `sql.small` |
| `sql.id.local` | G1 · 1 | `_id` probe 0 → take row ‖ its cells 1; G(1+C) | G1 | 1 / 1 | +1 · G 2R | +C G: cells are stored once. G C: `f1` is held (States) |
| `sql.id.cluster` | G1 · 2 | query 1 → as local 1 | G2 | 2 / 2 | +1 · G 2R | none |
| `sql.index.local` | G1 · 1 | `index=` key map, as `_id` | G2 | 1 / 1 | +1 · G 2R | none: a define writes `f1`'s `index=` run as a lease does; the cold probe reads that run's tail by one GET, then the take reads `f1` (≤ 1 MiB) whole by one GET (contracts.md #23) |
| `sql.index.cluster` | G1 · 2 | as `sql.id` | G2 | 2 / 2 | +1 · G 2R | none |
| `get.local` | G1 · 1 | `_pos` and `y` pages ‖ cell runs 1 | G1 | 1 / 1 | — | as `sql.small` |
| `get.cluster` | G1 · 1 | 1 → 1 | G2 | 2 / 2 | — | as `sql.small` |

## 1→N and streams with `resume=`

The fixtures are:
- `expand`: 10 parents × 10 children.
- `archive`: one 40 GB tar; the first child becomes visible with its chunk (≤ 1,024 rows or 8 MiB).
- `resume`: one stream over `t` with a checkpoint every 10 rows.

| id | plain | minimum (hops) | target | RTT | cold | gap |
| --- | --- | --- | --- | --- | --- | --- |
| `expand.cold.local` | G1 P1 · 2 | read 1 → f → child fragment 1 → round 1 | G1 P4 tx2 M4 | 3 / 3 | — | as `run.cold` |
| `expand.cold.cluster` | G1 P1 · 3 | steps 1–8 | G1 P4 tx2 M4 | 5 / 5 | — | as `run.cold` |
| `expand.archive.local` | G1 P1 · 2 | blob location 0 → range GET 1 → chunk → pack ‖ fragment 1 → round 1 | G1 P5 tx2 M4 | 3 / 3 + chunk | +1 · G 2 | the chunk bound keeps parts bounded; a zip adds +1 (central directory) on both sides |
| `expand.archive.cluster` | G1 P1 · 3 | steps 1–8 | G1 P5 tx2 M4 | 5 / 5 + chunk | +1 · G 2 | as above |
| `resume.rerun.local` | 0 · 0 | F3 and F4 from the catalog: every link hits | tx1 | 0 / 0 | — | none |
| `resume.rerun.cluster` | 0 · 1 | submit 1 | tx1 | 1 / 1 | — | none |
| `resume.append.local` | G2 P2 · 2 | checkpoint GET ‖ new rows 1 → yields ‖ checkpoint pack 1 → round 1 | G2 P5 tx2 M4 | 3 / 3 | — | +1 vs plain: durable link record |
| `resume.append.cluster` | G2 P2 · 3 | steps 1–8 | G2 P5 tx2 M4 | 5 / 5 | — | as above |
| `resume.edit.local` | G2 P2 · 2 | F4 takes the deleted `_pos` 1 → checkpoint ‖ input from link j 1 → PUT 1 → round (voids inline) 1 | G3 P5 tx2 M4 | 4 / 4 | — | +1 vs plain: positions of deleted rows; the script keeps chunk hashes per row range |
| `resume.edit.cluster` | G2 P2 · 4 | submit ½ → take 1 → steps 2–8 | G3 P5 tx2 M4 | 6 / 6 | — | as above |

## Live paths, blobs and actors

| id | plain | minimum (hops) | target | RTT | cold | gap |
| --- | --- | --- | --- | --- | --- | --- |
| `follow.append.local` | P2 · 2 | append PUTs 1 → node reads `f2` 1 → f → PUT 1 → round 1 | G1 P5 tx2 M5 | 3 / 4 + interval | — | +1: notices carry refs, not the rows the coordinator just wrote (flag D5). P as `run.cold`: `t`'s round adds only a cell run, so its edits ride the records manifest (D1). +1 M: the append's fragments are named in a notice before its manifest commits (contracts.md #23 `Notice::accepted`) |
| `follow.append.cluster` | P2 · 5.5 | ½ → 1 → notice ½ → 1 → PUT 1 → publish ½ → round 1 → notice ½ | G1 P6 tx2 M4 | 5 / 6 + interval | — | as above |
| `follow.views5.local` | G1 P5 · 2 | as `follow.append`; Z-set deltas pass 5 views in memory; one round commits all 5 | G1 P15 tx2 M16 | 3 / 4 + interval | — | as above; a cross-node hop adds ½. P: `follow.append`'s 5 + a fragment ‖ manifest per view (each `y + i` is new data). M: a Part per written table (2 + 5) and the round's Ack per lease (each view is a lease of its own, 1 + 5), + 3 Notices (2 rounds, and the append's `accepted` as in `follow.append`) |
| `follow.views5.cluster` | G1 P5 · 5.5 | as `follow.append` | G1 P16 tx2 M14 | 5 / 6 + interval | — | as above |
| `blob.cached.local` | 0 · 0 | worker → node disk cache | — | 0 / 0 (< 1 ms) | — | none |
| `blob.cached.cluster` | 0 · 0 | as local | — | 0 / 0 (< 1 ms) | — | none |
| `blob.peer.cluster` | G1 · 1 | node → announcing node 1 | — | 1 / 1 | — | none |
| `blob.cold.local` | G1 · 1 | location 0 → range GET ≥ 256 KiB 1 | G1 | 1 / 1 | +1 · G 2 | cold: hash → (pack, off, len) is a key-map probe (flag D3) |
| `blob.cold.cluster` | G1 · 1 | as local, on the node | G1 | 1 / 1 | +1 · G 2 | as above |
| `blob.stat.local` | H1 · 1 | the size is in the location entry | — | 0 / 0 | +1 · G 2 | none |
| `blob.stat.cluster` | H1 · 1 | as local | — | 0 / 0 | +1 · G 2 | none |
| `actor.call.local` | 0 · 0 | in process → worker | — | 0 / 0 | — | none; the log commits in rounds, off the reply path |
| `actor.call.cluster` | 0 · 1 | client → node 1; 64 calls pipelined | — | 1 / 1 | — | none |
| `actor.ckpt.local` | P1 · 1 | checkpoint pack PUT 1 → round PUT 1 | P5 tx1 M3 | 2 / 2 | — | +1 vs plain: the link is durable before the reply. M: the log's Part, the records' Part (Records) and the Ack |
| `actor.ckpt.cluster` | P1 · 3 | ½ → PUT ‖ publish 1 → round 1 → ½ | P5 tx1 M3 | 3 / 4 | — | +1: publish waits for the PUT (risk 9 decides) |

## Commit, recovery and maintenance

| id | plain | minimum (hops) | target | RTT | cold | gap |
| --- | --- | --- | --- | --- | --- | --- |
| `part.durable.local` | P1 · 1 | data PUT 1 → round PUT 1 | P4 tx1 M2 | 2 / 2 | — | +1 vs plain: versioned commit |
| `part.durable.cluster` | P1 · 2 | PUT 1 → publish ½ → round 1 | P4 tx1 M2 | 2.5 / 2.5 | — | ≥ 80% of 2; a D-hop chain is the same, and its last hop is durable |
| `round.multi.local` | 0 · 0 | k manifests 1; one tx; P(k) M(2k), and + 2 P of records (‖) when its jobs call a worker | P3 tx1 M6 | 1 / 1 | — | +1 vs plain: manifests per table. The k tables are views, which write no records (§Shape matrix "Records") |
| `round.multi.cluster` | 0 · 1 | as local | P3 tx1 M6 | 1 / 1 | — | none |
| `node.loss.cluster` | G1 P1 · 3 + detect | lease expiry → Fence ½ → relet ½ → read to V 1 → PUT 1 → publish ½ → round 1 → notice ½ | G1 P4 tx2 M5 | 5 / 5 + detect | — | none; the consumer's return to the live tail adds 1 round |
| `restore.local` | 0 · 0 | lock ‖ GET `head.json` 1 → snapshot 1 → LIST round log 1 → GET newer rounds 1 | G5 L4 H1 P1 tx2 | 4 / 5 + TTL | — | a fresh `fg server`'s restore, so it takes the lease and reads `head.json` (#29 drops them only from `open.local`). contracts.md #36: lease ‖ `head.json` ‖ `snapshots/latest` 1 → LIST edit log ‖ LIST `tables/` ‖ each table's `_versions/` LIST ‖ its head manifest 1 → the newer manifests (sized by their LIST, no HEAD) 1 → HEAD each adopted data file 1 → its `_pos` GET for the block counter 1; then the round's commit ‖ one transaction raising the counters. G(2 + tables with a head + m + adopted data files) L(2+k) H(adopted data files) tx(m+1). The round's cell run has no manifest (D1), so restore does not adopt it (core-model §7) and HEADs only `fg.calls`' fragment. The HEADs check that an adopted round's files landed, because edits PUT data ‖ manifest (D11). Min is L1 with one round log (flag D6). TTL only if the old owner did not release |
| `restore.cluster` | 0 · 1 | Postgres is durable; lock PUT 1 | P1 | 1 / 1 + TTL | — | none |
| `gc.local` | 0 · 0 | dead files from catalog records, orphans from granted id ranges → DeleteObjects 1 | D1 tx1 | 1 / 1 | — | D⌈dead/1000⌉ L0; never LIST: 50M objects would be 50k sequential pages (flag D8). G0: a round whose manifest names a deletion file not held inline raises its table's counter, so the sweep reads only manifests below it (here none: the 10 vectors are inline) |
| `gc.cluster` | 0 · 0 | grant ½ → tx → delete 1 → publish ½ | D1 tx1 M3 | 2 / 2 | — | plain uses a lifecycle rule |
| `compact.local` | G8 P1 · 2 | 8 fragments ‖ cell runs 1 → fragment ‖ folded run 1 → manifest 1 | G9 P3 tx1 M3 | 3 / 3 | — | +1 vs plain: one-transaction swap. G 1 + 8: the 7 fragments `y`'s runs read whole are held (States); the update's fragment and the 8 cell runs are not |
| `compact.cluster` | G8 P1 · 3 | grant ½ → as local 3 → publish ½ | G16 P3 tx1 M3 | 4 / 4 | — | none |

## Shape matrix

One row per op shape, for `tests/test_requests_matrix.py` (docs/tests.md "Request matrix"). Each row is one `p.run(target).wait()` on a moto S3 store, unless the row says otherwise.

- **Fixture.** Table `t` has 100 rows in one fragment, with columns `x`, `k` (3 values) and `pad` (10 kB). Table `s` has 10 rows. There is one commit round, at job end. Caches are warm.
- **Requests.** `C` counts client → coordinator requests: `run` and `wait` are C2. G, P, H, L and D are counted by the store. Catalog transactions and Link messages are counted only by the Rust tests above.
- **RTT.** Local is the longest chain of store requests that do not overlap. Cluster adds one RTT per client request. That sum equals the hop sum of `run.cold.cluster`, because the grant and publish half-hops overlap the client's `wait`. Actor calls (client → node) and other half-hops are timed by the speed matrix.
- **Records.** Every job round that calls a worker writes `+2 P` of `fg.calls` records, as above; SQL views call none. A value of at most 4 KiB rides in its catalog row and needs no pack.
- **Code.** Each run ships new code, so the bundle PUT (`+1 P`) is counted once per run. A table defined by an op (`p.table(name, op(...))`: `expand`, `stream`, `expand_stream`, `source`, `ranks`, `by`, `loop`) uploads its bundle when it is defined, so the definition carries that PUT and the run's act does not; a column assigned by an op (`t[c] = op(...)`) ships it with the run, where it runs in parallel with the first read. The process that uploaded it reads it from its disk cache, and a cluster node gets it from the coordinator over its link, so it costs no GET and no RTT. SQL views have no bundle, and neither does an append under a running job.

| id | plain | minimum (hops) | requests | RTT local / cluster | gap |
| --- | --- | --- | --- | --- | --- |
| `shape.row` | G1 P1 · 2 | read `t` 1 → f → cell run 1 → records 1 | C2 G1 P4 | 3 / 5 | +1 vs plain: durable versioned commit. |
| `shape.expand` | G1 P1 · 2 | read 1 → f → child fragment 1 → child manifest ‖ records 1 | C2 G1 P4 | 3 / 5 | as `expand.cold` |
| `shape.reduce` | G1 · 1 | read 1 → f → records fragment 1 → its manifest, with the value row (≤ 4 KiB, inline) 1 | C2 G1 P3 | 3 / 5 | +2 vs plain: records are two hops, the data file and then the manifest naming it, as in `shape.row`, whose cell run rides beside the data file |
| `shape.stream` | G1 P1 · 2 | read 1 → f → fragment 1 → manifest ‖ records 1 | C2 G1 P4 | 3 / 5 | +1 vs plain: records and a manifest |
| `shape.row_stream` | G2 P1 · 2 | read `t` ‖ `s` 1 → f per row; the node reads `s` once → cell run 1 → records 1 | C2 G2 P4 | 3 / 5 | as `shape.row` |
| `shape.expand_stream` | G2 P1 · 2 | read `t` ‖ `s` 1 → f → child fragment 1 → manifest ‖ records 1 | C2 G2 P4 | 3 / 5 | as `shape.expand` |
| `shape.value` | 0 · 0 | f → records fragment 1 → its manifest, with the value row 1 | C2 P3 | 2 / 4 | +2 vs plain: records, as `shape.reduce` |
| `shape.source` | P1 · 1 | f → fragment 1 → manifest ‖ records 1 | C2 P4 | 2 / 4 | +1 vs plain: records and a manifest |
| `shape.actor` | 0 · 0 | 3 calls → worker 0 → `stop`: log fragment ‖ records 1 → log manifest ‖ records 1 | C2 P5 | 2 / 4 | `ActorOpen` and `ActorStop` are C2. The calls are `fg.calls` rows too (contract/system-tables.md §fg.calls: "Call/attempt records"), so the records add P2 at no RTT. A plain script keeps no log |
| `shape.loop` | P2 · 1 | members exchange rows live in one lease → 2 fragments ‖ 1 → 2 manifests ‖ records 1 | C2 P6 | 2 / 4 | +1 vs plain: one commit for the component |
| `shape.set_view` | G1 P1 · 2 | read `t` 1 → aggregate → fragment 1 → manifest 1 | C2 G1 P2 | 3 / 5 | a finite view's group state is its output, so it saves no separate state run |
| `shape.row_view` | G1 P1 · 2 | read `t` 1 → project → cell run on `t`'s fragment 1 → its round in the edit log 1 | C2 G1 P2 | 3 / 5 | region Cell (core-model §5): the view's column lives on its driving fragment. A cell-only round has no manifest and a view writes no records, so its catalog edits and the job's end go to the edit log (contracts §8.16) |
| `shape.live_join` | G2 P1 · 2 | read `t` ‖ `s` 1 → join → fragment 1 → manifest 1 | C2 G2 P2 | 3 / 5 | +1 vs plain: a manifest |
| `shape.follow` | P2 · 2 | `append`: fragment 1 → manifest ‖ node reads the new fragment 1 → f → cell run 1 → records 1 | C1 G1 P5 | 4 / 5 | rows never pass the coordinator, so the node rereads the appended fragment (D5 refused). The minimum has the node read it once it lands, during the append's manifest PUT, which requires its derived part to commit only after the append does. |
| `shape.by` | G1 P1 · 2 | read `t` 1 → 3 buckets in one process → a fragment per run of buckets in `_pos` order ‖ 1 → manifest ‖ records 1 | C2 G1 P5 | 3 / 5 | +1 vs one fragment: a by= position is `[input pos, bucket, i]`, so buckets interleave, and each fragment keeps `_pos` order (contracts.md #41). One fragment would re-sort the round's rows at seal: a second copy of every row (CLAUDE.md rule 7), and a spilled old → new address index to remap the `_rowaddr`s already handed downstream and the chain link's voids. One more PUT, parallel and 0 RTT, costs less |
| `shape.ranks` | G2 P2 · 2 | read `t` 1 → 2 ranks in one lease → one fragment ‖ 1 → manifest ‖ records 1 | C2 G1 P4 | 3 / 5 | the group's node reads `t` once and deals rows `j mod N`; rank r yields `[block_r, m, i]`, so the ranks' output `_pos` ranges do not interleave (input rows do) and one lease's ranks share one fragment in `_pos` order (contracts.md #41) |
| `shape.batch` | G1 P1 · 2 | as `shape.row`; the OOM split happens in the worker at 0 requests | C2 G1 P4 | 3 / 5 | as `shape.row` |
| `shape.blobs` | G4 P1 · 3 | read `b` 1 → 3 blob range GETs (256 KiB read-ahead) ‖ 1 → f → cell run 1 → records 1; embed: the blobs this process stored are in its disk cache, so no range GETs | C2 G1 P4 / C2 G4 P4 | 3 / 6 | `b` holds three 1 MiB `Path` blobs. Locations are in the row, so there is no probe (D3) |

## Above the minimum

These items are above the minimum, either in the code (read at 4f984972 plus work in progress) or in the design. Each names the extra hop.

**Code.**
1. **Commit reads the head manifest back.** `fg-store` `commit::manifest` opens the dataset at the head: +1 sequential RTT and G ≥ 1 per table per round. This is being fixed now (`Store::manifest` heads).
2. **Edit lookup scans `_id`.** `edits::read` → `tables::addressed` scans every fragment: O(F) G and about 2 RTT. This is being fixed now (`tables::by_id`). Two costs remain in `by_id`:
   - it probes every fragment's run: R = F, until run merges;
   - it reads deletions and takes rows fragment by fragment, sequentially.
3. **A new table writes an empty version first.** `commit::manifest` PUTs an empty Overwrite version 1, then version 2: +1 P and +1 sequential RTT on every create and every first output commit.
4. **Data waits for its PUT before the manifest.** `edits::write` and `commit::reinsert` await the fragment PUT before the manifest PUT: +1 RTT per append, update and sync (the design has data ‖ manifest).
5. **Carry is column by column.** `reinsert` reads runs, then PUTs, for each carried column in turn: +2 RTT per column after the first. It also reads the whole run (`RangeFull`) to carry one cell: O(fragment) bytes.
6. **Deletion vectors are serial.** `commit::manifest` reads deletion vectors fragment by fragment, and `write_deletion_file` precedes `put_manifest`. Both should be one parallel step.
7. **Cell runs PUT one after another.** `engine::sink` and `engine::round` await each `p.write`: +R−1 RTT per round.
8. **Planning opens tables in a loop.** `jobs::plan` opens each named table's provider sequentially for its schema: +k RTT and k manifest G at submit.
9. **A warm rerun still runs a lease.** `submit` always grants leases, and coverage is applied in `cell::Driver::compute` after the rows are read. A warm rerun costs grant, reads, a part and a round instead of 0 requests. Its empty end part also commits a no-op manifest (`engine::round` publishes `Now` even when idle).
10. **A probe or take of a run another process wrote is 2–3 RTT, not 1.**
    - `keymap::footer` GETs the footer first.
    - `read_file` opens with `CachedFileSize::unknown()`, which is probably a HEAD before the footer GET.
    - Hits read their run with `cell::Driver::value`, one distinct run at a time.
11. **Overlay reads run per column, with no cache.** `overlay::Part::stream` reads each computed column's runs in turn, then the data:
    - Lance reads bypass the disk cache;
    - cell-run footers are reread on every query;
    - filters are not pushed down, so `sql.id` and `get` are O(F·C) G.
12. **SQL and `get` are not streamed.** `Rpc::Sql` and `Rpc::Get` `collect()` the whole result in the coordinator, so the first row arrives only after the last.
13. **Submit writes the catalog many times.** It makes 5 + C sequential catalog writes (job twice, recipes, generation, id block, position block): 0 RTT on SQLite, +1 RTT each on remote Postgres. The minimum is one transaction.
14. **Refills cost their own transaction.** `round::committed` reserves each id refill in a separate catalog write, inside the ack loop. The design puts block grants in the round's transaction.
15. **The run reply carries only the job id.** `Reply::Job` alone means a hit-only `p.run(...).wait()` costs 2 RTT, not 1.

**Design.** Owner decisions are marked ◆.
- D1 **No manifest for a cell-only table.** A table whose round adds only cell runs and catalog edits writes no manifest: its catalog version moves and its Lance version stays, and its edits ride another manifest of the round (each `fg.catalog` edit names its table). With no other manifest in the round it still writes one.
- D2 **The archive's first child is not visible at once.** It waits for its chunk to fill, plus the interval. Bounded parts justify the wait.
- D3 ◆ **A cold blob read needs a probe.** hash → (pack, off, len) is a key-map probe: +1 RTT and +G 2 cold. Storing the 16-byte location beside the hash in the blob column makes it 1.
- D4 ◆ **The first output waits a commit interval.** Letting the first part of each lease ask `now` costs one extra round per lease.
- D5 ◆ **Followers reread appended rows from the store.** Under `follow`, the coordinator could put the appended rows on the notice it sends: −1 RTT and −G1. This is bounded by the notice credit, but it breaks "the coordinator ships no row data".
- D6 **Restore LISTs every table.** It LISTs `_versions/` per table to re-adopt rounds. One round log under `_catalog/rounds/` makes it L1.
- D7 **Actor checkpoint replies take 4 RTT, not 3** (risk 9).
- D8 **GC must not LIST.** The catalog has every committed file and every granted id range, so orphans are known by path.
- D9 ◆ **Literal sync rereads the stored literal.** One digest of the literal in the table's catalog row would make an unchanged literal 0 G.
- D10 **Deletes always take the old row.** The core-model §3 table counted the take for every delete. It is needed only when a live set view reads the table.
- D11 ◆ **Parallel edit PUTs need restore to check files.** Edits PUT the fragment ‖ the manifest (`table.create`, `edit.*`, `table.sync`), so a manifest can land without its data. Either restore HEADs each file of the rounds it adopts (H per file, rare path, as `restore.local` counts), or each of those rows pays +1 RTT.

## Tests

The doc is the expectation. A shared runner reads every table row's `id`, the `target` tokens (`G2 P3 tx1 M3`; a missing kind is 0), and the RTT target (the number after `/`). A test lists the ids it runs and the action for each. Changing a number in this file changes the test.

| Test | File (budget) | Asserts |
| --- | --- | --- |
| `local_requests_match_requests_md` | `crates/fg-embed/tests/requests.rs` (MVP 1, 100) | Each `.local` row of `open`, `table`, `edit`, `run` (no fan-in), `job`, `sql` (no index), `get`, `part` and `round`: exact G/P/L/H/D from the `FaultStore` log, tx from the catalog, and M by kind from the in-memory carrier, warm and cold |
| `shape_requests_match_requests_md` | `crates/fg-embed/tests/requests_shapes.rs` (MVP 3, 40) | Rows `run.fanin`, `sql.index`, `expand.*`, `resume.*` |
| `live_requests_match_requests_md` | `crates/fg-embed/tests/requests_live.rs` (MVP 4, 30) | Rows `follow.*`, `actor.*` |
| `ops_requests_match_requests_md` | `crates/fg-embed/tests/requests_ops.rs` (MVP 5, 30) | Rows `restore`, `gc`, `compact` |
| `cluster_requests_match_requests_md` | `tests/test_requests.py` (MVP 2, `@cluster_only`, 60) | The `.cluster` rows shipped by MVP 2, with placement pinned to one node. It asserts G/P/L/H/D from the moto counters, plus `blob.*` and `node.loss` |
| `round_trips_match_requests_md` | `benches/speed/test_rtt.py` (MVP 2, 60) | RTT for every row shipped by MVP 2, in both modes |
| `round_trips_of_shapes` | `benches/speed/test_shapes.py` (MVP 3, +20) | RTT for the MVP 3 rows |
| `round_trips_of_live_paths` | `benches/speed/test_actor_follow.py` (MVP 4, 45) | RTT for the MVP 4 rows |
| `round_trips_of_recovery` | `benches/speed/test_ops_overhead.py` (MVP 5, +20) | RTT for the MVP 5 rows |
| plain baselines | `benches/speed/baselines.py` (MVP 2, 70) | One function per group: boto3, pyarrow and sqlite3/psycopg against the same moto server and proxy. Its measured requests and RTT must match the `plain` column (+0.5). The report prints fieldgraph next to plain |

The determinism rules for the count tests are:
- Each case starts from the fixture, takes the request log, primes or clears the disk and footer caches for `warm` or `cold`, then acts.
- The commit interval is longer than the deadline, so one round runs, at job end.
- Each speed case warms its connections before timing. It passes when `(t₁₅₀ − t₀) / 150 ms ≤ target + 0.5`.

The helpers they need:
- `fg-testkit` +30:
  - `Op::Head`, apart from a failed GET;
  - multipart create, part and complete logged as `P`;
  - `Counts` by kind;
  - the parser for this file.
- `tests/conftest.py` +15: moto counts by method, and the same parser.
- `benches/speed/_kit.py` +15: `rtts(case)` at 0 and 150 ms.
- Product code in `fg-link`, about 20 lines within its budget: a per-kind message counter on the in-memory carrier's `Faults`.
