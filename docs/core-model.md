# Core model v4.3: one engine, one commit round, cells stored once, one cache rule

Status: draft v4.3, 2026-11-30. It merges six proposals (clean-slate as the skeleton, plus commit, exec, store, transport and plan) and is checked against reviews A–H in `reduction/`. The API (`docs/api/fieldgraph.pyi`) and `docs/contract/` stay, except for the decisions in §6.

**Changelog v4.2 → v4.3** (owner decisions of 2026-11-30):
- No runtime fusion. Every op runs as its own op in its own processes; ops on one machine pass batches through shared memory or CUDA IPC with no copy (§5). The old fused-slot routing is removed from the budget (−150).
- GPU handles: NumPy arrays and torch tensors, CPU and CUDA, pass between ops without copies; `fg.calls.gpu_seconds` is recorded (§5).
- The worker protocol is language-neutral; Python lives only in the code walker, the codec and the worker loop (§1.1, §5).
- Per-call random seeds derived from the cache key (§5). Control commands from cli.md: `fg cancel`, `fg retry`, `fg doctor`, `fg cache gc`, `fg worker scale` and live scaling, `fg cluster rm` (§5, MVP 5).
- The owner accepted every v4.2 default (§6). §7: −150, +750, total **46,930**.

**Changelog v4.1 → v4.2** (one cache rule for everything stateful): every stateful call is a chain of cached links (§2 "Chains"); rerun, continue, rewind, crash restart and live edits are all "restart after the last link that still hits". The Hit/Continue/Rewind/New cases, cursor rules, vector rewind, `by=` rewind, `count=N` checkpoint search, loop-member void and actor `lost(k..m)` report are deleted. Links are keyed by the previous link's state digest (early cutoff). Live set views under `follow=True` return as Z-set deltas (§5). Actors restart by themselves; calls in flight raise.

**Changelog v4 → v4.1** (reviews G and H): ordered live merge with `Advanced` marks (G-B1, H-B1); cell carry-over on update and 1→N change by call key (G-B2); own compaction as a leased op (G-B3, H-B3); `keep=` as a key set (G-B4); cell file ids and a cascade only through `[block, i]` producers (H-B2); validation fails the job (H-B4); relet redelivery (H-B5); the crate DAG of §1.1.

**Three structural ideas.**
1. **One commit round for the whole job.** Nodes write immutable files whose ids are real from the start. Each publish names the files it depends on. In each round the coordinator commits the closed set of parts across every table, and one catalog transaction makes them visible together.
2. **One shape-agnostic node engine with two call drivers.** Every op compiles to `{split, region, cache, exec}`. A *Cell* driver serves per-row work and a *Range* driver serves everything that owns positions. The engine alone owns hits, retries, voids, links and call records.
3. **Cells stored once.** A computed value lives only in its table's cell file. The op cache, `_id`, blob hashes and `index=` all use one key-map mechanism, whose runs travel in the tails of the files they index.

Hard rules: only ops crash (the coordinator is written not to crash; nodes vanish at any time; unexpected states crash loudly). No per-row coordinator state, every queue is bounded, and nothing loads a whole table. Every path stays at ≥75–80% of its hardware or network floor, also at 150 ms per round trip. Shared memory and CUDA IPC between processes on one machine stay.

**Where proposals conflict** (pick, and why in one line):

| Conflict | Pick | Why |
| --- | --- | --- |
| Positions and read order | Input-derived positions where they are known, `[block, i]` otherwise. Live edges use an ordered merge with `Advanced` marks; arrival order only for endless, loop and `count=N` producers | Table order matches between live and stored reads (G-B1, H-B1); there is no global watermark to starve (A-Q7) |
| Commit unit: per-table rounds vs multi-table closure | Multi-table closure | Per-table rounds lag one hop per round and deadlock loops (E-B4, C-B4) |
| Visibility: intent row + `Restore` vs catalog head | Catalog head | A partial round is invisible with no intent log |
| Deps: `(lease, seq)` watermarks vs file ids | File ids from per-gen blocks | One existence test replaces six wait kinds |
| Partial cells: coordinator P9 merge vs sparse runs | One cell-run format + one provider overlay | No row reads on the commit path; SQL and `p.get` share one overlay |
| Retry tails: confirm-by-hash vs skip + void | Skip committed `[0,c)`, reconcile from the first mismatch | No hashes in probes; committed children stay (D-B9) |
| `_id`: async indexer vs coordinator probe | Node probe and emit dedupe, plus a streaming merge-join at commit | An async indexer lets duplicates show in SQL |
| Stateful reuse: resume cases vs one rule | A chain of cached links per stateful call | Rewind and continue fall out as cache hits; no second system |
| Set-based views over live inputs | Z-set (±1) deltas over the live feed; aggregate state per group | A commit wait per hop would make a chain of 50 views lag 50 rounds; a −1 is O(change), a rewind is not |
| Parent changed mid-expansion | Abort only if the call key changed; drop unsent chunks, void after the sent ones | A deleted 40 GB archive must not finish; a relabelled one must not restart |
| Transport: three multiplexers vs one Link | One Link | Per-stream seq replaces pipe dedupe, reply caches and `resend` |
| Graph: Python nodes + builder vs IR at bind | Rust `GraphSpec` IR only; 4 fact phases + pure decision | Two models, and I/O inside decisions |

## 1. Components and data flow

```text
┌───────────────┐ submit/edit/sql: 1 RTT ┌──────────────────────────────┐ manifests, deletion  ┌──────────────┐
│ Python client │ ─────────────────────► │ Coordinator (fg server)      │ files (parallel      │ Object store │
│ IR at bind,   │                        │ catalog = visibility point   │ conditional PUT) ──► │ Lance tables │
│ op keys, codec│ ◄─ actor/data direct ┐ │ facts→decide · leases · fence│                      │ blob packs   │
└───────────────┘                      │ │ commit rounds · notices      │                      │ key-map runs │
                                       │ └──────────────┬───────────────┘                      └──────▲───────┘
                                       │   Link streams │ publish (refs + deps), acks, notices        │ data/cell PUT
                                       │                ▼                                             │ (runs in tail),
                                     ┌─┴────────────────────────────────┐ Link: unix+memfd ┌──────────┴───┐ range GET
                                     │ Node (fg node): one stage engine,│ ◄──────────────► │ Workers:     │
                                     │ feeds, batcher, outbox, serve    │ (TCP across      │ plain Python │
                                     │ (SQL, data, blobs), system ops   │  nodes)          │ processes    │
                                     └──────────────────────────────────┘                  └──────────────┘
```

| Component | Owns | Never does |
| --- | --- | --- |
| Client | Graph IR built at bind time; op keys (code walker + worker lockfile); codec; bundle; `Result`, `Actor` link | Hold whole tables, except `get`/`to_*` |
| Coordinator | Catalog (SQLite WAL or Postgres): definitions, recipes, jobs, heads, coverage, runs, fleet, tokens. Planning; leases and generations; commit rounds; fencing; notices; edits; scheduling of system ops (compaction, index merges, GC); store lease; snapshots | Run user code; hold per-row state; read row data, except for edits and SQL |
| Node | Stage engine for its leases (user ops and system ops); feeds; key-map probes; batcher and OOM split; worker slots; outbox; hosts the `fg-store` serve layer for SQL, data and blob ranges | Hold authoritative state |
| Worker | One plain OS process per slot, serving one op; one call stream per op shape | Talk to the store or the coordinator; run two ops chained |

- Transport is one **Link**: credit-controlled, exactly-once, in-order streams over an in-memory carrier, unix with a memfd arena (zero-copy `Ref`), or TCP+TLS striped over 16 connections (the link's bytes cut into 256 KiB chunks, each sent by a stripe whose socket has drained, joined in order by the reader). Every interaction is a stream: RPC, edge rows, publish, upload, blob range, SQL rows, worker call, feed, actor call.
- **One schema definition.** Each catalog table is one `CREATE TABLE` in each backend's schema file and one `sqlx::FromRow` struct in `fg-model`; a test keeps the two schema files alike. The `Rpc` enum generates dispatch, the PyO3 call table, Python method stubs and CLI subcommands (help from doc attributes; a golden test pins `--help` and error wording).

### 1.1 Crates

The workspace sits at the repository root. Pure crates define every layout and rule once, with no I/O. I/O crates sit above them, then the two roles, which never depend on each other, then the apps. **Local mode** (`fg.project` local, test mode) is `fg-embed`: the same coordinator and node crates wired in one process over in-memory Link carriers. It is not a second implementation. One coordinator per store runs any number of jobs at once: the first process to open a local store hosts it, and later processes connect over a unix socket. When the host exits, its running jobs fail and the next opener hosts.

```text
┌───────────── apps ─────────────────────────────────────────────┐   python/fieldgraph
│ fg (CLI bin)     fg-py (PyO3 `_native`)     fg-embed (wiring)  │◄── client + worker
└──────┬───────────────────┬──────────────────────┬──────────────┘   (uses fg-py only)
       ▼                   ▼                      ▼
┌──────────────────┐            ┌──────────────────┐        roles: never depend
│ fg-coordinator   │            │ fg-node          │        on each other
└───┬──────────┬───┘            └───┬──────────┬───┘
    ▼          ▼                    ▼          ▼
┌──────────────────────────┐   ┌───────────────────┐        I/O
│ fg-store (object store,  │   │ fg-link (Link,    │
│ Lance, catalog, SQL)     │   │ carriers, TLS)    │
└───────────┬──────────────┘   └─────────┬─────────┘
            ▼                            ▼
┌───────────────────────────────────────────────────┐       pure, no I/O
│ fg-logic (decide, keys, merge, probe, validation) │
└─────────────────────────┬─────────────────────────┘
                          ▼
┌───────────────────────────────────────────────────┐
│ fg-model (ids, layouts, formats, messages, Rpc)   │
└───────────────────────────────────────────────────┘
```

Every crate may use any crate below it. `fg-py` also links `fg-model`, `fg-logic` and `fg-link` directly; the CLI talks to a server through `fg-link`.

| Crate | Owns (each defined nowhere else) |
| --- | --- |
| `fg-model` | Ids, `_pos` and position ranges, the op/cell key layout (width, domain tags, encoding), cell-run, manifest-property and key-map page formats, call and link records, Arrow schemas of system columns, FGP frames and Link messages (including the language-neutral worker messages and `DeviceRef`), `Rpc` and replies, catalog rows and schema files, errors, config, the pure backoff schedule; encode/decode only |
| `fg-logic` | Graph IR, selection, computing `op_key` (over the walked code and lockfile) and `cell_key`, refusals, the Decision pass (first missing link), link digests and call seeds; position and merge rules (k-way merge, marks, reorder, overlay newest-per-offset); cache-probe search over run pages; commit closure, fence cascade and `_id` merge-join validation; diagram |
| `fg-link` | Carriers (in-memory, unix+memfd, TCP+TLS), streams and credit, dial, relay; `Ref` and `DeviceRef` release accounting |
| `fg-store` | Disk cache, upload window, object store, store lease; Lance tables, cell runs, overlay provider, compaction, coverage; key-map, blob and GC I/O; catalog, auth, sealed secrets, reconcile; DataFusion, system provider, serve layer (returns Arrow and byte streams; the roles attach them to Link streams, so `fg-store` never depends on `fg-link`) |
| `fg-coordinator` | Facts, planning glue, leases and blocks, commit rounds, fences, notices, edits, system-op scheduling, jobs, server; `control` (retry selection, worker scale, node drain, doctor) |
| `fg-node` | Engine, Cell and Range drivers, feeds, publish, host, workers (launcher table by language tag); `gpu` (device-ref routing, pins, host copies; budget 200) |
| `fg-embed`, `fg`, `fg-py` | Local wiring; CLI and `fg update`; PyO3 entry points |
| `python/fieldgraph` | Client (bind, code walker, codec, bundle, results) and worker loop. The only Python-specific parts: `walker` (op-key code inputs), `codec` (Python values and tensors ↔ Arrow, CUDA IPC open and export) and `worker` (loop, seeding) |

## 2. Data model

**Rows.** Columns are `_id`, `_pos`, `_job`, `_parent`, `_call`, `_cursor`, `_source`, the user columns, and `__fg_*` cache/recipe fields, including the 16-byte row stamp `__fg_h` (§2 "Chains"). `_cursor` keeps today's format and meaning (table, version, pass, offset). The node fills it at each yield from the open link's read state.

**`_pos` rules.** Positions never depend on read timing or batch boundaries.

| Writer | `_pos` | Retraction unit |
| --- | --- | --- |
| 1→1 cell | None of its own; attached to the row address `(fragment, offset)` | Row delete hides it |
| 1→N child | `parent_pos ++ [i]` | Prefix `P++*`; tail `P++[n..)` |
| Row-local view | The driving row's `_pos`; `UNION ALL` arm k gives `pos ++ [k]` (O2) | Same as its input; an arm void is "prefix P, last element k", resolved to addresses by the node |
| Copy or multi-writer | `[rank] ++ source_pos`; ranks are fixed per writer name and never reused | Mapped source range; writer drop is prefix `[rank]` |
| `by=` bucket | `[input pos of the last row read] ++ [bucket, i]`; yields before the first read use a `[−∞]` prefix (O5) | Bucket b's rows whose first element is above the restart link's last input position |
| Source, N→1/N→M stream, each rank of `count=N` | `[block, k, i]`: `block` per chain (per rank), k the link number, `i` counts the link's rows | Link prefix `[block, k]` |
| Actor session, editable append, loop member, set-view group | `[block, i]`. `block` comes from a per-table counter, one per call per run (and per session, append); `i` counts that call's rows | Range `[block, >k]` |

- **Blocks.** The coordinator grants blocks with the lease. Ranks (fixed N) are known at planning, so a grant costs no extra round trip. Every block is persisted before it is granted, so no block is reused after a crash. Later runs get higher blocks, so new output sorts after old output (C-B8). A chain's block belongs to its call site (writer and call position), not its op key, and is kept across runs; new links have higher k, so they sort after old output. A code change or `refresh=` misses link 0, so the recompute replaces every link. Recomputing link k voids prefix `[block, k]` first, and a chain that returns at link n voids links above n, so a recomputed link takes the place of the old one.
- **Read order.** Stored data is read in `_pos` order. A live in-job edge does a k-way merge by `_pos` over producers whose positions are known: per-row leases over a fixed input, 1→N children, copies, views, `by=` buckets and finite `[block, i]` calls. A spilling reorder buffer holds rows that are ahead. Each lease sends `Advanced(input pos)` even when it emits nothing, and a finite call sends `Advanced(End)`, so an idle lease never starves the reader. This is the same table order a rerun over stored data sees (today's `Inbox::merge`). Arrival order is used only where no position is known in advance: endless producers, loop members and `count=N` ranks. A link of an arrival-order pass records one `_pos` range per producer, which is exact because each producer writes in increasing order. That is all the state arrival order needs; rewind and continue follow from the chain rule.
- **Order rule (shape is never user-visible).** A row that comes from one input row sorts where that row sorts; a row that does not (sources, streams, actors, `count=N` ranks) sorts by production order. Every row written inside a loop component, whatever its op's shape, uses `[block, i]`: loop members already read in arrival order, so writes match reads and positions never nest per turn.
- **Literal sync** keeps the supplied order. It deletes and re-inserts the suffix after the first difference, in one version, with cell carry-over (below).

**Versions.** Every table is one Lance dataset under a stable table id, so a rename changes only the catalog; tests that open `tables/<name>.lance` change with architecture §5. The coordinator is the only committer, so Lance never resolves conflicts. The catalog row `heads(table → version)` is the visibility point. Leases, SQL plans and notices read heads from the coordinator's head cache, which also holds footers and fragment statistics.

**Cells.**
- A computed column is stored as **cell runs**: one Arrow batch of cell keys, values and a failed flag, tagged `(column, op_key)`, with its sorted offsets stored as ranges in the schema metadata, so a dense run costs nothing extra. A full column file is a dense run.
- A cell writer flushes one run per fragment per round, or at 32 MiB. Partial runs come from failed-row retries, sliced refresh, OOM halves and split leases, and are the normal case on streamed 1→1 output.
- **`keep` for every shape.** `keeps(op_key)` names the key that last wrote the same output (column, or table for row-producing ops), so renamed or split functions can keep it. The key set `{op_key} ∪ keeps(op_key)` is accepted by cell probes, 1→N parent calls, link probes (a stream, `by=` bucket, rank or loop chain hits under the old key and continues with new code from the kept state) and actor checkpoint lookup. One alias row; O(1).
- One provider overlays the newest run **per offset** for both SQL and `p.get`. It accepts the key set `{op_key} ∪ keeps(op_key)` and applies the recipe mask, so both see the same freshness. Compaction folds runs once a fragment has more than 8.
- **Updates, upserts and literal sync** delete the row and re-insert it into a new fragment. The re-insert carries each committed cell whose recipe's read columns did not change: the coordinator knows each recipe's argument columns and copies those cells as a run on the new fragment, in the same version. Cells of changed recipes are dropped, and a stale in-flight cell lands on the deleted address and is never visible (A-B3).
- **1→N parents** are matched by call key. F4 and in-job update routing void `P++*` only when the parent's call key changed; otherwise the children and their cells stay (G-B2).

**Cache.** The value lives only in the cell run. `cache:<op>` is a key map: `cell_key → (table id, file, row, n)`, where `cell_key = BLAKE3(op_key, call-site constants, hashes of argument values read)`. A hit reads rows straight from that Lance file by path. Any table's file can serve a hit through a slice or view. An entry lives as long as some retained version holds its file. Compaction rewrites entries to the new file, so a compacted value still hits. 1→N entries are `(file, first row, n)` per contiguous child run. A parent hits only when its call record says `done(n)`. Failures are never cached. `keep=` is a catalog alias `new op_key → kept keys`: the mask, coverage and probes accept the whole set, and a probe miss on the new key tries the kept keys. Nothing is rewritten, so it is O(1). `drop cache:<op>` deletes that op's runs.

**Chains: one cache rule for state.** A stateful call is a chain of links. A 1→1 cell is the one-link case.
- `link_k key = BLAKE3(op_key, state digest of link_{k-1}, input digest of link_k)`. Link 0 uses the call key as its state digest.
- `link_k value` = the state at link k (the `resume=` checkpoint, stored as a content-addressed blob, so its digest is the blob hash and costs nothing) plus the rows yielded in link k, as `(file, first row, n)` references like 1→N entries. Nothing is copied. Equal checkpoints share one blob.
- A link is a record in `calls` and one `cache:<op>` key-map entry. A failed call keeps its closed links; only its open tail is lost.
- **Early cutoff** (Salsa backdating). Keying by the previous *state*, not the previous key, means a recomputed link whose state digest equals the old one makes the next unchanged link hit again. Replay stops there, and later links keep their rows. A running recomputation does not stop at each such candidate: it runs on and compares the next link at its checkpoint (a hit keeps the stored link and voids the recomputed rows), so links that end at a stored state but read other rows (after a delete) run in one call, not one call each. Not for `by=`: its positions are input-derived, so its restart voids everything above the restart position.

| Stateful call | A link closes at |
| --- | --- |
| Source, stream, N→1/N→M with `resume=` | Each resume-type yield, and at return |
| The same without `resume=` | Return only: one link, so any input change recomputes it all |
| `by=` | Per bucket, as above; buckets are independent chains |
| `count=N` | Group link m, once every rank has yielded checkpoint m; its digests are the ranks' in rank order |
| Loop component | One chain. A link closes in each commit round that commits a member checkpoint. Its input digest covers only external inputs; its value is every resumable member's latest checkpoint |
| Actor session | Each checkpoint reply. Used for restart only, never for reply hits (§5) |

- Set-based SQL views are not per-group chains. Their state is invertible, so an edit is a −1 delta (§5 "Set-based views"). Their links are snapshots used for recovery and reruns only.
- **Granularity.** Links close only at user checkpoints, at the end of a pass or of input, or per commit round for views. Never per row, never at batch or time boundaries of a stream, so retry batching cannot move them (E-B2). An ordered read between two checkpoints reads the same rows on every run, so its boundaries are deterministic. An arrival-order read's ranges depend on timing. Hits are judged from the stored ranges and the input diff, so a rerun on unchanged input still hits. Only a restart reads in a new interleaving, and its links are new anyway.
- **Row stamps.** Each row has `__fg_h`, set once when written, never from values. An editable row gets `H(write block, i)`; an update or sync re-insert gets a new block, so it changes. A 1→N child gets `H(parent call key, i)`. A chain yield gets `H(link_{k-1} key, running input digest, i)`, so a re-yield after different reads differs. A 1→1 cell is named by its cell key. Compaction copies stamps and cell keys, so digests survive it. Fragment content hashes are not used: compaction and deletion files would break them.
- **Input digest.** BLAKE3 over the read rows' stamps and the cell keys of the columns read, in read order, tagged by producer. It also covers `End(pos)` where a pass or input ended, and any `limit=` cap. The node hashes 16 B per row as it reads; history is never rehashed. The link record stores the digest with its ranges (as Bazel stores action input digests), so a hit check never rereads data.
- **Lookup without rereading.** F3 fetches the chain's last link. F4 takes the input diff since that link's read version: deletes from deletion files, inserts from new fragments, newer cell runs of the read columns. F4 finds the earliest changed position per producer and fetches the one link whose ranges or `End` contain it (`calls` is indexed by chain and read end). Every earlier link read unchanged rows, so its key is unchanged and it hits. `by=` inputs route changed rows to buckets by their old key, with one take of O(change) rows. This adds no round trip to the hit-only rerun.
- **Outcome.** The first missing link j restarts the call from link j−1's state (or init when j = 0) and reads each producer after link j−1's ranges. When a recomputed link's state digest matches, the node recomputes the next keys locally from the stored digests and skips to the next link whose input changed. Every link hit and the call returned → hit. The same rule runs in a job (crash, OOM, live edit of a row already read) and across runs. Consequences:
  - Rerun on the same input hits every link.
  - An append misses only the end link, so the call restarts from its last checkpoint (today's Continue).
  - An edit or insert at position x misses the link that read x, so the call restarts from the link before (today's Rewind, C-B7).
  - A full run misses the `End(limit)` link of a sample (C-B12). A multi-pass call whose input grew restarts from the last link before pass 1 ended. A call that stopped reading early still hits after an append (approved, §6).

**Key map** (one mechanism, five uses).
- It is an LSM of immutable sorted runs: 16-byte keys, fixed-width payloads, 16 KiB pages, and fence keys plus a blocked Bloom filter in the footer.
- **Runs travel in file tails.** Every data file (`_id`), cell run (cell keys) and blob pack (hashes) carries its run in a Lance global buffer, so writing a run costs no extra PUT. The commit's catalog transaction registers the runs. They merge size-tiered with fan-in 8, streaming, in O(runs × page) memory, as a system op.
- A probe reads the Bloom block and the run page in parallel through the disk cache: 0 round trips when warm, otherwise 1. Only fence keys stay in memory, per open run. There is no pin set, so the 1.25 GB Bloom of a 1B-key map never has to fit `FG_DISK_CACHE`.
- Uses and payloads: `_id` of user-keyed tables → `(file, row)`; cell cache → `(file, row, n)`; blob hash → `(pack, off, len)`, so there is no `blobs.lance`; `index=` → 8-byte order-preserving prefix plus 8-byte hash, for `=`, `IN` and ranges; node-local spill runs for fixed-side joins (O3).
- GC live-key and live-blob sets, and the commit's `_id` merge-join, use the same streaming merge iterator. There is never an in-memory set.

**Coverage.** A catalog row `(fragment, files read, column, key set, sample?)` says every row of the fragment has a cell for that recipe: one run holds them, its lease marks its last run whole, or the round whose run completes the live runs' distinct offsets writes it. Failed rows block coverage, so only that fragment is read again. Covered fragments are not read on reruns. 1B rows is about 500 fragments, so about 500 rows per column. Cell commits are not row deltas, so another op's cells never disturb coverage or stream readers (B-B8).

**Compaction** is fieldgraph's own and runs as a system op leased to a node through the normal engine and commit round. It writes new data files and folded cell runs. Their tails carry the new key-map runs, so remapping `_id`, cache, blob and `index=` entries is a file swap. The round's catalog transaction swaps the files and remaps coverage in one step. The planner never leases compaction over a fragment that an open lease is writing cells for. There is no stock-Lance shortcut that renumbers fragments.

**Call records.** The system datasets `calls`, `errors`, `logs` and `values` are written through the same publish path. A call record holds the key, attempt, status and sample provenance. A link record holds its key, previous key, read version, read ranges per producer with `End` marks, checkpoint ref and rows ref. A link part depends on the files it read live, so no committed link reads uncommitted input (B-B6). A 1→N parent is `partial(c)` or `done(n)`. **Blobs** are packs of at most 32 MiB; a file over 4 MiB is its own pack.

## 3. Write and commit path

1. **Node writes** data files, cell runs and blob packs, each with its key-map run in its tail, straight to the object store. Every file gets an id from the gen's id block (16 at first, doubling up to 1,024, refilled on acks). Data files are fragments `f<id>`; cell runs are `c<id>`. Uploads share one node-wide window of at least 128 MiB, with no second outbox queue: one PUT up to 32 MiB, 16 MiB parts above that.
2. **Publish.** A part goes on the stream `(gen, table)` with `seq` 1, 2, … and carries: file refs; voids, already resolved by the node to `(fragment, offsets)`; coverage, call and link records; sorted `_id` hashes for user-keyed tables, including SQL-defined `_id`s, already deduplicated within the part (O6); **deps**: the file ids (fragments *and* cell runs) it read live that the last notice had not shown as committed. Stamps pass through unstored stages, so deps always name the nearest stored files (F-B8).
3. **Intake.** A resend of a committed seq gets the committed answer **before** the generation check (D-n1); late parts of a fenced gen are refused. Acks are cumulative per stream: `committed_seq` plus id-block refills.
4. **Round**, at most once per `FG_COMMIT_INTERVAL_MS` (10 s; 200 ms in test mode), half an interval past each tick of the wall-clock grid every lease publishes on (`part::till_tick`), so one tick's parts commit in one round. It also runs immediately when a job ends, when a part asks for `now`, or when an outbox fills.
   1. **Closure.** Take each stream's longest seq prefix. Cut a stream at its first part with an unsatisfied dep, and repeat until nothing changes. A dep on a `[block, i]` file is satisfied when that file is committed or in the taken set. A dep on a **re-addressable** file (a cell run, or 1→N children `P++[i]`) is satisfied when its addresses are committed by any gen of that region. A relet's recompute therefore satisfies it. The greatest fixed point keeps cycles, so the parts of a loop commit together (C-B4), and a D-hop chain commits in one round (E-B4).
   2. **Validate before any PUT.** Check schema widening. Merge-join the parts' sorted `_id` hashes against each other and against `_id` runs newer than the head the node probed. The last K rounds' runs stay in coordinator memory, so this costs no RTT. A cross-job hit becomes an upsert delete in the same round. A same-job duplicate or a type conflict **fails the job** with both positions as evidence, except a restarted chain's own rewrite (docs/contract/streaming.md, Resume decision; the coordinator also probes its kept links' files). It is never fenced or relet (H-B4). The closure is then recomputed without that job.
   3. **PUT in parallel**: every manifest (`If-None-Match` on the version path) and the merged deletion files.
   4. **One catalog transaction** advances every head and records coverage, calls, runs, file swaps and block grants. A round whose PUTs do not all land is never visible.
   5. Send cumulative acks, and push notices on the one notice stream. That stream also serves the Follower, relet feeds, client `wait` and `Result` progress.
   - A second round may run alongside one in flight if their tables are disjoint and none of its deps is in flight. Coordinator state: pending parts (bounded by node windows), per-stream counters, and per `(gen, table)` a committed low-water file id plus the ids above it (bounded by the outbox window). Closure and fence cascade are the greatest and least fixed points of one dep-graph module.
5. **Fence**, on node loss, lease loss, a failed PUT or a cancel (a cancel is a fence with no frontier: one `Fence` message, one node handler):
   1. Refuse the gen's later parts, and let the in-flight round finish.
   2. Fix the gen's frontier at what it has committed plus what it has received and can close.
   3. **Cascade only through `[block, i]` producers.** Fence every gen with a dep on such a gen beyond the frontier, repeating until nothing changes (A-B4b, E-B1). A `count=N` member fences its group.
   4. Consumers of re-addressable producers are **not** fenced. The relet recomputes the same addresses, and the consumer's ordered feed drops positions at or below its read position, so no row is read twice. For a nondeterministic op, the committed downstream value can come from the lost attempt, as today.
   5. Broadcast the frontier. Consumers drop the gen's Link streams on receipt, so a partitioned zombie cannot feed them.
   6. Relet only after the fenced gen has no pending parts (E-B3); a gen fenced only by cascade is relet too. The new holder rebuilds from committed state. Its feed reads committed rows up to lease version V, then follows notices until each producer's committed high-water passes what was sent to the fenced gen, then the live tail. Rows the predecessor received but that were uncommitted are redelivered (H-B5).
   - A steal (shrink) is not a fence.
6. **Ownership has three levels.** Store: `_coordinator.lock` by conditional PUT, 30 s TTL, renewed every 10 s off the commit path. The owner stops committing at TTL − 5 s, and a new owner waits one TTL. Table: a write token. Editable tables are owned by organization tokens. Lease: the generation.
7. **Restart and restore are one reconcile.** Load the newest snapshot (possibly empty), then re-adopt every complete round newer than it from the `{job, round}` properties on manifests. Overwrite a Lance version past the reconciled head with the head's content. Restore never adopts uncommitted files: when the catalog itself is lost, rounds since the last snapshot that added only cell runs (O-D1, no manifest) are recomputed on the next run, while a live SQLite or Postgres catalog keeps them. Running jobs are failed (owner decision). SQLite is snapshotted every 60 s with online backup and zstd to `_catalog/snapshots/`, and a conditional write advances `head.json`.

**Requests and round trips** per action, against a plain script and the minimum, are in [requests.md](requests.md).

## 4. Failure cases from reviews A–H → v4.2

Rows marked **chain** changed in v4.2. Each case still holds except C-B11 (row 19), which the owner overrode.

| Cases (reviews) | v4.2 handling |
| --- | --- |
| 1–3, 13, 38: positions collide, invert, nest in loops, depend on read timing; late commits look like inserts (A-B1/B2, B-B1/B2, A-B7b, E-B6, F-B4) | Input-derived positions or per-call `[block, i]`; `i` counts yields; `by=` uses the input position of the last row read; `pos ++ [arm]`; later runs get higher blocks (27) |
| 4, 10, 24: stale cells after update; continue replaces a row; addresses vs positions (A-B3, B-B5-C, D-B4c) | Cells sit on the address; unchanged recipes carried over, changed ones dropped; **chain**: a restart voids rows after the restart link and appends under a new block; deletes carry address and position from the version diff |
| 5, 6, 31: delete races a reader; parent changed mid-expansion; unbounded `ParentIndex` (B-B3-D, A-B4a, E-B8, C-B13) | Deletes queue behind in-flight batches in one FIFO stream; abort only on a call-key change, drop unsent chunks, void `P++*` after the sent ones; the coordinator maps the old fragment to its lease; `ParentIndex` evicts on `Advanced` past P |
| 7, 8, 33, 37: rows built on lost uncommitted input; cursor ahead of input; unstored inputs; consumers restart on producer loss (A-B4b/c, D-B5, E-B5, H-B2) | Deps on file ids, stamped through unstored stages; `[block, i]` consumers are fenced by cascade; re-addressable consumers skip what they read and their address deps wait for the relet; **chain**: a link part depends on every file it read live |
| 9, 32: obsolete tails; 1→N retry rewrites chunks (A-B5a, E-B3, D-B9) | **chain**: a restart voids every row after the restart link, so a retry that yields less leaves no tail; n < c voids `P++[n..)`; a 1→N retry reconciles from the first mismatching child `_id` |
| 11: duplicate `_id`, cross-job upsert (A-B6, E-B9, F-B3) | Per-node emit dedupe, then a streaming merge-join at commit; no in-memory id set |
| 12: starvation; live and stored order differ (A-B7a, G-B1, H-B1) | Ordered merge with `Advanced` marks and a spilling reorder buffer; arrival order only for endless, loop and `count=N` |
| 14, 15, 26: killed call restarts from zero; loop retraction cascades; insert before cursor (A-B8, C-B7) | **chain**: a killed call restarts after its last committed link; a loop is one chain whose digest covers only external inputs, so a member restart never invalidates another member; an insert misses the link that read its position |
| 16, 17, 20, 21, 22: view readiness, set views under follow, `ORDER BY`, narrowed row-local, fixed-side joins (A-B9, C-B1/B2, D-B1/B2, E-B12, G-B5) | **chain**: views read listed producers' edges; set views under follow take Z-set deltas and wait for a row's read columns like any ordered reader (A-B9a); work is O(change), never a full recompute (A-B9b, B-B7); finite views keep query-order positions, live ones apply `ORDER BY` at read; today's classifier; fixed sides use the key map or a node-local spill run |
| 18, 30, 44: lost progress; `limit` reused as complete; `keep=` O(table) (A-B10, C-B12, G-B4) | Per-fragment coverage, failed rows keep it open; **chain**: a sample's `End(limit)` is in its digest; `keep=` is a key set |
| 19: actor replay (A-B12, C-B11) | **chain**: no replay (approved); in-flight calls raise, the actor restarts from its last link (§5). C-B11's loud failure on a later call is overridden (approved): answered calls since the last checkpoint lose their effect silently |
| 23, 29, 39: `by=` deletes rewind all buckets; aligned shards; non-prefix voids (C-B5/B10, D-B4, E-B7, F-B5) | Route by `hash(key) mod P` per row, deletes by old key; **chain**: each bucket is its own chain, so an edit restarts only its bucket; its void is one scan from the restart link's input position; writer voids are rank prefixes |
| 25, 40: nothing retracts committed outputs; `refresh=` voids (C-B6, D-B3, E-B11) | F4 finds deleted or re-keyed parents; the feed turns commits into `Void` events; refresh voids are ordinary deletes; voids cascade as table deltas |
| 28: `count=N` desync (C-B9, D-B8) | **chain**: the group is one chain of group links; all N ranks restart from the last one with a fresh `PEERS` |
| 34–36, 41, 42: shared ids, batch hashes, commit lag, growing state, cell alignment (E-B1/B2/B4/B12, F-B1/B2/n1) | Per-gen file ids; no batch identity, and links never close at batch boundaries; one multi-table round; per-gen low-water id; cell runs by offset, newest per offset |
| 43, 45, 46: compaction orphans entries; validation relets forever; relet misses rows (G-B3, H-B3/B4/B5) | Own compaction as a leased op with runs in tails and a one-transaction swap; validation fails the job; the relet feed follows notices from V |

## 5. Execution model

**Engine.**
- Each op compiles to `OpPlan {split, region, cache, exec}`. A lease *is* a stage set built from OpPlans; there is no separate lease-wiring layer.

  | Field | Values |
  | --- | --- |
  | `split` | PerRow, Bucket(by, P), Group(N), Single |
  | `region` | Cell, Children, Range(block), Writer(rank), Table |
  | `cache` | Cells, Entries, Chain, View (Z-set), Loop (one chain) |
  | `exec` | Worker, Sql, Actor, System |

- **Two drivers.**
  - The **Cell driver** runs per-row work. 1→1 is 1→N with n = 1 whose sink writes at the parent's address.
  - The **Range driver** runs everything that owns positions: sources, streams, `by=` buckets, `count=N` ranks, actor sessions, set-based views and system ops. It reads a feed, yields, closes links, restarts after a link and voids what it replaces.
- One stage loop with no per-shape branches: read → coverage → probe → batch → exec → `Sink` → upload window. It completes calls in seq order.
- Edges carry `Rows{batch, file stamp}`, `Void{pos ranges}` and `Mark{Advanced(pos) | Settled(v)}` as Arc'd Arrow batches, so nothing is copied. One k-way merge serves every input; arrival order is a per-input flag.
- **One feed by read position.** A feed reads committed fragments up to the lease version, then the live edge. A committed row waits until the edge's writers have passed its position and takes the values they send for it; later live rows at or below the read position go no further. After a relet, or under `follow=True`, it follows notices; a finite lease follows those of the listed editable inputs it reads (execution.md: they are live), and ends its readers once those inputs' committed rows ended and they are idle. A void of a running 1→N parent waits for the row's next version: the same call key goes on (a relabel), another one aborts. Hits are never re-emitted by producers.
- **Attempts follow one policy**: the backoff schedule in `fg-model` (backoff, deadline), which uploads, Link redial and catalog transactions also use.
  - Per-row: retry failed rows up to `retries`. A typed `Error::Oom` (worker `MemoryError` or CUDA OOM, the RSS monitor, a foreign SIGKILL) halves the batch, keeping successful siblings.
  - Stream: restart after the last committed link; OOM twice in the same link fails the call.
- **Decision** is a pure function in `fg-logic` over facts fetched in 4 batched phases (F1 heads and catalog snapshot; F2 fixed-input state; F3 one `calls_by_keys`; F4 diffs, call-key changes and the first changed link, for changed calls only). It returns `Hit | From(link j) | Covered` per call, loop or stored view; `From(0)` is a fresh start. Refusals are rules over the same facts; all `PlanError` texts are pinned by a golden test.

| Shape | Driver: split / region / cache / exec | Reuse | Output |
| --- | --- | --- | --- |
| 1→1 (`Batch`, `cost=`, async `concurrency=`) | Cell: PerRow / Cell / Cells / Worker | Coverage, then key-map probe | Cell run on the input fragment |
| 1→N (chunks ≤1,024 rows or 8 MiB) | Cell: PerRow / Children / Entries / Worker | `done` parent; `keep`, slice per parent | `P++[i]`; `partial(c)` per committed chunk |
| Row + stream | Cell: PerRow / Cell or Children / Cells + Chain / Worker | Per-row call key | Column or children |
| Source | Range: Single / Range / Chain / Worker | Chain | `[block, k, i]`; `limit` caps reads |
| N→1, N→M | Range: Single / Range / Chain / Worker | Chain; each `iter()` is a pass | Value in `values`, or yields with `_cursor` |
| `by=` | Range: Bucket(P fixed per project) / Range / Chain per bucket / Worker | Chain per bucket | Input-derived positions; bucket b on process `b mod count` |
| `count=N` | Range: Group / Range per rank / Chain of group links / Worker ×N | N is in the key | See below |
| Row-local view, `Table.of`, writers | Cell: PerRow / Cell or Writer / View / Sql | Driving-fragment coverage | `Table.of` is a generated `WHERE type = T` view |
| Set-based view, finite or `follow=True` | Range: Bucket(group, P) / Table / View / Sql | View key; snapshot links | Z-set deltas over the feed (below) |
| Actor | Range: Single / Range(session) / none / Actor; the feed is the client's call stream | Restart from the last link; no replay | Log `[block, seq]`: method, args, reply or error |
| Loop component | One stage set, one lease; members read each other live in arrival order | One chain; key over member keys and external inputs | Ends when every returning member returns |
| `follow=True` | Leases stay open; the feed follows notices | Coverage | Incremental |
| System op (compaction, run merge, `index=` build, GC sweep) | Range: Single / Table / none / System | None | Replacement files and runs |

- **`count=N`.** Placement grants all N slots or none. The environment sets `RANK`, `WORLD_SIZE`, `LOCAL_RANK`, `PEERS`, `MASTER_ADDR` and `MASTER_PORT`. Input row j in table order goes to rank `j mod N`; each rank's call record keeps j. A rank's yields are `[block_r, m, i]`. `Table.result` is rank 0's return. Group link m closes when every rank has yielded checkpoint m. Any rank's death or an edit restarts all N ranks after the last group link that hits, with a fresh `PEERS` (torchrun does the same).
- **Set-based views: Z-set deltas** (DBSP's model; one path for finite and `follow=True` views).
  - Every row on an edge has a weight. `Rows` are +1. A `Void` of a row the view read is −1 and carries the old row's read columns. An `update` or `delete` already takes the old row (§3), so its `Void` carries those values at no extra round trip. Uncommitted rows come from the feed's spilled live tail. Only voids from a chain recompute need one take of O(change) rows. An upstream set view sends its own −1 rows. An update is −1 old, +1 new.
  - Linear operators (filter, project, `UNION ALL`, fixed-side joins) run on DataFusion with the weight column passed through. They keep no state.
  - A finite view or first computation runs DataFusion's native hash aggregate; its accumulator states become the group state. State is bucketed by `hash(group) mod P` and spills as O3 key-map spill runs. COUNT, SUM, AVG, VAR, STDDEV, COVAR, CORR, REGR and BIT_XOR keep one weighted running value. MIN and MAX keep the running extreme and recompute the group only when a −1 removes it. COUNT DISTINCT keeps DataFusion's own value set. MEDIAN, ARRAY_AGG and UDAFs recompute only touched groups from stored rows plus the live tail. No aggregate copies its input.
  - Per chunk, each touched group becomes one upsert of its row (a delete at weight 0), sent downstream live as −old/+new. So a chain of 50 views streams with no commit wait, each hop O(change).
  - Recovery and reruns: each commit round, the state's new runs and the read ranges form a snapshot link (Flink-style). A restart loads the last one and replays the feed after it. A rerun with the same view key and inputs hits. A changed view rebuilds from stored inputs, with its dependents (Feldera).
  - Positions: group rows are `[block, i]` by first emission, and a top-level `ORDER BY` applies at read. A finite view keeps query-order positions. Live-live joins, window functions and `LIMIT` over endless op outputs stay refused, as today.
  - Not per-group chains: a delete of an early row would replay the group, and over another view every update is such a delete. Not the `dbsp` crate (not checked against its API; it is not in the local registry): as far as known it runs on per-query row structs generated by Feldera's Java compiler, with its own runtime, storage and checkpoints, so Arrow input would be copied per row into a second engine.
- **Actors.** The client calls the node directly; the call is relayed only if the node is unreachable. Limits: 64 unanswered calls, 64 MiB of retained arguments, one driving handle. A reply of the `resume` type commits before it returns. An idle stop happens only right after a checkpoint reply, or with no calls since the last checkpoint. Without `resume=`, `idle=` keeps the process. An explicit `stop()` with calls after the last checkpoint raises at `stop()`, naming them. When the process dies, every call in flight raises `FieldgraphError` at once. The actor restarts by itself as `Class(**init, resume=<last link's checkpoint>)`, or `Class(**init)` without `resume=`, under a new generation that fences the old one. The log keeps answered calls and `seq` continues after them, so no log id repeats. Later calls work normally; no later call raises for the crash. Calls answered after the last checkpoint lose their effect on state silently (as in Ray and Orleans). With `count=k`, every call runs on all ranks, rank 0 replies, and the ranks restart together.
- **Workers.** Plain processes only (`setsid`, `PDEATHSIG`, `oom_score_adj=1000`, the node as subreaper). One process table holds the slots, pool and spawns. The environment is a uv environment per lockfile digest, or the client lock; the node unpacks the bundle once. Each call gets a temporary `TMPDIR`, removed when its stream closes, plus a sweep at startup. One budget module reads cgroup v1/v2 limits once. It sizes `profile=` workers, throttles new concurrency at 80% RSS, 80% temp disk or a deep ingest queue, and classifies OOM. Blobs are a `Path` subclass over `blob.read` with a 256 KiB read-ahead. A path returned untouched keeps its hash. FUSE is optional.
- **One op per process (no fusion).** Every op runs as its own op in its own worker processes. `p.worker(ops=[...])` and a graph listed on a worker set resources and environment only. A user who wants two functions in one process writes one op that calls both. Ops on one machine still pass batches without copies (below), so the engine has no chained-op path, no in-process regrouping and no co-placement rule.
- **Zero-copy handoff and GPU handles.** A NumPy array or CPU torch tensor is written once into the memfd arena by the producer's codec (zero times if it was allocated there). Local readers map the `Ref` read-only. A CUDA tensor is sent as a `DeviceRef`: device UUID, raw CUDA IPC memory handle, offset, length, dtype, shape and strides. It is a neutral record, not torch's private sharing tuple. The producer syncs its stream before sending it. The node (`fg-node` `gpu`) routes it to readers on the same machine, whose codec opens it on the device with that UUID. The producer keeps the tensor alive until every local reader releases it (on call end or stream close). A stored cell, a reader on another machine and SQL get one host copy, made once by the producer into the arena and shared. An unstored column never leaves the GPU on one machine. Hits never carry device refs. If the producer dies before a reader opens the ref, the reader's call fails as transient and its retry reads the committed cell or recomputes it. `fg.calls.gpu_seconds` is measured by the worker and sent in its reply: CUDA event time over the call when CUDA is initialised, else wall time × NVML utilisation, else wall time; 0 on a worker without `gpu=`.
- **Language-neutral workers.** Python is the only worker today. The worker protocol assumes no language: a call carries the op key, the call key, the seed, a language tag and an entry (bundle path and symbol); arguments, replies and yields are Arrow batches; a checkpoint is opaque bytes stored as a content-addressed blob; an error is type name, message and traceback text; stream reads and `DeviceRef`s are plain Link messages. The runtime treats the walker's code digest as opaque bytes next to the lockfile digest. Python appears only in `python/fieldgraph` (`walker`, `codec`, `worker`) and in one row of the node's launcher table (`python` → uv env, `python -m fieldgraph.worker`). Another language adds a walker, a codec, a loop and a launcher row.
- **Seeds.** `seed(key) = u64 from the first 8 bytes (little-endian) of BLAKE3("fg-seed" ‖ key)`. A 1→1 or 1→N call is seeded from its cell key. A chain is seeded from its call key at start and reseeded from link k's key each time link k closes, so a restart after link j−1 draws exactly what a fresh run drew there. A `resume=` that restores its own generator state runs after the reseed, so it wins. All `count=N` ranks get the group's seed, so model init matches across ranks; code that wants distinct draws mixes in `RANK`. An actor is seeded from its init key and reseeded at each checkpoint reply. The worker seeds `random`, `numpy.random` (the legacy global, seed mod 2³²) and `torch.manual_seed` (all devices), each only once imported; a module imported later is seeded at import. Limits: a `Batch` call is seeded from its first row in `_pos` order, so its draws depend on batch composition, like any batch-sensitive function (workers.md); async calls with `concurrency>1` share one process's generators, so draws after an `await` interleave; an unseeded `numpy.random.default_rng()` is not covered.
- **Cancel, failure, no lease.** The coordinator sends `Fence`. The node drops queues, sends SIGTERM and then SIGKILL to the call's process group, and cleans its temporary directory.
- **Preflight** (secret unsealing, environment capacity, working directories) runs before leasing, in under 1 s.
- **Control commands** reuse existing mechanisms; the CLI comes from the `Rpc` table (S2).
  - `status`, `top`, `nodes`, `leases`, `errors`: SQL over system tables plus a printer, with no bespoke RPCs. `node join`, `cluster token` and `cluster add` are in the apps baseline.
  - `Job.cancel`, `fg cancel JOB`: one `Fence` with no frontier (§3 step 5).
  - `fg retry JOB [--only-errors] [--workers N] [--filter SQL]`: a new run from the job record (bundle, targets, workers). Done work hits and failures are never cached, so it recomputes only failed or unrun work. `--only-errors` and `--filter` stream `SELECT key FROM fg.errors WHERE job = … AND (filter)` into a node-side spill run (O3); the lease runs only calls in it. `--workers N` caps process counts; placement only, never in a key.
  - `fg doctor`: one read-only RPC over preflight, a probe PUT/GET/DELETE, the store-lease holder, a TLS dial and certificate expiry, each node's budget readings (cgroup, disk), the stall metric and a dry run of the cache sweep. One line per check.
  - `fg cache gc`: the startup sweep of temp dirs, env dirs and unpacked bundles that no running job uses, plus disk-cache entries of dropped projects, run on request on every node.
  - `fg worker scale NAME COUNT` and live scaling: growth spawns slots and leases spread by steal (not a fence); shrink marks excess processes draining (no new calls, exit after in-flight calls). Nodes joining or leaving under load take the same path.
  - `fg cluster rm NODE`: stop leasing to it, steal its leases, let in-flight parts commit, then disconnect it and revoke its token. Nodes hold no catalog state, so nothing is copied.

## 6. Behaviour changes vs docs

**Approved decisions.** Each touches frozen text, so the pyi, `design.md` and the contract change together.

| Decision | Frozen surface touched |
| --- | --- |
| Actors: call log and checkpoints, no replay or rewind. When the process dies, calls in flight raise at once and the actor restarts by itself from its last link (fresh without `resume=`); later calls work and never raise for the crash; calls answered since the last checkpoint lose their effect silently. `stop()` with unsaved calls raises; idle stop never drops calls | pyi `Project.actor`, `Actor.stop`; actors.md; conformance "Actor replay" and "Actor crash"; seven replay tests |
| No external Iceberg, Delta or Parquet tables | sql.md "Versions and names"; pyi `Project.view`; six external tests |
| Owner and tokens on tables, no sharing system | CLI `fg share`; `fg.tables.shared`; design §7 |
| `p.diagram`: boxes, edges, groups, previews; no layout | Diagram docstring only |
| Plain-process workers; Docker/k3s only package `fg node`; no `docker://` | CLI `fg node --runtime`; pyi `p.worker` `env`; workers.md; architecture §1 |
| No runtime fusion: every op runs in its own processes; `p.worker(ops=[...])` sets resources and environment only (§5) | pyi `fg.graph` docstring ("Co-located graph steps can pass data in memory"); definitions.md "Graphs"; six fusion tests |
| `keep=` works for every op shape and matches by output, so refactors keep caches (owner, 2026-11-30) | pyi `Project.run` docstring; cache.md "keep"; differences.md (all updated) |
| One cache rule (v4.2 defaults): a multi-pass call whose input grew continues from its last link that still hits (the last one before pass 1 ended); a call that stopped reading early hits after an append; O4 is replaced by the §2 order rule; set-based views under `follow=True` are restored as Z-set deltas, so a GROUP BY over an endless op output runs | conformance "Multiple passes"; streaming.md "Resume decision" and "follow and loops"; `test_follow_job_keeps_a_group_by_over_an_unlisted_editable_table_up_to_date` holds again; `test_continuous_jobs_reject_a_set_based_view_over_an_op_output` changes for aggregates |
| `count=N` sharded groups (§5); coordinator restart fails running jobs, and the client resubmits them when it reconnects (finished work is a cache hit, so the user sees a delay, not a failure); disk cache is plain files with LRU; Postgres and SQLite both kept | workers.md, streaming.md; architecture §3; five restart tests |

**Resolved as the reviewers proposed** (no approval needed): O1 is narrowed to real loss; O2: `pos ++ [arm]` keeps input order; O3: fixed sides spill; O5: `by=` positions are derived from the input; O6: per-node emit dedupe, then commit; O7: a link's per-producer read ranges subsume the vector, and `_cursor` is unchanged; O8: reconcile from the first mismatch; Internal only, listed for the test owners: `tables/<stable id>` layout, and append `_pos` values of `[block, i]` instead of `[n]` (the contract does not pin values).

**Needs owner approval** (found in v4.3; nothing else is pending):
- `Project.cancel(job)`: cli.md and design.md name it as the Python twin of `fg cancel`, but it is not in the pyi, so it would be a new public name. Until then the Python path is `p.job(id).cancel()`.
- Argument spellings cli.md leaves open ("settle them with the API"): `fg worker scale NAME COUNT`, `fg cluster rm NODE`, and `fg retry --filter` as a SQL predicate over `fg.errors`.
- The budget: 46,930 is over the 45k target even after all seven cuts in §7 (45,600). The cut choice is the owner's.

## 7. Line budget per crate (Rust + Python + CLI, tests excluded; ≤400 per file)

**Owner cap: 50,000, never exceeded. Target ≤45,000, leaving 5k for growth during coding.**
- The baseline is the reviewers' realistic figures: H per area, coordinator between H 8.8k and G 9.6k, and Python +0.3k (G).
- Lines are reassigned to crates by §1.1: formats into `fg-model`; decision, merge, probe and validation logic into `fg-logic`; seal into `fg-store`; `fg update` into `fg`.
- "+fix" is what H had not priced. Already in H's figures: ordered merge, cell ids, relet follow, own compaction with run emission.

| Crate | Realistic | +fix | −cut | v4.1 | −chain | +chain | v4.2 | −fusion | +v4.3 | v4.3 | Files |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `fg-model` | 2,910 | 0 | 300 | 2,610 | 30 | 50 | 2,630 | −5 | 45 | 2,670 | 8 |
| `fg-logic` | 4,190 | 30 | 500 | 3,720 | 420 | 170 | 3,470 | 0 | 10 | 3,480 | 11 |
| `fg-link` | 2,110 | 0 | 0 | 2,110 | 0 | 0 | 2,110 | 0 | 20 | 2,130 | 7 |
| `fg-store` | 11,800 | 160 | 1,800 | 10,160 | 0 | 100 | 10,260 | 0 | 20 | 10,280 | 31 |
| `fg-coordinator` | 8,700 | 80 | 1,400 | 7,380 | 180 | 80 | 7,280 | 0 | 220 | 7,500 | 23 |
| `fg-node` | 16,800 | 500 | 3,250 | 14,050 | 510 | 780 | 14,320 | −125 | 380 | 14,575 | 45 |
| `fg-py` / `fg-embed` / `fg` | 2,200 | 0 | 400 | 1,800 | 20 | 0 | 1,780 | 0 | 0 | 1,780 | 7 |
| `python/fieldgraph` client / worker | 4,900 | 0 | 350 | 4,550 | 70 | 0 | 4,480 | −20 | 55 | 4,515 | 14 |
| **Total** | **53,610** | **770** | **8,000** | **46,380** | **1,230** | **1,180** | **46,330** | **150** | **750** | **46,930** | **146** |

**Fixes (+770):** `fg-node`: `by=` positions and bucket voids 100, `keep` probes 40, call-key routing 50, O3 spill join 150, O1 30, O2 40, O6 30, O8 60. `fg-store`: cell carry-over 100, key-set mask and coverage 60. `fg-coordinator`: open-fragment check and validation split 80. `fg-logic`: F4 call-key compare 30.

**Chain delta (v4.2).** −chain is what the chain replaces; +chain is the chain and live set views.
- `fg-logic` −420: decision cases, cursor and complete-pass rules, vector rewind, `count=N` common checkpoint; +170: first missing link, digests, early-cutoff key replay.
- `fg-node` −510: per-case start paths 250, vector bookkeeping 80, actor lost report 90, loop-member void 50, `by=` rewind 40; +780: links, stamps and cutoff skip 240, Z-set views 540 (weights 60, weighted aggregates 150, MIN/MAX and touched-group recompute 150, state on O3 spill runs 80, −1 values and upserts 100).
- `fg-coordinator` −180: cursor and checkpoint facts, per-case block voids, follow refusal; +80: link facts. `fg-store` +100: `__fg_h` on write paths and compaction, `calls` chain index. `fg-model` −30/+50: link record and stamp replace vector and cursor fields. Apps and Python −90: lost-call reporting. Prior art: early cutoff +80; stored input digests +10; Z-sets +40 over per-group chains (≈500); an edit is O(change) instead of a group replay. Spark-style pre-planned ranges: not adopted, 0 lines. Links end at user checkpoints, which the runtime cannot move, and ordered reads already make them deterministic.

**v4.3 delta.**
- −fusion 150, measured in the old code that H sized its baseline from: fused-slot lookup 17, root-`_id` routing of rows over fused slots 66, `root_skip` plumbing 33, fused body branches 9 (all `fg-node`); the `Batch` process index and the worker `fused` flag (`fg-model` 5); the fused-worker derivation, the in-graph placement exception and the rule that keeps a rank group out of its reader's processes (Python 20). It may overlap S20 and S22, so the true saving is 0–150. Nothing else existed only for fusion: the coordinator never planned it, and the lease `colocate` fallback for cut inter-node edges stays.
- +GPU 290: `fg-node` `gpu` 200 (routing and pins 120, host copies and producer death 80); `DeviceRef` and release messages in `fg-model` 30; release accounting in `fg-link` 20; Python 40 for UUID lookup, open and release, on top of the baseline tensor codec, which already priced CUDA IPC export and open (Y8). `gpu_seconds` is the baseline worker's GPU clock (Y11), 0.
- +seeds 40: derivation in `fg-logic` 10, call header 5, link reseed in the node 10, Python link and rank rules 15 (the baseline worker loop Y11 already seeds). +Language-neutral workers 20: language tag and entry in the call header 10, launcher table 10.
- +control 400: retry selection c 70, n 20; doctor c 60, n 30; cache gc n 40, s 20; worker scale and live scaling c 50, n 40 (sizing and throttling are S21); cluster rm c 40; join URI and CA pin n 30. Cancel is S16 (0). CLI parsing and printing for every cli.md command, including `node join`, `cluster token` and `cluster add` (ssh), sit in the apps baseline (clean-slate `apps/fg` lists them).

**Structural cuts (−8,000).** None removes a feature, adds a sequential RTT, adds a copy or adds per-row state. Crate letters: m model, l logic, s store, c coordinator, n node, a apps, p Python.

S1 One `record!` definition per catalog table: 850 (m 300, s 550); S2 CLI from the `Rpc` table, golden-tested help: 250 (a); S3 Status/top/nodes/leases/errors as SQL over system tables: 300 (c 150, a 150); S4 One control handler for server and local nodes (`fg-embed`): 300 (c); S5 Fleet as catalog rows behind the generic provider (60% of the plan's 250: low confidence): 150 (c); S6 Maintenance as leased system ops through engine and round: 700 (c 300, s 400); S7 Key-map runs in file tails: 250 (s 150, n 100); S8 GC live sets and `_id` merge-join on the key-map merge iterator: 250 (s 150, l 100); S9 One feed by read position: 400 (n); S10 One Range driver: 900 (n 800, p 100); S11 One Cell driver (1→1 = 1→N with n = 1): 300 (n); S12 One cell-run format: 400 (s 250, n 150); S13 One `Mark` type, one merge with an ordered flag: 250 (l); S14 One dep-graph module for closure and cascade: 150 (l); S15 One notice stream for feeds, `wait` and progress: 250 (c 150, p 100); S16 `Fence` = cancel = revoke: 100 (c 50, n 50); S17 One serve layer in `fg-store` (+250 there): 400 (s −250, n 550, c 100); S18 Restore = snapshot + re-adopt newer rounds: 200 (s 100, c 100); S19 Bloom blocks through the disk cache, no pin set: 150 (s); S20 Lease = stage set: 350 (n 250, c 100); S21 One worker budget module: 300 (n); S22 One process table: 150 (n); S23 The upload window is the outbox: 150 (n); S24 One backoff schedule in `fg-model`: 100 (s 50, n 50); S25 Update, upsert and literal sync share one re-insert path: 100 (s); S26 Python method stubs from the `Rpc` table: 150 (p); S27 The overlay's newest-per-offset uses the `fg-logic` merge: 150 (s).

**Result: 46,930, which is 1,930 over the 45k target and 3,070 under the 50k cap.** All seven cuts below give 45,600, still 600 over. Largest remaining items: `fg-node` 14.6k (Range driver S10 900, Z-set views 540, GPU 200), `fg-store` 10.3k, `fg-coordinator` 7.5k (control 220). Rejected as structural: no patches (more small files on the main path); set views on committed input (+1 round per hop, rejected by the owner); embedded mode as subprocesses (breaks the one-process local mode).

**Owner-approval cuts toward 45k** (all seven: −1,330):

| Cut | Lines | Cost to users |
| --- | ---: | --- |
| `p.diagram` removed (SQL over `fg.ops` remains) | 280 | No diagram |
| Codec via `pa.array` inference plus a tag layer | 250 | Loses the exact typed round trip for some Python types |
| FUSE blob mounts | 220 | Libraries that need an OS path get a materialized copy |
| `index=` range queries | 200 | Only `=`/`IN` stay indexed |
| Actors with `count=k` | 150 | Multi-rank actors go |
| Early cutoff | 80 | An edit replays every later link |
| Recomputed aggregates under follow | 150 | MIN, MAX, MEDIAN, ARRAY_AGG, UDAFs refused under follow |
| **All seven** | **1,330** | **→ 45,600** |

- **Tightest: `fg-node`** at 14.6k over 45 files. The Range driver (S10) carries the most estimate risk; prototype it on source, stream and actor before deleting old executors. Next: `fg-logic` commit validation and dep graph (≈0.5k); its sorted `_id` compare serves the merge-join and the emit dedupe (O6).

## 8. Open risks: prototype these first

1. **Lance ids and tails.** Lance must keep the fragment ids we assign (`with_max_retries(0)`), ids may commit out of numeric order, and a global buffer must hold a key-map run that can be read by range. If any of these fails, deps, cells and key maps all fail together. The fallback is a catalog file-id indirection (+300). Prototype this before anything else.
2. **Link at 150 ms.** Run netem at 0% and 1% loss. Credit (64 MiB per stream, 8 MiB per live edge, 4 MiB per worker call, 256 MiB per link) plus socket growth must reach ≥80% of line rate and of today's `Pipe`.
3. **Ordered merge.** Measure the reorder-buffer spill under skewed leases. `Advanced` marks must flow at least once per commit interval.
4. **Cell runs.** Read cost of newest-per-offset across up to 8 runs against today's take path; compaction frequency on streamed 1→1 output.
5. **Key map at 1B keys.** Fuzz merge and probe against a `BTreeMap`. Measure the cold probe with a parallel Bloom block and page read.
6. **`_id` merge-join.** CPU per round at 100 nodes; at 16 B per user-keyed row, pending hashes stay ≤2 GB.
7. **Z-set views.** MIN/MAX and touched-group recomputes under heavy deletes; COUNT DISTINCT state spills. Weights must pass through DataFusion without a copy. Measure −1 takes under a high edit rate, and a chain of 50 views at 150 ms.
8. **Fence cascade.** Only `[block, i]` producers cascade. Measure loop restart time, and commit a round as soon as a node is suspected.
9. **Actor checkpoint replies at 75%.** If below, publish before the data PUT lands and let the round wait for the node's landed mark.
10. **Planner equivalence.** Diff the old and new `JobPlan` over every `[tm]` graph before deleting `plan.rs`. F1 and F3 stay single batched queries.
11. **Shared memory.** memfd arena with numpy/torch registration; the fallback is named `/dev/shm` files (+60). A kernel OOM kill must classify as `Oom`.
12. **System ops.** Compaction as a leased op must not delay user leases; it runs under its own slot budget.
13. **Chains.** Row stamps add 16 B per row read; hashing must stay under 2% of scan cost. Early cutoff fires only if the codec encodes equal checkpoints to equal bytes; test that on torch and numpy state.
14. **CUDA IPC.** Open cost and pin lifetime of `DeviceRef`s across worker processes with different `CUDA_VISIBLE_DEVICES`; a producer that exits with refs pinned must not leak device memory.
